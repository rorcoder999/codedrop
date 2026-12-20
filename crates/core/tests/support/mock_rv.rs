//! In-process mock of the matching server (see the protocol table in the plan).
//! No expiry, no rate limits. Seats and tokens survive `kill_connections`.
#![allow(dead_code)]

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};
use tokio_tungstenite::tungstenite::Message;

enum Out {
    Frame(Value),
    Raw(String),
    Kill,
    /// Stop reading and writing entirely (half-open socket).
    Mute,
    /// Close the socket but leave the seat looking live server-side.
    KillStale,
}

struct Seat {
    token: String,
    conn: Option<u64>,
}

struct Slot {
    sender: Seat,
    claimer: Option<Seat>,
}

#[derive(Clone, Copy, PartialEq)]
enum Role {
    Sender,
    Claimer,
}

#[derive(Default)]
struct State {
    next_conn: u64,
    next_slot: u32,
    next_token: u64,
    dup_next_msg: bool,
    mute_all: bool,
    keeps: u64,
    /// Claimer messages left until the slot is freed (see `free_slot_after_claimer_msgs`).
    free_after: Option<u32>,
    slots: HashMap<String, Slot>,
    conns: HashMap<u64, UnboundedSender<Out>>,
    // conn id -> (slot, role) once the connection owns a seat
    owners: HashMap<u64, (String, Role)>,
}

impl State {
    fn token(&mut self) -> String {
        self.next_token += 1;
        format!("{:032x}", self.next_token)
    }
    fn to_conn(&self, conn: Option<u64>, v: Value) {
        if let Some(tx) = conn.and_then(|c| self.conns.get(&c)) {
            let _ = tx.send(Out::Frame(v));
        }
    }
    fn other_conn(&self, slot: &str, me: Role) -> Option<u64> {
        let s = self.slots.get(slot)?;
        match me {
            Role::Sender => s.claimer.as_ref().and_then(|c| c.conn),
            Role::Claimer => s.sender.conn,
        }
    }
}

pub struct MockRv {
    pub url: String,
    state: Arc<Mutex<State>>,
    accept: tokio::task::JoinHandle<()>,
}

impl MockRv {
    /// Close every socket but leave seats looking live (the client notices first).
    pub fn kill_connections_stale(&self) {
        let mut st = self.state.lock().unwrap();
        for (_, tx) in st.conns.drain() {
            let _ = tx.send(Out::KillStale);
        }
    }

    /// Send an unparseable text frame to every live connection.
    pub fn send_garbage(&self) {
        let st = self.state.lock().unwrap();
        for tx in st.conns.values() {
            let _ = tx.send(Out::Raw("}{ not json".into()));
        }
    }

    /// The sender's socket on `slot` goes half-open: never read or answered again.
    pub fn mute_sender(&self, slot: &str) {
        let st = self.state.lock().unwrap();
        let conn = st.slots.get(slot).and_then(|s| s.sender.conn);
        if let Some(tx) = conn.and_then(|c| st.conns.get(&c)) {
            let _ = tx.send(Out::Mute);
        }
    }

    /// While set, every connection (old and new) swallows all frames.
    pub fn set_mute_all(&self, on: bool) {
        self.state.lock().unwrap().mute_all = on;
    }

    /// Frees the slot the moment the claimer's `n`th message from now has been
    /// relayed, before its `keep`: as if the sender had released it at once.
    pub fn free_slot_after_claimer_msgs(&self, n: u32) {
        self.state.lock().unwrap().free_after = Some(n);
    }

    /// How many `keep` frames were answered so far.
    pub fn keeps(&self) -> u64 {
        self.state.lock().unwrap().keeps
    }

    /// Stop accepting new connections (port refuses) and drop live ones.
    pub fn go_offline(&self) {
        self.accept.abort();
        self.kill_connections();
    }

    /// Relay the next `msg` frame twice (simulates a resend after a dropped ack).
    pub fn duplicate_next_msg(&self) {
        self.state.lock().unwrap().dup_next_msg = true;
    }

    /// Drop every live socket server-side; seats and tokens stay so rejoin works.
    pub fn kill_connections(&self) {
        let mut st = self.state.lock().unwrap();
        for s in st.slots.values_mut() {
            s.sender.conn = None;
            if let Some(c) = s.claimer.as_mut() {
                c.conn = None;
            }
        }
        st.owners.clear();
        for (_, tx) in st.conns.drain() {
            let _ = tx.send(Out::Kill);
        }
    }
}

pub async fn spawn() -> MockRv {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(Mutex::new(State::default()));
    let st = state.clone();
    let accept = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else { break };
            tokio::spawn(serve(sock, st.clone()));
        }
    });
    MockRv { url: format!("ws://127.0.0.1:{port}/ws"), state, accept }
}

async fn serve(sock: tokio::net::TcpStream, state: Arc<Mutex<State>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(sock).await else { return };
    let (tx, mut rx) = unbounded_channel::<Out>();
    let id = {
        let mut st = state.lock().unwrap();
        st.next_conn += 1;
        let id = st.next_conn;
        st.conns.insert(id, tx);
        id
    };
    loop {
        tokio::select! {
            out = rx.recv() => match out {
                Some(Out::Frame(v)) => { if ws.send(Message::text(v.to_string())).await.is_err() { break; } }
                Some(Out::Raw(t)) => { if ws.send(Message::text(t)).await.is_err() { break; } }
                Some(Out::KillStale) => return,
                Some(Out::Mute) => std::future::pending::<()>().await,
                Some(Out::Kill) | None => break,
            },
            msg = ws.next() => match msg {
                Some(Ok(Message::Text(t))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(t.as_str()) {
                        handle(&state, id, &v);
                    }
                }
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                Some(Ok(_)) => {}
            },
        }
    }
    // Disconnect: keep the seat, forget the connection.
    let mut st = state.lock().unwrap();
    st.conns.remove(&id);
    if let Some((slot, role)) = st.owners.remove(&id) {
        if let Some(s) = st.slots.get_mut(&slot) {
            let seat = match role {
                Role::Sender => Some(&mut s.sender),
                Role::Claimer => s.claimer.as_mut(),
            };
            if let Some(seat) = seat {
                if seat.conn == Some(id) {
                    seat.conn = None;
                }
            }
        }
    }
}

fn err(st: &State, id: u64, code: &str) {
    st.to_conn(Some(id), json!({"t":"error","code":code}));
}

fn handle(state: &Arc<Mutex<State>>, id: u64, m: &Value) {
    let mut st = state.lock().unwrap();
    if st.mute_all {
        return;
    }
    let slot_of = |st: &State| st.owners.get(&id).cloned();
    match m["t"].as_str().unwrap_or("") {
        "allocate" => {
            let slot = format!("{:03}", st.next_slot);
            st.next_slot += 1;
            let token = st.token();
            st.slots.insert(
                slot.clone(),
                Slot { sender: Seat { token: token.clone(), conn: Some(id) }, claimer: None },
            );
            st.owners.insert(id, (slot.clone(), Role::Sender));
            st.to_conn(Some(id), json!({"t":"allocated","slot":slot,"token":token}));
        }
        "claim" => {
            let slot = m["slot"].as_str().unwrap_or("").to_string();
            let token = st.token();
            let Some(s) = st.slots.get_mut(&slot) else { return err(&st, id, "not_found") };
            if s.claimer.is_some() {
                return err(&st, id, "taken");
            }
            s.claimer = Some(Seat { token: token.clone(), conn: Some(id) });
            let sender = s.sender.conn;
            st.owners.insert(id, (slot, Role::Claimer));
            st.to_conn(Some(id), json!({"t":"claimed","token":token}));
            st.to_conn(sender, json!({"t":"peer_joined"}));
        }
        "rejoin" => {
            let slot = m["slot"].as_str().unwrap_or("").to_string();
            let tok = m["token"].as_str().unwrap_or("").to_string();
            let Some(s) = st.slots.get_mut(&slot) else { return err(&st, id, "not_found") };
            let role = if s.sender.token == tok {
                s.sender.conn = Some(id);
                Role::Sender
            } else if s.claimer.as_ref().is_some_and(|c| c.token == tok) {
                s.claimer.as_mut().unwrap().conn = Some(id);
                Role::Claimer
            } else {
                return err(&st, id, "bad_token");
            };
            let other_seated = role == Role::Claimer || s.claimer.is_some();
            st.owners.insert(id, (slot.clone(), role));
            st.to_conn(Some(id), json!({"t":"rejoined"}));
            let other = st.other_conn(&slot, role);
            st.to_conn(other, json!({"t":"peer_back"}));
            if other_seated {
                st.to_conn(Some(id), json!({"t":"peer_joined"}));
            }
        }
        "msg" => {
            let Some((slot, role)) = slot_of(&st) else { return err(&st, id, "no_peer") };
            match st.other_conn(&slot, role) {
                Some(o) => {
                    st.to_conn(Some(o), json!({"t":"msg","body":m["body"]}));
                    if std::mem::take(&mut st.dup_next_msg) {
                        st.to_conn(Some(o), json!({"t":"msg","body":m["body"]}));
                    }
                }
                None => return err(&st, id, "no_peer"),
            }
            if role == Role::Claimer {
                st.free_after = st.free_after.map(|n| n - 1);
                if st.free_after == Some(0) {
                    st.free_after = None;
                    st.slots.remove(&slot);
                    st.owners.retain(|_, (s, _)| *s != slot);
                    st.to_conn(Some(id), json!({"t":"peer_left"}));
                }
            }
        }
        "keep" => {
            if slot_of(&st).is_none() {
                return err(&st, id, "bad_request");
            }
            st.keeps += 1;
            st.to_conn(Some(id), json!({"t":"kept","expires_in":600}));
        }
        "release" => {
            if let Some((slot, role)) = slot_of(&st) {
                let other = st.other_conn(&slot, role);
                st.slots.remove(&slot);
                st.owners.retain(|_, (s, _)| *s != slot);
                st.to_conn(other, json!({"t":"peer_left"}));
            }
        }
        _ => err(&st, id, "bad_request"),
    }
}
