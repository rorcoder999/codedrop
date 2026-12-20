import http from "node:http";
import crypto from "node:crypto";
import { WebSocketServer } from "ws";

const PORT = Number(process.env.PORT || 8787);
const HOST = process.env.HOST || "0.0.0.0";
const SLOT_TTL_MS = 600_000;
const HARD_MAX_MS = 86_400_000;
const GRACE_MS = 30_000;
const RATE_WINDOW_MS = 60_000;
const MAX_CLAIMS_PER_MIN = 10;
const MAX_ALLOCS_PER_MIN = 30;
const MAX_FRAME_BYTES = 4096;

const LANDING_HTML = `<!doctype html>
<html lang="en">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>CodeDrop — Receive files</title>
    <style>
      * { box-sizing: border-box; }
      body { margin: 0; min-height: 100vh; display: grid; place-items: center; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #000; color: #fff; padding: 20px; }
      .card { max-width: 420px; width: 100%; background: #0a0a0c; border: 1px solid rgba(255,255,255,0.11); border-radius: 16px; padding: 28px 24px; text-align: center; }
      .logo { width: 48px; height: 48px; margin: 0 auto 12px; border-radius: 13px; background: linear-gradient(135deg, #3b82f6, #10b981); display: grid; place-items: center; font-size: 22px; font-weight: 700; }
      h1 { margin: 0 0 6px; font-size: 22px; }
      p { color: #9498a4; font-size: 14px; margin: 0 0 18px; }
      .code { font-size: 34px; font-weight: 800; letter-spacing: 3px; margin: 8px 0 20px; background: linear-gradient(135deg, #3b82f6, #10b981); -webkit-background-clip: text; -webkit-text-fill-color: transparent; }
      .btn { display: block; width: 100%; padding: 12px 16px; border-radius: 10px; text-decoration: none; font-weight: 600; font-size: 14px; margin-bottom: 10px; border: none; cursor: pointer; }
      .primary { background: #3b82f6; color: #fff; }
      .secondary { background: #151518; color: #fff; border: 1px solid rgba(255,255,255,0.11); }
      .hint { font-size: 12px; color: #9498a4; margin-top: 8px; }
    </style>
  </head>
  <body>
    <div class="card">
      <div class="logo">&#8644;</div>
      <h1>CodeDrop</h1>
      <p>Direct, encrypted device-to-device file transfer.</p>
      <div id="codeWrap" style="display:none;">
        <div id="codeBox" class="code"></div>
        <a id="openBtn" class="btn primary" href="#">Open in CodeDrop</a>
        <button id="copyBtn" class="btn secondary" type="button">Copy code</button>
        <div class="hint">If the app didn&rsquo;t open automatically, open CodeDrop and paste this code in the Receive tab.</div>
      </div>
      <div id="noCode" class="hint">Open a CodeDrop share link or enter an 8-digit code in the CodeDrop app.</div>
    </div>
    <script>
      const digits = (location.hash || "").replace(/[^0-9]/g, "");
      if (digits.length === 8 || digits.length === 9) {
        const display = digits.slice(0, digits.length - 5) + " " + digits.slice(-5);
        const deepLink = "codedrop://receive?code=" + digits;
        document.getElementById("noCode").style.display = "none";
        document.getElementById("codeWrap").style.display = "block";
        document.getElementById("codeBox").textContent = display;
        document.getElementById("openBtn").href = deepLink;
        document.getElementById("copyBtn").addEventListener("click", async () => {
          try { await navigator.clipboard.writeText(display); document.getElementById("copyBtn").textContent = "Copied!"; } catch {}
        });
        setTimeout(() => { window.location.href = deepLink; }, 250);
      }
    </script>
  </body>
</html>`;

const slots = new Map();
const peers = new Map();
const sockets = new Map();
const claimHits = new Map();
const allocHits = new Map();

function newToken() {
  return crypto.randomBytes(16).toString("hex");
}

function limited(map, ip, max, now) {
  const hits = (map.get(ip) ?? []).filter((t) => t > now - RATE_WINDOW_MS);
  if (hits.length >= max) {
    map.set(ip, hits);
    return true;
  }
  hits.push(now);
  map.set(ip, hits);
  return false;
}

function freeSlot() {
  for (let i = 0; i <= 999; i++) {
    const s = String(i).padStart(3, "0");
    if (!slots.has(s)) return s;
  }
  for (let i = 1000; i <= 9999; i++) {
    const s = String(i);
    if (!slots.has(s)) return s;
  }
  return null;
}

function removeSlot(s) {
  slots.delete(s.slot);
  if (s.sender.peer) peers.delete(s.sender.peer);
  if (s.claimer?.peer) peers.delete(s.claimer.peer);
}

function seatOf(s, peer) {
  return s.sender.peer === peer
    ? { mine: s.sender, other: s.claimer }
    : { mine: s.claimer, other: s.sender };
}

function send(peer, msg) {
  const ws = sockets.get(peer);
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(msg)); } catch {}
  }
}

setInterval(() => {
  const now = Date.now();
  for (const s of [...slots.values()]) {
    if (s.expiresAt <= now) {
      for (const seat of [s.sender, s.claimer]) {
        if (seat?.peer) send(seat.peer, { t: "expired" });
      }
      removeSlot(s);
      continue;
    }
    const senderGone = s.sender.graceUntil !== null && s.sender.graceUntil <= now;
    const claimerGone = s.claimer && s.claimer.graceUntil !== null && s.claimer.graceUntil <= now;
    if (senderGone) {
      for (const seat of [s.sender, s.claimer]) {
        if (seat?.peer) send(seat.peer, { t: "peer_left" });
      }
      removeSlot(s);
    } else if (claimerGone) {
      if (s.multi) {
        if (s.claimer?.peer) peers.delete(s.claimer.peer);
        s.claimer = null;
        if (s.sender.peer) send(s.sender.peer, { t: "peer_left" });
      } else {
        for (const seat of [s.sender, s.claimer]) {
          if (seat?.peer) send(seat.peer, { t: "peer_left" });
        }
        removeSlot(s);
      }
    }
  }
}, 2000).unref();

const server = http.createServer((req, res) => {
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  if (url.pathname === "/" || url.pathname === "/r" || url.pathname === "/r/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(LANDING_HTML);
    return;
  }
  if (url.pathname === "/health") {
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("ok");
    return;
  }
  res.writeHead(404);
  res.end("not found");
});

const wss = new WebSocketServer({ server, path: "/ws", maxPayload: MAX_FRAME_BYTES });

wss.on("connection", (ws, req) => {
  const ip =
    (req.headers["x-forwarded-for"] || "").toString().split(",")[0].trim() ||
    req.socket.remoteAddress ||
    "unknown";
  const peer = crypto.randomUUID();
  sockets.set(peer, ws);

  const err = (code) => send(peer, { t: "error", code });

  ws.on("message", (data, isBinary) => {
    if (isBinary) return err("bad_request");
    const text = data.toString("utf8");
    if (Buffer.byteLength(text, "utf8") > MAX_FRAME_BYTES) return err("too_big");
    let m;
    try { m = JSON.parse(text); } catch { return err("bad_request"); }
    if (!m || typeof m !== "object") return err("bad_request");

    const now = Date.now();
    switch (m.t) {
      case "allocate": {
        if (peers.has(peer)) return err("bad_request");
        if (limited(allocHits, ip, MAX_ALLOCS_PER_MIN, now)) return err("rate_limited");
        const slot = freeSlot();
        if (!slot) return err("rate_limited");
        const token = newToken();
        const s = {
          slot,
          createdAt: now,
          expiresAt: now + SLOT_TTL_MS,
          multi: m.multi === true,
          sender: { peer, token, graceUntil: null },
          claimer: null,
        };
        slots.set(slot, s);
        peers.set(peer, s);
        send(peer, { t: "allocated", slot, token });
        break;
      }
      case "claim": {
        if (typeof m.slot !== "string" || peers.has(peer)) return err("bad_request");
        if (limited(claimHits, ip, MAX_CLAIMS_PER_MIN, now)) return err("rate_limited");
        const s = slots.get(m.slot);
        if (!s) return err("not_found");
        if (s.claimer) return err(s.multi ? "busy" : "taken");
        const token = newToken();
        s.claimer = { peer, token, graceUntil: null };
        peers.set(peer, s);
        send(peer, { t: "claimed", token });
        if (s.sender.peer) send(s.sender.peer, { t: "peer_joined" });
        break;
      }
      case "rejoin": {
        if (typeof m.slot !== "string" || typeof m.token !== "string" || peers.has(peer)) return err("bad_request");
        const s = slots.get(m.slot);
        if (!s) return err("not_found");
        const seat = [s.sender, s.claimer].find((x) => x && x.token === m.token) ?? null;
        if (!seat) return err("bad_token");
        if (seat.peer !== null) {
          const old = sockets.get(seat.peer);
          sockets.delete(seat.peer);
          peers.delete(seat.peer);
          try { old?.close(1000, "replaced"); } catch {}
        } else if (seat.graceUntil === null || seat.graceUntil <= now) {
          return err("bad_token");
        }
        seat.peer = peer;
        seat.graceUntil = null;
        peers.set(peer, s);
        const other = seat === s.sender ? s.claimer : s.sender;
        send(peer, { t: "rejoined" });
        if (other?.peer) send(other.peer, { t: "peer_back" });
        if (other != null) send(peer, { t: "peer_joined" });
        break;
      }
      case "msg": {
        if (typeof m.body !== "string") return err("bad_request");
        const s = peers.get(peer);
        if (!s) return err("no_peer");
        const { other } = seatOf(s, peer);
        if (!other?.peer) return err("no_peer");
        send(other.peer, { t: "msg", body: m.body });
        break;
      }
      case "keep": {
        const s = peers.get(peer);
        if (!s) return err("bad_request");
        s.expiresAt = Math.min(now + SLOT_TTL_MS, s.createdAt + HARD_MAX_MS);
        send(peer, { t: "kept", expires_in: Math.max(0, Math.floor((s.expiresAt - now) / 1000)) });
        break;
      }
      case "next": {
        const s = peers.get(peer);
        if (s && s.multi && s.sender.peer === peer) {
          const oldClaimer = s.claimer;
          s.claimer = null;
          if (oldClaimer?.peer) {
            peers.delete(oldClaimer.peer);
            send(oldClaimer.peer, { t: "peer_left" });
          }
        }
        send(peer, { t: "ready" });
        break;
      }
      case "release": {
        const s = peers.get(peer);
        if (!s) break;
        if (s.multi && s.claimer?.peer === peer) {
          peers.delete(peer);
          s.claimer = null;
          if (s.sender.peer) send(s.sender.peer, { t: "peer_left" });
        } else {
          const { other } = seatOf(s, peer);
          removeSlot(s);
          if (other?.peer) send(other.peer, { t: "peer_left" });
        }
        break;
      }
      default:
        err("bad_request");
    }
  });

  const gone = () => {
    if (sockets.get(peer) !== ws) return;
    sockets.delete(peer);
    const s = peers.get(peer);
    if (!s) return;
    const { mine } = seatOf(s, peer);
    peers.delete(peer);
    mine.peer = null;
    mine.graceUntil = Date.now() + GRACE_MS;
  };
  ws.on("close", gone);
  ws.on("error", gone);
});

server.listen(PORT, HOST, () => {
  console.log(`CodeDrop open-source matching server listening on http://${HOST}:${PORT}`);
});
