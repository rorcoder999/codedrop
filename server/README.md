# CodeDrop Open-Source Matching Server

Standalone MIT/Apache-2.0 WebSocket matching server + `/r` link landing page.
Host it anywhere (Render, Fly.io, Railway, Koyeb, any VPS, Docker, or your own PC).

## Run locally
```bash
npm install
npm start
# Listening on http://0.0.0.0:8787 (WebSocket at ws://<host>:8787/ws)
```

## Run with Docker
```bash
docker build -t codedrop-server .
docker run -p 8787:8787 codedrop-server
```

Then in CodeDrop **Settings → Matching server URL**, set:
`wss://<your-host>/ws` (or `ws://<lan-ip>:8787/ws` on a local network).
CodeDrop automatically derives share links (`https://<your-host>/r#<code>`) from that URL.
