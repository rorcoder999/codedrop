# CodeDrop

Open-source, direct device-to-device file, folder, media, and text sharing for **Windows, Linux, macOS, Android, and iOS** — with zero accounts, zero cloud storage, and zero proprietary server dependencies.

## Features

- **Far Away (8-Digit Code Mode):** Direct end-to-end encrypted peer-to-peer transfers over QUIC (`iroh` + `BLAKE3` verification + auto-resume) supporting **multiple simultaneous receivers** from a single 8-digit code — works out of the box with zero setup, or optionally with your own self-hosted matching server (`server/`).
- **Share via Link (Any Browser — Built-in HTTP/HTTPS):** Spin up a self-contained web server directly inside CodeDrop so anyone can download from any browser without installing an app:
  - **Local Wi-Fi** or **Public Internet** (automatic router UPnP direct forwarding with built-in pure-Rust SSH HTTPS tunnel fallback).
  - Choose **PIN-protected / Encrypted** or **Open** links.
  - Set a **custom download limit** (e.g. 1, 5, 10, or unlimited) and **custom expiry timer**.
- **Nearby Wi-Fi (LocalSend v2.1 compatible):** Discover and transfer files, folders, media, and text directly over LAN with both CodeDrop and the official LocalSend app (supports mTLS v2.1).
- **Send Any Type:** Files, media, folders, and plain text / clipboard notes.
- **Lightweight & Private:** Built with Rust + Tauri 2 + Svelte 5. System, Dark, **Black (AMOLED)**, and Light themes.

## Downloads

Pre-built binaries are published on the [GitHub Releases](../../releases) page:

- **Windows:** `.exe` installer (NSIS) & portable `.exe`
- **Linux:** `.AppImage`, `.deb`, `.rpm`
- **macOS:** `.dmg` (Apple Silicon & Intel)
- **Android:** signed `arm64-v8a` `.apk`
- **iOS:** unsigned `.ipa` (for sideloading via AltStore / SideStore / Xcode)

## Repository Structure

```text
codedrop/
  crates/core/     Rust transfer engine (QUIC P2P, LocalSend v2.1, in-app Web Share, tunnel)
  app/             Tauri 2 + Svelte 5 desktop (Windows/Linux/macOS) & mobile (Android/iOS) app
  server/          Optional standalone open-source WebSocket matching server (Node.js + Docker)
  .github/         Cross-platform CI/CD release workflows
```

## Building from Source

### Prerequisites
- Rust stable (`rustup`), Node.js 20+
- Linux desktop: `libwebkit2gtk-4.1-dev`, `libappindicator3-dev`, `librsvg2-dev`, `patchelf`
- Android: Android SDK + NDK + `aarch64-linux-android` Rust target
- iOS: macOS + Xcode + `aarch64-apple-ios` Rust target

### Desktop (Windows / Linux / macOS)
```bash
cd app
npm install
npx tauri build
```

### Android (`.apk` / `.aab`)
```bash
cd app
npm install
npx tauri android build --apk --target aarch64
```

### iOS (macOS + Xcode)
```bash
cd app
npm install
npx tauri ios init
npx tauri ios build
```

### Optional Self-Hosted Matching Server
```bash
cd server
npm install
npm start
# Or with Docker:
docker build -t codedrop-server .
docker run -p 8787:8787 codedrop-server
```
Set `ws://<host>:8787/ws` (or `wss://<your-domain>/ws`) in **Settings → Matching server URL**.

## License

Licensed under the [MIT License](LICENSE).
