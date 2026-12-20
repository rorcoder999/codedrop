# CodeDrop Privacy Policy

Last updated: December 20, 2026

CodeDrop is an open-source, direct device-to-device file, folder, media, and text transfer application.

## Data Collection
- **Zero accounts or sign-in:** CodeDrop does not require an account, email address, or phone number.
- **Zero analytics or tracking:** CodeDrop contains no ads, no analytics SDKs, and no telemetry.
- **Zero cloud file storage:** Your files are never uploaded to or stored on any CodeDrop server.

## How Transfers Work
1. **Nearby Wi-Fi (LocalSend v2.1 compatible):** Files transfer directly over your local network using encrypted HTTPS/mTLS.
2. **8-Digit Code Mode:** Only a small (~150-byte) encrypted connection ticket is temporarily exchanged via open-source `ntfy.sh` (or your own configured server URL). Actual file data streams directly peer-to-peer over encrypted QUIC (`iroh`).
3. **Share via Link (Any Browser):** CodeDrop runs an HTTP/HTTPS server directly on your device. If you enable **Public internet link**, CodeDrop attempts direct UPnP port forwarding on your router first, and falls back to an encrypted SSH reverse tunnel (`serveo.net` / `localhost.run`) when behind CGNAT.
4. **Update Check:** On startup, CodeDrop optionally checks the public GitHub Releases API to notify you if a newer version is available. No personal or device data is sent.

## Clipboard & Text Sharing
- CodeDrop only reads your clipboard when you explicitly click **Clipboard** or **Paste clipboard**.
- Received text notes are displayed in memory so you can copy them without saving any file to disk unless you click **Save as .txt**.

## Local Storage
- Settings, trusted device fingerprints, and recent transfer history are stored locally on your device only.
- On Android, received files are saved to your public `Downloads/CodeDrop` folder via `MediaStore` without requesting broad storage access.

## Contact
CodeDrop is open-source software licensed under the MIT License. You can review the source code or open an issue on the project repository.
