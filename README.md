# TorBox Turbo Downloader (Rust)

A cross-platform, resumable CLI downloader for [TorBox](https://torbox.app) written in Rust.

## Features
- Browse cached/completed cloud torrents and select specific items (`1,3,5` or `1-4` or `a`)
- Upload single or multiple `.torrent` files or magnet links (`[u/f]`)
- Crash-safe mid-file resume (`.part` + `.meta` sidecar files)
- 4-connection parallel chunked downloads for files >10 MB with HTTP 429 rate-limit backoff
- Smart skip for already-downloaded files matching server size
- Live dashboard UI with download speed, progress bar, and always-visible shortcuts
- Auto-delete completed torrents from TorBox server

## Build & Install
```bash
git clone [https://github.com/gevin456/Torbox_Downloader.git)
cd torbox-downloader
cargo build --release
cargo install --path .
```
UsageBash
```
./target/release/torbox-downloader
```
On first run, you'll be prompted for your TorBox API key and download directory. They are saved locally to torbox_config.json (with 0600 permissions on Linux).

Shortcuts While Downloading
u / f — Upload .torrent file(s) or paste magnet link(s)

b — Browse TorBox cloud account

r — Retry/resume failed downloads

q — Quit (saves session state)
