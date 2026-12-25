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
git clone [https://github.com/YOUR_USERNAME/torbox-downloader.git](https://github.com/YOUR_USERNAME/torbox-downloader.git)
cd torbox-downloader
cargo build --release
cargo install --path .
