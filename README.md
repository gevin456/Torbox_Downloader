<div align="center">

# 🚀 TorBox Turbo Downloader (Rust)

**A fast, crash-safe, resumable, and interactive CLI downloader for [TorBox](https://torbox.app) — written in pure Rust.**

[![Rust](https://img.shields.io/badge/Built%20with-Rust-orange?style=for-the-badge&logo=rust)](https://www.rust-lang.org/)
[![Platform](https://img.shields.io/badge/Platform-Linux%20%7C%20Windows%20%7C%20macOS-blue?style=for-the-badge)](https://github.com/gevin456/Torbox_Downloader)
[![License](https://img.shields.io/badge/License-MIT-green?style=for-the-badge)](LICENSE)
[![Async](https://img.shields.io/badge/Async-Tokio-purple?style=for-the-badge)](https://tokio.rs/)

*Browse your TorBox cloud queue, upload `.torrent` files or magnet links on the fly, and pull large files at maximum speed with true mid-file crash recovery.*

</div>

---

## 💡 Why This Tool Is Important

Downloading large files directly from a browser or basic script comes with frustrating drawbacks: **dropped connections lose hours of progress**, **CDNs throw HTTP 429 rate limits**, and **juggling browser tabs to queue magnets or clean up completed cloud torrents wastes time**.

**TorBox Turbo Downloader** solves all of those in a single lightweight native binary:

- 🛡️ **Never lose progress again:** Uses `.part` and `.meta` sidecar checkpoint files so even a crash, Wi-Fi drop, or `Ctrl+C` at 60% resumes right where it stopped.
- ⚡ **Speed without getting banned:** Splits files larger than 10 MB across **4 parallel HTTP Range connections** while applying intelligent exponential backoff if TorBox's CDN returns `HTTP 429 Too Many Requests`.
- ⏱️ **Built for huge files:** Uses `connect_timeout` + `read_timeout` instead of a hard total-request timeout, preventing large multi-GB streams from cutting off mid-download.
- 🧠 **Zero wasted bandwidth:** **Smart Skip** checks exact byte sizes on disk before downloading and skips already-completed files automatically.
- 🧹 **Hands-free cloud cleanup:** Once every file in a torrent finishes locally and passes size verification, the torrent is automatically deleted from your TorBox server to free up your slots.
- 🔒 **Secure by default:** Stores your API key locally in `torbox_config.json` with strict `0600` file permissions on Linux/macOS (owner-read/write only).

---

## ✨ Key Features

| Feature | Emoji | Description |
| :--- | :---: | :--- |
| **Cloud Account Browser** | ☁️ | View cached/completed torrents on TorBox with status, progress %, size, and file count. Select individually (`1,3,5`), by range (`1-4`), or all (`a`). |
| **Multi-Torrent Uploader** | 📤 | Upload single or multiple `.torrent` files or magnet links at any time—even while other downloads are actively running. |
| **Native GUI File Picker** | 🗂️ | Press `[f]` to pick `.torrent` files visually (`zenity` on Linux, PowerShell OpenFileDialog on Windows) or paste comma-separated paths with `[p]`. |
| **True Mid-File Resume** | 🔄 | Saves chunk byte offsets every ~512 KB into `.meta` files so both single-stream and 4-connection downloads resume seamlessly across restarts. |
| **4-Connection Turbo Mode** | 🚀 | Automatically uses 4 parallel HTTP Range chunks for files larger than 10 MB (when `Accept-Ranges: bytes` is supported) for maximum throughput. |
| **Rate-Limit Protection** | 🛡️ | Detects `HTTP 429`, automatically refreshes download links, and applies exponential backoff so your IP/token is less likely to get throttled. |
| **Smart Duplicate Skip** | ⏭️ | Skips files already on disk whose local byte size matches the server's reported size. |
| **Live Dashboard UI** | 📺 | Real-time progress bars, transfer speeds, truncated torrent + active file names (up to 50 chars), and an always-visible shortcut bar. |
| **Auto-Delete on Complete** | ✅ | Automatically removes finished torrents from your TorBox cloud once verified locally. |
| **Session & Error Logging** | 📝 | Saves session summaries to `torbox_last_session.json` and detailed errors to `torbox_error_log.txt`. |

---

## 🛠️ Tech Stack

- **Language:** Rust (2021 Edition)
- **Async Runtime:** `tokio`
- **HTTP Client:** `reqwest` (with `rustls-tls`, `stream`, `json`, and `multipart`)
- **Serialization:** `serde` & `serde_json`
- **Error Handling & Timestamps:** `anyhow`, `chrono`, `futures-util`

---

## 📦 Installation & Building

### Prerequisites
- [Rust & Cargo](https://rustup.rs/) installed
- *(Optional on Linux)* `zenity` installed if you want the GUI `.torrent` file picker (`[f]`)

### Clone & Build
```bash
git clone [https://github.com/gevin456/Torbox_Downloader.git](https://github.com/gevin456/Torbox_Downloader.git)
cd Torbox_Downloader
cargo build --release
```

### Install Globally (Optional)
Install the binary into your Cargo bin path so you can run `torbox-downloader` from any directory:
```bash
cargo install --path .
```

---

## 🚀 Usage

Run the compiled binary:
```bash
./target/release/torbox-downloader
```
*(Or simply `torbox-downloader` if you ran `cargo install --path .`)*

### First-Time Setup
1. **API Key:** Paste your TorBox API key when prompted. It is validated against the API and saved locally to `torbox_config.json` (with `0600` permissions on POSIX systems).
2. **Download Directory:** Press `Enter` to use the current folder, or type a custom destination path.
3. **Choose Startup Mode:**
   - `[1]` ☁️ **Browse TorBox Account** — Select from your existing cached/completed cloud torrents.
   - `[2]` 📤 **Upload `.torrent` file(s) or Magnet link(s)** — Queue fresh downloads right away.

---

## ⌨️ Live Shortcuts (While Downloading)

You can interact with the queue at any time without stopping active downloads:

| Key | Action |
| :---: | :--- |
| **`u`** or **`f`** | 📤 Open the upload menu (GUI file picker or paste `.torrent` paths / magnet links) |
| **`b`** | ☁️ Browse your TorBox cloud account to queue more torrents |
| **`r`** | 🔄 Retry / resume any failed torrents from their saved `.part` files |
| **`q`** | 🛑 Quit safely (saves session state to `torbox_last_session.json`) |

> **💡 Quick Tip:** You can also paste a magnet link or comma-separated `.torrent` file paths directly into the bottom prompt at any time!

---

## 🔄 How Crash-Safe Resume Works

1. Active downloads write to a temporary **`<file>.part`** file.
2. For multi-connection files (larger than 10 MB), a **`<file>.meta`** JSON sidecar records the exact byte progress of each of the 4 chunks (updated every ~512 KB).
3. If the download is interrupted (network drop, `HTTP 429`, `Ctrl+C`, or `q`), **both files stay on disk**.
4. When you retry (`r`) or restart the app and select the same torrent, it reads `.meta` (or the `.part` file size) and resumes via HTTP `Range` headers right where it left off.
5. Once the downloaded size matches the server's exact byte count, `.part` is renamed to the final filename and `.meta` is automatically deleted.

---

## 🗂️ Generated Local Files

All runtime files are excluded from Git via `.gitignore` to keep your data private:

- `torbox_config.json` — Saved API key and default download location (`0600` permissions on Linux/macOS)
- `torbox_last_session.json` — Status snapshot saved when quitting
- `torbox_error_log.txt` — Timestamped API and download error logs
- `*.part` / `*.meta` — Temporary resumable download files (auto-cleaned upon completion)

---

## 🤝 Contributing

Contributions, bug reports, and feature ideas are welcome! Feel free to open an [Issue](https://github.com/gevin456/Torbox_Downloader/issues) or submit a Pull Request.

---

## ⚠️ Disclaimer

This tool is an independent, community-built client for the TorBox API and is not officially affiliated with TorBox. Please ensure you only download content you have the right to access.
