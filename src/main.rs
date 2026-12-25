use anyhow::{anyhow, Context, Result};
use chrono::Local;
use futures_util::StreamExt;
use reqwest::{multipart, Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, OpenOptions};
use std::io::{self, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::fs::File;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Mutex, Semaphore};

const BASE_URL: &str = "https://api.torbox.app/v1/api";
const CONFIG_FILE: &str = "torbox_config.json";
const SESSION_FILE: &str = "torbox_last_session.json";
const ERROR_LOG_FILE: &str = "torbox_error_log.txt";
const DEFAULT_API_KEY: &str = "51399525-f05b-44e8-b192-d5d463a20afc";
const MAX_CONCURRENT_FILES: usize = 8;

#[derive(Serialize, Deserialize, Default, Clone)]
struct Config {
    api_key: Option<String>,
    download_location: Option<String>,
}

#[derive(Serialize)]
struct SessionEntry {
    name: String,
    status: String,
    progress_percentage: String,
    bytes_downloaded: u64,
    total_bytes: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct ChunkMeta {
    total_size: u64,
    connections: usize,
    written: Vec<u64>,
}

#[derive(Clone, Debug)]
struct TorrentFile {
    id: i64,
    name: String,
    size: u64,
}

#[derive(Clone, Debug)]
struct TorrentInfo {
    id: String,
    name: String,
    state: String,
    progress: f64,
    size: u64,
    files: Vec<TorrentFile>,
}

#[derive(Clone, Debug)]
struct TrackedTorrent {
    name: String,
    active_file: String,
    server_state: String,
    server_progress: f64,
    local_downloading: bool,
    local_total_bytes: u64,
    local_downloaded_bytes: u64,
    local_done: bool,
    local_failed: bool,
    deleted_from_server: bool,
    files_total: usize,
    files_done: usize,
    files_failed: usize,
    last_check_time: Instant,
    last_check_bytes: u64,
    current_speed_str: String,
}

struct SharedState {
    client: Client,
    api_key: String,
    download_dir: PathBuf,
    tracking: Mutex<HashMap<String, TrackedTorrent>>,
    ui_paused: AtomicBool,
    ui_prev_lines: Mutex<usize>,
    file_semaphore: Arc<Semaphore>,
}

// ==========================================
// 📂 DATA MANAGEMENT & LOGGING
// ==========================================
#[cfg(unix)]
fn lock_file_permissions(path: &str) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = fs::metadata(path) {
        let mut perms = meta.permissions();
        perms.set_mode(0o600);
        let _ = fs::set_permissions(path, perms);
    }
}

#[cfg(not(unix))]
fn lock_file_permissions(_path: &str) {}

fn log_error(context: &str, err: &str) {
    let ts = Local::now().format("%Y-%m-%d %H:%M:%S");
    let line = format!("[{}] {}: {}\n", ts, context, err);
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(ERROR_LOG_FILE) {
        let _ = f.write_all(line.as_bytes());
    }
}

fn load_config() -> Config {
    if let Ok(content) = fs::read_to_string(CONFIG_FILE) {
        if let Ok(cfg) = serde_json::from_str::<Config>(&content) {
            return cfg;
        }
    }
    Config::default()
}

fn save_config(cfg: &Config) {
    if let Ok(json) = serde_json::to_string_pretty(cfg) {
        if fs::write(CONFIG_FILE, json).is_ok() {
            lock_file_permissions(CONFIG_FILE);
        }
    }
}

fn load_chunk_meta(path: &Path) -> Option<ChunkMeta> {
    let content = fs::read_to_string(path).ok()?;
    serde_json::from_str(&content).ok()
}

fn save_chunk_meta(path: &Path, meta: &ChunkMeta) {
    if let Ok(json) = serde_json::to_string(meta) {
        let _ = fs::write(path, json);
    }
}

async fn save_session_state(state: &SharedState) {
    let tracking = state.tracking.lock().await;
    let mut safe_state: HashMap<String, SessionEntry> = HashMap::new();

    for (t_id, data) in tracking.iter() {
        let total = data.local_total_bytes;
        let dl = data.local_downloaded_bytes;
        let pct = if total > 0 {
            (dl as f64 / total as f64) * 100.0
        } else {
            0.0
        };

        let status = if data.local_done {
            "✅ Completed & Cleaned"
        } else if data.local_failed {
            "⚠️ Failed (Incomplete - Resumable)"
        } else if data.deleted_from_server {
            "🗑️ Cancelled & Deleted from TorBox"
        } else if data.local_downloading {
            "⏸️ Interrupted during local download (Resumable)"
        } else {
            "☁️ Interrupted while waiting on TorBox server"
        };

        safe_state.insert(
            t_id.clone(),
            SessionEntry {
                name: data.name.clone(),
                status: status.to_string(),
                progress_percentage: format!("{:.1}%", pct),
                bytes_downloaded: dl,
                total_bytes: total,
            },
        );
    }

    if let Ok(json) = serde_json::to_string_pretty(&safe_state) {
        if fs::write(SESSION_FILE, json).is_ok() {
            lock_file_permissions(SESSION_FILE);
        }
    }
}

async fn register_torrent(
    state: &SharedState,
    t_id: &str,
    name: &str,
    server_state: &str,
    progress: f64,
) -> bool {
    let mut tracking = state.tracking.lock().await;
    if tracking.contains_key(t_id) {
        return false;
    }
    tracking.insert(
        t_id.to_string(),
        TrackedTorrent {
            name: name.to_string(),
            active_file: String::new(),
            server_state: server_state.to_string(),
            server_progress: progress,
            local_downloading: false,
            local_total_bytes: 0,
            local_downloaded_bytes: 0,
            local_done: false,
            local_failed: false,
            deleted_from_server: false,
            files_total: 0,
            files_done: 0,
            files_failed: 0,
            last_check_time: Instant::now(),
            last_check_bytes: 0,
            current_speed_str: "0.0 KB/s".to_string(),
        },
    );
    true
}

// ==========================================
// 🗂️ NATIVE FILE PICKER (MULTI-SELECT)
// ==========================================
fn open_torrent_file_picker() -> Vec<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        if let Ok(out) = Command::new("zenity")
            .args([
                "--file-selection",
                "--multiple",
                "--separator=\n",
                "--title=Select .torrent file(s) to upload",
                "--file-filter=Torrent files | *.torrent",
                "--file-filter=All files | *",
            ])
            .output()
        {
            if out.status.success() {
                let s = String::from_utf8_lossy(&out.stdout);
                return s
                    .lines()
                    .map(|l| l.trim())
                    .filter(|l| !l.is_empty())
                    .map(PathBuf::from)
                    .collect();
            }
            return Vec::new();
        }
    }

    #[cfg(target_os = "windows")]
    {
        let ps = r#"Add-Type -AssemblyName System.Windows.Forms; $f = New-Object System.Windows.Forms.OpenFileDialog; $f.Multiselect = $true; $f.Filter = 'Torrent Files (*.torrent)|*.torrent|All Files (*.*)|*.*'; if ($f.ShowDialog() -eq 'OK') { $f.FileNames -join "`n" }"#;
        if let Ok(out) = Command::new("powershell")
            .args(["-NoProfile", "-Command", ps])
            .output()
        {
            if out.status.success() {
                let s = String::from_utf8_lossy(&out.stdout);
                return s
                    .lines()
                    .map(|l| l.trim())
                    .filter(|l| !l.is_empty())
                    .map(PathBuf::from)
                    .collect();
            }
        }
    }

    Vec::new()
}

// ==========================================
// 🌐 API LOGIC (Per-request timeouts)
// ==========================================
async fn validate_api(client: &Client, api_key: &str) -> bool {
    let url = format!("{}/torrents/mylist", BASE_URL);
    match client
        .get(&url)
        .bearer_auth(api_key)
        .timeout(Duration::from_secs(15))
        .send()
        .await
    {
        Ok(res) if res.status().is_success() => {
            if let Ok(val) = res.json::<Value>().await {
                return val.get("success").and_then(|v| v.as_bool()).unwrap_or(false);
            }
        }
        Ok(_) => {}
        Err(e) => log_error("validate_api", &e.to_string()),
    }
    false
}

fn parse_torrents_from_value(payload: &Value) -> Vec<TorrentInfo> {
    let data = match payload.get("data") {
        Some(Value::Array(arr)) => arr.clone(),
        Some(Value::Object(obj)) => vec![Value::Object(obj.clone())],
        _ => return Vec::new(),
    };

    let mut out = Vec::new();
    for item in data {
        let id_str = match item.get("id") {
            Some(Value::Number(n)) => n.to_string(),
            Some(Value::String(s)) if !s.is_empty() => s.clone(),
            _ => continue,
        };
        let name = item
            .get("name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("Torrent {}", id_str));
        let state = item
            .get("download_state")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();
        let progress = item
            .get("progress")
            .and_then(|v| {
                v.as_f64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
            })
            .unwrap_or(0.0);

        let mut files = Vec::new();
        if let Some(Value::Array(f_arr)) = item.get("files") {
            for f in f_arr {
                let Some(fid) = f.get("id").and_then(|v| v.as_i64()) else {
                    continue;
                };
                let fname = f
                    .get("name")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("file_{}", fid));
                let fsize = f.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
                files.push(TorrentFile {
                    id: fid,
                    name: fname,
                    size: fsize,
                });
            }
        }

        let mut size = item.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
        if size == 0 && !files.is_empty() {
            size = files.iter().map(|f| f.size).sum();
        }

        out.push(TorrentInfo {
            id: id_str,
            name,
            state,
            progress,
            size,
            files,
        });
    }
    out
}

async fn get_torrent_status(client: &Client, api_key: &str) -> Vec<TorrentInfo> {
    let url = format!("{}/torrents/mylist", BASE_URL);
    match client
        .get(&url)
        .bearer_auth(api_key)
        .timeout(Duration::from_secs(20))
        .send()
        .await
    {
        Ok(res) if res.status().is_success() => {
            if let Ok(payload) = res.json::<Value>().await {
                return parse_torrents_from_value(&payload);
            }
        }
        Ok(res) => log_error("get_torrent_status", &format!("HTTP {}", res.status())),
        Err(e) => log_error("get_torrent_status", &e.to_string()),
    }
    Vec::new()
}

async fn add_magnet(client: &Client, api_key: &str, magnet: &str) -> Option<String> {
    let url = format!("{}/torrents/createtorrent", BASE_URL);
    let form = [("magnet", magnet)];
    match client
        .post(&url)
        .bearer_auth(api_key)
        .timeout(Duration::from_secs(20))
        .form(&form)
        .send()
        .await
    {
        Ok(res) => {
            if let Ok(val) = res.json::<Value>().await {
                if val.get("success").and_then(|v| v.as_bool()).unwrap_or(false) {
                    if let Some(data) = val.get("data") {
                        return data
                            .get("torrent_id")
                            .or_else(|| data.get("id"))
                            .map(|v| v.to_string().trim_matches('"').to_string());
                    }
                } else {
                    log_error(
                        "add_magnet",
                        val.get("detail").and_then(|v| v.as_str()).unwrap_or("API error"),
                    );
                }
            }
        }
        Err(e) => log_error("add_magnet", &e.to_string()),
    }
    None
}

async fn add_torrent_file(client: &Client, api_key: &str, file_path: &Path) -> Option<String> {
    let bytes = match tokio::fs::read(file_path).await {
        Ok(b) => b,
        Err(e) => {
            log_error("add_torrent_file", &e.to_string());
            return None;
        }
    };
    let fname = file_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("upload.torrent")
        .to_string();

    let part = match multipart::Part::bytes(bytes)
        .file_name(fname)
        .mime_str("application/x-bittorrent")
    {
        Ok(p) => p,
        Err(e) => {
            log_error("add_torrent_file", &e.to_string());
            return None;
        }
    };
    let form = multipart::Form::new().part("file", part);
    let url = format!("{}/torrents/createtorrent", BASE_URL);

    match client
        .post(&url)
        .bearer_auth(api_key)
        .timeout(Duration::from_secs(25))
        .multipart(form)
        .send()
        .await
    {
        Ok(res) => {
            if let Ok(val) = res.json::<Value>().await {
                if val.get("success").and_then(|v| v.as_bool()).unwrap_or(false) {
                    if let Some(data) = val.get("data") {
                        return data
                            .get("torrent_id")
                            .or_else(|| data.get("id"))
                            .map(|v| v.to_string().trim_matches('"').to_string());
                    }
                } else {
                    log_error(
                        "add_torrent_file",
                        val.get("detail").and_then(|v| v.as_str()).unwrap_or("API error"),
                    );
                }
            }
        }
        Err(e) => log_error("add_torrent_file", &e.to_string()),
    }
    None
}

async fn get_download_link(
    client: &Client,
    api_key: &str,
    torrent_id: &str,
    file_id: i64,
) -> Option<String> {
    let url = format!("{}/torrents/requestdl", BASE_URL);
    match client
        .get(&url)
        .bearer_auth(api_key)
        .timeout(Duration::from_secs(15))
        .query(&[
            ("token", api_key),
            ("torrent_id", torrent_id),
            ("file_id", &file_id.to_string()),
        ])
        .send()
        .await
    {
        Ok(res) if res.status().is_success() => {
            if let Ok(val) = res.json::<Value>().await {
                if val.get("success").and_then(|v| v.as_bool()).unwrap_or(false) {
                    return val.get("data").and_then(|v| v.as_str()).map(|s| s.to_string());
                }
            }
        }
        Ok(res) => log_error(
            &format!("get_download_link (torrent: {}, file: {})", torrent_id, file_id),
            &format!("HTTP {}", res.status()),
        ),
        Err(e) => log_error(
            &format!("get_download_link (torrent: {}, file: {})", torrent_id, file_id),
            &e.to_string(),
        ),
    }
    None
}

async fn delete_torrent_from_server(client: &Client, api_key: &str, torrent_id: &str) {
    let Ok(tid_num) = torrent_id.parse::<i64>() else {
        return;
    };
    let url = format!("{}/torrents/controltorrent", BASE_URL);
    let body = serde_json::json!({
        "torrent_id": tid_num,
        "operation": "delete"
    });
    if let Err(e) = client
        .post(&url)
        .bearer_auth(api_key)
        .timeout(Duration::from_secs(15))
        .json(&body)
        .send()
        .await
    {
        log_error("delete_torrent_from_server", &e.to_string());
    }
}

// ==========================================
// 📤 UPLOAD & QUEUE HELPER
// ==========================================
async fn upload_and_queue_inputs(state: &SharedState, raw_items: Vec<String>) -> usize {
    let mut queued = 0usize;

    for raw in raw_items {
        let clean = raw.trim().trim_matches('"').trim_matches('\'');
        if clean.is_empty() {
            continue;
        }

        if clean.starts_with("magnet:") {
            println!("🧲 Submitting magnet link to TorBox...");
            if let Some(tid) = add_magnet(&state.client, &state.api_key, clean).await {
                if register_torrent(state, &tid, "Fetching metadata... 🔍", "connecting", 0.0).await {
                    println!("✅ Queued magnet (ID: {})", tid);
                    queued += 1;
                }
            } else {
                println!("❌ Failed to add magnet link (check torbox_error_log.txt).");
            }
        } else {
            let p = Path::new(clean);
            if p.is_file() && clean.to_lowercase().ends_with(".torrent") {
                let fname = p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("file.torrent");
                println!("📤 Uploading '{}' to TorBox...", fname);
                if let Some(tid) = add_torrent_file(&state.client, &state.api_key, p).await {
                    let label = fname.trim_end_matches(".torrent");
                    if register_torrent(state, &tid, label, "connecting", 0.0).await {
                        println!("✅ Uploaded & queued '{}' (ID: {})", fname, tid);
                        queued += 1;
                    }
                } else {
                    println!("❌ Failed to upload '{}' (check torbox_error_log.txt).", fname);
                }
            } else {
                println!("⚠️ Skipped invalid item (not a magnet or .torrent file): {}", clean);
            }
        }
    }

    queued
}

async fn upload_torrent_menu(state: &SharedState) {
    println!("\n{}", "=".repeat(72));
    println!(" 📤 === UPLOAD .TORRENT FILE(S) OR MAGNET LINK(S) ===");
    println!("  [f] 🗂️  Open GUI file picker (select 1 or multiple .torrent files)");
    println!("  [p] ⌨️  Paste path(s) or magnet(s) (comma-separated for multiple)");
    println!("  [Enter] ↩️  Cancel & return");
    println!("{}", "=".repeat(72));

    let choice = prompt("👉 Choose [f / p]: ").to_lowercase();
    let items: Vec<String> = if choice == "f" {
        let picked = open_torrent_file_picker();
        if picked.is_empty() {
            println!("ℹ️ No files selected (or GUI picker unavailable — try [p] to paste paths).");
            tokio::time::sleep(Duration::from_millis(1200)).await;
            return;
        }
        picked
            .into_iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect()
    } else if choice == "p" {
        let line = prompt("👉 Paste path(s) / magnet(s) separated by commas:\n> ");
        line.split(',').map(|s| s.trim().to_string()).collect()
    } else {
        return;
    };

    let count = upload_and_queue_inputs(state, items).await;
    println!("\n🎉 Done! Queued {} new item(s) for download.", count);
    tokio::time::sleep(Duration::from_millis(1400)).await;
}

// ==========================================
// ☁️ HELPERS & FORMATTING
// ==========================================
fn prompt(msg: &str) -> String {
    print!("{}", msg);
    let _ = io::stdout().flush();
    let mut input = String::new();
    let _ = io::stdin().read_line(&mut input);
    input.trim().to_string()
}

fn clear_screen() {
    print!("\x1B[2J\x1B[1;1H");
    let _ = io::stdout().flush();
}

fn format_size(size_bytes: u64) -> String {
    let b = size_bytes as f64;
    if b >= 1024.0 * 1024.0 * 1024.0 {
        format!("{:6.2} GB", b / (1024.0 * 1024.0 * 1024.0))
    } else if b >= 1024.0 * 1024.0 {
        format!("{:6.1} MB", b / (1024.0 * 1024.0))
    } else if b >= 1024.0 {
        format!("{:6.1} KB", b / 1024.0)
    } else {
        format!("{:6.0} B ", b)
    }
}

fn format_speed(bps: f64) -> String {
    if bps >= 1024.0 * 1024.0 {
        format!("{:5.1} MB/s", bps / (1024.0 * 1024.0))
    } else if bps >= 1024.0 {
        format!("{:5.1} KB/s", bps / 1024.0)
    } else {
        format!("{:5.0} B/s ", bps)
    }
}

fn draw_progress_bar(pct: f64, width: usize) -> String {
    let clamped = pct.clamp(0.0, 100.0);
    let filled = ((clamped / 100.0) * width as f64) as usize;
    format!(
        "[{}{}]",
        "█".repeat(filled),
        "░".repeat(width.saturating_sub(filled))
    )
}

fn truncate_str(s: &str, max_chars: usize) -> String {
    if s.chars().count() > max_chars {
        let mut out: String = s.chars().take(max_chars.saturating_sub(3)).collect();
        out.push_str("...");
        out
    } else {
        s.to_string()
    }
}

fn sanitize_rel_path(raw: &str) -> PathBuf {
    let mut clean = PathBuf::new();
    for comp in Path::new(&raw.replace('\\', "/")).components() {
        if let Component::Normal(c) = comp {
            clean.push(c);
        }
    }
    if clean.as_os_str().is_empty() {
        clean.push("downloaded_file");
    }
    clean
}

fn parse_selection(selection_str: &str, max_index: usize) -> Vec<usize> {
    let mut selected = BTreeSet::new();
    for part in selection_str.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        if let Some((a, b)) = p.split_once('-') {
            if let (Ok(start), Ok(end)) = (a.trim().parse::<usize>(), b.trim().parse::<usize>()) {
                let lo = start.min(end);
                let hi = start.max(end);
                for idx in lo..=hi {
                    if idx >= 1 && idx <= max_index {
                        selected.insert(idx - 1);
                    }
                }
            }
        } else if let Ok(idx) = p.parse::<usize>() {
            if idx >= 1 && idx <= max_index {
                selected.insert(idx - 1);
            }
        }
    }
    selected.into_iter().collect()
}

fn is_torrent_ready(state: &str, progress: f64) -> bool {
    matches!(
        state.to_lowercase().as_str(),
        "cached" | "completed" | "seeding" | "uploading"
    ) || progress >= 1.0
}

// ==========================================
// ☁️ TORBOX ACCOUNT BROWSER
// ==========================================
async fn browse_torbox_account(state: &SharedState) -> usize {
    println!("\n🔍 Fetching torrents from your TorBox account...");
    let torrents = get_torrent_status(&state.client, &state.api_key).await;

    if torrents.is_empty() {
        println!("📭 Your TorBox cloud account currently has no active or cached torrents.");
        return 0;
    }

    println!("\n{}", "=".repeat(96));
    println!(
        " {:>3} | {:<14} | {:>6} | {:>9} | {:>5} | Name",
        "#", "Cloud Status", "Prog", "Size", "Files"
    );
    println!("{}", "-".repeat(96));

    {
        let tracking = state.tracking.lock().await;
        for (idx, t) in torrents.iter().enumerate() {
            let prog = t.progress * 100.0;
            let icon = if is_torrent_ready(&t.state, t.progress) {
                "✅"
            } else {
                "⏳"
            };
            let queued = if tracking.contains_key(&t.id) {
                " 📌(Queued)"
            } else {
                ""
            };
            let disp_name = truncate_str(&t.name, 50);
            let disp_state = truncate_str(&t.state, 11);
            println!(
                " [{:>2}] | {} {:<11} | {:5.1}% | {} | {:>5} | {}{}",
                idx + 1,
                icon,
                disp_state,
                prog,
                format_size(t.size),
                t.files.len(),
                disp_name,
                queued
            );
        }
    }

    println!("{}", "=".repeat(96));
    println!("💡 Selection options:");
    println!("   • 🔢 Numbers/ranges (e.g. '1', '1,3,5', or '1-4') to download specific torrents");
    println!("   • 🌟 Type 'a' or 'all' to download everything listed");
    println!("   • ⏭️  Press [Enter] or 's' to skip");

    let choice = prompt("\n👉 Your choice: ").to_lowercase();
    if choice.is_empty() || choice == "s" {
        println!("⏭️  Skipped cloud selection.");
        return 0;
    }

    let indices = if choice == "a" || choice == "all" {
        (0..torrents.len()).collect()
    } else {
        parse_selection(&choice, torrents.len())
    };

    let mut added = 0;
    for i in indices {
        let t = &torrents[i];
        if register_torrent(state, &t.id, &t.name, &t.state, t.progress).await {
            added += 1;
        }
    }

    println!("✅ Queued {} torrent(s) from your TorBox account!", added);
    tokio::time::sleep(Duration::from_secs(1)).await;
    added
}

// ==========================================
// 🚀 RESUMABLE MULTI-CONNECTION DOWNLOADER
// ==========================================
async fn check_completion(state: &SharedState, t_id: &str) {
    let mut tracking = state.tracking.lock().await;
    if let Some(d) = tracking.get_mut(t_id) {
        if d.files_done == d.files_total {
            if d.files_failed == 0 {
                d.local_done = true;
            } else {
                d.local_failed = true;
            }
            if !d.current_speed_str.contains("SKIP") {
                d.current_speed_str = "0.0 KB/s".to_string();
            }
        }
    }
}

async fn download_chunk_resumable(
    client: Client,
    url: String,
    chunk_idx: usize,
    start: u64,
    end: u64,
    file: Arc<Mutex<File>>,
    meta: Arc<Mutex<ChunkMeta>>,
    meta_path: PathBuf,
    state: Arc<SharedState>,
    t_id: String,
) -> Result<(), (bool, String)> {
    let already_written = {
        let m = meta.lock().await;
        m.written[chunk_idx]
    };

    let chunk_total = end - start + 1;
    if already_written >= chunk_total {
        return Ok(());
    }

    let resume_from = start + already_written;
    let res = client
        .get(&url)
        .header("Range", format!("bytes={}-{}", resume_from, end))
        .send()
        .await
        .map_err(|e| (false, e.to_string()))?;

    if res.status() == StatusCode::TOO_MANY_REQUESTS {
        return Err((true, "HTTP 429 Too Many Requests (Rate Limited)".to_string()));
    }
    if res.status() != StatusCode::PARTIAL_CONTENT {
        return Err((
            false,
            format!("Server denied chunk request (HTTP {})", res.status()),
        ));
    }

    let mut stream = res.bytes_stream();
    let mut current_pos = resume_from;
    let mut bytes_since_meta_save = 0u64;

    while let Some(item) = stream.next().await {
        let chunk = item.map_err(|e| (false, e.to_string()))?;
        let len = chunk.len() as u64;

        {
            let mut f = file.lock().await;
            f.seek(SeekFrom::Start(current_pos))
                .await
                .map_err(|e| (false, e.to_string()))?;
            f.write_all(&chunk)
                .await
                .map_err(|e| (false, e.to_string()))?;
        }

        current_pos += len;
        bytes_since_meta_save += len;

        {
            let mut m = meta.lock().await;
            m.written[chunk_idx] += len;
            if bytes_since_meta_save >= 524_288 {
                save_chunk_meta(&meta_path, &m);
                bytes_since_meta_save = 0;
            }
        }

        let mut tracking = state.tracking.lock().await;
        if let Some(d) = tracking.get_mut(&t_id) {
            d.local_downloaded_bytes += len;
        }
    }

    {
        let m = meta.lock().await;
        save_chunk_meta(&meta_path, &m);
    }

    Ok(())
}

async fn download_file_worker(state: Arc<SharedState>, t_id: String, file_info: TorrentFile) {
    let _permit = match state.file_semaphore.acquire().await {
        Ok(p) => p,
        Err(_) => return,
    };

    let rel_path = sanitize_rel_path(&file_info.name);
    let filepath = state.download_dir.join(&rel_path);
    if let Some(parent) = filepath.parent() {
        let _ = tokio::fs::create_dir_all(parent).await;
    }

    let active_label = rel_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(&file_info.name)
        .to_string();

    {
        let mut tracking = state.tracking.lock().await;
        if let Some(d) = tracking.get_mut(&t_id) {
            d.active_file = active_label;
        }
    }

    // Smart skip if already complete
    if file_info.size > 0 {
        if let Ok(meta) = tokio::fs::metadata(&filepath).await {
            if meta.len() == file_info.size {
                {
                    let mut tracking = state.tracking.lock().await;
                    if let Some(d) = tracking.get_mut(&t_id) {
                        d.local_downloaded_bytes += file_info.size;
                        d.last_check_bytes += file_info.size;
                        d.current_speed_str = "⏭️SKIP".to_string();
                        d.files_done += 1;
                    }
                }
                check_completion(&state, &t_id).await;
                return;
            }
        }
    }

    let ext = filepath.extension().and_then(|e| e.to_str()).unwrap_or("tmp");
    let temp_path = filepath.with_extension(format!("{}.part", ext));
    let meta_path = filepath.with_extension(format!("{}.meta", ext));

    let mut credited_resume_bytes = 0u64;
    if temp_path.exists() {
        if let Some(existing_meta) = load_chunk_meta(&meta_path) {
            if existing_meta.total_size == file_info.size {
                credited_resume_bytes = existing_meta.written.iter().sum();
            }
        } else if let Ok(m) = tokio::fs::metadata(&temp_path).await {
            if m.len() < file_info.size {
                credited_resume_bytes = m.len();
            }
        }
        if credited_resume_bytes > 0 {
            let mut tracking = state.tracking.lock().await;
            if let Some(d) = tracking.get_mut(&t_id) {
                d.local_downloaded_bytes += credited_resume_bytes;
                d.last_check_bytes += credited_resume_bytes;
            }
        }
    }

    let max_retries = 5u64;
    let mut success = false;

    for attempt in 0..max_retries {
        let Some(dl_url) = get_download_link(&state.client, &state.api_key, &t_id, file_info.id).await
        else {
            tokio::time::sleep(Duration::from_secs(3)).await;
            continue;
        };

        let mut supports_ranges = false;
        if file_info.size > 10_000_000 {
            if let Ok(head) = state
                .client
                .head(&dl_url)
                .timeout(Duration::from_secs(15))
                .send()
                .await
            {
                if let Some(val) = head.headers().get("accept-ranges") {
                    supports_ranges = val
                        .to_str()
                        .map(|s| s.eq_ignore_ascii_case("bytes"))
                        .unwrap_or(false);
                }
            }
        }

        let connections: usize = if supports_ranges { 4 } else { 1 };
        let mut rate_limited = false;

        let res: Result<()> = async {
            if connections > 1 {
                let mut chunk_meta = load_chunk_meta(&meta_path)
                    .filter(|m| m.total_size == file_info.size && m.connections == connections)
                    .unwrap_or_else(|| ChunkMeta {
                        total_size: file_info.size,
                        connections,
                        written: vec![0; connections],
                    });

                let f = tokio::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .read(true)
                    .open(&temp_path)
                    .await
                    .context("Failed to open/create resumable .part file")?;

                let current_len = f.metadata().await.map(|m| m.len()).unwrap_or(0);
                if current_len != file_info.size {
                    f.set_len(file_info.size)
                        .await
                        .context("Failed to pre-allocate .part file")?;
                    chunk_meta.written = vec![0; connections];
                    save_chunk_meta(&meta_path, &chunk_meta);
                }

                let shared_file = Arc::new(Mutex::new(f));
                let shared_meta = Arc::new(Mutex::new(chunk_meta));
                let chunk_size = file_info.size / connections as u64;
                let mut handles = Vec::new();

                for i in 0..connections {
                    let start = i as u64 * chunk_size;
                    let end = if i < connections - 1 {
                        start + chunk_size - 1
                    } else {
                        file_info.size - 1
                    };
                    handles.push(tokio::spawn(download_chunk_resumable(
                        state.client.clone(),
                        dl_url.clone(),
                        i,
                        start,
                        end,
                        shared_file.clone(),
                        shared_meta.clone(),
                        meta_path.clone(),
                        state.clone(),
                        t_id.clone(),
                    )));
                }

                for h in handles {
                    match h.await {
                        Ok(Ok(())) => {}
                        Ok(Err((is_429, msg))) => {
                            if is_429 {
                                rate_limited = true;
                            }
                            return Err(anyhow!(msg));
                        }
                        Err(e) => return Err(anyhow!("Join error: {}", e)),
                    }
                }
                shared_file.lock().await.flush().await?;
            } else {
                let existing_len = if temp_path.exists() && !meta_path.exists() {
                    tokio::fs::metadata(&temp_path).await.map(|m| m.len()).unwrap_or(0)
                } else {
                    0
                };

                let mut req = state.client.get(&dl_url);
                if existing_len > 0 && (file_info.size == 0 || existing_len < file_info.size) {
                    req = req.header("Range", format!("bytes={}-", existing_len));
                }

                let resp = req.send().await?;
                if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                    rate_limited = true;
                    return Err(anyhow!("HTTP 429 Too Many Requests (Rate Limited)"));
                }

                let resuming = existing_len > 0 && resp.status() == StatusCode::PARTIAL_CONTENT;
                if !resp.status().is_success() {
                    return Err(anyhow!("HTTP error {}", resp.status()));
                }

                let mut f = if resuming {
                    tokio::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&temp_path)
                        .await?
                } else {
                    if existing_len > 0 {
                        let mut tracking = state.tracking.lock().await;
                        if let Some(d) = tracking.get_mut(&t_id) {
                            d.local_downloaded_bytes =
                                d.local_downloaded_bytes.saturating_sub(existing_len);
                        }
                    }
                    File::create(&temp_path).await?
                };

                let mut stream = resp.bytes_stream();
                while let Some(item) = stream.next().await {
                    let chunk = item?;
                    let len = chunk.len() as u64;
                    f.write_all(&chunk).await?;

                    let mut tracking = state.tracking.lock().await;
                    if let Some(d) = tracking.get_mut(&t_id) {
                        d.local_downloaded_bytes += len;
                    }
                }
                f.flush().await?;
            }

            let actual_size = tokio::fs::metadata(&temp_path).await.map(|m| m.len()).unwrap_or(0);
            if file_info.size == 0 || actual_size == file_info.size {
                tokio::fs::rename(&temp_path, &filepath).await?;
                let _ = tokio::fs::remove_file(&meta_path).await;
                Ok(())
            } else {
                Err(anyhow!(
                    "Size mismatch: expected {}, got {}",
                    file_info.size,
                    actual_size
                ))
            }
        }
        .await;

        match res {
            Ok(()) => {
                success = true;
                break;
            }
            Err(e) => {
                log_error(
                    &format!("Download worker error on '{}' (torrent {}, attempt {})", file_info.name, t_id, attempt + 1),
                    &e.to_string(),
                );
                let base_sleep = if rate_limited { 10 } else { 4 };
                tokio::time::sleep(Duration::from_secs(base_sleep * (attempt + 1))).await;
            }
        }
    }

    {
        let mut tracking = state.tracking.lock().await;
        if let Some(d) = tracking.get_mut(&t_id) {
            if !success {
                d.files_failed += 1;
            }
            d.files_done += 1;
        }
    }
    check_completion(&state, &t_id).await;
}

async fn retry_failed_torrents(state: &Arc<SharedState>) {
    let failed: Vec<(String, String)> = {
        let tracking = state.tracking.lock().await;
        tracking
            .iter()
            .filter(|(_, d)| d.local_failed)
            .map(|(id, d)| (id.clone(), d.name.clone()))
            .collect()
    };

    if failed.is_empty() {
        println!("\n✨ No failed downloads found in the current session queue!");
        tokio::time::sleep(Duration::from_millis(1500)).await;
        return;
    }

    println!("\n{}", "=".repeat(68));
    println!(" ⚠️  FAILED TORRENTS (will resume from .part files):");
    for (idx, (id, name)) in failed.iter().enumerate() {
        println!(" [{}] ID: {} | {}", idx + 1, id, name);
    }
    println!("{}", "=".repeat(68));

    let choice = prompt("👉 Enter number to retry (or 'a' for all, [Enter] to cancel): ").to_lowercase();
    if choice.is_empty() {
        return;
    }

    let selected: Vec<String> = if choice == "a" || choice == "all" {
        failed.iter().map(|(id, _)| id.clone()).collect()
    } else {
        parse_selection(&choice, failed.len())
            .into_iter()
            .map(|i| failed[i].0.clone())
            .collect()
    };

    let server_torrents = get_torrent_status(&state.client, &state.api_key).await;

    for t_id in &selected {
        {
            let mut tracking = state.tracking.lock().await;
            if let Some(d) = tracking.get_mut(t_id) {
                d.local_failed = false;
                d.local_done = false;
                d.files_done = 0;
                d.files_failed = 0;
                d.local_downloaded_bytes = 0;
                d.local_downloading = false;
            }
        }
        if let Some(t) = server_torrents.iter().find(|x| &x.id == t_id) {
            if !t.files.is_empty() {
                {
                    let mut tracking = state.tracking.lock().await;
                    if let Some(d) = tracking.get_mut(t_id) {
                        d.local_downloading = true;
                        d.files_total = t.files.len();
                        d.local_total_bytes = t.files.iter().map(|f| f.size).sum();
                        d.last_check_time = Instant::now();
                    }
                }
                for f in &t.files {
                    tokio::spawn(download_file_worker(state.clone(), t_id.clone(), f.clone()));
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
    }

    println!("✅ Resuming {} torrent(s)!", selected.len());
    tokio::time::sleep(Duration::from_millis(1500)).await;
}

// ==========================================
// 📡 BACKGROUND MONITOR & LIVE UI
// ==========================================
async fn monitor_torbox_server(state: Arc<SharedState>) {
    loop {
        let server_torrents = get_torrent_status(&state.client, &state.api_key).await;
        for t in server_torrents {
            let mut to_spawn: Vec<TorrentFile> = Vec::new();
            {
                let mut tracking = state.tracking.lock().await;
                if let Some(d) = tracking.get_mut(&t.id) {
                    if !d.local_downloading && !d.local_done && !d.local_failed {
                        d.name = t.name.clone();
                        d.server_state = t.state.clone();
                        d.server_progress = t.progress;

                        if is_torrent_ready(&t.state, t.progress) && !t.files.is_empty() {
                            d.local_downloading = true;
                            d.files_total = t.files.len();
                            d.local_total_bytes = t.files.iter().map(|f| f.size).sum();
                            d.last_check_time = Instant::now();
                            to_spawn = t.files.clone();
                        }
                    }
                }
            }

            for f in to_spawn {
                tokio::spawn(download_file_worker(state.clone(), t.id.clone(), f));
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
        tokio::time::sleep(Duration::from_secs(8)).await;
    }
}

async fn display_ui(state: Arc<SharedState>) {
    loop {
        if state.ui_paused.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(300)).await;
            continue;
        }

        let mut lines = vec![
            "✨ 📦 === TorBox Turbo Downloader (Rust - Resumable) === 📦 ✨".to_string(),
            "⌨️  Shortcuts: [u/f] 📤 Upload .torrent  |  [b] ☁️ Browse Cloud  |  [r] 🔄 Retry Failed  |  [q] 🛑 Quit".to_string(),
            "────────────────────────────────────────────────────────────────────────────────────────────────────".to_string(),
        ];
        let mut to_delete = Vec::new();

        {
            let mut tracking = state.tracking.lock().await;
            if tracking.is_empty() {
                lines.push(" ⏳ Waiting for torrents to be added...".to_string());
            } else {
                for (t_id, d) in tracking.iter_mut() {
                    let name = truncate_str(&d.name, 50);
                    let active = truncate_str(&d.active_file, 35);

                    if d.local_done {
                        if !d.deleted_from_server {
                            d.deleted_from_server = true;
                            to_delete.push(t_id.clone());
                        }
                        lines.push(format!(" ✅ DONE   | 📄 {}", name));
                    } else if d.local_failed {
                        lines.push(format!(" ⚠️ FAILED | 📄 {}", name));
                    } else if d.local_downloading {
                        let pct = if d.local_total_bytes > 0 {
                            (d.local_downloaded_bytes as f64 / d.local_total_bytes as f64) * 100.0
                        } else {
                            0.0
                        };
                        let elapsed = d.last_check_time.elapsed().as_secs_f64();
                        if elapsed >= 0.5 {
                            let bytes_delta = d
                                .local_downloaded_bytes
                                .saturating_sub(d.last_check_bytes);
                            if bytes_delta > 0 {
                                d.current_speed_str = format_speed(bytes_delta as f64 / elapsed);
                            } else if !d.current_speed_str.contains("SKIP") {
                                d.current_speed_str = "0.0 KB/s".to_string();
                            }
                            d.last_check_bytes = d.local_downloaded_bytes;
                            d.last_check_time = Instant::now();
                        }
                        let bar = draw_progress_bar(pct, 15);
                        if !active.is_empty() && active != name {
                            lines.push(format!(
                                " ⬇️  LOCAL  | {} {:5.1}% | 🚀 {:^9} | 📦 {} → {}",
                                bar, pct, d.current_speed_str, name, active
                            ));
                        } else {
                            lines.push(format!(
                                " ⬇️  LOCAL  | {} {:5.1}% | 🚀 {:^9} | 📦 {}",
                                bar, pct, d.current_speed_str, name
                            ));
                        }
                    } else {
                        let pct = d.server_progress * 100.0;
                        let bar = draw_progress_bar(pct, 15);
                        let st = truncate_str(&d.server_state, 9);
                        lines.push(format!(
                            " ☁️  SERVER | {} {:5.1}% | ⏳ {:^9} | 📄 {}",
                            bar, pct, st, name
                        ));
                    }
                }
            }
        }

        for t_id in to_delete {
            let c = state.client.clone();
            let k = state.api_key.clone();
            tokio::spawn(async move {
                delete_torrent_from_server(&c, &k, &t_id).await;
            });
        }

        let current_len = lines.len();
        let mut prev_len = state.ui_prev_lines.lock().await;
        if current_len > *prev_len {
            print!("{}", "\n".repeat(current_len - *prev_len));
            *prev_len = current_len;
        }
        print!("\x1b[s\x1b[{}A", current_len + 1);
        for line in &lines {
            print!("\r\x1b[K{}\n", line);
        }
        print!("\x1b[u");
        let _ = io::stdout().flush();

        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// ==========================================
// 🎮 MAIN ENTRY POINT
// ==========================================
#[tokio::main]
async fn main() {
    println!("✨ 📦 === TorBox Turbo Downloader (Rust - Resumable) === 📦 ✨");
    println!("💡 Tip: You can upload .torrent files or paste magnets AT ANY TIME while downloading!");

    let client = Client::builder()
        .user_agent("torbox-downloader-rs/3.8")
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(60))
        .build()
        .expect("Failed to build HTTP client");

    let mut cfg = load_config();
    let mut api_key = cfg
        .api_key
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_API_KEY.to_string());

    if !validate_api(&client, &api_key).await {
        loop {
            api_key = prompt("\n🔑 Enter your TorBox API key: ");
            println!("⏳ Validating API key...");
            if validate_api(&client, &api_key).await {
                println!("✅ API key is valid and saved! 💾");
                cfg.api_key = Some(api_key.clone());
                save_config(&cfg);
                break;
            }
            println!("❌ Invalid API key. Please try again.");
        }
    } else if cfg.api_key.as_deref() != Some(&api_key) {
        cfg.api_key = Some(api_key.clone());
        save_config(&cfg);
    }

    let mut download_dir = cfg
        .download_location
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from("./downloads")));

    println!("\n📂 Current Download Target: {}", download_dir.display());
    let dir_choice = prompt("👉 Press [Enter] to keep, or type a new path: ");
    if !dir_choice.is_empty() {
        download_dir = PathBuf::from(dir_choice);
        let _ = fs::create_dir_all(&download_dir);
        cfg.download_location = Some(download_dir.to_string_lossy().to_string());
        save_config(&cfg);
    }

    let state = Arc::new(SharedState {
        client,
        api_key,
        download_dir,
        tracking: Mutex::new(HashMap::new()),
        ui_paused: AtomicBool::new(false),
        ui_prev_lines: Mutex::new(0),
        file_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_FILES)),
    });

    println!("\n🚀 How would you like to start?");
    println!("  [1] ☁️  Browse TorBox Account (Download already cached/completed cloud torrents)");
    println!("  [2] 📤 Upload .torrent file(s) or paste Magnet link(s)");
    let mode = prompt("👉 Select option [1 / 2] (Default: 1): ");

    if mode == "2" {
        upload_torrent_menu(&state).await;
    } else {
        browse_torbox_account(&state).await;
    }

    clear_screen();
    println!("\n⚙️  Starting Turbo Engine...\n");

    tokio::spawn(monitor_torbox_server(state.clone()));
    tokio::spawn(display_ui(state.clone()));

    loop {
        let user_input = prompt(
            "👉 [u/f] 📤 Upload .torrent | [b] ☁️ Browse | [r] 🔄 Retry | [q] 🛑 Quit | or paste Magnet/path(s):\n> ",
        );

        let lower = user_input.to_lowercase();
        if lower == "q" {
            break;
        } else if user_input.is_empty() {
            clear_screen();
            *state.ui_prev_lines.lock().await = 0;
            continue;
        } else if lower == "u" || lower == "f" {
            state.ui_paused.store(true, Ordering::Relaxed);
            clear_screen();
            upload_torrent_menu(&state).await;
            clear_screen();
            *state.ui_prev_lines.lock().await = 0;
            state.ui_paused.store(false, Ordering::Relaxed);
            continue;
        } else if lower == "b" {
            state.ui_paused.store(true, Ordering::Relaxed);
            clear_screen();
            browse_torbox_account(&state).await;
            clear_screen();
            *state.ui_prev_lines.lock().await = 0;
            state.ui_paused.store(false, Ordering::Relaxed);
            continue;
        } else if lower == "r" {
            state.ui_paused.store(true, Ordering::Relaxed);
            clear_screen();
            retry_failed_torrents(&state).await;
            clear_screen();
            *state.ui_prev_lines.lock().await = 0;
            state.ui_paused.store(false, Ordering::Relaxed);
            continue;
        }

        let items: Vec<String> = user_input.split(',').map(|s| s.trim().to_string()).collect();
        upload_and_queue_inputs(&state, items).await;

        clear_screen();
        *state.ui_prev_lines.lock().await = 0;
    }

    println!("\n\n🛑 Closing Turbo Engine...");
    save_session_state(&state).await;
}
