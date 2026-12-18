use eframe::egui;
use futures_util::StreamExt;
use reqwest::header::{CONTENT_RANGE, RANGE, USER_AGENT};
use std::fs::{File, OpenOptions};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use std::time::{Duration, Instant};
#[cfg(windows)]
use std::os::windows::fs::FileExt;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
struct DownloadState {
 total_size: AtomicU64,
 downloaded: AtomicU64,
 is_downloading: AtomicBool,
 status_msg: Mutex<String>,
 speed_mbps: Mutex<f64>,
}
impl Default for DownloadState {
 fn default() -> Self {
 Self {
 total_size: AtomicU64::new(0),
 downloaded: AtomicU64::new(0),
 is_downloading: AtomicBool::new(false),
 status_msg: Mutex::new("Ready".to_string()),
 speed_mbps: Mutex::new(0.0),
 }
 }
}
struct DownloaderApp {
 url: String,
 save_path: String,
 num_threads: usize,
 state: Arc<DownloadState>,
 runtime: tokio::runtime::Runtime,
}
impl DownloaderApp {
 fn new() -> Self {
 Self {
 url: String::new(),
 save_path: "D:\\movie.mkv".to_string(),
 num_threads: 16,
 state: Arc::new(DownloadState::default()),
 runtime: tokio::runtime::Runtime::new().expect("Failed to create Tokio runtime"),
 }
 }
 fn start_download(&self) {
 if self.state.is_downloading.load(Ordering::SeqCst) {
 return;
 }
 let url = self.url.trim().to_string();
 let save_path = self.save_path.trim().to_string();
 let num_threads = self.num_threads;
 let state = Arc::clone(&self.state);
 if url.is_empty() || save_path.is_empty() {
 *state.status_msg.lock().unwrap() = "Please enter both URL and destination path.".into();
 return;
 }
 state.is_downloading.store(true, Ordering::SeqCst);
 state.downloaded.store(0, Ordering::SeqCst);
 state.total_size.store(0, Ordering::SeqCst);
 *state.speed_mbps.lock().unwrap() = 0.0;
 *state.status_msg.lock().unwrap() = "Connecting & checking range support...".into();
 self.runtime.spawn(async move {
 let res = run_download(url, save_path, num_threads, Arc::clone(&state)).await;
 if let Err(err) = res {
 *state.status_msg.lock().unwrap() = format!("Error: {}", err);
 }
 state.is_downloading.store(false, Ordering::SeqCst);
 });
 }
}
async fn run_download(
 url: String,
 save_path: String,
 num_threads: usize,
 state: Arc<DownloadState>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {

 let client = reqwest::Client::builder()
    .user_agent(DEFAULT_USER_AGENT)
    .tcp_nodelay(true)
    .build()
    .map_err(|e| format!("HTTP Client Build Failed: {e:?}"))?;

 let check_resp = client
 .get(&url)
 .header(RANGE, "bytes=0-0")
 .send()
 .await?;
 let final_url = check_resp.url().clone();
 let status = check_resp.status();
 let content_range = check_resp
 .headers()
 .get(CONTENT_RANGE)
 .and_then(|v| v.to_str().ok())
 .map(|s| s.to_string());
 let speed_state = Arc::clone(&state);
 let speed_tracker = tokio::spawn(async move {
 let mut last_bytes = 0u64;
 let mut last_time = Instant::now();
 while speed_state.is_downloading.load(Ordering::SeqCst) {
 tokio::time::sleep(Duration::from_millis(500)).await;
 let current_bytes = speed_state.downloaded.load(Ordering::SeqCst);
 let elapsed = last_time.elapsed().as_secs_f64();
 if elapsed > 0.0 {
 let mbps = (current_bytes.saturating_sub(last_bytes) as f64 / (1024.0 * 1024.0)) /
elapsed;
 *speed_state.speed_mbps.lock().unwrap() = mbps;
 }
 last_bytes = current_bytes;
 last_time = Instant::now();
 }
 });
 if status.as_u16() == 206 {
 if let Some(range_str) = content_range {
 if let Some((_, total_str)) = range_str.split_once('/') {
 if let Ok(file_size) = total_str.parse::<u64>() {
 state.total_size.store(file_size, Ordering::SeqCst);
 *state.status_msg.lock().unwrap() =
 format!("Downloading with {} parallel workers...", num_threads);
 let file = OpenOptions::new()
 .create(true)
 .write(true)
 .read(true)
 .open(&save_path)?;
 file.set_len(file_size)?;
 let shared_file = Arc::new(file);
 let chunk_size = file_size / num_threads as u64;
 let mut handles = Vec::with_capacity(num_threads);
 for i in 0..num_threads {
 let start = i as u64 * chunk_size;
 let end = if i == num_threads - 1 {
 file_size - 1
 } else {
 start + chunk_size - 1
 };
 let worker_client = client.clone();
 let worker_url = final_url.clone();
 let worker_file = Arc::clone(&shared_file);
 let worker_state = Arc::clone(&state);
 handles.push(tokio::spawn(async move {
 download_chunk(worker_client, worker_url, worker_file, start, end,
worker_state).await
 }));
 }
 for h in handles {
 h.await??;
 }
 speed_tracker.abort();
 *state.status_msg.lock().unwrap() = "Download Complete!".into();
 return Ok(());
 }
 }
 }
 }
 *state.status_msg.lock().unwrap() =
 "Server restricted range requests. Downloading via single high-speed stream...".into();
 let resp = client.get(final_url).send().await?;
 if let Some(len) = resp.content_length() {
 state.total_size.store(len, Ordering::SeqCst);
 }
 let file = OpenOptions::new()
 .create(true)
 .write(true)
 .truncate(true)
 .open(&save_path)?;
 let mut stream = resp.bytes_stream();
 let mut offset = 0u64;
 while let Some(chunk_res) = stream.next().await {
 let chunk = chunk_res?;
 write_at_offset(&file, &chunk, offset)?;
 offset += chunk.len() as u64;
 state.downloaded.fetch_add(chunk.len() as u64, Ordering::SeqCst);
 }
 speed_tracker.abort();
 *state.status_msg.lock().unwrap() = "Download Complete (Single Stream)!".into();
 Ok(())
}
async fn download_chunk(
 client: reqwest::Client,
 url: reqwest::Url,
 file: Arc<File>,
 start: u64,
 end: u64,
 state: Arc<DownloadState>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
 let range_header = format!("bytes={}-{}", start, end);
 let resp = client
 .get(url)
 .header(USER_AGENT, DEFAULT_USER_AGENT)
 .header(RANGE, range_header)
 .send()
 .await?;
 let mut stream = resp.bytes_stream();
 let mut current_offset = start;
 while let Some(chunk_res) = stream.next().await {
 let chunk = chunk_res?;
 write_at_offset(&file, &chunk, current_offset)?;
 let len = chunk.len() as u64;
 current_offset += len;
 state.downloaded.fetch_add(len, Ordering::SeqCst);
 }
 Ok(())
}
fn write_at_offset(file: &File, mut buf: &[u8], mut offset: u64) -> std::io::Result<()> {
 while !buf.is_empty() {
 #[cfg(windows)]
 let written = file.seek_write(buf, offset)?;
 #[cfg(unix)]
 let written = file.write_at(buf, offset)?;
 buf = &buf[written..];
 offset += written as u64;
 }
 Ok(())
}
impl eframe::App for DownloaderApp {
 fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
 let is_downloading = self.state.is_downloading.load(Ordering::SeqCst);
 if is_downloading {
 ctx.request_repaint_after(Duration::from_millis(100));
 }
 egui::CentralPanel::default().show(ctx, |ui| {
 ui.heading("Rust Multi-Threaded Downloader");
 ui.add_space(10.0);
 ui.label("Direct Download URL:");
 ui.add(
 egui::TextEdit::singleline(&mut self.url)
 .hint_text("Paste direct file link here...")
 .desired_width(f32::INFINITY),
 );
 ui.add_space(8.0);
 ui.label("Destination File Path:");
 ui.horizontal(|ui| {
 ui.add(
 egui::TextEdit::singleline(&mut self.save_path)
 .desired_width(ui.available_width() - 90.0),
 );
 if ui.button("Browse...").clicked() {
 if let Some(path) = rfd::FileDialog::new()
 .set_file_name("movie.mkv")
 .save_file()
 {
 self.save_path = path.display().to_string();
 }
 }
 });
 ui.add_space(8.0);
 ui.horizontal(|ui| {
 ui.label("Parallel Connections:");
 ui.add(egui::Slider::new(&mut self.num_threads, 1..=64));
 });
 ui.add_space(12.0);
 ui.add_enabled_ui(!is_downloading, |ui| {
 if ui
 .add_sized([ui.available_width(), 32.0], egui::Button::new("Start Download"))
 .clicked()
 {
 self.start_download();
 }
 });
 ui.add_space(16.0);
 ui.separator();
 ui.add_space(10.0);
 let total = self.state.total_size.load(Ordering::SeqCst);
 let downloaded = self.state.downloaded.load(Ordering::SeqCst);
 let speed = *self.state.speed_mbps.lock().unwrap();
 let status = self.state.status_msg.lock().unwrap().clone();
 let progress = if total > 0 {
 downloaded as f32 / total as f32
 } else {
 0.0
 };
 ui.add(
 egui::ProgressBar::new(progress)
 .show_percentage()
 .animate(is_downloading),
 );
 ui.add_space(6.0);
 ui.horizontal(|ui| {
 ui.label(format!(
 "Downloaded: {:.2} MB / {:.2} MB",
 downloaded as f64 / (1024.0 * 1024.0),
 total as f64 / (1024.0 * 1024.0)
 ));
 ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
 ui.label(format!("Speed: {:.2} MB/s", speed));
 });
 });
 ui.add_space(6.0);
 ui.label(format!("Status: {}", status));
 });
 }
}
fn main() -> eframe::Result {
 let options = eframe::NativeOptions {
 viewport: egui::ViewportBuilder::default()
 .with_inner_size([560.0, 290.0])
 .with_resizable(true),
 ..Default::default()
 };
 eframe::run_native(
 "Rust Fast Downloader",
 options,
 Box::new(|_cc| Ok(Box::new(DownloaderApp::new()))),
 )
}
