//! Typed data models, settings, state, network adapter info, and telemetry DTOs.

use crate::constants::{BLOCK_SIZE, SAFETY_BUFFER_BYTES, THREADS_PER_ADAPTER};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtractionStatus {
    Idle,
    Probing,
    Running,
    Paused,
    Completed,
    Stopped,
    Error,
}

impl ExtractionStatus {
    pub fn title_label(&self) -> &'static str {
        match self {
            Self::Idle => "Idle",
            Self::Probing => "Probing",
            Self::Running => "Running",
            Self::Paused => "Paused",
            Self::Completed => "Completed",
            Self::Stopped => "Stopped",
            Self::Error => "Failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptKind {
    AlreadyCompleted,
    RangeUnsupportedRestart,
}

impl PromptKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AlreadyCompleted => "already_completed",
            Self::RangeUnsupportedRestart => "range_unsupported_restart",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExtractorInfo {
    pub kind: Option<String>, // "unrar" | "7z"
    pub path: Option<String>,
}

impl ExtractorInfo {
    pub fn available(&self) -> bool {
        self.kind.is_some() && self.path.as_ref().is_some_and(|p| !p.is_empty())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NetworkAdapterInfo {
    pub id: String,
    pub name: String,
    pub local_ip: Option<String>,
    pub public_ip: String,
    pub url: Option<String>,
    pub enabled: bool,
    pub same_public_ip_warning: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AdapterSpeedSample {
    pub id: String,
    pub name: String,
    pub local_ip: String,
    #[serde(default)]
    pub public_ip: String,
    pub speed_bps: f64,
    #[serde(default)]
    pub min_speed_bps: f64,
    #[serde(default)]
    pub peak_speed_bps: f64,
    #[serde(default)]
    pub bytes_transferred: u64,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SpeedTestReport {
    pub avg_speed_bps: f64,
    pub top_speed_bps: f64,
    pub lowest_speed_bps: f64,
    pub total_bytes: u64,
    pub duration_secs: f64,
    pub connected_devices_count: usize,
    pub active_adapters_count: usize,
    pub distinct_public_ips: usize,
    pub same_public_ip_warning: bool,
    pub stopped_early: bool,
    pub adapters: Vec<AdapterSpeedSample>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeResult {
    pub url: String,
    pub supports_range: bool,
    pub total_size: Option<u64>,
    pub filename: String,
    pub etag: String,
    pub content_disposition: String,
    pub archive_id: String,
    pub has_saved_state: bool,
    pub saved_completed: bool,
    pub saved_offset: u64,
    pub saved_completed_count: u64,
    pub saved_temp_dir: String,
}

#[derive(Debug, Clone)]
pub struct ExtractionConfig {
    pub url: String,
    pub out_dir: String,
    pub state_dir: String,
    pub custom_extractor_path: Option<String>,
    pub headers: HashMap<String, String>,
    pub proxy_url: String,
    pub bandwidth_limit_mbps: f64,
    pub connect_timeout_secs: f64,
    pub read_timeout_secs: f64,
    pub dual_network_enabled: bool,
    pub threads_per_adapter: usize,
    pub adapter_urls: HashMap<String, String>, // local_ip -> alternate URL for IP-locked mirrors
    pub preselected_adapters: Option<Vec<NetworkAdapterInfo>>,
    pub safety_buffer_bytes: u64,
}

impl Default for ExtractionConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            out_dir: String::new(),
            state_dir: String::new(),
            custom_extractor_path: None,
            headers: HashMap::new(),
            proxy_url: String::new(),
            bandwidth_limit_mbps: 0.0,
            connect_timeout_secs: 30.0,
            read_timeout_secs: 60.0,
            dual_network_enabled: true,
            threads_per_adapter: THREADS_PER_ADAPTER,
            adapter_urls: HashMap::new(),
            preselected_adapters: None,
            safety_buffer_bytes: SAFETY_BUFFER_BYTES,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ProgressUpdate {
    pub status: Option<ExtractionStatus>,
    pub archive_name: String,
    pub current_file: String,
    pub current_mode: String,
    pub file_bytes_done: u64,
    pub file_bytes_total: u64,
    pub overall_bytes_done: u64,
    pub overall_bytes_total: Option<u64>,
    pub speed_bps: f64,
    pub avg_speed_bps: f64,
    pub peak_speed_bps: f64,
    pub min_speed_bps: f64,
    pub eta_seconds: Option<f64>,
    pub completed_files: u64,
    pub total_unpacked_bytes: u64,
    pub peak_temp_bytes: u64,
    pub archive_format: Option<String>,
    pub is_solid: bool,
    pub pieces_done: u64,
    pub pieces_total: u64,
    pub adapter_speeds: Vec<AdapterSpeedSample>,
}

#[derive(Debug, Clone)]
pub struct ExtractionSummary {
    pub status: ExtractionStatus,
    pub message: String,
    pub archive_id: String,
    pub filename: String,
    pub completed_files: u64,
    pub total_unpacked_bytes: u64,
    pub peak_temp_bytes: u64,
    pub out_dir: String,
    pub state_dir: String,
    pub temp_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingEntry {
    pub kind: String, // "store" | "compressed"
    pub name: String,
    pub hdr_offset: u64,
    pub data_offset: u64,
    pub data_size: u64,
    pub next_offset: u64,
    pub unpacked_size: u64,
    pub synced_data: u64,
    #[serde(default)]
    pub expected_crc: Option<u32>,
    #[serde(default)]
    pub comp_method: u8,
    #[serde(default)]
    pub prefix_len: usize,
    #[serde(default)]
    pub piece_hashes: Vec<Option<String>>,
    #[serde(default)]
    pub prefix_hash: Option<String>,
    #[serde(default)]
    pub raw_hdr_hex: Option<String>,
    #[serde(default)]
    pub parallel_mode: bool,
    #[serde(default = "default_piece_size")]
    pub piece_size: u64,
}

fn default_piece_size() -> u64 {
    BLOCK_SIZE
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileSample {
    pub path: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchiveState {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub session_id: String,
    pub archive_id: String,
    pub filename: String,
    pub total_size: Option<u64>,
    #[serde(default)]
    pub etag: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub out_dir: String,
    #[serde(default)]
    pub temp_dir: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub updated_at: String,
    #[serde(default)]
    pub save_seq: u64,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub archive_solid: bool,
    #[serde(default)]
    pub next_header_offset: u64,
    #[serde(default)]
    pub in_progress: Option<PendingEntry>,
    #[serde(default)]
    pub completed: bool,
    #[serde(default)]
    pub completed_at: Option<String>,
    #[serde(default)]
    pub completed_count: u64,
    #[serde(default)]
    pub total_unpacked_bytes: u64,
    #[serde(default)]
    pub peak_temp: u64,
    #[serde(default)]
    pub first_files: Vec<FileSample>,
    #[serde(default)]
    pub last_files: Vec<FileSample>,
}

fn default_schema_version() -> u32 {
    3
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppSettings {
    pub first_run_completed: bool,
    pub first_launch_links_opened: bool,
    pub telemetry_new_user_sent: bool,
    pub default_out_dir: String,
    pub default_state_dir: String,
    pub custom_extractor_path: String,
    pub minimize_to_tray_on_close: bool,
    pub desktop_shortcut_created: bool,
    pub start_menu_shortcut_created: bool,
    pub dark_mode: bool,
    pub audio_alerts: bool,
    pub launch_at_startup: bool,
    pub bandwidth_limit_mbps: f64,
    pub proxy_url: String,
    pub auto_check_updates: bool,
    pub auto_install_updates: bool,
    pub dual_network_enabled: bool,
    pub threads_per_adapter: usize,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            first_run_completed: false,
            first_launch_links_opened: false,
            telemetry_new_user_sent: false,
            default_out_dir: String::new(),
            default_state_dir: String::new(),
            custom_extractor_path: String::new(),
            minimize_to_tray_on_close: true,
            desktop_shortcut_created: false,
            start_menu_shortcut_created: false,
            dark_mode: false,
            audio_alerts: true,
            launch_at_startup: false,
            bandwidth_limit_mbps: 0.0,
            proxy_url: String::new(),
            auto_check_updates: true,
            auto_install_updates: false,
            dual_network_enabled: true,
            threads_per_adapter: THREADS_PER_ADAPTER,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct HistoryEntry {
    pub id: String,
    pub name: String,
    pub url: String,
    pub size: u64,
    pub peak_temp: u64,
    pub files: u64,
    pub status: String,
    pub time: String,
    pub duration: String,
    pub detail: String,
    pub out_dir: String,
    pub state_dir: String,
    pub temp_dir: String,
    pub archive_id: String,
    pub custom_extractor_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriveInfo {
    pub drive: String,
    pub root: String,
    pub free: u64,
    pub total: u64,
    pub free_fmt: String,
    pub total_fmt: String,
    pub used_pct: f64,
    pub device: u64,
    pub is_fixed: bool,
    pub is_system: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolumeInfo {
    pub free: u64,
    pub total: u64,
    pub device: u64,
    pub drive: String,
    pub exists: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveResources {
    pub ram_total: u64,
    pub ram_avail: u64,
    pub ram_used_pct: u32,
    pub ram_avail_fmt: String,
    pub ram_total_fmt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseAsset {
    pub name: String,
    pub download_url: String,
    pub size: u64,
    pub sha256_url: Option<String>,
    pub is_installer: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateInfo {
    pub current_version: String,
    pub latest_version: String,
    pub update_available: bool,
    pub release_url: String,
    pub release_notes: String,
    pub published_at: String,
    pub asset: Option<ReleaseAsset>,
}

/// Cooperative cancellation & pause controller without busy-waiting.
#[derive(Clone, Default)]
pub struct TransferControl {
    cancel_tx: Arc<watch::Sender<bool>>,
    pause_tx: Arc<watch::Sender<bool>>,
}

impl TransferControl {
    pub fn new() -> Self {
        let (cancel_tx, _) = watch::channel(false);
        let (pause_tx, _) = watch::channel(false);
        Self {
            cancel_tx: Arc::new(cancel_tx),
            pause_tx: Arc::new(pause_tx),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancel_tx.borrow()
    }

    pub fn is_paused(&self) -> bool {
        *self.pause_tx.borrow()
    }

    pub fn request_cancel(&self) {
        let _ = self.cancel_tx.send(true);
        let _ = self.pause_tx.send(false);
    }

    pub fn set_paused(&self, paused: bool) {
        let _ = self.pause_tx.send(paused);
    }

    pub fn reset(&self) {
        let _ = self.cancel_tx.send(false);
        let _ = self.pause_tx.send(false);
    }

    pub fn subscribe_cancel(&self) -> watch::Receiver<bool> {
        self.cancel_tx.subscribe()
    }

    pub fn subscribe_pause(&self) -> watch::Receiver<bool> {
        self.pause_tx.subscribe()
    }
}
