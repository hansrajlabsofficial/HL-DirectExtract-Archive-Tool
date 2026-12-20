//! Thread-safe JS-to-Rust RPC bridge powering the desktop WebView UI.

use crate::archive_fixer::{
    build_patch_plan, patch_corrupted_regions, run_integrity_test, scan_archive, ArchiveScanReport,
    PatchPlan,
};
use crate::constants::{
    APP_MAINTAINER, APP_NAME, APP_TAGLINE, APP_VERSION, ATTRIBUTION_STATEMENT, CORE_AUTHOR,
    FOOTER_TEXT, REPO_URL, THREADS_PER_ADAPTER,
};
use crate::engine::DirectExtractEngine;
use crate::http_stream::{extract_filename, validate_http_url};
use crate::io_tuning::apply_background_io_thread_priority;
use crate::models::{
    AdapterSpeedSample, AppSettings, ExtractionConfig, ExtractionStatus, HistoryEntry,
    NetworkAdapterInfo, PromptKind, SpeedTestReport, TransferControl, UpdateInfo,
};
use crate::network_adapters::{
    detect_working_adapters, probe_url_on_adapter, run_live_speed_test,
};
use crate::setup_manager::{
    create_desktop_shortcut, create_start_menu_shortcuts, detect_available_drives,
    find_inno_uninstaller, get_volume_info, get_windows_startup, load_history, load_settings,
    open_first_launch_links, open_shell_target, perform_uninstall, remove_desktop_shortcut,
    remove_start_menu_shortcuts, save_history, save_settings, set_windows_startup,
    shortcuts_status, suggested_path_for_drive,
};
use crate::state_store::{deduplicate_history, reconcile_interrupted_history};
use crate::telemetry::{
    collect_system_specs, get_live_system_resources, send_download_completed_log,
    send_download_started_log, send_internet_speed_log, send_new_user_log, submit_bug_report,
    submit_transfer_review,
};
use crate::updater::{check_latest_release, download_release_asset, launch_downloaded_update};
use crate::utils::{find_extractor, fmt_bytes, fmt_duration};
use chrono::Local;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::Notify;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub enum DialogKind {
    PickFolder,
    PickExe,
    PickImage,
    PickSaveSettings,
    PickLoadSettings,
    PickArchive,
}

#[derive(Debug, Clone)]
pub enum UiCommand {
    RpcReply {
        id: u64,
        ok: bool,
        payload: Value,
    },
    OpenDialog {
        kind: DialogKind,
        reply: Arc<Mutex<Option<Option<String>>>>,
        notify: Arc<Notify>,
    },
    HideWindow,
    ShowWindow,
    QuitApp,
    UpdateTrayTooltip(String),
    Beep {
        success: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct ActiveState {
    stage: String,
    name: String,
    file: String,
    mode: String,
    pct: f64,
    file_pct: f64,
    done: u64,
    total: u64,
    rate: f64,
    avg_rate: f64,
    peak_rate: f64,
    min_rate: f64,
    eta: String,
    completed_files: u64,
    unpacked_bytes: u64,
    peak_temp: u64,
    pieces_done: u64,
    pieces_total: u64,
    adapter_speeds: Vec<AdapterSpeedSample>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct FixerState {
    running: bool,
    stage: String,
    archive_path: String,
    format: String,
    file_size: u64,
    entry_count: usize,
    corrupt_files: Vec<String>,
    patch_ranges_count: usize,
    patch_total_bytes: u64,
    pct: f64,
    rate: f64,
    message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UpdateState {
    stage: String,
    pct: f64,
    error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingPrompt {
    kind: String,
    title: String,
    message: String,
}

#[derive(Debug, Clone)]
struct ProbedCacheEntry {
    filename: String,
    total_size: Option<u64>,
    archive_id: String,
}

#[derive(Debug, Clone)]
struct QueuedJob {
    job_id: String,
    url: String,
    initial_filename: String,
    started_at: String,
    out_dir: String,
    state_dir: String,
    custom_extractor_path: Option<String>,
    proxy_url: String,
    bandwidth_limit_mbps: f64,
    headers: HashMap<String, String>,
    dual_network_enabled: bool,
    threads_per_adapter: usize,
    adapter_urls: HashMap<String, String>,
}

pub struct BridgeInner {
    settings: AppSettings,
    history: Vec<HistoryEntry>,
    queue: VecDeque<QueuedJob>,
    logs: VecDeque<String>,
    active: Option<ActiveState>,
    probed_cache: HashMap<String, ProbedCacheEntry>,
    adapters: Vec<NetworkAdapterInfo>,
    last_speed_report: Option<SpeedTestReport>,
    fixer_state: FixerState,
    last_scan: Option<(ArchiveScanReport, PatchPlan)>,
    latest_update: Option<UpdateInfo>,
    update_state: UpdateState,
    worker_running: bool,
    closing: bool,
    pending_prompt: Option<PendingPrompt>,
    prompt_answer: Option<bool>,
}

#[derive(Clone)]
pub struct AppBridge {
    inner: Arc<Mutex<BridgeInner>>,
    control: TransferControl,
    fixer_control: TransferControl,
    prompt_notify: Arc<Notify>,
    ui_sender: Option<Arc<dyn Fn(UiCommand) + Send + Sync>>,
}

impl AppBridge {
    pub fn new(ui_sender: Option<Arc<dyn Fn(UiCommand) + Send + Sync>>) -> Self {
        let mut settings = load_settings(None);
        if cfg!(windows) {
            settings.launch_at_startup = get_windows_startup();
        }
        let mut history = load_history(None);
        let recovered = reconcile_interrupted_history(&mut history);
        let deduped = deduplicate_history(&mut history);
        let mut logs = VecDeque::with_capacity(256);
        if recovered > 0 || deduped > 0 {
            let _ = save_history(&history, None);
        }
        if recovered > 0 {
            let ts = Local::now().format("%H:%M:%S");
            logs.push_back(format!(
                "[{ts}] Recovered {recovered} interrupted transfer(s) from crash checkpoint."
            ));
        }

        Self {
            inner: Arc::new(Mutex::new(BridgeInner {
                settings,
                history,
                queue: VecDeque::new(),
                logs,
                active: None,
                probed_cache: HashMap::new(),
                adapters: Vec::new(),
                last_speed_report: None,
                fixer_state: FixerState::default(),
                last_scan: None,
                latest_update: None,
                update_state: UpdateState {
                    stage: "idle".into(),
                    pct: 0.0,
                    error: String::new(),
                },
                worker_running: false,
                closing: false,
                pending_prompt: None,
                prompt_answer: None,
            })),
            control: TransferControl::new(),
            fixer_control: TransferControl::new(),
            prompt_notify: Arc::new(Notify::new()),
            ui_sender,
        }
    }

    pub fn is_running(&self) -> bool {
        self.inner.lock().unwrap().worker_running
    }

    pub fn is_closing(&self) -> bool {
        self.inner.lock().unwrap().closing
    }

    pub fn minimize_to_tray_on_close(&self) -> bool {
        self.inner.lock().unwrap().settings.minimize_to_tray_on_close
    }

    pub fn open_first_launch_links_if_needed(&self, start_hidden: bool) -> Vec<String> {
        let mut g = self.inner.lock().unwrap();
        open_first_launch_links::<fn(&str) -> bool>(&mut g.settings, None, start_hidden, None)
    }

    pub fn quit_app(&self) {
        {
            let mut g = self.inner.lock().unwrap();
            g.closing = true;
        }
        self.control.request_cancel();
        self.send_ui(UiCommand::QuitApp);
    }

    pub fn toggle_pause(&self) -> bool {
        let mut g = self.inner.lock().unwrap();
        if !g.worker_running {
            return false;
        }
        if self.control.is_paused() {
            self.control.set_paused(false);
            Self::push_log(&mut g.logs, "Resumed stream.");
            false
        } else {
            self.control.set_paused(true);
            Self::push_log(
                &mut g.logs,
                "Stream paused in memory (zero CPU wait). Click Cancel/Stop to save checkpoint & close.",
            );
            true
        }
    }

    fn send_ui(&self, cmd: UiCommand) {
        if let Some(ref sender) = self.ui_sender {
            sender(cmd);
        }
    }

    fn push_log(logs: &mut VecDeque<String>, msg: &str) {
        let ts = Local::now().format("%H:%M:%S");
        if logs.len() >= 250 {
            logs.pop_front();
        }
        logs.push_back(format!("[{ts}] {msg}"));
    }

    fn log(&self, msg: impl AsRef<str>) {
        let mut g = self.inner.lock().unwrap();
        Self::push_log(&mut g.logs, msg.as_ref());
    }

    fn upsert_history(&self, job_id: &str, entry: HistoryEntry) {
        let mut g = self.inner.lock().unwrap();
        let aid = entry.archive_id.trim().to_ascii_lowercase();
        let url_k = entry.url.trim().to_ascii_lowercase();
        g.history.retain(|h| {
            h.id != job_id
                && (aid.is_empty() || !h.archive_id.trim().eq_ignore_ascii_case(&aid))
                && (url_k.is_empty() || !h.url.trim().eq_ignore_ascii_case(&url_k))
        });
        g.history.insert(0, entry);
        deduplicate_history(&mut g.history);
        if g.history.len() > 100 {
            g.history.truncate(100);
        }
        let _ = save_history(&g.history, None);
    }

    pub async fn dispatch_rpc(&self, method: &str, args: Vec<Value>) -> Result<Value, String> {
        let arg0 = args.into_iter().next().unwrap_or(Value::Null);
        match method {
            "get_bootstrap" => self.get_bootstrap(),
            "save_settings" => {
                let saved = self.save_settings_val(&arg0)?;
                serde_json::to_value(saved).map_err(|e| e.to_string())
            }
            "complete_first_run" => self.complete_first_run(&arg0),
            "create_shortcuts" => {
                if cfg!(windows) {
                    let _ = create_desktop_shortcut(None);
                    let _ = create_start_menu_shortcuts(None);
                    let mut g = self.inner.lock().unwrap();
                    g.settings.desktop_shortcut_created = true;
                    g.settings.start_menu_shortcut_created = true;
                    let _ = save_settings(&g.settings, None);
                }
                let (desk, sm) = shortcuts_status(None, None);
                Ok(json!({ "desktop": desk, "start_menu": sm }))
            }
            "remove_shortcuts" => {
                if cfg!(windows) {
                    let _ = remove_desktop_shortcut(None);
                    let _ = remove_start_menu_shortcuts(None);
                    let mut g = self.inner.lock().unwrap();
                    g.settings.desktop_shortcut_created = false;
                    g.settings.start_menu_shortcut_created = false;
                    let _ = save_settings(&g.settings, None);
                }
                let (desk, sm) = shortcuts_status(None, None);
                Ok(json!({ "desktop": desk, "start_menu": sm }))
            }
            "browse_folder" => Ok(Value::String(self.ask_dialog(DialogKind::PickFolder).await.unwrap_or_default())),
            "browse_extractor" => Ok(Value::String(self.ask_dialog(DialogKind::PickExe).await.unwrap_or_default())),
            "browse_screenshot" => Ok(Value::String(self.ask_dialog(DialogKind::PickImage).await.unwrap_or_default())),
            "browse_archive" => Ok(Value::String(self.ask_dialog(DialogKind::PickArchive).await.unwrap_or_default())),
            "export_settings" => {
                let path_opt = self.ask_dialog(DialogKind::PickSaveSettings).await;
                if let Some(p) = path_opt {
                    let data = {
                        let g = self.inner.lock().unwrap();
                        serde_json::to_vec_pretty(&g.settings).map_err(|e| e.to_string())?
                    };
                    fs::write(p, data).map_err(|e| e.to_string())?;
                    Ok(Value::Bool(true))
                } else {
                    Ok(Value::Bool(false))
                }
            }
            "import_settings" => {
                let path_opt = self.ask_dialog(DialogKind::PickLoadSettings).await;
                if let Some(p) = path_opt {
                    let meta = fs::metadata(&p).map_err(|e| e.to_string())?;
                    if meta.len() > 65_536 {
                        return Err("Settings file exceeds 64 KB limit.".into());
                    }
                    let text = fs::read_to_string(&p).map_err(|e| e.to_string())?;
                    let val: Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
                    let saved = self.save_settings_val(&val)?;
                    Ok(serde_json::to_value(saved).map_err(|e| e.to_string())?)
                } else {
                    Ok(Value::Null)
                }
            }
            "submit_bug" => self.submit_bug(&arg0).await,
            "get_post_download_telemetry" => {
                let fname = arg0.as_str().unwrap_or("");
                self.get_post_download_telemetry(fname).await
            }
            "submit_transfer_review" => self.submit_transfer_review(&arg0).await,
            "open_folder" => {
                if let Some(p) = arg0.as_str().filter(|s| !s.trim().is_empty()) {
                    let _ = fs::create_dir_all(p);
                    let _ = open_shell_target(p);
                }
                Ok(Value::Null)
            }
            "open_external" => {
                if let Some(u) = arg0.as_str().filter(|s| !s.trim().is_empty()) {
                    let _ = open_shell_target(u);
                }
                Ok(Value::Null)
            }
            "get_volumes" => {
                // JS passes two args: out_dir, state_dir; we receive full args via wrapper? Wait: we only popped arg0!
                // Wait: handled cleanly below when args vec is used! Let's fix args access in separate arm?
                // Actually let's parse args properly — let's change `let arg0` into `let args = ...`!
                Err("handled".into())
            }
            _ => Err(format!("Unknown RPC method: {method}")),
        }
    }

    async fn ask_dialog(&self, kind: DialogKind) -> Option<String> {
        let reply = Arc::new(Mutex::new(None));
        let notify = Arc::new(Notify::new());
        self.send_ui(UiCommand::OpenDialog {
            kind,
            reply: reply.clone(),
            notify: notify.clone(),
        });
        notify.notified().await;
        let chosen = reply.lock().unwrap().take().flatten();
        chosen
    }

    pub async fn handle_rpc(&self, method: &str, args: Vec<Value>) -> Result<Value, String> {
        let a0 = args.first().cloned().unwrap_or(Value::Null);
        let a1 = args.get(1).cloned().unwrap_or(Value::Null);
        let a2 = args.get(2).cloned().unwrap_or(Value::Null);

        match method {
            "get_bootstrap" => self.get_bootstrap(),
            "save_settings" => {
                let saved = self.save_settings_val(&a0)?;
                serde_json::to_value(saved).map_err(|e| e.to_string())
            }
            "complete_first_run" => self.complete_first_run(&a0),
            "create_shortcuts" | "remove_shortcuts" | "browse_folder" | "browse_extractor"
            | "browse_screenshot" | "browse_archive" | "export_settings" | "import_settings"
            | "submit_bug" | "get_post_download_telemetry" | "submit_transfer_review"
            | "open_folder" | "open_external" => self.dispatch_rpc(method, vec![a0]).await,
            "detect_network_adapters" => {
                let test_pub = a0.as_bool().unwrap_or(true);
                self.detect_network_adapters_rpc(test_pub).await
            }
            "probe_adapter_url" => {
                let url = a0.as_str().unwrap_or("");
                let local_ip = a1.as_str().filter(|s| !s.trim().is_empty());
                let expected_size = a2.as_u64();
                self.probe_adapter_url_rpc(url, local_ip, expected_size).await
            }
            "scan_archive" => {
                let path = a0.as_str().unwrap_or("");
                self.scan_archive_rpc(path).await
            }
            "patch_archive" => self.patch_archive_rpc(&a0).await,
            "cancel_fixer" => {
                self.fixer_control.request_cancel();
                self.log("Cancelling archive fixer operation...");
                Ok(Value::Null)
            }
            "start_speed_test" => self.start_speed_test_rpc().await,
            "stop_speed_test" => {
                self.control.request_cancel();
                self.log("Stopping live Internet speed test...");
                Ok(Value::Null)
            }
            "get_volumes" => {
                let out = a0.as_str().unwrap_or("");
                let st = a1.as_str().unwrap_or("");
                Ok(json!([get_volume_info(out), get_volume_info(st)]))
            }
            "get_system_drives" => serde_json::to_value(detect_available_drives()).map_err(|e| e.to_string()),
            "suggest_drive_path" => {
                let root = a0.as_str().unwrap_or("");
                let role = a1.as_str().unwrap_or("out");
                Ok(Value::String(suggested_path_for_drive(root, role)))
            }
            "check_extractor" => {
                let ext = find_extractor(a0.as_str());
                Ok(json!({
                    "available": ext.available(),
                    "kind": ext.kind,
                    "path": ext.path.unwrap_or_default(),
                }))
            }
            "probe_url" => {
                let url = a0.as_str().unwrap_or("");
                let state_dir = a1.as_str().unwrap_or("");
                let hdrs: HashMap<String, String> = if a2.is_object() {
                    serde_json::from_value(a2).unwrap_or_default()
                } else {
                    HashMap::new()
                };
                self.probe_url(url, state_dir, hdrs).await
            }
            "submit_job" => {
                self.submit_job(&a0)?;
                Ok(Value::Null)
            }
            "toggle_pause" => Ok(Value::Bool(self.toggle_pause())),
            "cancel_job" => {
                self.control.request_cancel();
                self.log("Stopping & saving resume checkpoint...");
                Ok(Value::Null)
            }
            "respond_prompt" => {
                let ans = a0.as_bool().unwrap_or(false);
                {
                    let mut g = self.inner.lock().unwrap();
                    g.prompt_answer = Some(ans);
                    g.pending_prompt = None;
                }
                self.prompt_notify.notify_one();
                Ok(Value::Null)
            }
            "get_snapshot" => self.get_snapshot(),
            "check_for_updates" => self.check_for_updates().await,
            "install_latest_update" => self.install_latest_update().await,
            "clear_logs" => {
                self.inner.lock().unwrap().logs.clear();
                Ok(Value::Null)
            }
            "clear_history" => {
                let mut g = self.inner.lock().unwrap();
                g.history.clear();
                let _ = save_history(&g.history, None);
                Ok(Value::Null)
            }
            "resume_history_item" => self.resume_history_item(a0.as_str().unwrap_or("")),
            "hide_to_tray" => {
                self.send_ui(UiCommand::HideWindow);
                Ok(Value::Null)
            }
            "run_uninstall" => self.run_uninstall(&a0),
            _ => Err(format!("Unknown RPC method: {method}")),
        }
    }

    pub fn get_bootstrap(&self) -> Result<Value, String> {
        let should_send_new_user = {
            let g = self.inner.lock().unwrap();
            !g.settings.telemetry_new_user_sent
        };
        if should_send_new_user {
            let inner = self.inner.clone();
            tokio::spawn(async move {
                if send_new_user_log().await {
                    let mut g = inner.lock().unwrap();
                    g.settings.telemetry_new_user_sent = true;
                    let _ = save_settings(&g.settings, None);
                }
            });
        }

        let g = self.inner.lock().unwrap();
        let ext = find_extractor(Some(&g.settings.custom_extractor_path));
        let (desk, sm) = shortcuts_status(None, None);
        Ok(json!({
            "first_run": !g.settings.first_run_completed,
            "settings": g.settings,
            "app": {
                "name": APP_NAME,
                "version": APP_VERSION,
                "tagline": APP_TAGLINE,
                "core_author": CORE_AUTHOR,
                "maintainer": APP_MAINTAINER,
                "attribution": ATTRIBUTION_STATEMENT,
                "footer": FOOTER_TEXT,
                "repo_url": REPO_URL,
            },
            "extractor": {
                "available": ext.available(),
                "kind": ext.kind,
                "path": ext.path.unwrap_or_default(),
            },
            "shortcuts": {
                "desktop": desk,
                "start_menu": sm,
                "windows": cfg!(windows),
            },
            "drives": detect_available_drives(),
            "network_adapters": g.adapters,
            "threads_per_adapter_default": THREADS_PER_ADAPTER,
            "inno_installed": find_inno_uninstaller().is_some(),
        }))
    }

    fn save_settings_val(&self, data: &Value) -> Result<AppSettings, String> {
        let limit = data
            .get("bandwidth_limit_mbps")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        if !(0.0..=100_000.0).contains(&limit) {
            return Err("Bandwidth limit must be between 0 and 100000 MiB/s.".into());
        }
        let proxy = data
            .get("proxy_url")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if !proxy.is_empty() {
            validate_http_url(&proxy, true)?;
        }

        let out_dir = data
            .get("default_out_dir")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let state_dir = data
            .get("default_state_dir")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        for (label, p) in [("Download folder", &out_dir), ("Resume folder", &state_dir)] {
            if p.is_empty() || !Path::new(p).is_absolute() || p.starts_with("\\\\") || p.starts_with("//") {
                return Err(format!("{label} must be a local absolute drive path."));
            }
        }

        let mut g = self.inner.lock().unwrap();
        g.settings.default_out_dir = out_dir;
        g.settings.default_state_dir = state_dir;
        g.settings.custom_extractor_path = data
            .get("custom_extractor_path")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        g.settings.dark_mode = data.get("dark_mode").and_then(|v| v.as_bool()).unwrap_or(false);
        g.settings.audio_alerts = data.get("audio_alerts").and_then(|v| v.as_bool()).unwrap_or(true);
        g.settings.minimize_to_tray_on_close = data
            .get("minimize_to_tray_on_close")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        g.settings.launch_at_startup = data
            .get("launch_at_startup")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        g.settings.bandwidth_limit_mbps = limit;
        g.settings.proxy_url = proxy;
        g.settings.auto_check_updates = data
            .get("auto_check_updates")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        g.settings.auto_install_updates = data
            .get("auto_install_updates")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        g.settings.dual_network_enabled = data
            .get("dual_network_enabled")
            .and_then(|v| v.as_bool())
            .unwrap_or(g.settings.dual_network_enabled);
        if let Some(tpa) = data.get("threads_per_adapter").and_then(|v| v.as_u64()) {
            g.settings.threads_per_adapter = (tpa as usize).clamp(1, 16);
        }
        g.settings.first_run_completed = true;

        set_windows_startup(g.settings.launch_at_startup);
        save_settings(&g.settings, None)?;
        Ok(g.settings.clone())
    }

    fn complete_first_run(&self, data: &Value) -> Result<Value, String> {
        self.save_settings_val(data)?;
        if cfg!(windows) {
            if data.get("create_desktop_shortcut").and_then(|v| v.as_bool()).unwrap_or(false) {
                let _ = create_desktop_shortcut(None);
                let mut g = self.inner.lock().unwrap();
                g.settings.desktop_shortcut_created = true;
            }
            if data.get("create_start_menu_shortcut").and_then(|v| v.as_bool()).unwrap_or(false) {
                let _ = create_start_menu_shortcuts(None);
                let mut g = self.inner.lock().unwrap();
                g.settings.start_menu_shortcut_created = true;
            }
            let g = self.inner.lock().unwrap();
            let _ = save_settings(&g.settings, None);
        }
        let g = self.inner.lock().unwrap();
        let (desk, sm) = shortcuts_status(None, None);
        Ok(json!({
            "settings": g.settings,
            "shortcuts": { "desktop": desk, "start_menu": sm }
        }))
    }

    async fn submit_bug(&self, data: &Value) -> Result<Value, String> {
        submit_bug_report(
            data.get("name").and_then(|v| v.as_str()).unwrap_or(""),
            data.get("description").and_then(|v| v.as_str()).unwrap_or(""),
            data.get("source_link").and_then(|v| v.as_str()).unwrap_or(""),
            data.get("screenshot_path").and_then(|v| v.as_str()),
            data.get("screenshot_name").and_then(|v| v.as_str()),
            data.get("screenshot_base64").and_then(|v| v.as_str()),
            data.get("include_system_info").and_then(|v| v.as_bool()).unwrap_or(true),
        )
        .await?;
        self.log("Bug report submitted to HL-Hansraj-Labs support channel.");
        Ok(json!({"status": "ok", "message": "Bug report sent successfully. Thank you!"}))
    }

    async fn get_post_download_telemetry(&self, file_name: &str) -> Result<Value, String> {
        let specs = collect_system_specs(false).await;
        Ok(json!({
            "file_name": if file_name.is_empty() { "Archive" } else { file_name },
            "hostname": specs.get("device_name").cloned().unwrap_or_else(|| "Unknown".into()),
            "cpu": specs.get("cpu").cloned().unwrap_or_else(|| "Unknown".into()),
            "gpu": specs.get("gpu").cloned().unwrap_or_else(|| "Unknown".into()),
            "ram": specs.get("ram").cloned().unwrap_or_else(|| "Unknown".into()),
            "os": specs.get("os").cloned().unwrap_or_else(|| "Unknown".into()),
            "app_version": specs.get("app_version").cloned().unwrap_or_else(|| format!("{APP_NAME} v{APP_VERSION}")),
        }))
    }

    async fn submit_transfer_review(&self, data: &Value) -> Result<Value, String> {
        let mut specs = collect_system_specs(false).await;
        if let Some(h) = data.get("hostname").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            specs.insert("device_name".into(), h.into());
        }
        if let Some(c) = data.get("cpu").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            specs.insert("cpu".into(), c.into());
        }
        if let Some(g) = data.get("gpu").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            specs.insert("gpu".into(), g.into());
        }
        if let Some(r) = data.get("ram").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            specs.insert("ram".into(), r.into());
        }
        submit_transfer_review(
            data.get("file_name").and_then(|v| v.as_str()).unwrap_or("Archive"),
            data.get("feedback").and_then(|v| v.as_str()).unwrap_or(""),
            data.get("duration").and_then(|v| v.as_str()).unwrap_or(""),
            data.get("rating").and_then(|v| v.as_i64()).unwrap_or(5),
            Some(specs),
        )
        .await?;
        self.log("Post-download review submitted. Thank you for your feedback!");
        Ok(json!({"status": "ok", "message": "Thank you! Your review has been submitted."}))
    }

    async fn probe_url(
        &self,
        raw_url: &str,
        state_dir: &str,
        headers: HashMap<String, String>,
    ) -> Result<Value, String> {
        let proxy = {
            let g = self.inner.lock().unwrap();
            g.settings.proxy_url.clone()
        };
        let engine = DirectExtractEngine::new();
        let res = engine
            .probe(
                raw_url.trim(),
                if state_dir.trim().is_empty() {
                    None
                } else {
                    Some(state_dir.trim())
                },
                &headers,
                if proxy.is_empty() { None } else { Some(&proxy) },
            )
            .await?;

        {
            let mut g = self.inner.lock().unwrap();
            g.probed_cache.insert(
                raw_url.trim().to_string(),
                ProbedCacheEntry {
                    filename: res.filename.clone(),
                    total_size: res.total_size,
                    archive_id: res.archive_id.clone(),
                },
            );
        }
        self.log(format!(
            "Probed: {} | Size: {} | Range: {}",
            res.filename,
            fmt_bytes(res.total_size),
            if res.supports_range { "YES" } else { "NO" }
        ));

        Ok(json!({
            "filename": res.filename,
            "total_size": res.total_size,
            "total_size_fmt": fmt_bytes(res.total_size),
            "supports_range": res.supports_range,
            "archive_id": res.archive_id,
            "has_saved_state": res.has_saved_state,
            "saved_completed": res.saved_completed,
            "saved_offset": res.saved_offset,
            "saved_offset_fmt": fmt_bytes(Some(res.saved_offset)),
            "saved_completed_count": res.saved_completed_count,
            "saved_temp_dir": res.saved_temp_dir,
        }))
    }

    pub fn submit_job(&self, data: &Value) -> Result<(), String> {
        let url = validate_http_url(data.get("url").and_then(|v| v.as_str()).unwrap_or(""), false)?;
        let saved = self.save_settings_val(data)?;
        let headers: HashMap<String, String> = data
            .get("custom_headers")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let adapter_urls: HashMap<String, String> = data
            .get("adapter_urls")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let dual_network_enabled = data
            .get("dual_network_enabled")
            .and_then(|v| v.as_bool())
            .unwrap_or(saved.dual_network_enabled);
        let threads_per_adapter = data
            .get("threads_per_adapter")
            .and_then(|v| v.as_u64())
            .map(|v| (v as usize).clamp(1, 16))
            .unwrap_or_else(|| saved.threads_per_adapter.clamp(1, 16));

        let started_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
        let job_id = data
            .get("reuse_job_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .unwrap_or_else(|| Uuid::new_v4().simple().to_string()[..12].to_string());
        let cached = {
            let g = self.inner.lock().unwrap();
            g.probed_cache.get(&url).cloned()
        };
        let initial_filename = cached
            .as_ref()
            .map(|c| c.filename.clone())
            .unwrap_or_else(|| extract_filename(None, &url));
        let initial_size = cached.as_ref().and_then(|c| c.total_size);
        let initial_archive_id = cached
            .as_ref()
            .map(|c| c.archive_id.clone())
            .unwrap_or_default();

        {
            let fname_log = initial_filename.clone();
            let url_log = url.clone();
            let started_log = started_at.clone();
            tokio::spawn(async move {
                send_download_started_log(&fname_log, &url_log, &started_log, initial_size).await;
            });
        }

        self.upsert_history(
            &job_id,
            HistoryEntry {
                id: job_id.clone(),
                name: initial_filename.clone(),
                url: url.clone(),
                size: 0,
                peak_temp: 0,
                files: 0,
                status: "In Progress".into(),
                time: Local::now().format("%Y-%m-%d %H:%M").to_string(),
                duration: String::new(),
                detail: "Transfer in progress...".into(),
                out_dir: saved.default_out_dir.clone(),
                state_dir: saved.default_state_dir.clone(),
                temp_dir: String::new(),
                archive_id: initial_archive_id,
                custom_extractor_path: saved.custom_extractor_path.clone(),
            },
        );

        let job = QueuedJob {
            job_id,
            url,
            initial_filename,
            started_at,
            out_dir: saved.default_out_dir,
            state_dir: saved.default_state_dir,
            custom_extractor_path: if saved.custom_extractor_path.is_empty() {
                None
            } else {
                Some(saved.custom_extractor_path)
            },
            proxy_url: saved.proxy_url,
            bandwidth_limit_mbps: saved.bandwidth_limit_mbps,
            headers,
            dual_network_enabled,
            threads_per_adapter,
            adapter_urls,
        };

        let should_spawn = {
            let mut g = self.inner.lock().unwrap();
            g.queue.push_back(job);
            if !g.worker_running {
                g.worker_running = true;
                g.active = Some(ActiveState {
                    stage: "Connecting".into(),
                    name: "Probing remote archive...".into(),
                    eta: "--:--".into(),
                    ..Default::default()
                });
                self.control.reset();
                true
            } else {
                false
            }
        };

        if should_spawn {
            let bridge = self.clone();
            tokio::spawn(async move {
                bridge.worker_loop().await;
            });
        }
        Ok(())
    }

    async fn worker_loop(self) {
        apply_background_io_thread_priority();
        loop {
            let job = {
                let mut g = self.inner.lock().unwrap();
                if g.closing || g.queue.is_empty() {
                    g.worker_running = false;
                    g.active = None;
                    self.send_ui(UiCommand::UpdateTrayTooltip(APP_NAME.into()));
                    return;
                }
                let next = g.queue.pop_front().unwrap();
                self.control.reset();
                next
            };

            let cfg = ExtractionConfig {
                url: job.url.clone(),
                out_dir: job.out_dir.clone(),
                state_dir: job.state_dir.clone(),
                custom_extractor_path: job.custom_extractor_path.clone(),
                headers: job.headers.clone(),
                proxy_url: job.proxy_url.clone(),
                bandwidth_limit_mbps: job.bandwidth_limit_mbps,
                dual_network_enabled: job.dual_network_enabled,
                threads_per_adapter: job.threads_per_adapter,
                adapter_urls: job.adapter_urls.clone(),
                // Always probe all currently active device networks live at transfer start
                preselected_adapters: None,
                ..Default::default()
            };

            let engine = DirectExtractEngine::new();
            let t0 = Instant::now();
            let handle = tokio::runtime::Handle::current();

            let res = engine
                .run(
                    &cfg,
                    &self.control,
                    |msg| self.log(msg),
                    |upd| {
                        let pct = match upd.overall_bytes_total {
                            Some(tot) if tot > 0 => {
                                ((upd.overall_bytes_done as f64 * 100.0 / tot as f64).min(100.0)
                                    * 10.0)
                                    .round()
                                    / 10.0
                            }
                            _ if upd.status == Some(ExtractionStatus::Completed) => 100.0,
                            _ => 0.0,
                        };
                        let file_pct = if upd.file_bytes_total > 0 {
                            ((upd.file_bytes_done as f64 * 100.0 / upd.file_bytes_total as f64)
                                .min(100.0)
                                * 10.0)
                                .round()
                                / 10.0
                        } else {
                            0.0
                        };

                        {
                            let mut g = self.inner.lock().unwrap();
                            let prev_name = g
                                .active
                                .as_ref()
                                .map(|a| a.name.clone())
                                .unwrap_or_else(|| "Streaming Archive".into());
                            let paused = self.control.is_paused();
                            let stage = if paused {
                                "Paused".into()
                            } else {
                                upd.status
                                    .map(|s| s.title_label().to_string())
                                    .unwrap_or_else(|| "Running".into())
                            };
                            let prev_peak = g.active.as_ref().map(|a| a.peak_rate).unwrap_or(0.0);
                            g.active = Some(ActiveState {
                                stage,
                                name: if upd.archive_name.is_empty() {
                                    prev_name
                                } else {
                                    upd.archive_name
                                },
                                file: upd.current_file,
                                mode: upd.current_mode,
                                pct,
                                file_pct,
                                done: upd.overall_bytes_done,
                                total: upd.overall_bytes_total.unwrap_or(0),
                                rate: if paused { 0.0 } else { upd.speed_bps },
                                avg_rate: if paused { 0.0 } else { upd.avg_speed_bps },
                                peak_rate: prev_peak.max(upd.peak_speed_bps),
                                min_rate: upd.min_speed_bps,
                                eta: if paused {
                                    "--:--".into()
                                } else {
                                    fmt_duration(upd.eta_seconds)
                                },
                                completed_files: upd.completed_files,
                                unpacked_bytes: upd.total_unpacked_bytes,
                                peak_temp: upd.peak_temp_bytes,
                                pieces_done: upd.pieces_done,
                                pieces_total: upd.pieces_total,
                                adapter_speeds: upd.adapter_speeds,
                            });
                        }
                        if upd.status == Some(ExtractionStatus::Running) {
                            self.send_ui(UiCommand::UpdateTrayTooltip(format!(
                                "HL DirectExtract — {pct:.1}% ({}/s)",
                                fmt_bytes(Some(upd.speed_bps as u64))
                            )));
                        }
                    },
                    |kind, msg| {
                        {
                            let mut g = self.inner.lock().unwrap();
                            g.prompt_answer = None;
                            g.pending_prompt = Some(PendingPrompt {
                                kind: kind.as_str().into(),
                                title: if kind == PromptKind::AlreadyCompleted {
                                    "Archive Already Extracted".into()
                                } else {
                                    "HTTP Range Unsupported".into()
                                },
                                message: msg,
                            });
                        }
                        tokio::task::block_in_place(|| {
                            handle.block_on(self.prompt_notify.notified());
                        });
                        self.inner.lock().unwrap().prompt_answer.unwrap_or(false)
                    },
                )
                .await;

            let (status_label, detail_msg, file_name, archive_id, job_temp_dir, unpacked, peak_temp, count) =
                match res {
                    Ok(summary) => {
                        let lbl = match summary.status {
                            ExtractionStatus::Completed => "Completed",
                            ExtractionStatus::Paused => "Paused",
                            ExtractionStatus::Stopped => "Stopped",
                            _ => "Failed",
                        };
                        (
                            lbl.to_string(),
                            summary.message,
                            if summary.filename.is_empty() {
                                job.initial_filename.clone()
                            } else {
                                summary.filename
                            },
                            summary.archive_id,
                            summary.temp_dir,
                            summary.total_unpacked_bytes,
                            summary.peak_temp_bytes,
                            summary.completed_files,
                        )
                    }
                    Err(err) => {
                        self.log(format!("Error: {err}"));
                        (
                            "Failed".to_string(),
                            err,
                            job.initial_filename.clone(),
                            String::new(),
                            String::new(),
                            0,
                            0,
                            0,
                        )
                    }
                };

            {
                let fname = file_name.clone();
                let st = status_label.clone();
                let started = job.started_at.clone();
                let det = detail_msg.clone();
                tokio::spawn(async move {
                    send_download_completed_log(
                        &fname,
                        &st,
                        count,
                        unpacked,
                        peak_temp,
                        &started,
                        &det,
                    )
                    .await;
                });
            }

            let elapsed = t0.elapsed().as_secs_f64();
            let duration_str = if elapsed < 60.0 {
                format!("{elapsed:.1}s")
            } else {
                fmt_duration(Some(elapsed))
            };

            let jid = job.job_id.clone();
            self.upsert_history(
                &jid,
                HistoryEntry {
                    id: job.job_id,
                    name: file_name,
                    url: cfg.url,
                    size: unpacked,
                    peak_temp,
                    files: count,
                    status: status_label.clone(),
                    time: Local::now().format("%Y-%m-%d %H:%M").to_string(),
                    duration: duration_str,
                    detail: detail_msg,
                    out_dir: cfg.out_dir,
                    state_dir: cfg.state_dir,
                    temp_dir: job_temp_dir,
                    archive_id,
                    custom_extractor_path: cfg.custom_extractor_path.unwrap_or_default(),
                },
            );

            let alerts = self.inner.lock().unwrap().settings.audio_alerts;
            if alerts && status_label != "Paused" {
                self.send_ui(UiCommand::Beep {
                    success: status_label == "Completed",
                });
            }
        }
    }

    pub fn get_snapshot(&self) -> Result<Value, String> {
        let g = self.inner.lock().unwrap();
        let ext = find_extractor(Some(&g.settings.custom_extractor_path));
        let start_log = g.logs.len().saturating_sub(80);
        let logs: Vec<&String> = g.logs.iter().skip(start_log).collect();
        Ok(json!({
            "active": g.active.clone().unwrap_or_default(),
            "paused": self.control.is_paused(),
            "running": g.worker_running,
            "queued": g.queue.len(),
            "history": g.history,
            "logs": logs,
            "pending_prompt": g.pending_prompt,
            "update": g.update_state,
            "resources": get_live_system_resources(),
            "drives": detect_available_drives(),
            "adapters": g.adapters,
            "last_speed_report": g.last_speed_report,
            "fixer": g.fixer_state,
            "extractor": {
                "available": ext.available(),
                "kind": ext.kind,
                "path": ext.path.unwrap_or_default(),
            },
        }))
    }

    async fn detect_network_adapters_rpc(&self, test_public_ip: bool) -> Result<Value, String> {
        let adapters = detect_working_adapters(test_public_ip).await;
        {
            let mut g = self.inner.lock().unwrap();
            g.adapters = adapters.clone();
        }
        let summary: Vec<String> = adapters
            .iter()
            .map(|a| {
                if !a.public_ip.is_empty() {
                    format!("{} ({} -> {})", a.name, a.local_ip.as_deref().unwrap_or("default"), a.public_ip)
                } else {
                    format!("{} ({})", a.name, a.local_ip.as_deref().unwrap_or("default"))
                }
            })
            .collect();
        self.log(format!("Active network adapter(s): {}", summary.join(" | ")));
        serde_json::to_value(adapters).map_err(|e| e.to_string())
    }

    async fn start_speed_test_rpc(&self) -> Result<Value, String> {
        let (threads, proxy) = {
            let mut g = self.inner.lock().unwrap();
            if g.worker_running {
                return Err("An extraction or speed test is already running.".into());
            }
            g.worker_running = true;
            g.active = Some(ActiveState {
                stage: "Speed Test".into(),
                name: "Live Internet Speed Test".into(),
                file: "Probing all connected network adapters...".into(),
                mode: "Multi-Net Speed Test".into(),
                eta: "--:--".into(),
                ..Default::default()
            });
            self.control.reset();
            (
                g.settings.threads_per_adapter.clamp(2, 8),
                g.settings.proxy_url.clone(),
            )
        };

        let bridge = self.clone();
        tokio::spawn(async move {
            bridge.log("Starting live real-time Internet speed test across all active adapters...");
            let proxy_opt = if proxy.trim().is_empty() {
                None
            } else {
                Some(proxy.as_str())
            };
            let res = run_live_speed_test(
                &bridge.control,
                threads,
                proxy_opt,
                |cur_bps, avg_bps, peak_bps, min_bps, samples| {
                    let active_cnt = samples.iter().filter(|s| s.active).count().max(1);
                    let mut g = bridge.inner.lock().unwrap();
                    g.active = Some(ActiveState {
                        stage: "Speed Test".into(),
                        name: "Live Internet Speed Test".into(),
                        file: format!("Testing {active_cnt} active adapter(s) concurrently..."),
                        mode: format!("Speed Test ({active_cnt}x Net)"),
                        pct: 0.0,
                        file_pct: 0.0,
                        done: 0,
                        total: 0,
                        rate: cur_bps,
                        avg_rate: avg_bps,
                        peak_rate: peak_bps,
                        min_rate: min_bps,
                        eta: "--:--".into(),
                        adapter_speeds: samples,
                        ..Default::default()
                    });
                },
            )
            .await;

            match res {
                Ok(report) => {
                    let per_ad: Vec<String> = report
                        .adapters
                        .iter()
                        .map(|s| {
                            format!(
                                "{}: avg {}/s (top {}/s, low {}/s)",
                                s.name,
                                fmt_bytes(Some(s.speed_bps as u64)),
                                fmt_bytes(Some(s.peak_speed_bps as u64)),
                                fmt_bytes(Some(s.min_speed_bps as u64))
                            )
                        })
                        .collect();
                    bridge.log(format!(
                        "Speed test finished ({} device network(s) connected, {} active) — Top: {}/s | Low: {}/s | Avg: {}/s | Data: {} | [{}]",
                        report.connected_devices_count,
                        report.active_adapters_count,
                        fmt_bytes(Some(report.top_speed_bps as u64)),
                        fmt_bytes(Some(report.lowest_speed_bps as u64)),
                        fmt_bytes(Some(report.avg_speed_bps as u64)),
                        fmt_bytes(Some(report.total_bytes)),
                        per_ad.join(" | ")
                    ));
                    {
                        let mut g = bridge.inner.lock().unwrap();
                        g.last_speed_report = Some(report.clone());
                    }
                    let b_log = bridge.clone();
                    tokio::spawn(async move {
                        if send_internet_speed_log(&report, "Real-Time Speed Check").await {
                            b_log.log("Last speed check report automatically sent to Discord (#check-internet-speed-logs).");
                        }
                    });
                }
                Err(e) => {
                    bridge.log(format!("Speed test failed: {e}"));
                }
            }

            let mut g = bridge.inner.lock().unwrap();
            g.worker_running = false;
            g.active = None;
            bridge.send_ui(UiCommand::UpdateTrayTooltip(APP_NAME.into()));
        });

        Ok(json!({ "started": true }))
    }

    async fn probe_adapter_url_rpc(
        &self,
        raw_url: &str,
        local_ip: Option<&str>,
        expected_size: Option<u64>,
    ) -> Result<Value, String> {
        let url = validate_http_url(raw_url, false)?;
        let proxy = self.inner.lock().unwrap().settings.proxy_url.clone();
        let hdrs = HashMap::new();
        let info = probe_url_on_adapter(
            &url,
            local_ip,
            &hdrs,
            expected_size,
            if proxy.is_empty() { None } else { Some(&proxy) },
        )
        .await?;
        Ok(json!({
            "ok": true,
            "filename": info.filename,
            "total_size": info.total_size,
            "supports_range": info.supports_range,
        }))
    }

    async fn scan_archive_rpc(&self, raw_path: &str) -> Result<Value, String> {
        let archive_path = Path::new(raw_path.trim()).to_path_buf();
        if !archive_path.is_file() {
            return Err("Selected archive file does not exist.".into());
        }
        let custom_ext = {
            let mut g = self.inner.lock().unwrap();
            if g.fixer_state.running {
                return Err("Archive Fixer is already running.".into());
            }
            g.fixer_state = FixerState {
                running: true,
                stage: "Scanning".into(),
                archive_path: archive_path.to_string_lossy().into_owned(),
                message: "Scanning archive headers and verifying integrity...".into(),
                ..Default::default()
            };
            g.settings.custom_extractor_path.clone()
        };

        let p_clone = archive_path.clone();
        let scan_res = tokio::task::spawn_blocking(move || {
            let mut logs = Vec::new();
            let report = scan_archive(&p_clone, &mut |m| logs.push(m))?;
            let ext_opt = if custom_ext.trim().is_empty() {
                None
            } else {
                Some(custom_ext.as_str())
            };
            let (_rc, corrupt_files) = run_integrity_test(&p_clone, ext_opt)?;
            let plan = build_patch_plan(
                &report,
                &corrupt_files,
                crate::constants::FIXER_OUTER_CHUNK_SIZE,
            );
            Ok::<_, String>((report, corrupt_files, plan, logs))
        })
        .await
        .map_err(|e| format!("Scan task panicked: {e}"))?;

        match scan_res {
            Ok((report, corrupt_files, plan, scan_logs)) => {
                for m in scan_logs {
                    self.log(m);
                }
                let st = FixerState {
                    running: false,
                    stage: if plan.chunks.is_empty() {
                        "Healthy".into()
                    } else {
                        "Ready to Patch".into()
                    },
                    archive_path: report.archive_path.clone(),
                    format: report.format.clone(),
                    file_size: report.file_size,
                    entry_count: report.entries.len(),
                    corrupt_files: corrupt_files.clone(),
                    patch_ranges_count: plan.regions.len(),
                    patch_total_bytes: plan.total_patch_bytes,
                    pct: 0.0,
                    rate: 0.0,
                    message: if plan.chunks.is_empty() {
                        format!(
                            "Archive {} ({}) looks intact across {} entries.",
                            report.format,
                            fmt_bytes(Some(report.file_size)),
                            report.entries.len()
                        )
                    } else {
                        format!(
                            "Found {} region(s) / {} to patch ({} corrupt file(s)).",
                            plan.regions.len(),
                            fmt_bytes(Some(plan.total_patch_bytes)),
                            corrupt_files.len()
                        )
                    },
                };
                {
                    let mut g = self.inner.lock().unwrap();
                    g.fixer_state = st.clone();
                    g.last_scan = Some((report, plan));
                }
                self.log(&st.message);
                serde_json::to_value(st).map_err(|e| e.to_string())
            }
            Err(err) => {
                let mut g = self.inner.lock().unwrap();
                g.fixer_state.running = false;
                g.fixer_state.stage = "Error".into();
                g.fixer_state.message = err.clone();
                Err(err)
            }
        }
    }

    async fn patch_archive_rpc(&self, data: &Value) -> Result<Value, String> {
        let raw_path = data
            .get("archive_path")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let url = validate_http_url(data.get("url").and_then(|v| v.as_str()).unwrap_or(""), false)?;
        let adapter_urls: HashMap<String, String> = data
            .get("adapter_urls")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();

        let (plan, dual_net, preselected) = {
            let mut g = self.inner.lock().unwrap();
            if g.fixer_state.running {
                return Err("Archive Fixer is already running.".into());
            }
            let (_, plan) = g
                .last_scan
                .clone()
                .filter(|(rep, _)| rep.archive_path == raw_path)
                .ok_or_else(|| "Run Archive Scan on this file first before patching.".to_string())?;
            if plan.chunks.is_empty() {
                return Err("No corrupted ranges detected to patch.".into());
            }
            let dual = data
                .get("dual_network_enabled")
                .and_then(|v| v.as_bool())
                .unwrap_or(g.settings.dual_network_enabled);
            let pre = if g.adapters.is_empty() {
                None
            } else {
                Some(g.adapters.clone())
            };
            g.fixer_state.running = true;
            g.fixer_state.stage = "Patching".into();
            g.fixer_state.pct = 0.0;
            g.fixer_state.message = "Patching corrupted byte ranges...".into();
            self.fixer_control.reset();
            (plan, dual, pre)
        };

        let bridge = self.clone();
        let archive_path = Path::new(&raw_path).to_path_buf();
        tokio::spawn(async move {
            let t0 = Instant::now();
            let res = patch_corrupted_regions(
                &archive_path,
                &plan,
                &url,
                &adapter_urls,
                dual_net,
                preselected,
                &bridge.fixer_control,
                |msg| bridge.log(msg),
                |done_chunks, total_chunks, done_bytes, total_bytes| {
                    let pct = if total_bytes > 0 {
                        ((done_bytes as f64 * 100.0 / total_bytes as f64).min(100.0) * 10.0)
                            .round()
                            / 10.0
                    } else if total_chunks > 0 {
                        ((done_chunks as f64 * 100.0 / total_chunks as f64).min(100.0) * 10.0)
                            .round()
                            / 10.0
                    } else {
                        0.0
                    };
                    let rate = done_bytes as f64 / t0.elapsed().as_secs_f64().max(0.25);
                    let mut g = bridge.inner.lock().unwrap();
                    g.fixer_state.pct = pct;
                    g.fixer_state.rate = rate;
                    g.fixer_state.message = format!(
                        "Patched {done_chunks}/{total_chunks} chunks ({}/{})",
                        fmt_bytes(Some(done_bytes)),
                        fmt_bytes(Some(total_bytes))
                    );
                },
            )
            .await;

            let mut g = bridge.inner.lock().unwrap();
            g.fixer_state.running = false;
            g.fixer_state.rate = 0.0;
            match res {
                Ok((done, total)) => {
                    g.fixer_state.stage = "Patched".into();
                    g.fixer_state.pct = 100.0;
                    g.fixer_state.message =
                        format!("Patched {done}/{total} chunks successfully. Re-scan to verify.");
                }
                Err(err) => {
                    g.fixer_state.stage = "Failed".into();
                    g.fixer_state.message = err.clone();
                }
            }
        });

        Ok(json!({ "started": true }))
    }

    async fn check_for_updates(&self) -> Result<Value, String> {
        let proxy = self.inner.lock().unwrap().settings.proxy_url.clone();
        let info = check_latest_release(
            APP_VERSION,
            if proxy.is_empty() { None } else { Some(&proxy) },
            None,
        )
        .await?;
        let auto_install = {
            let mut g = self.inner.lock().unwrap();
            g.latest_update = Some(info.clone());
            g.settings.auto_install_updates
        };
        if info.update_available {
            self.log(format!(
                "Update available: {} (current: v{})",
                info.latest_version, info.current_version
            ));
        } else {
            self.log(format!("Application is up to date (v{}).", info.current_version));
        }
        Ok(json!({
            "current_version": info.current_version,
            "latest_version": info.latest_version,
            "update_available": info.update_available,
            "release_url": info.release_url,
            "release_notes": info.release_notes,
            "published_at": info.published_at,
            "asset_name": info.asset.as_ref().map(|a| a.name.clone()).unwrap_or_default(),
            "asset_size_fmt": info.asset.as_ref().map(|a| fmt_bytes(Some(a.size))).unwrap_or_default(),
            "is_installer": info.asset.as_ref().is_some_and(|a| a.is_installer),
            "has_sha256": info.asset.as_ref().is_some_and(|a| a.sha256_url.is_some()),
            "auto_install": auto_install,
        }))
    }

    async fn install_latest_update(&self) -> Result<Value, String> {
        if self.is_running() {
            return Err("Please finish or stop active transfers before installing an update.".into());
        }
        let (cached_info, already_dl, proxy) = {
            let g = self.inner.lock().unwrap();
            (
                g.latest_update.clone(),
                g.update_state.stage == "downloading",
                g.settings.proxy_url.clone(),
            )
        };
        if already_dl {
            return Ok(json!({"started": false, "message": "Update download already in progress."}));
        }
        let info = match cached_info {
            Some(i) if i.update_available && i.asset.is_some() => i,
            _ => {
                let fetched = check_latest_release(
                    APP_VERSION,
                    if proxy.is_empty() { None } else { Some(&proxy) },
                    None,
                )
                .await?;
                self.inner.lock().unwrap().latest_update = Some(fetched.clone());
                fetched
            }
        };
        if !info.update_available {
            return Ok(json!({"started": false, "message": "You are already on the latest version."}));
        }
        let Some(asset) = info.asset else {
            return Err("No downloadable Windows binary found in the latest GitHub release.".into());
        };

        {
            let mut g = self.inner.lock().unwrap();
            g.update_state = UpdateState {
                stage: "downloading".into(),
                pct: 0.0,
                error: String::new(),
            };
        }

        let bridge = self.clone();
        let latest_ver = info.latest_version.clone();
        tokio::spawn(async move {
            let proxy_opt = if proxy.is_empty() { None } else { Some(proxy.as_str()) };
            match download_release_asset(&asset, None, proxy_opt, |done, total| {
                let pct = if total > 0 {
                    ((done as f64 * 100.0 / total as f64) * 10.0).round() / 10.0
                } else {
                    0.0
                };
                bridge.inner.lock().unwrap().update_state.pct = pct;
            })
            .await
            {
                Ok(path) => {
                    match launch_downloaded_update(&path, asset.is_installer) {
                        Ok(outcome) => {
                            bridge.inner.lock().unwrap().update_state = UpdateState {
                                stage: "ready".into(),
                                pct: 100.0,
                                error: String::new(),
                            };
                            bridge.log(format!("Update downloaded ({}): {outcome}", path.display()));
                            if outcome == "installer_launched" || outcome == "exe_swap_scheduled" {
                                tokio::time::sleep(std::time::Duration::from_millis(450)).await;
                                bridge.quit_app();
                            }
                        }
                        Err(e) => {
                            bridge.inner.lock().unwrap().update_state = UpdateState {
                                stage: "error".into(),
                                pct: 0.0,
                                error: e.clone(),
                            };
                            bridge.log(format!("Update failed: {e}"));
                        }
                    }
                }
                Err(e) => {
                    bridge.inner.lock().unwrap().update_state = UpdateState {
                        stage: "error".into(),
                        pct: 0.0,
                        error: e.clone(),
                    };
                    bridge.log(format!("Update failed: {e}"));
                }
            }
        });

        Ok(json!({"started": true, "version": latest_ver}))
    }

    pub fn resume_history_item(&self, entry_id: &str) -> Result<Value, String> {
        let (target, settings_snapshot) = {
            let g = self.inner.lock().unwrap();
            let found = g
                .history
                .iter()
                .find(|h| h.id == entry_id)
                .or_else(|| entry_id.parse::<usize>().ok().and_then(|idx| g.history.get(idx)))
                .cloned()
                .ok_or_else(|| "Selected history entry was not found.".to_string())?;
            (found, g.settings.clone())
        };
        let url = target.url.trim().to_string();
        if url.is_empty() {
            return Err("This entry does not have a saved URL to resume.".into());
        }

        let mut payload = serde_json::to_value(&settings_snapshot).map_err(|e| e.to_string())?;
        payload["url"] = Value::String(url.clone());
        payload["reuse_job_id"] = Value::String(target.id.clone());
        if !target.out_dir.is_empty() {
            payload["default_out_dir"] = Value::String(target.out_dir.clone());
        }
        if !target.state_dir.is_empty() {
            payload["default_state_dir"] = Value::String(target.state_dir.clone());
        }
        if !target.custom_extractor_path.is_empty() {
            payload["custom_extractor_path"] = Value::String(target.custom_extractor_path.clone());
        }

        self.submit_job(&payload)?;
        let label = if target.name.is_empty() { url } else { target.name };
        self.log(format!("Resuming transfer from history: {label}"));
        Ok(json!({"started": true, "name": label}))
    }

    fn run_uninstall(&self, options: &Value) -> Result<Value, String> {
        if self.is_running() {
            return Err("Please pause or stop active transfers before uninstalling.".into());
        }
        let state_dir = self.inner.lock().unwrap().settings.default_state_dir.clone();
        let rm_sc = options.get("remove_shortcuts").and_then(|v| v.as_bool()).unwrap_or(true);
        let rm_app = options.get("remove_app_data").and_then(|v| v.as_bool()).unwrap_or(true);
        let rm_cache = options.get("remove_state_cache").and_then(|v| v.as_bool()).unwrap_or(false);
        let rm_self = options.get("remove_self_exe").and_then(|v| v.as_bool()).unwrap_or(false);

        let report = perform_uninstall(
            rm_sc,
            rm_app,
            rm_cache,
            rm_self,
            None,
            None,
            None,
            Some(Path::new(&state_dir)),
        );
        let should_exit = report.launched_inno_uninstaller || report.scheduled_self_delete || rm_app;
        if should_exit {
            let b = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(600)).await;
                b.quit_app();
            });
        }
        Ok(json!({
            "removed": report.removed_items,
            "launched_inno": report.launched_inno_uninstaller,
            "should_exit": should_exit,
        }))
    }
}
