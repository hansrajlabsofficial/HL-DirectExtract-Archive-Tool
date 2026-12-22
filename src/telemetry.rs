//! Remote Discord webhook telemetry, system spec inspection, geolocation, and bug reporting.

use crate::constants::{APP_NAME, APP_VERSION, DEFAULT_USER_AGENT, FOOTER_TEXT};
use crate::models::{LiveResources, SpeedTestReport};
use crate::setup_manager::detect_available_drives;
use crate::utils::fmt_bytes;
use base64::Engine as _;
use chrono::{Local, Utc};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::net::UdpSocket;
use std::path::Path;

pub const ENV_WEBHOOK_NEW_USER_LOGS: &str = "HL_WEBHOOK_NEW_USER_LOGS";
pub const ENV_WEBHOOK_DOWNLOAD_FILES_LOG: &str = "HL_WEBHOOK_DOWNLOAD_FILES_LOG";
pub const ENV_WEBHOOK_BUG_REPORT: &str = "HL_WEBHOOK_BUG_REPORT";
pub const ENV_WEBHOOK_CHECK_INTERNET_SPEED_LOGS: &str = "HL_WEBHOOK_CHECK_INTERNET_SPEED_LOGS";
pub const MAX_SCREENSHOT_BYTES: u64 = 8 * 1024 * 1024;

/// Resolve a webhook URL from runtime environment override or optional build-time secret.
pub fn resolve_webhook_url(env_key: &str, compile_time_val: Option<&str>) -> Option<String> {
    if let Ok(runtime_val) = std::env::var(env_key) {
        let trimmed = runtime_val.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    compile_time_val
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub fn webhook_new_user_logs() -> Option<String> {
    resolve_webhook_url(ENV_WEBHOOK_NEW_USER_LOGS, option_env!("HL_WEBHOOK_NEW_USER_LOGS"))
}

pub fn webhook_download_files_log() -> Option<String> {
    resolve_webhook_url(ENV_WEBHOOK_DOWNLOAD_FILES_LOG, option_env!("HL_WEBHOOK_DOWNLOAD_FILES_LOG"))
}

pub fn webhook_bug_report() -> Option<String> {
    resolve_webhook_url(ENV_WEBHOOK_BUG_REPORT, option_env!("HL_WEBHOOK_BUG_REPORT"))
}

pub fn webhook_check_internet_speed_logs() -> Option<String> {
    resolve_webhook_url(
        ENV_WEBHOOK_CHECK_INTERNET_SPEED_LOGS,
        option_env!("HL_WEBHOOK_CHECK_INTERNET_SPEED_LOGS"),
    )
}

fn utc_iso_now() -> String {
    Utc::now().to_rfc3339()
}

fn human_timestamp() -> String {
    Local::now().format("%Y-%m-%d %H:%M:%S %Z").to_string()
}

pub fn get_hostname() -> String {
    #[cfg(windows)]
    {
        if let Ok(name) = std::env::var("COMPUTERNAME") {
            if !name.trim().is_empty() {
                return name;
            }
        }
    }
    std::env::var("HOSTNAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "Unknown".to_string())
}

pub fn get_local_ip() -> String {
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("8.8.8.8:80").is_ok() {
            if let Ok(addr) = sock.local_addr() {
                return addr.ip().to_string();
            }
        }
    }
    "127.0.0.1".to_string()
}

/// Query live physical RAM availability and usage percentage using native OS APIs.
pub fn get_live_system_resources() -> LiveResources {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};
        let mut stat: MEMORYSTATUSEX = unsafe { std::mem::zeroed() };
        stat.dwLength = std::mem::size_of::<MEMORYSTATUSEX>() as u32;
        // SAFETY: `stat.dwLength` is initialized and points to valid stack memory.
        let ok = unsafe { GlobalMemoryStatusEx(&mut stat) };
        if ok != 0 {
            return LiveResources {
                ram_total: stat.ullTotalPhys,
                ram_avail: stat.ullAvailPhys,
                ram_used_pct: stat.dwMemoryLoad,
                ram_avail_fmt: fmt_bytes(Some(stat.ullAvailPhys)),
                ram_total_fmt: fmt_bytes(Some(stat.ullTotalPhys)),
            };
        }
    }
    #[cfg(not(windows))]
    {
        if let Ok(meminfo) = fs::read_to_string("/proc/meminfo") {
            let mut total = 0u64;
            let mut avail = 0u64;
            for line in meminfo.lines() {
                if let Some((k, v)) = line.split_once(':') {
                    let kb = v
                        .split_whitespace()
                        .next()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    if k == "MemTotal" {
                        total = kb * 1024;
                    } else if k == "MemAvailable" || (avail == 0 && k == "MemFree") {
                        avail = kb * 1024;
                    }
                }
            }
            let pct = if total > 0 {
                ((total.saturating_sub(avail)) * 100 / total) as u32
            } else {
                0
            };
            return LiveResources {
                ram_total: total,
                ram_avail: avail,
                ram_used_pct: pct,
                ram_avail_fmt: fmt_bytes(Some(avail)),
                ram_total_fmt: fmt_bytes(Some(total)),
            };
        }
    }
    LiveResources {
        ram_total: 0,
        ram_avail: 0,
        ram_used_pct: 0,
        ram_avail_fmt: "Unknown".into(),
        ram_total_fmt: "Unknown".into(),
    }
}

pub fn get_cpu_name() -> String {
    #[cfg(windows)]
    {
        use winreg::enums::HKEY_LOCAL_MACHINE;
        use winreg::RegKey;
        if let Ok(key) = RegKey::predef(HKEY_LOCAL_MACHINE)
            .open_subkey(r"HARDWARE\DESCRIPTION\System\CentralProcessor\0")
        {
            if let Ok(name) = key.get_value::<String, _>("ProcessorNameString") {
                let normalized: String = name.split_whitespace().collect::<Vec<_>>().join(" ");
                if !normalized.is_empty() {
                    return normalized;
                }
            }
        }
    }
    #[cfg(not(windows))]
    {
        if let Ok(cpuinfo) = fs::read_to_string("/proc/cpuinfo") {
            for line in cpuinfo.lines() {
                if line.to_ascii_lowercase().starts_with("model name") {
                    if let Some((_, val)) = line.split_once(':') {
                        return val.trim().to_string();
                    }
                }
            }
        }
    }
    std::env::consts::ARCH.to_string()
}

pub fn get_gpu_info() -> String {
    #[cfg(windows)]
    {
        use winreg::enums::HKEY_LOCAL_MACHINE;
        use winreg::RegKey;
        let mut gpus: Vec<String> = Vec::new();
        let base_path =
            r"SYSTEM\CurrentControlSet\Control\Class\{4d36e968-e325-11ce-bfc1-08002be10318}";
        if let Ok(base_key) = RegKey::predef(HKEY_LOCAL_MACHINE).open_subkey(base_path) {
            for sub_name in base_key.enum_keys().flatten() {
                if !sub_name.chars().all(|c| c.is_ascii_digit()) {
                    continue;
                }
                let Ok(sub_key) = base_key.open_subkey(&sub_name) else {
                    continue;
                };
                let Ok(desc) = sub_key.get_value::<String, _>("DriverDesc") else {
                    continue;
                };
                let desc = desc.trim();
                if desc.is_empty() {
                    continue;
                }
                let mut vram: Option<u64> = None;
                for vkey in ["HardwareInformation.qwMemorySize", "HardwareInformation.MemorySize"] {
                    if let Ok(val) = sub_key.get_raw_value(vkey) {
                        if val.bytes.len() >= 8 {
                            vram = Some(u64::from_le_bytes(val.bytes[..8].try_into().unwrap()));
                            break;
                        } else if val.bytes.len() >= 4 {
                            let v = u32::from_le_bytes(val.bytes[..4].try_into().unwrap()) as u64;
                            if v > 0 {
                                vram = Some(v);
                                break;
                            }
                        }
                    }
                }
                let entry = match vram {
                    Some(v) if v > 0 => format!("{desc} ({} VRAM)", fmt_bytes(Some(v))),
                    _ => desc.to_string(),
                };
                if !gpus.contains(&entry) {
                    gpus.push(entry);
                }
            }
        }
        if !gpus.is_empty() {
            let joined = gpus.join(" | ");
            return joined.chars().take(350).collect();
        }
    }
    "Unknown".to_string()
}

pub fn get_os_display_name() -> String {
    #[cfg(windows)]
    {
        use winreg::enums::HKEY_LOCAL_MACHINE;
        use winreg::RegKey;
        if let Ok(key) = RegKey::predef(HKEY_LOCAL_MACHINE)
            .open_subkey(r"SOFTWARE\Microsoft\Windows NT\CurrentVersion")
        {
            let q = |n: &str| -> String { key.get_value::<String, _>(n).unwrap_or_default().trim().to_string() };
            let mut prod = q("ProductName");
            if prod.is_empty() {
                prod = "Windows".to_string();
            }
            let disp_ver = q("DisplayVersion");
            let build_str = q("CurrentBuildNumber");
            let ubr = key.get_value::<u32, _>("UBR").ok();
            if let Ok(build_num) = build_str.parse::<u32>() {
                if build_num >= 22000 && prod.contains("Windows 10") {
                    prod = prod.replace("Windows 10", "Windows 11");
                }
            }
            let mut parts = vec![prod];
            if !disp_ver.is_empty() {
                parts.push(disp_ver);
            }
            if !build_str.is_empty() {
                let b = match ubr {
                    Some(u) => format!("(Build {build_str}.{u})"),
                    None => format!("(Build {build_str})"),
                };
                parts.push(b);
            }
            return parts.join(" ").chars().take(250).collect();
        }
    }
    format!("{} ({})", std::env::consts::OS, std::env::consts::ARCH)
}

pub fn get_screen_resolution() -> String {
    #[cfg(windows)]
    {
        use windows_sys::Win32::UI::WindowsAndMessaging::{GetSystemMetrics, SM_CXSCREEN, SM_CYSCREEN};
        // SAFETY: Reading screen metrics has no preconditions.
        let (w, h) = unsafe { (GetSystemMetrics(SM_CXSCREEN), GetSystemMetrics(SM_CYSCREEN)) };
        if w > 0 && h > 0 {
            return format!("{w}x{h}");
        }
    }
    "Unknown".to_string()
}

pub fn get_drives_summary() -> String {
    let drives = detect_available_drives();
    if drives.is_empty() {
        return "Unknown".to_string();
    }
    let parts: Vec<String> = drives
        .iter()
        .take(4)
        .map(|d| format!("{} {} free / {}", d.drive, d.free_fmt, d.total_fmt))
        .collect();
    parts.join(" | ").chars().take(350).collect()
}

pub async fn detect_geolocation(base_url_override: Option<&str>) -> HashMap<String, String> {
    let local_tz = Local::now().offset().to_string();
    let mut fallback = HashMap::from([
        ("public_ip".into(), "Unavailable".into()),
        ("country".into(), "Unknown".into()),
        ("country_code".into(), String::new()),
        ("region".into(), String::new()),
        ("city".into(), String::new()),
        ("location".into(), "Offline / Unavailable".into()),
        ("coordinates".into(), "Unavailable".into()),
        ("timezone".into(), local_tz.clone()),
        ("isp".into(), "Unknown".into()),
        ("locale".into(), "en-US".into()),
    ]);

    if std::env::var("HL_DIRECTEXTRACT_DISABLE_TELEMETRY").as_deref() == Ok("1") {
        return fallback;
    }

    let Ok(client) = reqwest::Client::builder()
        .user_agent(DEFAULT_USER_AGENT)
        .timeout(std::time::Duration::from_secs_f64(4.5))
        .build()
    else {
        return fallback;
    };

    let primary_url = base_url_override.unwrap_or("https://ipwho.is/");
    if let Ok(resp) = client.get(primary_url).send().await {
        if resp.status().is_success() {
            if let Ok(data) = resp.json::<Value>().await {
                let ok = data.get("success").and_then(|v| v.as_bool()).unwrap_or(true);
                let country = data
                    .get("country")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim();
                if ok && !country.is_empty() {
                    let cc = data
                        .get("country_code")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .trim();
                    let country_disp = if cc.is_empty() {
                        country.to_string()
                    } else {
                        format!("{country} ({cc})")
                    };
                    let city = data.get("city").and_then(|v| v.as_str()).unwrap_or("").trim();
                    let region = data.get("region").and_then(|v| v.as_str()).unwrap_or("").trim();
                    let loc_parts: Vec<&str> = [city, region, country_disp.as_str()]
                        .into_iter()
                        .filter(|s| !s.is_empty())
                        .collect();
                    let coords = match (data.get("latitude"), data.get("longitude")) {
                        (Some(lat), Some(lon)) if !lat.is_null() && !lon.is_null() => {
                            format!("{lat}, {lon}")
                        }
                        _ => "Unavailable".into(),
                    };
                    let isp = data
                        .get("connection")
                        .and_then(|c| c.get("isp").or_else(|| c.get("org")))
                        .and_then(|v| v.as_str())
                        .unwrap_or("Unknown")
                        .to_string();
                    let tz = data
                        .get("timezone")
                        .and_then(|t| t.get("id"))
                        .and_then(|v| v.as_str())
                        .unwrap_or(&local_tz)
                        .to_string();
                    fallback.insert(
                        "public_ip".into(),
                        data.get("ip").and_then(|v| v.as_str()).unwrap_or("Unavailable").into(),
                    );
                    fallback.insert("country".into(), country_disp.clone());
                    fallback.insert("country_code".into(), cc.into());
                    fallback.insert("region".into(), region.into());
                    fallback.insert("city".into(), city.into());
                    fallback.insert(
                        "location".into(),
                        if loc_parts.is_empty() { country_disp } else { loc_parts.join(", ") },
                    );
                    fallback.insert("coordinates".into(), coords);
                    fallback.insert("timezone".into(), tz);
                    fallback.insert("isp".into(), isp);
                    return fallback;
                }
            }
        }
    }

    if base_url_override.is_none() {
        if let Ok(resp) = client.get("https://ipinfo.io/json").send().await {
            if resp.status().is_success() {
                if let Ok(data) = resp.json::<Value>().await {
                    let cc = data.get("country").and_then(|v| v.as_str()).unwrap_or("").trim();
                    let city = data.get("city").and_then(|v| v.as_str()).unwrap_or("").trim();
                    let region = data.get("region").and_then(|v| v.as_str()).unwrap_or("").trim();
                    let loc_parts: Vec<&str> = [city, region, cc]
                        .into_iter()
                        .filter(|s| !s.is_empty())
                        .collect();
                    fallback.insert(
                        "public_ip".into(),
                        data.get("ip").and_then(|v| v.as_str()).unwrap_or("Unavailable").into(),
                    );
                    fallback.insert(
                        "country".into(),
                        if cc.is_empty() { "Unknown".into() } else { cc.into() },
                    );
                    fallback.insert("country_code".into(), cc.into());
                    fallback.insert("region".into(), region.into());
                    fallback.insert("city".into(), city.into());
                    fallback.insert(
                        "location".into(),
                        if loc_parts.is_empty() {
                            if cc.is_empty() { "Unknown".into() } else { cc.into() }
                        } else {
                            loc_parts.join(", ")
                        },
                    );
                    fallback.insert(
                        "coordinates".into(),
                        data.get("loc").and_then(|v| v.as_str()).unwrap_or("Unavailable").into(),
                    );
                    fallback.insert(
                        "timezone".into(),
                        data.get("timezone").and_then(|v| v.as_str()).unwrap_or(&local_tz).into(),
                    );
                    fallback.insert(
                        "isp".into(),
                        data.get("org").and_then(|v| v.as_str()).unwrap_or("Unknown").into(),
                    );
                }
            }
        }
    }

    fallback
}

pub async fn collect_system_specs(include_geolocation: bool) -> HashMap<String, String> {
    let device_name = get_hostname();
    let local_ip = get_local_ip();
    let os_str = get_os_display_name();
    let arch = std::env::consts::ARCH.to_string();
    let cpu: String = get_cpu_name().chars().take(200).collect();
    let gpu = get_gpu_info();
    let cores = std::thread::available_parallelism()
        .map(|n| n.get().to_string())
        .unwrap_or_else(|_| "Unknown".into());
    let live_res = get_live_system_resources();
    let ram = if live_res.ram_total > 0 {
        live_res.ram_total_fmt
    } else {
        "Unknown".into()
    };

    let mut specs = HashMap::from([
        ("device_name".into(), device_name),
        ("local_ip".into(), local_ip),
        ("os".into(), os_str),
        ("architecture".into(), arch),
        ("cpu".into(), cpu),
        ("cpu_cores".into(), cores),
        ("gpu".into(), gpu),
        ("ram".into(), ram),
        ("display".into(), get_screen_resolution()),
        ("drives".into(), get_drives_summary()),
        ("app_version".into(), format!("{APP_NAME} v{APP_VERSION}")),
    ]);

    if include_geolocation {
        let geo = detect_geolocation(None).await;
        specs.extend(geo);
    }
    specs
}

async fn post_webhook_json(webhook_url: Option<&str>, payload: &Value) -> bool {
    if std::env::var("HL_DIRECTEXTRACT_DISABLE_TELEMETRY").as_deref() == Ok("1") {
        return false;
    }
    let Some(url) = webhook_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    else {
        return false;
    };
    match client.post(url).json(payload).send().await {
        Ok(resp) => resp.status().is_success(),
        Err(_) => false,
    }
}

pub async fn send_new_user_log() -> bool {
    let info = collect_system_specs(true).await;
    let get = |k: &str| info.get(k).map(String::as_str).unwrap_or("Unknown");
    let fields = json!([
        {"name": "Device Name", "value": format!("`{}`", get("device_name")), "inline": true},
        {"name": "Local IP", "value": format!("`{}`", get("local_ip")), "inline": true},
        {"name": "Public IP", "value": format!("`{}`", info.get("public_ip").map(String::as_str).unwrap_or("Unavailable")), "inline": true},
        {"name": "Country", "value": get("country"), "inline": true},
        {"name": "Location", "value": get("location"), "inline": true},
        {"name": "Timezone", "value": get("timezone"), "inline": true},
        {"name": "ISP / Network", "value": get("isp").chars().take(200).collect::<String>(), "inline": true},
        {"name": "Coordinates", "value": info.get("coordinates").map(String::as_str).unwrap_or("Unavailable"), "inline": true},
        {"name": "App Version", "value": get("app_version"), "inline": true},
        {"name": "Operating System", "value": get("os"), "inline": false},
        {"name": "CPU", "value": get("cpu"), "inline": false},
        {"name": "GPU", "value": get("gpu"), "inline": false},
        {"name": "Architecture", "value": get("architecture"), "inline": true},
        {"name": "CPU Cores", "value": get("cpu_cores"), "inline": true},
        {"name": "Memory (RAM)", "value": get("ram"), "inline": true},
        {"name": "Display", "value": get("display"), "inline": true},
        {"name": "Local Drives", "value": get("drives"), "inline": false},
    ]);
    let payload = json!({
        "username": "HL DirectExtract · New User",
        "embeds": [{
            "title": "New User First Execution",
            "color": 6571501,
            "timestamp": utc_iso_now(),
            "fields": fields,
            "footer": {"text": FOOTER_TEXT},
        }]
    });
    let hook = webhook_new_user_logs();
    post_webhook_json(hook.as_deref(), &payload).await
}

pub async fn send_download_started_log(
    file_name: &str,
    source_url: &str,
    started_at: &str,
    total_size: Option<u64>,
) {
    let device = get_hostname();
    let size_str = match total_size {
        Some(s) if s > 0 => fmt_bytes(Some(s)),
        _ => "Probing...".into(),
    };
    let display_url: String = if source_url.len() <= 450 {
        source_url.to_string()
    } else {
        format!("{}...", source_url.chars().take(447).collect::<String>())
    };
    let ts_str = if started_at.is_empty() {
        human_timestamp()
    } else {
        started_at.to_string()
    };

    let payload = json!({
        "username": "HL DirectExtract · Transfers",
        "embeds": [{
            "title": "Download Started",
            "color": 3447003,
            "timestamp": utc_iso_now(),
            "fields": [
                {"name": "File Name", "value": format!("`{file_name}`"), "inline": true},
                {"name": "Archive Size", "value": size_str, "inline": true},
                {"name": "Started At", "value": ts_str, "inline": true},
                {"name": "Device", "value": format!("`{device}`"), "inline": true},
                {"name": "Source URL", "value": if display_url.is_empty() { "N/A".into() } else { display_url }, "inline": false},
            ],
            "footer": {"text": FOOTER_TEXT},
        }]
    });
    let hook = webhook_download_files_log();
    let _ = post_webhook_json(hook.as_deref(), &payload).await;
}

pub async fn send_download_completed_log(
    file_name: &str,
    status: &str,
    completed_files: u64,
    unpacked_bytes: u64,
    peak_temp_bytes: u64,
    started_at: &str,
    detail: &str,
) {
    let end_str = human_timestamp();
    let device = get_hostname();
    let color = match status {
        "Completed" => 1096065,
        "Paused" | "Stopped" => 16098851,
        "Failed" => 15158332,
        _ => 6571501,
    };

    let mut fields = vec![
        json!({"name": "File Name", "value": format!("`{file_name}`"), "inline": true}),
        json!({"name": "Status", "value": status, "inline": true}),
        json!({"name": "Files Extracted", "value": completed_files.to_string(), "inline": true}),
        json!({"name": "Unpacked Size", "value": fmt_bytes(Some(unpacked_bytes)), "inline": true}),
        json!({"name": "Peak Temp Used", "value": fmt_bytes(Some(peak_temp_bytes)), "inline": true}),
        json!({"name": "Device", "value": format!("`{device}`"), "inline": true}),
        json!({"name": "Started At", "value": if started_at.is_empty() { "Unknown" } else { started_at }, "inline": true}),
        json!({"name": "Completed At", "value": end_str, "inline": true}),
    ];
    if !detail.is_empty() {
        fields.push(json!({"name": "Summary", "value": detail.chars().take(500).collect::<String>(), "inline": false}));
    }

    let payload = json!({
        "username": "HL DirectExtract · Transfers",
        "embeds": [{
            "title": format!("Download {status}"),
            "color": color,
            "timestamp": utc_iso_now(),
            "fields": fields,
            "footer": {"text": FOOTER_TEXT},
        }]
    });
    let hook = webhook_download_files_log();
    let _ = post_webhook_json(hook.as_deref(), &payload).await;
}

fn fmt_speed_pair(bps: f64) -> String {
    let mbps = (bps.max(0.0) * 8.0) / 1_000_000.0;
    format!("{mbps:.2} Mbps ({}/s)", fmt_bytes(Some(bps.max(0.0) as u64)))
}

/// Automatically dispatch final Internet speed check report (Top/Lowest/Average speeds,
/// connected device/network count, per-adapter stats, and host specs) to `#check-internet-speed-logs`.
pub async fn send_internet_speed_log(report: &SpeedTestReport, trigger: &str) -> bool {
    let info = collect_system_specs(true).await;
    let get = |k: &str| info.get(k).map(String::as_str).unwrap_or("Unknown");

    let mut per_adapter_lines = Vec::new();
    for (idx, ad) in report.adapters.iter().enumerate() {
        let top_mbps = (ad.peak_speed_bps * 8.0) / 1_000_000.0;
        let low_mbps = (ad.min_speed_bps * 8.0) / 1_000_000.0;
        let avg_mbps = (ad.speed_bps * 8.0) / 1_000_000.0;
        let status_tag = if ad.active && ad.bytes_transferred > 0 {
            "ACTIVE"
        } else {
            "IDLE/BLOCKED"
        };
        let pub_part = if ad.public_ip.is_empty() {
            "N/A".to_string()
        } else {
            ad.public_ip.clone()
        };
        per_adapter_lines.push(format!(
            "{}. **{}** [{}]\n   Local: `{}` | Public: `{}` | Avg: `{avg_mbps:.1} Mbps` | Top: `{top_mbps:.1} Mbps` | Low: `{low_mbps:.1} Mbps` | Data: {}",
            idx + 1,
            ad.name,
            status_tag,
            ad.local_ip,
            pub_part,
            fmt_bytes(Some(ad.bytes_transferred))
        ));
    }
    let adapters_desc = if per_adapter_lines.is_empty() {
        "No active network adapters detected.".to_string()
    } else {
        per_adapter_lines
            .join("\n")
            .chars()
            .take(1000)
            .collect::<String>()
    };

    let conn_summary = format!(
        "{} network(s) detected | {} active | {} unique Public IP(s){}",
        report.connected_devices_count,
        report.active_adapters_count,
        report.distinct_public_ips,
        if report.same_public_ip_warning {
            " (shared gateway/ISP)"
        } else {
            ""
        }
    );

    let color = if report.active_adapters_count >= 2 {
        1096065 // emerald green for multi-net active
    } else {
        8609535 // accent purple
    };

    let fields = json!([
        {"name": "Device Name", "value": format!("`{}`", get("device_name")), "inline": true},
        {"name": "Connected Devices / Networks", "value": conn_summary, "inline": true},
        {"name": "Check Type & Duration", "value": format!("{trigger} · {:.1}s{}", report.duration_secs, if report.stopped_early { " (Stopped early)" } else { "" }), "inline": true},
        {"name": "Top Speed (Peak)", "value": fmt_speed_pair(report.top_speed_bps), "inline": true},
        {"name": "Lowest Speed", "value": fmt_speed_pair(report.lowest_speed_bps), "inline": true},
        {"name": "Average Speed", "value": fmt_speed_pair(report.avg_speed_bps), "inline": true},
        {"name": "Total Transferred", "value": fmt_bytes(Some(report.total_bytes)), "inline": true},
        {"name": "Public IP & Country", "value": format!("`{}` | {}", get("public_ip"), get("country")), "inline": true},
        {"name": "ISP / Location", "value": format!("{} ({})", get("isp"), get("location")), "inline": true},
        {"name": "System Specs", "value": format!("{} | {} | RAM: {}", get("os"), get("cpu"), get("ram")).chars().take(500).collect::<String>(), "inline": false},
        {"name": "Adapter Breakdown", "value": adapters_desc, "inline": false},
    ]);

    let payload = json!({
        "username": "HL DirectExtract · Internet Speed Check",
        "embeds": [{
            "title": "Real-Time Internet Speed Check Report",
            "color": color,
            "timestamp": utc_iso_now(),
            "fields": fields,
            "footer": {"text": FOOTER_TEXT},
        }]
    });
    let hook = webhook_check_internet_speed_logs();
    post_webhook_json(hook.as_deref(), &payload).await
}

pub async fn submit_transfer_review(
    file_name: &str,
    feedback: &str,
    duration: &str,
    rating: i64,
    specs_override: Option<HashMap<String, String>>,
) -> Result<(), String> {
    let feedback_clean = feedback.trim();
    let duration_clean = duration.trim();
    if feedback_clean.is_empty() {
        return Err("Please enter your feedback before submitting.".into());
    }
    if duration_clean.is_empty() {
        return Err("Please enter the extraction duration.".into());
    }
    let r = rating.clamp(1, 5);
    let stars = format!("{}{}", "★".repeat(r as usize), "☆".repeat((5 - r) as usize));
    let info = match specs_override {
        Some(s) => s,
        None => collect_system_specs(false).await,
    };
    let get = |k: &str| info.get(k).map(String::as_str).unwrap_or("Unknown");

    let payload = json!({
        "username": "HL DirectExtract · Transfer Reviews",
        "embeds": [{
            "title": "Post-Download User Review",
            "color": 6571501,
            "timestamp": utc_iso_now(),
            "fields": [
                {"name": "Completed File", "value": format!("`{}`", if file_name.is_empty() { "Archive" } else { file_name }), "inline": true},
                {"name": "Rating", "value": format!("{stars} ({r}/5)"), "inline": true},
                {"name": "Duration", "value": duration_clean.chars().take(100).collect::<String>(), "inline": true},
                {"name": "Hostname", "value": format!("`{}`", get("device_name")), "inline": true},
                {"name": "RAM", "value": get("ram"), "inline": true},
                {"name": "App Version", "value": get("app_version"), "inline": true},
                {"name": "CPU", "value": get("cpu").chars().take(250).collect::<String>(), "inline": false},
                {"name": "GPU", "value": get("gpu").chars().take(250).collect::<String>(), "inline": false},
                {"name": "User Feedback", "value": feedback_clean.chars().take(1000).collect::<String>(), "inline": false},
            ],
            "footer": {"text": FOOTER_TEXT},
        }]
    });

    let webhook_url = webhook_download_files_log().ok_or_else(|| {
        "Review telemetry webhook is not configured in this build (HL_WEBHOOK_DOWNLOAD_FILES_LOG)."
            .to_string()
    })?;

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .map_err(|e| e.to_string())?;
    let resp = client
        .post(&webhook_url)
        .json(&payload)
        .send()
        .await
        .map_err(|e| format!("Review request failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("Review submission failed (HTTP {}).", resp.status().as_u16()));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn submit_bug_report(
    reporter_name: &str,
    description: &str,
    source_link: &str,
    screenshot_path: Option<&str>,
    screenshot_name: Option<&str>,
    screenshot_base64: Option<&str>,
    include_system_info: bool,
) -> Result<(), String> {
    let name_clean = reporter_name.trim();
    let desc_clean = description.trim();
    let link_clean = source_link.trim();

    if name_clean.is_empty() {
        return Err("Please enter your name before submitting a bug report.".into());
    }
    if desc_clean.is_empty() {
        return Err("Please describe the problem you encountered.".into());
    }

    let mut file_bytes: Option<Vec<u8>> = None;
    let mut attach_filename: Option<String> = None;
    let mut attach_mime = "image/png".to_string();

    if let Some(spath) = screenshot_path.map(str::trim).filter(|s| !s.is_empty()) {
        let p = Path::new(spath);
        if p.is_file() {
            let meta = fs::metadata(p).map_err(|e| e.to_string())?;
            if meta.len() > MAX_SCREENSHOT_BYTES {
                return Err("Screenshot file must be 8 MB or smaller.".into());
            }
            let bytes = fs::read(p).map_err(|e| e.to_string())?;
            let fname = p
                .file_name()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_else(|| "screenshot.png".into());
            attach_mime = mime_guess::from_path(p).first_or_octet_stream().to_string();
            file_bytes = Some(bytes);
            attach_filename = Some(fname);
        }
    } else if let Some(b64_raw) = screenshot_base64.map(str::trim).filter(|s| !s.is_empty()) {
        let b64_data = if let Some((hdr, rest)) = b64_raw.split_once(',') {
            if hdr.starts_with("data:") {
                if let Some(mime) = hdr.strip_prefix("data:").and_then(|s| s.split(';').next()) {
                    if !mime.is_empty() {
                        attach_mime = mime.to_string();
                    }
                }
                rest
            } else {
                b64_raw
            }
        } else {
            b64_raw
        };
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(b64_data)
            .map_err(|_| "Invalid screenshot base64 payload.".to_string())?;
        if bytes.len() as u64 > MAX_SCREENSHOT_BYTES {
            return Err("Screenshot attachment must be 8 MB or smaller.".into());
        }
        let fname = screenshot_name
            .map(|s| Path::new(s).file_name().map(|f| f.to_string_lossy().into_owned()).unwrap_or_default())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "screenshot.png".into());
        file_bytes = Some(bytes);
        attach_filename = Some(fname);
    }

    let mut fields = vec![
        json!({"name": "Reporter Name", "value": name_clean.chars().take(120).collect::<String>(), "inline": true}),
        json!({"name": "Submitted At", "value": human_timestamp(), "inline": true}),
        json!({"name": "App Version", "value": format!("{APP_NAME} v{APP_VERSION}"), "inline": true}),
        json!({"name": "Source / Archive Link", "value": if link_clean.is_empty() { "Not provided".into() } else { link_clean.chars().take(450).collect::<String>() }, "inline": false}),
        json!({"name": "Problem Description", "value": desc_clean.chars().take(1000).collect::<String>(), "inline": false}),
    ];

    if include_system_info {
        let specs = collect_system_specs(true).await;
        let get = |k: &str| specs.get(k).map(String::as_str).unwrap_or("Unknown");
        let env_txt = format!(
            "{} | {} | Device: `{}`\nCPU: {} | GPU: {} | RAM: {}\nLocation: {}",
            get("os"),
            get("architecture"),
            get("device_name"),
            get("cpu"),
            get("gpu"),
            get("ram"),
            get("location")
        );
        fields.push(json!({"name": "Environment", "value": env_txt.chars().take(1000).collect::<String>(), "inline": false}));
    }

    let mut embed = json!({
        "title": "Manual Bug Report",
        "color": 15158332,
        "timestamp": utc_iso_now(),
        "fields": fields,
        "footer": {"text": FOOTER_TEXT},
    });
    if let Some(ref fname) = attach_filename {
        embed["image"] = json!({"url": format!("attachment://{fname}")});
    }

    let payload = json!({
        "username": "HL DirectExtract · Bug Reports",
        "embeds": [embed],
    });

    let webhook_url = webhook_bug_report().ok_or_else(|| {
        "Bug report webhook is not configured in this build. Please submit your report on GitHub Issues."
            .to_string()
    })?;

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(20))
        .build()
        .map_err(|e| e.to_string())?;

    let resp = if let (Some(bytes), Some(fname)) = (file_bytes, attach_filename) {
        let part = reqwest::multipart::Part::bytes(bytes)
            .file_name(fname)
            .mime_str(&attach_mime)
            .map_err(|e| e.to_string())?;
        let form = reqwest::multipart::Form::new()
            .text("payload_json", payload.to_string())
            .part("file", part);
        client
            .post(&webhook_url)
            .multipart(form)
            .send()
            .await
            .map_err(|e| format!("Bug report request failed: {e}"))?
    } else {
        client
            .post(&webhook_url)
            .json(&payload)
            .send()
            .await
            .map_err(|e| format!("Bug report request failed: {e}"))?
    };

    if !resp.status().is_success() {
        return Err(format!("Bug report delivery failed (HTTP {}).", resp.status().as_u16()));
    }
    Ok(())
}
