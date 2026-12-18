//! First-time setup, drive auto-detection, Windows shortcuts, settings, history, and uninstall.

use crate::constants::{APP_NAME, APP_TAGLINE, FIRST_LAUNCH_URLS};
use crate::models::{AppSettings, DriveInfo, HistoryEntry, VolumeInfo};
use crate::utils::{disk_usage, fmt_bytes, volume_device_id};
#[cfg(not(windows))]
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

pub fn default_app_data_dir() -> PathBuf {
    #[cfg(windows)]
    {
        let base = std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| home_dir().join("AppData").join("Local"));
        base.join("HL-DirectExtract")
    }
    #[cfg(not(windows))]
    {
        home_dir().join(".config").join("hl-directextract")
    }
}

pub fn home_dir() -> PathBuf {
    #[cfg(windows)]
    {
        std::env::var_os("USERPROFILE")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(r"C:\Users\Public"))
    }
    #[cfg(not(windows))]
    {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/tmp"))
    }
}

fn get_system_drive() -> String {
    #[cfg(windows)]
    {
        if let Ok(sd) = std::env::var("SystemDrive") {
            return sd.to_ascii_uppercase();
        }
        if let Ok(sr) = std::env::var("SystemRoot") {
            if let Some((drv, _)) = sr.split_once('\\') {
                return drv.to_ascii_uppercase();
            }
        }
        "C:".to_string()
    }
    #[cfg(not(windows))]
    {
        "/".to_string()
    }
}

fn is_root_writable(root: &Path) -> bool {
    let probe = root.join(".hl_directextract_probe");
    if probe.exists() {
        return true;
    }
    match fs::create_dir(&probe) {
        Ok(()) => {
            let _ = fs::remove_dir(&probe);
            true
        }
        Err(_) => false,
    }
}

/// Detect local fixed & removable drives with live capacity and volume metrics.
pub fn detect_available_drives() -> Vec<DriveInfo> {
    let mut drives = Vec::new();
    let sys_drive = get_system_drive();

    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{GetDriveTypeW, GetLogicalDrives};

        // SAFETY: Querying system logical drive bitmask has no preconditions.
        let bitmask = unsafe { GetLogicalDrives() };
        for idx in 0..26u32 {
            if (bitmask & (1 << idx)) == 0 {
                continue;
            }
            let letter = (b'A' + idx as u8) as char;
            let root_str = format!("{letter}:\\");
            let wide: Vec<u16> = Path::new(&root_str)
                .as_os_str()
                .encode_wide()
                .chain(std::iter::once(0))
                .collect();
            // SAFETY: `wide` is NUL-terminated UTF-16.
            let drive_type = unsafe { GetDriveTypeW(wide.as_ptr()) };
            // 3 = DRIVE_FIXED, 2 = DRIVE_REMOVABLE
            if drive_type != 2 && drive_type != 3 {
                continue;
            }
            let root_path = Path::new(&root_str);
            let Some((free, total)) = disk_usage(root_path) else {
                continue;
            };
            if total == 0 {
                continue;
            }
            let dev = volume_device_id(root_path).unwrap_or(0);
            let label = format!("{letter}:");
            let used_pct = (((total.saturating_sub(free)) as f64 * 100.0 / total as f64)
                .clamp(0.0, 100.0)
                * 10.0)
                .round()
                / 10.0;
            drives.push(DriveInfo {
                drive: label.clone(),
                root: root_str,
                free,
                total,
                free_fmt: fmt_bytes(Some(free)),
                total_fmt: fmt_bytes(Some(total)),
                used_pct,
                device: dev,
                is_fixed: drive_type == 3,
                is_system: label.eq_ignore_ascii_case(&sys_drive),
            });
        }
    }

    #[cfg(not(windows))]
    {
        let mut seen = HashSet::new();
        let mut candidates = vec![PathBuf::from("/"), home_dir()];
        for parent in ["/mnt", "/media", "/Volumes"] {
            if let Ok(entries) = fs::read_dir(parent) {
                for entry in entries.flatten() {
                    if entry.path().is_dir() {
                        candidates.push(entry.path());
                    }
                }
            }
        }
        for path in candidates {
            let Some(dev) = volume_device_id(&path) else {
                continue;
            };
            if !seen.insert(dev) {
                continue;
            }
            let (free, total) = disk_usage(&path).unwrap_or((100 * 1024 * 1024 * 1024, 500 * 1024 * 1024 * 1024));
            let s = path.to_string_lossy().into_owned();
            drives.push(DriveInfo {
                drive: s.clone(),
                root: s.clone(),
                free,
                total,
                free_fmt: fmt_bytes(Some(free)),
                total_fmt: fmt_bytes(Some(total)),
                used_pct: 50.0,
                device: dev,
                is_fixed: true,
                is_system: s == "/",
            });
        }
    }

    drives.sort_by(|a, b| {
        b.is_fixed
            .cmp(&a.is_fixed)
            .then((!b.is_system).cmp(&(!a.is_system)))
            .then(b.free.cmp(&a.free))
    });
    drives
}

fn split_drive_prefix(p: &str) -> String {
    if p.len() >= 2 && p.as_bytes()[1] == b':' {
        p[..2].to_ascii_uppercase()
    } else {
        String::new()
    }
}

pub fn suggested_path_for_drive(drive_root: &str, role: &str) -> String {
    let folder_name = if role == "out" {
        "HL-DirectExtract"
    } else {
        "HL-DirectExtract-Temp"
    };

    if cfg!(windows) {
        let drv = split_drive_prefix(drive_root);
        let sys_drive = get_system_drive();
        if !drv.is_empty() && drv == sys_drive {
            if role == "out" {
                return home_dir()
                    .join("Downloads")
                    .join(folder_name)
                    .to_string_lossy()
                    .into_owned();
            }
            return default_app_data_dir()
                .join("ResumeState")
                .to_string_lossy()
                .into_owned();
        }
        let root_str = if !drv.is_empty() {
            format!("{drv}\\")
        } else {
            drive_root.to_string()
        };
        let root_path = Path::new(&root_str);
        if is_root_writable(root_path) {
            return root_path.join(folder_name).to_string_lossy().into_owned();
        }
        return home_dir()
            .join("Downloads")
            .join(folder_name)
            .to_string_lossy()
            .into_owned();
    }

    if drive_root == "/" {
        if role == "out" {
            home_dir()
                .join("Downloads")
                .join(folder_name)
                .to_string_lossy()
                .into_owned()
        } else {
            home_dir()
                .join(".cache")
                .join("hl-directextract")
                .to_string_lossy()
                .into_owned()
        }
    } else {
        Path::new(drive_root)
            .join(folder_name)
            .to_string_lossy()
            .into_owned()
    }
}

pub fn resolve_optimal_default_paths(drives_opt: Option<&[DriveInfo]>) -> (String, String) {
    let detected;
    let avail = match drives_opt {
        Some(d) => d,
        None => {
            detected = detect_available_drives();
            &detected
        }
    };
    let fixed: Vec<&DriveInfo> = avail.iter().filter(|d| d.is_fixed).collect();
    let pool: Vec<&DriveInfo> = if fixed.is_empty() {
        avail.iter().collect()
    } else {
        fixed
    };

    if pool.is_empty() {
        let fb_out = home_dir().join("Downloads").join("HL-DirectExtract");
        let fb_state = if cfg!(windows) {
            default_app_data_dir().join("ResumeState")
        } else {
            home_dir().join(".cache").join("hl-directextract")
        };
        return (
            fb_out.to_string_lossy().into_owned(),
            fb_state.to_string_lossy().into_owned(),
        );
    }

    let primary = pool[0];
    let out_dir = suggested_path_for_drive(&primary.root, "out");
    let min_isolated_free: u64 = 4 * 1024 * 1024 * 1024;
    let secondary = pool
        .iter()
        .skip(1)
        .find(|d| d.device != primary.device && d.free >= min_isolated_free)
        .or_else(|| {
            pool.get(1)
                .filter(|d| d.device != primary.device && d.free >= 1024 * 1024 * 1024)
        });

    let state_dir = if let Some(sec) = secondary {
        suggested_path_for_drive(&sec.root, "state")
    } else {
        suggested_path_for_drive(&primary.root, "state")
    };
    (out_dir, state_dir)
}

pub fn settings_file_path(app_data_dir: Option<&Path>) -> PathBuf {
    let base = app_data_dir
        .map(PathBuf::from)
        .unwrap_or_else(default_app_data_dir);
    base.join("settings.json")
}

pub fn history_file_path(app_data_dir: Option<&Path>) -> PathBuf {
    let base = app_data_dir
        .map(PathBuf::from)
        .unwrap_or_else(default_app_data_dir);
    base.join("history.json")
}

pub fn ensure_settings_paths(settings: &mut AppSettings) {
    if settings.default_out_dir.is_empty() || settings.default_state_dir.is_empty() {
        let (opt_out, opt_state) = resolve_optimal_default_paths(None);
        if settings.default_out_dir.is_empty() {
            settings.default_out_dir = opt_out;
        }
        if settings.default_state_dir.is_empty() {
            settings.default_state_dir = opt_state;
        }
    }
}

pub fn get_volume_info(path_str: &str) -> Option<VolumeInfo> {
    if path_str.trim().is_empty() {
        return None;
    }
    if path_str.starts_with("\\\\") || path_str.starts_with("//") {
        return None;
    }
    let path = Path::new(path_str);
    let mut cur = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().ok()?.join(path)
    };
    while !cur.exists() {
        match cur.parent() {
            Some(p) if !p.as_os_str().is_empty() => cur = p.to_path_buf(),
            _ => return None,
        }
    }
    if !cur.is_dir() {
        return None;
    }
    let (free, total) = disk_usage(&cur)?;
    let dev = volume_device_id(&cur)?;
    let drv = split_drive_prefix(&cur.to_string_lossy());
    Some(VolumeInfo {
        free,
        total,
        device: dev,
        drive: if drv.is_empty() { "/".to_string() } else { drv },
        exists: path.is_dir(),
    })
}

pub fn load_settings(app_data_dir: Option<&Path>) -> AppSettings {
    let path = settings_file_path(app_data_dir);
    let mut settings = if path.is_file() {
        fs::read_to_string(&path)
            .ok()
            .and_then(|txt| serde_json::from_str::<AppSettings>(&txt).ok())
            .unwrap_or_default()
    } else {
        AppSettings::default()
    };
    ensure_settings_paths(&mut settings);
    if get_volume_info(&settings.default_out_dir).is_none()
        || get_volume_info(&settings.default_state_dir).is_none()
    {
        let (opt_out, opt_state) = resolve_optimal_default_paths(None);
        if get_volume_info(&settings.default_out_dir).is_none() {
            settings.default_out_dir = opt_out;
        }
        if get_volume_info(&settings.default_state_dir).is_none() {
            settings.default_state_dir = opt_state;
        }
    }
    settings
}

pub fn save_settings(settings: &AppSettings, app_data_dir: Option<&Path>) -> Result<PathBuf, String> {
    let path = settings_file_path(app_data_dir);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed creating settings dir: {e}"))?;
    }
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    let data = serde_json::to_vec_pretty(settings)
        .map_err(|e| format!("Failed serializing settings: {e}"))?;
    {
        let mut f = File::create(&tmp).map_err(|e| format!("Failed writing temp settings: {e}"))?;
        f.write_all(&data)
            .and_then(|()| f.flush())
            .and_then(|()| f.sync_all())
            .map_err(|e| format!("Failed syncing settings: {e}"))?;
    }
    fs::rename(&tmp, &path).map_err(|e| format!("Failed replacing settings file: {e}"))?;
    Ok(path)
}

pub fn load_history(app_data_dir: Option<&Path>) -> Vec<HistoryEntry> {
    let path = history_file_path(app_data_dir);
    if !path.is_file() {
        return Vec::new();
    }
    fs::read_to_string(&path)
        .ok()
        .and_then(|txt| serde_json::from_str::<Vec<HistoryEntry>>(&txt).ok())
        .unwrap_or_default()
}

pub fn save_history(entries: &[HistoryEntry], app_data_dir: Option<&Path>) -> Result<(), String> {
    let path = history_file_path(app_data_dir);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed creating history dir: {e}"))?;
    }
    let trimmed = &entries[..entries.len().min(100)];
    let data = serde_json::to_vec_pretty(trimmed)
        .map_err(|e| format!("Failed serializing history: {e}"))?;
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    {
        let mut f = File::create(&tmp).map_err(|e| format!("Failed writing history tmp: {e}"))?;
        f.write_all(&data)
            .and_then(|()| f.flush())
            .and_then(|()| f.sync_all())
            .map_err(|e| format!("Failed syncing history: {e}"))?;
    }
    fs::rename(&tmp, &path).map_err(|e| format!("Failed replacing history file: {e}"))?;
    Ok(())
}

/// Open a URL or local folder in the user's OS default browser / file explorer.
pub fn open_shell_target(target: &str) -> Result<(), String> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::UI::Shell::ShellExecuteW;
        use windows_sys::Win32::UI::WindowsAndMessaging::SW_SHOWNORMAL;

        let op: Vec<u16> = "open\0".encode_utf16().collect();
        let tgt: Vec<u16> = std::ffi::OsStr::new(target)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        // SAFETY: Both strings are valid NUL-terminated UTF-16 buffers.
        let rc = unsafe {
            ShellExecuteW(
                std::ptr::null_mut(),
                op.as_ptr(),
                tgt.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                SW_SHOWNORMAL,
            )
        };
        if (rc as isize) <= 32 {
            return Err(format!("ShellExecuteW failed with code {}", rc as isize));
        }
        Ok(())
    }
    #[cfg(not(windows))]
    {
        let cmd = if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-open"
        };
        Command::new(cmd)
            .arg(target)
            .spawn()
            .map(|_| ())
            .map_err(|e| format!("Failed launching {cmd}: {e}"))
    }
}

/// Open community Discord & GitHub repo URLs once on the first non-hidden GUI launch.
pub fn open_first_launch_links<F>(
    settings: &mut AppSettings,
    app_data_dir: Option<&Path>,
    start_hidden: bool,
    mut open_fn: Option<F>,
) -> Vec<String>
where
    F: FnMut(&str) -> bool,
{
    if start_hidden || settings.first_launch_links_opened {
        return Vec::new();
    }
    settings.first_launch_links_opened = true;
    let _ = save_settings(settings, app_data_dir);

    let mut opened = Vec::new();
    for url in FIRST_LAUNCH_URLS {
        let ok = if let Some(ref mut cb) = open_fn {
            cb(url)
        } else {
            open_shell_target(url).is_ok()
        };
        if ok {
            opened.push(url.to_string());
        }
    }
    opened
}

#[cfg(windows)]
const RUN_KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";

pub fn set_windows_startup(enabled: bool) {
    #[cfg(windows)]
    {
        use winreg::enums::HKEY_CURRENT_USER;
        use winreg::RegKey;
        if let Ok((key, _)) = RegKey::predef(HKEY_CURRENT_USER).create_subkey(RUN_KEY) {
            if enabled {
                if let Ok(exe) = std::env::current_exe() {
                    let cmd = format!("\"{}\" --startup", exe.display());
                    let _ = key.set_value(APP_NAME, &cmd);
                }
            } else {
                let _ = key.delete_value(APP_NAME);
            }
        }
    }
    #[cfg(not(windows))]
    let _ = enabled;
}

pub fn get_windows_startup() -> bool {
    #[cfg(windows)]
    {
        use winreg::enums::HKEY_CURRENT_USER;
        use winreg::RegKey;
        if let Ok(key) = RegKey::predef(HKEY_CURRENT_USER).open_subkey(RUN_KEY) {
            if let Ok(val) = key.get_value::<String, _>(APP_NAME) {
                return !val.trim().is_empty();
            }
        }
        false
    }
    #[cfg(not(windows))]
    {
        false
    }
}

pub fn resolve_icon_path() -> String {
    let mut bases = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            bases.push(dir.to_path_buf());
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        bases.push(cwd);
    }
    for base in bases {
        let candidate = base.join("assets").join("icon.ico");
        if candidate.is_file() {
            return candidate.to_string_lossy().into_owned();
        }
    }
    std::env::current_exe()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default()
}

pub fn get_desktop_dir() -> PathBuf {
    #[cfg(windows)]
    {
        home_dir().join("Desktop")
    }
    #[cfg(not(windows))]
    {
        home_dir().join("Desktop")
    }
}

pub fn get_start_menu_programs_dir() -> PathBuf {
    #[cfg(windows)]
    {
        let appdata = std::env::var_os("APPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| home_dir().join("AppData").join("Roaming"));
        appdata
            .join("Microsoft")
            .join("Windows")
            .join("Start Menu")
            .join("Programs")
    }
    #[cfg(not(windows))]
    {
        home_dir().join(".local").join("share").join("applications")
    }
}

pub fn get_desktop_shortcut_path(desktop_dir: Option<&Path>) -> PathBuf {
    desktop_dir
        .map(PathBuf::from)
        .unwrap_or_else(get_desktop_dir)
        .join(format!("{APP_NAME}.lnk"))
}

pub fn get_start_menu_app_dir(programs_dir: Option<&Path>) -> PathBuf {
    programs_dir
        .map(PathBuf::from)
        .unwrap_or_else(get_start_menu_programs_dir)
        .join(APP_NAME)
}

pub fn get_start_menu_shortcut_path(programs_dir: Option<&Path>) -> PathBuf {
    get_start_menu_app_dir(programs_dir).join(format!("{APP_NAME}.lnk"))
}

pub fn get_uninstall_shortcut_path(programs_dir: Option<&Path>) -> PathBuf {
    get_start_menu_app_dir(programs_dir).join("Uninstall HL DirectExtract.lnk")
}

pub fn shortcuts_status(desktop_dir: Option<&Path>, programs_dir: Option<&Path>) -> (bool, bool) {
    (
        get_desktop_shortcut_path(desktop_dir).is_file(),
        get_start_menu_shortcut_path(programs_dir).is_file(),
    )
}

fn ps_escape(val: &str) -> String {
    val.replace('\'', "''")
}

pub fn create_windows_shortcut(
    lnk_path: &Path,
    target_path: &str,
    arguments: &str,
    working_dir: &str,
    icon_path: &str,
    description: &str,
) -> Result<(), String> {
    if !cfg!(windows) {
        return Err("Windows .lnk shortcuts are only supported on Windows.".into());
    }
    if let Some(parent) = lnk_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed creating shortcut dir: {e}"))?;
    }
    let desc_trim: String = description.chars().take(255).collect();
    let script = format!(
        "$ws = New-Object -ComObject WScript.Shell; \
         $s = $ws.CreateShortcut('{}'); \
         $s.TargetPath = '{}'; \
         $s.Arguments = '{}'; \
         $s.WorkingDirectory = '{}'; \
         $s.IconLocation = '{}'; \
         $s.Description = '{}'; \
         $s.Save()",
        ps_escape(&lnk_path.to_string_lossy()),
        ps_escape(target_path),
        ps_escape(arguments),
        ps_escape(working_dir),
        ps_escape(icon_path),
        ps_escape(&desc_trim),
    );
    let mut cmd = Command::new("powershell");
    cmd.args(["-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", &script]);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000);
    }
    let out = cmd
        .output()
        .map_err(|e| format!("Failed running PowerShell shortcut script: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "Shortcut creation failed: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(())
}

pub fn create_desktop_shortcut(desktop_dir: Option<&Path>) -> Result<PathBuf, String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let cwd = exe
        .parent()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let icon = resolve_icon_path();
    let lnk = get_desktop_shortcut_path(desktop_dir);
    create_windows_shortcut(
        &lnk,
        &exe.to_string_lossy(),
        "",
        &cwd,
        &icon,
        APP_TAGLINE,
    )?;
    Ok(lnk)
}

pub fn create_start_menu_shortcuts(programs_dir: Option<&Path>) -> Result<(PathBuf, PathBuf), String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let cwd = exe
        .parent()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let icon = resolve_icon_path();
    let app_lnk = get_start_menu_shortcut_path(programs_dir);
    create_windows_shortcut(
        &app_lnk,
        &exe.to_string_lossy(),
        "",
        &cwd,
        &icon,
        APP_TAGLINE,
    )?;
    let uninst_lnk = get_uninstall_shortcut_path(programs_dir);
    create_windows_shortcut(
        &uninst_lnk,
        &exe.to_string_lossy(),
        "--uninstall",
        &cwd,
        &icon,
        &format!("Uninstall {APP_NAME}"),
    )?;
    Ok((app_lnk, uninst_lnk))
}

pub fn remove_desktop_shortcut(desktop_dir: Option<&Path>) -> bool {
    let lnk = get_desktop_shortcut_path(desktop_dir);
    if lnk.is_file() && fs::remove_file(&lnk).is_ok() {
        return true;
    }
    false
}

pub fn remove_start_menu_shortcuts(programs_dir: Option<&Path>) -> bool {
    let dir = get_start_menu_app_dir(programs_dir);
    if dir.is_dir() {
        let _ = fs::remove_dir_all(&dir);
        return true;
    }
    false
}

pub fn find_inno_uninstaller() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    let candidate = exe.parent()?.join("unins000.exe");
    if candidate.is_file() {
        Some(candidate)
    } else {
        None
    }
}

#[derive(Debug, Default)]
pub struct UninstallReport {
    pub removed_items: Vec<String>,
    pub launched_inno_uninstaller: bool,
    pub scheduled_self_delete: bool,
}

#[allow(clippy::too_many_arguments)]
pub fn perform_uninstall(
    remove_shortcuts: bool,
    remove_app_data: bool,
    remove_state_cache: bool,
    remove_self_exe: bool,
    desktop_dir: Option<&Path>,
    programs_dir: Option<&Path>,
    app_data_dir: Option<&Path>,
    state_dir: Option<&Path>,
) -> UninstallReport {
    let mut report = UninstallReport::default();

    if remove_shortcuts {
        if remove_desktop_shortcut(desktop_dir) {
            report.removed_items.push(format!(
                "Desktop shortcut: {}",
                get_desktop_shortcut_path(desktop_dir).display()
            ));
        }
        if remove_start_menu_shortcuts(programs_dir) {
            report.removed_items.push(format!(
                "Start Menu folder: {}",
                get_start_menu_app_dir(programs_dir).display()
            ));
        }
        if cfg!(windows) && get_windows_startup() {
            set_windows_startup(false);
            report
                .removed_items
                .push("Windows startup registration".into());
        }
    }

    if remove_state_cache {
        let sdir = state_dir
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(resolve_optimal_default_paths(None).1));
        if sdir.is_dir() {
            let _ = fs::remove_dir_all(&sdir);
            report
                .removed_items
                .push(format!("Resume/Temp cache: {}", sdir.display()));
        }
    }

    if remove_app_data {
        let adir = app_data_dir
            .map(PathBuf::from)
            .unwrap_or_else(default_app_data_dir);
        if adir.is_dir() {
            let _ = fs::remove_dir_all(&adir);
            report
                .removed_items
                .push(format!("App configuration & logs: {}", adir.display()));
        }
    }

    if remove_self_exe && cfg!(windows) {
        if let Some(inno) = find_inno_uninstaller() {
            if Command::new(inno).spawn().is_ok() {
                report.launched_inno_uninstaller = true;
            }
        } else if let Ok(exe) = std::env::current_exe() {
            let temp_cmd = std::env::temp_dir().join("hl_directextract_cleanup.cmd");
            let exe_s = exe.to_string_lossy();
            let script = format!(
                "@echo off\r\nping 127.0.0.1 -n 3 >nul\r\ndel /f /q \"{exe_s}\" >nul 2>&1\r\ndel /f /q \"%~f0\" >nul 2>&1\r\n"
            );
            if fs::write(&temp_cmd, script).is_ok() {
                let mut c = Command::new("cmd");
                c.args(["/c", &temp_cmd.to_string_lossy()]);
                #[cfg(windows)]
                {
                    use std::os::windows::process::CommandExt;
                    c.creation_flags(0x0800_0000);
                }
                if c.spawn().is_ok() {
                    report.scheduled_self_delete = true;
                }
            }
        }
    }

    report
}
