//! GitHub Releases update checker, SHA-256 verifier, and Windows auto-installer.

use crate::constants::{APP_VERSION, DEFAULT_USER_AGENT, REPO_URL};
use crate::http_stream::build_http_client;
use crate::models::{ReleaseAsset, UpdateInfo};
use crate::setup_manager::{default_app_data_dir, find_inno_uninstaller, open_shell_target};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

pub const GITHUB_REPO_SLUG: &str = "hansrajlabsofficial/HL-DirectExtract-Archive-Tool";
pub const GITHUB_LATEST_RELEASE_API: &str =
    "https://api.github.com/repos/hansrajlabsofficial/HL-DirectExtract-Archive-Tool/releases/latest";

/// Parse a semantic version or git tag (e.g. `v1.2.3`) into an integer vector.
pub fn parse_semver(version_str: &str) -> Vec<u64> {
    let cleaned = version_str
        .trim()
        .trim_start_matches(['v', 'V']);
    let pre = cleaned.split('-').next().unwrap_or("");
    let nums: Vec<u64> = pre
        .split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse::<u64>().ok())
        .collect();
    if nums.is_empty() {
        vec![0]
    } else {
        nums
    }
}

pub fn is_newer_version(latest_tag: &str, current_version: &str) -> bool {
    let a = parse_semver(latest_tag);
    let b = parse_semver(current_version);
    let len = a.len().max(b.len());
    for i in 0..len {
        let va = *a.get(i).unwrap_or(&0);
        let vb = *b.get(i).unwrap_or(&0);
        if va > vb {
            return true;
        }
        if va < vb {
            return false;
        }
    }
    false
}

pub fn select_release_asset(assets: &[Value], prefer_installer: bool) -> Option<ReleaseAsset> {
    let mut by_name: std::collections::HashMap<String, &Value> = std::collections::HashMap::new();
    for item in assets {
        if let Some(name) = item.get("name").and_then(|v| v.as_str()) {
            if !name.is_empty() {
                by_name.insert(name.to_ascii_lowercase(), item);
            }
        }
    }

    let order: &[(&str, bool)] = if prefer_installer {
        &[
            ("hl-directextract-archive-tool-setup.exe", true),
            ("hl-directextract-archive-tool.exe", false),
        ]
    } else {
        &[
            ("hl-directextract-archive-tool.exe", false),
            ("hl-directextract-archive-tool-setup.exe", true),
        ]
    };

    let mut chosen: Option<(&Value, bool)> = None;
    for &(name_lower, is_inst) in order {
        if let Some(&item) = by_name.get(name_lower) {
            chosen = Some((item, is_inst));
            break;
        }
    }

    if chosen.is_none() {
        for item in assets {
            if let Some(nm) = item.get("name").and_then(|v| v.as_str()) {
                if nm.to_ascii_lowercase().ends_with(".exe") {
                    chosen = Some((item, nm.to_ascii_lowercase().contains("setup")));
                    break;
                }
            }
        }
    }

    let (chosen_item, is_installer) = chosen?;
    let actual_name = chosen_item.get("name")?.as_str()?.to_string();
    let download_url = chosen_item
        .get("browser_download_url")?
        .as_str()?
        .to_string();
    let size = chosen_item
        .get("size")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let sha_item = by_name.get(&format!("{}.sha256", actual_name.to_ascii_lowercase()));
    let sha256_url = sha_item
        .and_then(|s| s.get("browser_download_url"))
        .and_then(|v| v.as_str())
        .map(String::from);

    Some(ReleaseAsset {
        name: actual_name,
        download_url,
        size,
        sha256_url,
        is_installer,
    })
}

pub async fn check_latest_release(
    current_version: &str,
    proxy_url: Option<&str>,
    api_url_override: Option<&str>,
) -> Result<UpdateInfo, String> {
    let client = build_http_client(proxy_url, 15.0, 15.0)?;
    let api_url = api_url_override.unwrap_or(GITHUB_LATEST_RELEASE_API);
    let resp = client
        .get(api_url)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", DEFAULT_USER_AGENT)
        .send()
        .await
        .map_err(|e| format!("Update check failed: {e}"))?;

    if resp.status().as_u16() == 404 {
        return Ok(UpdateInfo {
            current_version: current_version.to_string(),
            latest_version: current_version.to_string(),
            update_available: false,
            release_url: format!("{REPO_URL}/releases"),
            release_notes: "No published GitHub releases found yet.".into(),
            published_at: String::new(),
            asset: None,
        });
    }
    if !resp.status().is_success() {
        return Err(format!("GitHub API error ({}).", resp.status()));
    }

    let data: Value = resp
        .json()
        .await
        .map_err(|e| format!("Invalid GitHub API response: {e}"))?;
    let tag = data
        .get("tag_name")
        .or_else(|| data.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or(current_version)
        .to_string();
    let newer = is_newer_version(&tag, current_version);
    let inno_installed = find_inno_uninstaller().is_some();
    let assets_slice = data
        .get("assets")
        .and_then(|v| v.as_array())
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let asset = select_release_asset(assets_slice, inno_installed);

    Ok(UpdateInfo {
        current_version: current_version.to_string(),
        latest_version: tag,
        update_available: newer,
        release_url: data
            .get("html_url")
            .and_then(|v| v.as_str())
            .map(String::from)
            .unwrap_or_else(|| format!("{REPO_URL}/releases")),
        release_notes: data
            .get("body")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string(),
        published_at: data
            .get("published_at")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        asset,
    })
}

async fn fetch_expected_sha256(
    client: &reqwest::Client,
    sha_url: &str,
) -> Result<Option<String>, String> {
    let resp = client
        .get(sha_url)
        .header("User-Agent", DEFAULT_USER_AGENT)
        .send()
        .await
        .map_err(|e| format!("Failed downloading SHA-256 checksum: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("Checksum HTTP error {}", resp.status()));
    }
    let text = resp.text().await.map_err(|e| e.to_string())?;
    for tok in text.split(|c: char| !c.is_ascii_hexdigit()) {
        if tok.len() == 64 {
            return Ok(Some(tok.to_ascii_lowercase()));
        }
    }
    Ok(None)
}

pub async fn download_release_asset<F>(
    asset: &ReleaseAsset,
    dest_dir: Option<&Path>,
    proxy_url: Option<&str>,
    mut on_progress: F,
) -> Result<PathBuf, String>
where
    F: FnMut(u64, u64),
{
    let updates_dir = dest_dir
        .map(PathBuf::from)
        .unwrap_or_else(|| default_app_data_dir().join("Updates"));
    fs::create_dir_all(&updates_dir).map_err(|e| e.to_string())?;
    let final_path = updates_dir.join(&asset.name);
    let part_path = updates_dir.join(format!("{}.part", asset.name));

    let client = build_http_client(proxy_url, 20.0, 60.0)?;
    let expected_sha = if let Some(ref sha_url) = asset.sha256_url {
        fetch_expected_sha256(&client, sha_url).await?
    } else {
        None
    };

    let mut resp = client
        .get(&asset.download_url)
        .header("User-Agent", DEFAULT_USER_AGENT)
        .send()
        .await
        .map_err(|e| format!("Update download failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("Update download HTTP error {}", resp.status()));
    }

    let total = resp.content_length().unwrap_or(asset.size);
    let mut downloaded: u64 = 0;
    let mut hasher = Sha256::new();
    let mut file = File::create(&part_path).map_err(|e| e.to_string())?;

    while let Some(chunk) = resp.chunk().await.map_err(|e| e.to_string())? {
        if chunk.is_empty() {
            continue;
        }
        file.write_all(&chunk).map_err(|e| e.to_string())?;
        hasher.update(&chunk);
        downloaded += chunk.len() as u64;
        on_progress(downloaded, total);
    }
    file.flush()
        .and_then(|()| file.sync_all())
        .map_err(|e| e.to_string())?;
    drop(file);

    if let Some(exp) = expected_sha {
        let actual: String = hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        if actual != exp {
            let _ = fs::remove_file(&part_path);
            return Err(format!(
                "SHA-256 verification failed for {}: expected {exp}, got {actual}.",
                asset.name
            ));
        }
    }

    fs::rename(&part_path, &final_path).map_err(|e| e.to_string())?;
    Ok(final_path)
}

pub fn launch_downloaded_update(downloaded_path: &Path, is_installer: bool) -> Result<&'static str, String> {
    if !cfg!(windows) {
        return Err("Automatic binary installation is supported on Windows.".into());
    }
    if is_installer {
        Command::new(downloaded_path)
            .args(["/SILENT", "/CLOSEAPPLICATIONS", "/RESTARTAPPLICATIONS"])
            .spawn()
            .map_err(|e| format!("Failed launching installer: {e}"))?;
        return Ok("installer_launched");
    }

    let current_exe = std::env::current_exe().map_err(|e| e.to_string())?;
    if !current_exe
        .file_name()
        .is_some_and(|n| n.to_string_lossy().to_ascii_lowercase().contains("directextract"))
    {
        if let Some(parent) = downloaded_path.parent() {
            let _ = open_shell_target(&parent.to_string_lossy());
        }
        return Ok("source_folder_opened");
    }

    let pid = std::process::id();
    let script_path = downloaded_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("apply_update.cmd");
    let dl = downloaded_path.to_string_lossy();
    let cur = current_exe.to_string_lossy();
    let script = format!(
        "@echo off\r\nsetlocal\r\n:waitloop\r\n\
         tasklist /FI \"PID eq {pid}\" 2>nul | find \"{pid}\" >nul\r\n\
         if not errorlevel 1 (\r\n  ping 127.0.0.1 -n 2 >nul\r\n  goto waitloop\r\n)\r\n\
         copy /Y \"{dl}\" \"{cur}\" >nul\r\n\
         if errorlevel 1 exit /b 1\r\n\
         start \"\" \"{cur}\"\r\n\
         del /f /q \"{dl}\" >nul 2>&1\r\n\
         del /f /q \"%~f0\" >nul 2>&1\r\n"
    );
    fs::write(&script_path, script).map_err(|e| e.to_string())?;
    let mut cmd = Command::new("cmd");
    cmd.args(["/c", &script_path.to_string_lossy()]);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000);
    }
    cmd.spawn()
        .map_err(|e| format!("Failed launching update swapper: {e}"))?;
    Ok("exe_swap_scheduled")
}

pub fn app_version_default() -> &'static str {
    APP_VERSION
}
