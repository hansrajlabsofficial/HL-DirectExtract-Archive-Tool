//! Crash-resistant atomic JSON resume state persistence and unique per-download temp folders.

use crate::constants::INVALID_PATH_CHARS;
use crate::models::{ArchiveState, FileSample, HistoryEntry};
use crate::utils::{fmt_bytes, safe_remove, safe_target_path};
use chrono::Local;
use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;
use uuid::Uuid;

const WINDOWS_RESERVED_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

fn is_active_status(status: &str) -> bool {
    matches!(
        status,
        "In Progress" | "Connecting" | "Probing" | "Running" | "Queued"
    )
}

fn strip_archive_suffix(mut base: &str) -> String {
    const EXTS: &[&str] = &[".rar", ".zip", ".7z", ".tar", ".gz", ".bz2", ".xz", ".iso"];
    for _ in 0..3 {
        let lower = base.to_ascii_lowercase();
        let mut changed = false;
        for ext in EXTS {
            if lower.ends_with(ext) {
                base = &base[..base.len() - ext.len()];
                changed = true;
                break;
            }
        }
        if !changed {
            // Strip `.part01`, `.part1`, etc.
            if let Some(pos) = lower.rfind(".part") {
                let tail = &lower[pos + 5..];
                if !tail.is_empty() && tail.chars().all(|c| c.is_ascii_digit()) {
                    base = &base[..pos];
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }
    base.to_string()
}

/// Derive a clean Windows-safe folder slug from an archive or game filename.
pub fn derive_game_or_file_slug(filename: &str) -> String {
    let raw_name = filename.trim().replace('\\', "/");
    let base = Path::new(&raw_name)
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    let stripped = strip_archive_suffix(&base);

    let mut cleaned = String::with_capacity(stripped.len());
    let mut prev_space = false;
    for ch in stripped.chars() {
        if INVALID_PATH_CHARS.contains(&ch) || ch == '/' || ch == '\\' || (ch as u32) < 32 {
            cleaned.push('_');
            prev_space = false;
        } else if ch.is_whitespace() {
            if !prev_space {
                cleaned.push(' ');
                prev_space = true;
            }
        } else {
            cleaned.push(ch);
            prev_space = false;
        }
    }

    let mut slug = cleaned.trim_matches([' ', '.', '_']).to_string();
    if slug.chars().count() > 64 {
        slug = slug
            .chars()
            .take(64)
            .collect::<String>()
            .trim_matches([' ', '.', '_'])
            .to_string();
    }

    let upper = slug.to_ascii_uppercase();
    if slug.is_empty() || WINDOWS_RESERVED_NAMES.contains(&upper.as_str()) {
        return "archive".to_string();
    }
    slug
}

/// Atomically create a unique temporary folder named after the file/game inside `base_state_dir`.
/// Never reuses an existing directory.
pub fn allocate_unique_temp_dir(base_state_dir: &Path, filename: &str) -> Result<PathBuf, String> {
    fs::create_dir_all(base_state_dir)
        .map_err(|e| format!("Failed preparing base temp folder: {e}"))?;
    let base_abs = fs::canonicalize(base_state_dir).unwrap_or_else(|_| base_state_dir.to_path_buf());
    let slug = derive_game_or_file_slug(filename);

    for attempt in 0..64 {
        let stamp = Local::now().format("%Y%m%d_%H%M%S");
        let hex_full = Uuid::new_v4().simple().to_string();
        let tok_len = if attempt < 8 { 6 } else { 10 };
        let candidate = base_abs.join(format!("{slug}_{stamp}_{}", &hex_full[..tok_len]));
        match fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(format!("Could not create temp dir {}: {e}", candidate.display())),
        }
    }
    Err(format!(
        "Exhausted unique temp folder allocation under '{}' for '{}'.",
        base_abs.display(),
        filename
    ))
}

pub fn get_saved_offset(state: &ArchiveState) -> u64 {
    if let Some(pending) = &state.in_progress {
        pending.data_offset.saturating_add(pending.synced_data)
    } else {
        state.next_header_offset
    }
}

fn state_progress_key(s: &ArchiveState) -> (u8, u64, u64, u64) {
    (
        u8::from(s.completed),
        get_saved_offset(s),
        s.completed_count,
        s.save_seq,
    )
}

fn read_valid_state_file(path: &Path) -> Option<ArchiveState> {
    if !path.is_file() {
        return None;
    }
    let text = fs::read_to_string(path).ok()?;
    let st: ArchiveState = serde_json::from_str(&text).ok()?;
    if st.archive_id.is_empty() {
        return None;
    }
    Some(st)
}

fn write_atomic_bytes(path: &Path, data: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed creating state parent dir: {e}"))?;
    }
    let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(|e| format!("Failed opening temp state file: {e}"))?;
        f.write_all(data)
            .and_then(|()| f.flush())
            .and_then(|()| f.sync_all())
            .map_err(|e| format!("Failed syncing state file: {e}"))?;
    }

    for attempt in 0..5 {
        match fs::rename(&tmp_path, path) {
            Ok(()) => return Ok(()),
            Err(e) if attempt < 4 => {
                let _ = e;
                thread::sleep(Duration::from_millis(100));
            }
            Err(e) => return Err(format!("Failed replacing state file: {e}")),
        }
    }
    Ok(())
}

fn atomic_save_with_backup(path: &Path, state: &ArchiveState) -> Result<(), String> {
    let bak_path = PathBuf::from(format!("{}.bak", path.display()));
    if let Some(existing) = read_valid_state_file(path) {
        if existing.session_id == state.session_id {
            if let Ok(prev_json) = serde_json::to_vec_pretty(&existing) {
                let _ = write_atomic_bytes(&bak_path, &prev_json);
            }
        } else {
            safe_remove(&bak_path);
        }
    }
    let encoded =
        serde_json::to_vec_pretty(state).map_err(|e| format!("State serialize error: {e}"))?;
    write_atomic_bytes(path, &encoded)
}

fn load_single_location(path: &Path) -> Option<ArchiveState> {
    if let Some(primary) = read_valid_state_file(path) {
        return Some(primary);
    }
    let bak = PathBuf::from(format!("{}.bak", path.display()));
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    for fallback in [bak, tmp] {
        if let Some(recovered) = read_valid_state_file(&fallback) {
            if let Ok(bytes) = serde_json::to_vec_pretty(&recovered) {
                let _ = write_atomic_bytes(path, &bytes);
            }
            return Some(recovered);
        }
    }
    None
}

/// Load resume state JSON, automatically recovering from `.bak`, `.tmp`, or temp-dir mirror after crashes.
pub fn load_state(state_path: &Path, temp_dir: Option<&Path>) -> Option<ArchiveState> {
    let primary = load_single_location(state_path);
    let candidate_temp = temp_dir
        .map(PathBuf::from)
        .or_else(|| primary.as_ref().filter(|s| !s.temp_dir.is_empty()).map(|s| PathBuf::from(&s.temp_dir)));

    if let Some(tdir) = candidate_temp {
        let mirror_path = tdir.join("state.json");
        if mirror_path != state_path {
            if let Some(mirror) = load_single_location(&mirror_path) {
                match &primary {
                    None => return Some(mirror),
                    Some(p) => {
                        let same_session = !p.session_id.is_empty() && p.session_id == mirror.session_id;
                        if same_session && state_progress_key(&mirror) > state_progress_key(p) {
                            return Some(mirror);
                        }
                    }
                }
            }
        }
    }
    primary
}

/// Persist state atomically with `sync_all`, `.bak` checkpoint, and per-download `<temp_dir>/state.json` mirror.
pub fn save_state(state_path: &Path, state: &mut ArchiveState, mirror_path: Option<&Path>) -> Result<(), String> {
    state.schema_version = 2;
    state.updated_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    state.save_seq = state.save_seq.saturating_add(1);
    if state.session_id.is_empty() {
        state.session_id = Uuid::new_v4().simple().to_string()[..12].to_string();
    }

    atomic_save_with_backup(state_path, state)?;

    let resolved_mirror = mirror_path.map(PathBuf::from).or_else(|| {
        if state.temp_dir.is_empty() {
            None
        } else {
            Some(PathBuf::from(&state.temp_dir).join("state.json"))
        }
    });
    if let Some(mirror) = resolved_mirror {
        if mirror != state_path {
            atomic_save_with_backup(&mirror, state)?;
        }
    }
    Ok(())
}

pub fn new_state(
    archive_id: &str,
    filename: &str,
    total_size: Option<u64>,
    etag: &str,
    temp_dir: &str,
    url: &str,
    out_dir: &str,
) -> ArchiveState {
    ArchiveState {
        schema_version: 2,
        session_id: Uuid::new_v4().simple().to_string()[..12].to_string(),
        archive_id: archive_id.to_string(),
        filename: filename.to_string(),
        total_size,
        etag: etag.to_string(),
        url: url.to_string(),
        out_dir: out_dir.to_string(),
        temp_dir: temp_dir.to_string(),
        status: "downloading".to_string(),
        updated_at: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        save_seq: 0,
        format: None,
        archive_solid: false,
        next_header_offset: 0,
        in_progress: None,
        completed: false,
        completed_at: None,
        completed_count: 0,
        total_unpacked_bytes: 0,
        peak_temp: 0,
        first_files: Vec::new(),
        last_files: Vec::new(),
    }
}

pub fn record_completed_file(state: &mut ArchiveState, rel_name: &str, unpacked_size: u64) {
    state.completed_count += 1;
    state.total_unpacked_bytes += unpacked_size;
    let sample = FileSample {
        path: rel_name.to_string(),
        size: unpacked_size,
    };
    if state.first_files.len() < 5 {
        state.first_files.push(sample);
    } else {
        state.last_files.push(sample);
        if state.last_files.len() > 5 {
            let excess = state.last_files.len() - 5;
            state.last_files.drain(0..excess);
        }
    }
}

pub fn verify_completed_files(out_dir: &Path, state: &ArchiveState) -> bool {
    if state.first_files.is_empty() && state.last_files.is_empty() {
        return state.completed_count == 0;
    }
    for item in state.first_files.iter().chain(state.last_files.iter()) {
        let Some(target) = safe_target_path(out_dir, &item.path) else {
            return false;
        };
        if !target.is_file() {
            return false;
        }
        match fs::metadata(&target) {
            Ok(m) if m.len() == item.size => {}
            _ => return false,
        }
    }
    true
}

fn find_state_by_url(state_dir: &Path, url: &str) -> Option<ArchiveState> {
    if url.is_empty() || !state_dir.is_dir() {
        return None;
    }
    let entries = fs::read_dir(state_dir).ok()?;
    let mut best: Option<ArchiveState> = None;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(|e| e.to_str()) == Some("json") {
            if let Some(st) = load_state(&p, None) {
                if st.url == url {
                    let take = match &best {
                        None => true,
                        Some(b) => state_progress_key(&st) > state_progress_key(b),
                    };
                    if take {
                        best = Some(st);
                    }
                }
            }
        }
    }
    best
}

/// Reconcile any leftover in-flight history rows from an unexpected crash against persisted checkpoints.
pub fn reconcile_interrupted_history(history: &mut [HistoryEntry]) -> usize {
    let mut reconciled = 0;
    let mut seen_urls = HashSet::new();
    for entry in history.iter_mut() {
        if !is_active_status(&entry.status) {
            continue;
        }
        reconciled += 1;
        seen_urls.insert(entry.url.clone());

        let state_dir = entry.state_dir.trim().to_string();
        let archive_id = entry.archive_id.trim().to_string();
        let temp_dir = entry.temp_dir.trim().to_string();

        let disk_state = if !state_dir.is_empty() && !archive_id.is_empty() {
            let p = Path::new(&state_dir).join(format!("{archive_id}.json"));
            load_state(
                &p,
                if temp_dir.is_empty() {
                    None
                } else {
                    Some(Path::new(&temp_dir))
                },
            )
        } else if !temp_dir.is_empty() {
            load_single_location(&Path::new(&temp_dir).join("state.json"))
        } else {
            None
        }
        .or_else(|| {
            if !state_dir.is_empty() && !entry.url.is_empty() {
                find_state_by_url(Path::new(&state_dir), &entry.url)
            } else {
                None
            }
        });

        if let Some(st) = disk_state {
            if !st.archive_id.is_empty() {
                entry.archive_id = st.archive_id.clone();
            }
            if !st.temp_dir.is_empty() {
                entry.temp_dir = st.temp_dir.clone();
            }
            if !st.filename.is_empty() {
                entry.name = st.filename.clone();
            }
            entry.files = entry.files.max(st.completed_count);
            entry.peak_temp = entry.peak_temp.max(st.peak_temp);

            if st.completed {
                entry.status = "Completed".to_string();
                entry.size = entry.size.max(st.total_unpacked_bytes);
                entry.detail =
                    "Completed prior to exit (verified from crash checkpoint).".to_string();
            } else {
                let saved_off = get_saved_offset(&st);
                entry.status = "Interrupted".to_string();
                entry.size = entry.size.max(saved_off).max(st.total_unpacked_bytes);
                entry.detail = format!(
                    "Interrupted unexpectedly — checkpoint saved at {}. Click Resume to continue.",
                    fmt_bytes(Some(saved_off))
                );
            }
        } else {
            entry.status = "Interrupted".to_string();
            entry.detail =
                "Interrupted unexpectedly before first checkpoint — click Resume to restart."
                    .to_string();
        }
    }
    let _ = seen_urls;
    reconciled
}

/// Remove duplicate history entries sharing the same `archive_id` or `url` (or `name|time`),
/// preserving the newest entry and merging useful metadata such as `temp_dir`/`archive_id`.
pub fn deduplicate_history(history: &mut Vec<HistoryEntry>) -> usize {
    let original_len = history.len();
    let mut kept: Vec<HistoryEntry> = Vec::with_capacity(original_len);
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut seen_urls: HashSet<String> = HashSet::new();
    let mut seen_keys: HashSet<String> = HashSet::new();

    for entry in history.drain(..) {
        let aid = entry.archive_id.trim().to_ascii_lowercase();
        let url_k = entry.url.trim().to_ascii_lowercase();
        let fallback_k = format!(
            "{}|{}|{}",
            entry.name.trim().to_ascii_lowercase(),
            entry.out_dir.trim().to_ascii_lowercase(),
            entry.time.trim().to_ascii_lowercase()
        );

        let dup_idx = kept.iter().position(|k| {
            (!aid.is_empty() && k.archive_id.trim().eq_ignore_ascii_case(&aid))
                || (!url_k.is_empty() && k.url.trim().eq_ignore_ascii_case(&url_k))
                || (!aid.is_empty() && seen_ids.contains(&aid))
                || (!url_k.is_empty() && seen_urls.contains(&url_k))
                || (url_k.is_empty() && aid.is_empty() && seen_keys.contains(&fallback_k))
        });

        if let Some(pos) = dup_idx {
            // Preserve helpful metadata if missing on the newer kept row
            let existing = &mut kept[pos];
            if existing.archive_id.is_empty() && !entry.archive_id.is_empty() {
                existing.archive_id = entry.archive_id;
            }
            if existing.temp_dir.is_empty() && !entry.temp_dir.is_empty() {
                existing.temp_dir = entry.temp_dir;
            }
            if existing.files == 0 && entry.files > 0 {
                existing.files = entry.files;
            }
            if existing.size == 0 && entry.size > 0 {
                existing.size = entry.size;
            }
            if existing.peak_temp == 0 && entry.peak_temp > 0 {
                existing.peak_temp = entry.peak_temp;
            }
            continue;
        }

        if !aid.is_empty() {
            seen_ids.insert(aid);
        }
        if !url_k.is_empty() {
            seen_urls.insert(url_k);
        }
        seen_keys.insert(fallback_k);
        kept.push(entry);
    }

    *history = kept;
    original_len.saturating_sub(history.len())
}
