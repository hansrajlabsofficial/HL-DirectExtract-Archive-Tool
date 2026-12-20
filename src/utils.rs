//! Filesystem, disk-space, SIMD CRC32, extractor discovery, and formatting helpers.

use crate::constants::{INVALID_PATH_CHARS, SAFETY_BUFFER_BYTES};
use crate::models::ExtractorInfo;
use blake2::digest::consts::U16;
use blake2::{Blake2b, Digest};
use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

/// Format a byte count into a human-readable string.
pub fn fmt_bytes(num: Option<u64>) -> String {
    let Some(n) = num else {
        return "Unknown".to_string();
    };
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut val = n as f64;
    for (idx, unit) in UNITS.iter().enumerate() {
        if val < 1024.0 || idx == UNITS.len() - 1 {
            return format!("{val:.2} {unit}");
        }
        val /= 1024.0;
    }
    format!("{val:.2} TB")
}

/// Format seconds into `HH:MM:SS` or `MM:SS`.
pub fn fmt_duration(seconds: Option<f64>) -> String {
    let Some(sec) = seconds else {
        return "--:--".to_string();
    };
    if !sec.is_finite() || sec < 0.0 {
        return "--:--".to_string();
    }
    let total = sec as u64;
    let hrs = total / 3600;
    let rem = total % 3600;
    let mins = rem / 60;
    let secs = rem % 60;
    if hrs > 0 {
        format!("{hrs:02}:{mins:02}:{secs:02}")
    } else {
        format!("{mins:02}:{secs:02}")
    }
}

pub fn existing_anchor(path: &Path) -> PathBuf {
    let mut cur = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if cur.is_relative() {
        if let Ok(cwd) = std::env::current_dir() {
            cur = cwd.join(cur);
        }
    }
    while !cur.exists() {
        match cur.parent() {
            Some(p) if !p.as_os_str().is_empty() => cur = p.to_path_buf(),
            _ => break,
        }
    }
    cur
}

#[cfg(windows)]
pub fn volume_device_id(path: &Path) -> Option<u64> {
    use std::hash::{Hash, Hasher};
    let anchor = existing_anchor(path);
    let drive = anchor
        .components()
        .find_map(|c| match c {
            Component::Prefix(p) => Some(p.as_os_str().to_string_lossy().to_ascii_lowercase()),
            _ => None,
        })
        .unwrap_or_else(|| anchor.to_string_lossy().to_ascii_lowercase());
    let mut h = std::collections::hash_map::DefaultHasher::new();
    drive.hash(&mut h);
    Some(h.finish())
}

#[cfg(not(windows))]
pub fn volume_device_id(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    let anchor = existing_anchor(path);
    fs::metadata(anchor).ok().map(|m| m.dev())
}

/// Determine whether two paths reside on the same filesystem volume.
pub fn is_same_volume(path_a: &Path, path_b: &Path) -> bool {
    match (volume_device_id(path_a), volume_device_id(path_b)) {
        (Some(a), Some(b)) => a == b,
        _ => true,
    }
}

/// Return free & total bytes on the volume containing `path`.
pub fn disk_usage(path: &Path) -> Option<(u64, u64)> {
    let anchor = existing_anchor(path);
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

        let wide: Vec<u16> = anchor
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut avail_caller: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_free: u64 = 0;
        // SAFETY: `wide` is NUL-terminated UTF-16 and output pointers are valid stack locals.
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut avail_caller,
                &mut total_bytes,
                &mut total_free,
            )
        };
        if ok != 0 {
            return Some((avail_caller, total_bytes));
        }
        None
    }
    #[cfg(not(windows))]
    {
        let _ = anchor;
        None
    }
}

pub fn get_free_space(path: &Path) -> Option<u64> {
    disk_usage(path).map(|(free, _)| free)
}

/// Ensure sufficient disk space exists on output and temp volumes before writing an entry.
pub fn check_compressed_space_with_buffer(
    out_dir: &Path,
    temp_dir: &Path,
    temp_needed: u64,
    out_needed: u64,
    rel_name: &str,
    safety_buffer: u64,
) -> Result<(), String> {
    fs::create_dir_all(out_dir).map_err(|e| format!("Failed creating output dir: {e}"))?;
    fs::create_dir_all(temp_dir).map_err(|e| format!("Failed creating temp dir: {e}"))?;

    if is_same_volume(out_dir, temp_dir) {
        if let Some(free_bytes) = get_free_space(out_dir) {
            let total_needed = temp_needed
                .saturating_add(out_needed)
                .saturating_add(safety_buffer);
            if free_bytes < total_needed {
                return Err(format!(
                    "Insufficient disk space for '{rel_name}' (with safety buffer)! Available: {}, Needed (temp + extracted): ~{}",
                    fmt_bytes(Some(free_bytes)),
                    fmt_bytes(Some(total_needed))
                ));
            }
        }
    } else {
        if let Some(free_temp) = get_free_space(temp_dir) {
            let req = temp_needed.saturating_add(safety_buffer);
            if free_temp < req {
                return Err(format!(
                    "Insufficient space in temp folder ({}) for '{rel_name}'! Available: {}, Needed: ~{}",
                    temp_dir.display(),
                    fmt_bytes(Some(free_temp)),
                    fmt_bytes(Some(req))
                ));
            }
        }
        if let Some(free_out) = get_free_space(out_dir) {
            let req = out_needed.saturating_add(safety_buffer);
            if free_out < req {
                return Err(format!(
                    "Insufficient space in output folder ({}) for '{rel_name}'! Available: {}, Needed: ~{}",
                    out_dir.display(),
                    fmt_bytes(Some(free_out)),
                    fmt_bytes(Some(req))
                ));
            }
        }
    }
    Ok(())
}

pub fn check_compressed_space(
    out_dir: &Path,
    temp_dir: &Path,
    temp_needed: u64,
    out_needed: u64,
    rel_name: &str,
) -> Result<(), String> {
    check_compressed_space_with_buffer(
        out_dir,
        temp_dir,
        temp_needed,
        out_needed,
        rel_name,
        SAFETY_BUFFER_BYTES,
    )
}

pub fn check_store_space(
    out_dir: &Path,
    needed: u64,
    rel_name: &str,
    safety_buffer: u64,
) -> Result<(), String> {
    fs::create_dir_all(out_dir).map_err(|e| format!("Failed creating output dir: {e}"))?;
    if let Some(free) = get_free_space(out_dir) {
        let req = needed.saturating_add(safety_buffer);
        if free < req {
            return Err(format!(
                "Insufficient disk space in '{}' for '{rel_name}'! Available: {}, Needed: ~{}",
                out_dir.display(),
                fmt_bytes(Some(free)),
                fmt_bytes(Some(req))
            ));
        }
    }
    Ok(())
}

/// Compute fast torrent-style 128-bit BLAKE2b piece hash (32-char lowercase hex).
pub fn blake_hex(data: &[u8]) -> String {
    let mut hasher = Blake2b::<U16>::new();
    hasher.update(data);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(32);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn find_in_path(name: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Locate UnRAR.exe or 7z.exe for compressed RAR5 entry unpacking.
pub fn find_extractor(custom_path: Option<&str>) -> ExtractorInfo {
    if let Some(cp) = custom_path.map(str::trim).filter(|s| !s.is_empty()) {
        let p = Path::new(cp);
        if p.is_file() {
            let lower = p
                .file_name()
                .map(|n| n.to_string_lossy().to_ascii_lowercase())
                .unwrap_or_default();
            let kind = if lower.contains("7z") { "7z" } else { "unrar" };
            let abs = fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
            return ExtractorInfo {
                kind: Some(kind.to_string()),
                path: Some(abs.to_string_lossy().into_owned()),
            };
        }
    }

    let mut candidates: Vec<(&str, Option<PathBuf>)> = vec![
        ("unrar", find_in_path("unrar")),
        ("unrar", find_in_path("UnRAR.exe")),
        ("7z", find_in_path("7z")),
        ("7z", find_in_path("7z.exe")),
    ];
    if cfg!(windows) {
        candidates.extend([
            ("unrar", Some(PathBuf::from(r"C:\Program Files\WinRAR\UnRAR.exe"))),
            ("unrar", Some(PathBuf::from(r"C:\Program Files (x86)\WinRAR\UnRAR.exe"))),
            ("7z", Some(PathBuf::from(r"C:\Program Files\7-Zip\7z.exe"))),
            ("7z", Some(PathBuf::from(r"C:\Program Files (x86)\7-Zip\7z.exe"))),
        ]);
    }

    for (kind, maybe_path) in candidates {
        if let Some(p) = maybe_path {
            if p.is_file() {
                return ExtractorInfo {
                    kind: Some(kind.to_string()),
                    path: Some(p.to_string_lossy().into_owned()),
                };
            }
        }
    }

    ExtractorInfo::default()
}

/// Best-effort file removal with brief backoff retries for Windows file-lock releases.
pub fn safe_remove(path: &Path) {
    for _ in 0..6 {
        if !path.exists() {
            return;
        }
        match fs::remove_file(path) {
            Ok(()) => return,
            Err(_) => thread::sleep(Duration::from_millis(120)),
        }
    }
}

/// Sanitize an archive member path and block any path traversal outside `out_dir`.
pub fn safe_target_path(out_dir: &Path, rel_name: &str) -> Option<PathBuf> {
    let normalized = rel_name.replace('\\', "/");
    let trimmed = normalized.trim_start_matches('/');
    if trimmed.is_empty() {
        return None;
    }

    let mut clean_parts: Vec<String> = Vec::new();
    for part in trimmed.split('/') {
        if part.is_empty() || part == "." {
            continue;
        }
        if part == ".." {
            return None;
        }
        let replaced: String = part
            .chars()
            .map(|ch| {
                if INVALID_PATH_CHARS.contains(&ch) || (ch as u32) < 32 {
                    '_'
                } else {
                    ch
                }
            })
            .collect();
        let stripped = replaced.trim_end_matches([' ', '.']).to_string();
        if stripped.is_empty() || stripped == "." || stripped == ".." {
            return None;
        }
        clean_parts.push(stripped);
    }

    if clean_parts.is_empty() {
        return None;
    }

    let mut target = out_dir.to_path_buf();
    for part in &clean_parts {
        target.push(part);
    }
    if target == out_dir || !target.starts_with(out_dir) {
        return None;
    }
    Some(target)
}

/// Compute hardware-accelerated CRC32 over the first `num_bytes` of `path` using a 512 KiB buffer.
pub fn calc_file_crc_prefix(path: &Path, num_bytes: u64) -> Result<u32, String> {
    let mut f = File::open(path).map_err(|e| format!("Failed opening partial file: {e}"))?;
    let mut hasher = crc32fast::Hasher::new();
    let mut buf = vec![0u8; 512 * 1024];
    let mut left = num_bytes;

    while left > 0 {
        let to_read = (left as usize).min(buf.len());
        let n = f
            .read(&mut buf[..to_read])
            .map_err(|e| format!("Read error while computing CRC: {e}"))?;
        if n == 0 {
            return Err("Partial file is smaller than saved checkpoint size".to_string());
        }
        hasher.update(&buf[..n]);
        left -= n as u64;
    }
    Ok(hasher.finalize())
}

/// Real-time 3-second sliding-window wire speed tracker.
/// Clamps the minimum denominator to 1.0s so OS socket/prefetch buffer bursts
/// never display fake triple-digit spikes, decays smoothly to 0 B/s when stalled,
/// and records genuine sustained peak speed after >= 1.5s of transfer.
#[derive(Debug, Clone)]
pub struct RollingSpeedTracker {
    window_secs: f64,
    samples: VecDeque<(Instant, u64)>,
    sum_bytes: u64,
    origin: Option<Instant>,
    last_sample: Option<Instant>,
    peak_bps: f64,
    min_bps: f64,
    total_bytes: u64,
    active_secs: f64,
}

impl Default for RollingSpeedTracker {
    fn default() -> Self {
        Self::new(3.0)
    }
}

impl RollingSpeedTracker {
    pub fn new(window_secs: f64) -> Self {
        Self {
            window_secs: window_secs.max(1.0),
            samples: VecDeque::with_capacity(256),
            sum_bytes: 0,
            origin: None,
            last_sample: None,
            peak_bps: 0.0,
            min_bps: 0.0,
            total_bytes: 0,
            active_secs: 0.0,
        }
    }

    pub fn add(&mut self, nbytes: u64) {
        if nbytes == 0 {
            return;
        }
        let now = Instant::now();
        if self.origin.is_none() {
            self.origin = Some(now);
        }
        if let Some(prev) = self.last_sample {
            let dt = now.duration_since(prev).as_secs_f64();
            if dt <= 2.0 {
                self.active_secs += dt;
            }
        }
        self.last_sample = Some(now);
        self.total_bytes = self.total_bytes.saturating_add(nbytes);
        self.samples.push_back((now, nbytes));
        self.sum_bytes = self.sum_bytes.saturating_add(nbytes);
        self.prune(now);
    }

    fn prune(&mut self, now: Instant) {
        let cutoff = now - Duration::from_secs_f64(self.window_secs);
        while let Some(&(ts, old)) = self.samples.front() {
            if ts < cutoff {
                self.samples.pop_front();
                self.sum_bytes = self.sum_bytes.saturating_sub(old);
            } else {
                break;
            }
        }
    }

    pub fn current_bps(&mut self) -> f64 {
        let now = Instant::now();
        self.prune(now);
        let (Some(origin), Some(last)) = (self.origin, self.last_sample) else {
            return 0.0;
        };
        if self.samples.is_empty() || now.duration_since(last).as_secs_f64() > 1.8 {
            return 0.0;
        }
        let span = now
            .duration_since(origin)
            .as_secs_f64()
            .min(self.window_secs)
            .max(1.0);
        let bps = self.sum_bytes as f64 / span;
        let elapsed = now.duration_since(origin).as_secs_f64();
        if elapsed >= 1.0 && bps > 0.0 && (self.min_bps == 0.0 || bps < self.min_bps) {
            self.min_bps = bps;
        }
        if elapsed >= 1.5 && bps > self.peak_bps {
            self.peak_bps = bps;
        }
        bps
    }

    pub fn peak_bps(&self) -> f64 {
        self.peak_bps
    }

    pub fn min_bps(&self) -> f64 {
        if self.min_bps > 0.0 {
            self.min_bps
        } else {
            self.avg_bps()
        }
    }

    pub fn avg_bps(&self) -> f64 {
        if self.total_bytes == 0 || self.active_secs < 0.1 {
            0.0
        } else {
            self.total_bytes as f64 / self.active_secs.max(1.0)
        }
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    pub fn reset_window(&mut self) {
        self.samples.clear();
        self.sum_bytes = 0;
        self.origin = None;
        self.last_sample = None;
    }
}
