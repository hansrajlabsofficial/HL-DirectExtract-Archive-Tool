//! Universal Game Archive Fixer (RAR5 / RAR4 / ZIP64) — Resumable Multi-Thread + Dual-Network Byte Patcher.
//!
//! Scans locally downloaded corrupted archives, locates bad headers / CRC-failing entries via
//! WinRAR (`UnRAR.exe`) or 7-Zip (`7z.exe`), merges affected byte ranges, and patches ONLY
//! damaged chunks across all active IPv4 network adapters using 8 MiB sub-parts.

use crate::constants::{BLOCK_SIZE, FIXER_OUTER_CHUNK_SIZE, RAR4_SIGNATURE, RAR5_SIGNATURE, THREADS_PER_ADAPTER};
use crate::http_stream::{build_http_client_for_ip, open_stream_range, StreamReader};
use crate::io_tuning::{apply_background_io_thread_priority, configure_background_child_command};
use crate::models::{NetworkAdapterInfo, TransferControl};
use crate::network_adapters::{detect_working_adapters, probe_url_on_adapter};
use crate::rar_parser::read_vint_buf;
use crate::utils::find_extractor;
use crc32fast::Hasher;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

const FALLBACK_MARKERS: &[&[u8]] = &[
    b".exe", b".dll", b".pak", b".bin", b".dat", b".xsub", b".rpf", b".bik", b".mp4", b".txt",
    b".ini", b".json",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchiveEntrySpan {
    pub name: String,
    pub start: u64,
    pub end: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchiveScanReport {
    pub archive_path: String,
    pub file_size: u64,
    pub format: String,
    pub entries: Vec<ArchiveEntrySpan>,
    pub gaps: Vec<(u64, u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchPlan {
    pub archive_path: String,
    pub file_size: u64,
    pub fmt: String,
    pub regions: Vec<(u64, u64)>,
    pub chunks: Vec<(u64, u64)>,
    pub matched_names: Vec<String>,
    pub unmatched_names: Vec<String>,
    pub total_patch_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchState {
    pub archive_path: String,
    pub file_size: u64,
    pub fmt: String,
    pub chunks: Vec<(u64, u64)>,
    pub completed: Vec<usize>,
}

struct RarBlockInfo {
    block_start: u64,
    is_file: bool,
    is_end: bool,
    next_pos: u64,
    name: Option<String>,
}

fn parse_rar5_block_at(f: &mut File, block_start: u64, file_size: u64) -> Option<RarBlockInfo> {
    if block_start + 7 > file_size {
        return None;
    }
    f.seek(SeekFrom::Start(block_start)).ok()?;
    let mut prefix = [0u8; 16];
    let n = f.read(&mut prefix).ok()?;
    if n < 7 {
        return None;
    }

    let expected_crc = u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]);
    let (head_size_u64, body_rel) = read_vint_buf(&prefix[..n], 4).ok()?;
    if !(2..=2 * 1024 * 1024).contains(&head_size_u64) {
        return None;
    }
    let head_size = head_size_u64 as usize;
    let head_body_start = block_start + body_rel as u64;
    let head_end = head_body_start + head_size as u64;
    if head_end > file_size {
        return None;
    }

    let crc_len = (body_rel - 4) + head_size;
    f.seek(SeekFrom::Start(block_start + 4)).ok()?;
    let mut crc_region = vec![0u8; crc_len];
    f.read_exact(&mut crc_region).ok()?;

    let mut hasher = Hasher::new();
    hasher.update(&crc_region);
    if hasher.finalize() != expected_crc {
        return None;
    }

    let body = &crc_region[body_rel - 4..];
    let mut pos = 0usize;
    let (head_type, p1) = read_vint_buf(body, pos).ok()?;
    pos = p1;
    let (head_flags, p2) = read_vint_buf(body, pos).ok()?;
    pos = p2;

    if (head_flags & 0x0001) != 0 {
        let (_, p3) = read_vint_buf(body, pos).ok()?;
        pos = p3;
    }
    let mut data_size = 0u64;
    if (head_flags & 0x0002) != 0 {
        let (ds, p4) = read_vint_buf(body, pos).ok()?;
        data_size = ds;
        pos = p4;
    }

    let mut name = None;
    if head_type == 2 {
        let (file_flags, p5) = read_vint_buf(body, pos).ok()?;
        pos = p5;
        let (_, p6) = read_vint_buf(body, pos).ok()?;
        pos = p6;
        let (_, p7) = read_vint_buf(body, pos).ok()?;
        pos = p7;
        if (file_flags & 0x0002) != 0 {
            pos += 4;
        }
        if (file_flags & 0x0004) != 0 {
            pos += 4;
        }
        let (_, p8) = read_vint_buf(body, pos).ok()?;
        pos = p8;
        let (_, p9) = read_vint_buf(body, pos).ok()?;
        pos = p9;
        let (name_len_u64, p10) = read_vint_buf(body, pos).ok()?;
        pos = p10;
        let name_len = name_len_u64 as usize;
        if name_len > 0 && pos + name_len <= body.len() {
            name = Some(
                String::from_utf8_lossy(&body[pos..pos + name_len])
                    .replace('\\', "/"),
            );
        }
    }

    Some(RarBlockInfo {
        block_start,
        is_file: head_type == 2 && name.is_some(),
        is_end: head_type == 5,
        next_pos: head_end + data_size,
        name,
    })
}

fn parse_rar4_block_at(f: &mut File, block_start: u64, file_size: u64) -> Option<RarBlockInfo> {
    if block_start + 7 > file_size {
        return None;
    }
    f.seek(SeekFrom::Start(block_start)).ok()?;
    let mut hdr = [0u8; 7];
    f.read_exact(&mut hdr).ok()?;

    let head_crc = u16::from_le_bytes([hdr[0], hdr[1]]);
    let head_type = hdr[2];
    let head_flags = u16::from_le_bytes([hdr[3], hdr[4]]);
    let head_size = u16::from_le_bytes([hdr[5], hdr[6]]) as usize;
    if head_size < 7 || block_start + head_size as u64 > file_size {
        return None;
    }
    if !(0x72..=0x7B).contains(&head_type) {
        return None;
    }

    f.seek(SeekFrom::Start(block_start)).ok()?;
    let mut full_hdr = vec![0u8; head_size];
    f.read_exact(&mut full_hdr).ok()?;
    if head_type != 0x72 {
        let mut h = Hasher::new();
        h.update(&full_hdr[2..]);
        if (h.finalize() & 0xFFFF) as u16 != head_crc {
            return None;
        }
    }

    let mut name = None;
    let next_pos;
    if head_type == 0x74 && head_size >= 32 {
        let mut pack_size =
            u32::from_le_bytes([full_hdr[7], full_hdr[8], full_hdr[9], full_hdr[10]]) as u64;
        let name_size = u16::from_le_bytes([full_hdr[26], full_hdr[27]]) as usize;
        let mut offset = 32usize;
        if (head_flags & 0x0100) != 0 {
            if head_size < 40 {
                return None;
            }
            let high_pack =
                u32::from_le_bytes([full_hdr[32], full_hdr[33], full_hdr[34], full_hdr[35]]) as u64;
            pack_size |= high_pack << 32;
            offset = 40;
        }
        if offset + name_size > head_size {
            return None;
        }
        let raw_name = full_hdr[offset..offset + name_size]
            .split(|&b| b == 0)
            .next()
            .unwrap_or(&[]);
        name = Some(String::from_utf8_lossy(raw_name).replace('\\', "/"));
        next_pos = block_start + head_size as u64 + pack_size;
    } else {
        let add_size = if (head_flags & 0x8000) != 0 && head_size >= 11 {
            u32::from_le_bytes([full_hdr[7], full_hdr[8], full_hdr[9], full_hdr[10]]) as u64
        } else {
            0
        };
        next_pos = block_start + head_size as u64 + add_size;
    }

    Some(RarBlockInfo {
        block_start,
        is_file: head_type == 0x74 && name.is_some(),
        is_end: head_type == 0x7B,
        next_pos,
        name,
    })
}

fn find_all_subslice(haystack: &[u8], needle: &[u8], out: &mut Vec<usize>) {
    if needle.is_empty() || haystack.len() < needle.len() {
        return;
    }
    let mut start = 0;
    while let Some(pos) = haystack[start..].windows(needle.len()).position(|w| w == needle) {
        out.push(start + pos);
        start += pos + 1;
    }
}

fn resync_rar<FLog: FnMut(String)>(
    f: &mut File,
    start_pos: u64,
    file_size: u64,
    is_rar5: bool,
    dynamic_markers: &[Vec<u8>],
    on_log: &mut FLog,
) -> Option<u64> {
    let chunk_size: u64 = 16 * 1024 * 1024;
    let overlap: usize = 512;
    let mut pos = start_pos;
    let mut markers: Vec<&[u8]> = dynamic_markers.iter().map(Vec::as_slice).collect();
    for m in FALLBACK_MARKERS {
        if !markers.contains(m) {
            markers.push(m);
        }
    }

    let mut buf = vec![0u8; chunk_size as usize + overlap];
    while pos < file_size {
        if f.seek(SeekFrom::Start(pos)).is_err() {
            break;
        }
        let to_read = ((file_size - pos) as usize).min(buf.len());
        let n = f.read(&mut buf[..to_read]).unwrap_or(0);
        if n == 0 {
            break;
        }
        let slice = &buf[..n];
        let mut hits = Vec::new();
        for m in &markers {
            find_all_subslice(slice, m, &mut hits);
        }
        hits.sort_unstable();

        let mut checked = HashSet::new();
        for hit in hits {
            let abs_hit = pos + hit as u64;
            let search_start = start_pos.max(abs_hit.saturating_sub(320));
            let mut cand = abs_hit.saturating_sub(10);
            while cand >= search_start {
                if checked.insert(cand) {
                    let parsed = if is_rar5 {
                        parse_rar5_block_at(f, cand, file_size)
                    } else {
                        parse_rar4_block_at(f, cand, file_size)
                    };
                    if let Some(info) = parsed {
                        if info.is_file {
                            let gap_mb = (cand - start_pos) as f64 / (1024.0 * 1024.0);
                            on_log(format!(
                                "[RESYNC OK] Locked at {:.2} GB (corrupt gap: {gap_mb:.1} MB) -> {}",
                                cand as f64 / 1024.0_f64.powi(3),
                                info.name.as_deref().unwrap_or("")
                            ));
                            return Some(cand);
                        }
                    }
                }
                if cand == 0 {
                    break;
                }
                cand -= 1;
            }
        }
        pos += chunk_size;
    }
    None
}

fn scan_rar<FLog: FnMut(String)>(
    archive_path: &Path,
    is_rar5: bool,
    on_log: &mut FLog,
) -> Result<ArchiveScanReport, String> {
    let file_size = fs::metadata(archive_path).map_err(|e| e.to_string())?.len();
    let mut f = File::open(archive_path).map_err(|e| e.to_string())?;
    let mut cur_pos: u64 = if is_rar5 { 8 } else { 7 };
    let mut entries = Vec::new();
    let mut gaps = Vec::new();
    let mut dynamic_markers: Vec<Vec<u8>> = Vec::new();
    let fmt = if is_rar5 { "RAR5" } else { "RAR4" }.to_string();

    while cur_pos < file_size {
        let parsed = if is_rar5 {
            parse_rar5_block_at(&mut f, cur_pos, file_size)
        } else {
            parse_rar4_block_at(&mut f, cur_pos, file_size)
        };

        let Some(info) = parsed.filter(|b| b.next_pos > cur_pos) else {
            on_log(format!(
                "[GAP FOUND] Corrupt header at byte {cur_pos}! Fast-resyncing..."
            ));
            if let Some(next_valid) =
                resync_rar(&mut f, cur_pos + 1, file_size, is_rar5, &dynamic_markers, on_log)
            {
                gaps.push((cur_pos, next_valid - 1));
                cur_pos = next_valid;
                continue;
            } else {
                gaps.push((cur_pos, file_size - 1));
                break;
            }
        };

        if info.is_file {
            if let Some(ref name) = info.name {
                entries.push(ArchiveEntrySpan {
                    name: name.clone(),
                    start: info.block_start,
                    end: info.next_pos.saturating_sub(1),
                });
                if dynamic_markers.len() < 5 {
                    if let Some((root, _)) = name.split_once('/') {
                        if root.len() >= 3 {
                            let b = format!("{root}/").into_bytes();
                            if !dynamic_markers.contains(&b) {
                                dynamic_markers.push(b);
                            }
                        }
                    }
                }
            }
        }

        if info.is_end {
            break;
        }
        cur_pos = info.next_pos;
    }

    Ok(ArchiveScanReport {
        archive_path: archive_path.to_string_lossy().into_owned(),
        file_size,
        format: fmt,
        entries,
        gaps,
    })
}

fn scan_zip_local_headers(archive_path: &Path) -> Result<ArchiveScanReport, String> {
    let file_size = fs::metadata(archive_path).map_err(|e| e.to_string())?.len();
    let mut f = File::open(archive_path).map_err(|e| e.to_string())?;
    let chunk_size = 16usize * 1024 * 1024;
    let mut pos = 0u64;
    let mut offsets: Vec<(String, u64)> = Vec::new();
    let mut buf = vec![0u8; chunk_size + 64];

    while pos < file_size {
        f.seek(SeekFrom::Start(pos)).map_err(|e| e.to_string())?;
        let n = f.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        let mut idx = 0usize;
        while idx + 4 <= n && idx < chunk_size {
            if &buf[idx..idx + 4] == b"PK\x03\x04" {
                let abs_off = pos + idx as u64;
                if abs_off + 30 <= file_size {
                    let mut lh = [0u8; 30];
                    if f.seek(SeekFrom::Start(abs_off)).is_ok() && f.read_exact(&mut lh).is_ok() {
                        let fn_len = u16::from_le_bytes([lh[26], lh[27]]) as usize;
                        if fn_len > 0 && fn_len < 1024 && abs_off + 30 + fn_len as u64 <= file_size {
                            let mut raw_name = vec![0u8; fn_len];
                            if f.read_exact(&mut raw_name).is_ok() {
                                let name = String::from_utf8_lossy(&raw_name).replace('\\', "/");
                                offsets.push((name, abs_off));
                            }
                        }
                    }
                }
                idx += 4;
            } else {
                idx += 1;
            }
        }
        pos += chunk_size as u64;
    }

    let mut entries = Vec::with_capacity(offsets.len());
    for i in 0..offsets.len() {
        let start = offsets[i].1;
        let end = if i + 1 < offsets.len() {
            offsets[i + 1].1.saturating_sub(1)
        } else {
            file_size.saturating_sub(1)
        };
        entries.push(ArchiveEntrySpan {
            name: offsets[i].0.clone(),
            start,
            end,
        });
    }

    Ok(ArchiveScanReport {
        archive_path: archive_path.to_string_lossy().into_owned(),
        file_size,
        format: "ZIP".into(),
        entries,
        gaps: vec![(file_size.saturating_sub(16 * 1024 * 1024), file_size.saturating_sub(1))],
    })
}

/// Detect format (RAR5 / RAR4 / ZIP) and scan all indexed member byte spans + corrupt gaps.
pub fn scan_archive<FLog: FnMut(String)>(
    archive_path: &Path,
    on_log: &mut FLog,
) -> Result<ArchiveScanReport, String> {
    let mut f = File::open(archive_path).map_err(|e| format!("Failed opening archive: {e}"))?;
    let mut sig = [0u8; 8];
    let n = f.read(&mut sig).map_err(|e| e.to_string())?;
    drop(f);

    if n >= 8 && &sig == RAR5_SIGNATURE {
        return scan_rar(archive_path, true, on_log);
    }
    if n >= 7 && &sig[..7] == RAR4_SIGNATURE {
        return scan_rar(archive_path, false, on_log);
    }
    if n >= 4 && matches!(&sig[..4], b"PK\x03\x04" | b"PK\x05\x06" | b"PK\x07\x08") {
        return scan_zip_local_headers(archive_path);
    }
    Err("Unsupported archive format (supports RAR5, RAR4, and ZIP/ZIP64).".into())
}

/// Extract corrupt filenames from `UnRAR.exe t` / `7z.exe t` output lines.
pub fn parse_corrupt_names_from_lines(lines: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    for raw in lines {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        let candidate = if let Some(pos) = lower.find("checksum error in ") {
            Some(&line[pos + "checksum error in ".len()..])
        } else if let Some(pos) = lower.find("crc failed in ") {
            Some(&line[pos + "crc failed in ".len()..])
        } else if lower.starts_with("data error") || lower.starts_with("crc failed") {
            line.split_once(':').map(|(_, rhs)| rhs)
        } else {
            None
        };

        if let Some(mut matched) = candidate {
            if let Some(idx) = matched.find(". The file is corrupt") {
                matched = &matched[..idx];
            }
            let cleaned = matched.trim().trim_matches('"').replace('\\', "/");
            if !cleaned.is_empty() && seen.insert(cleaned.to_ascii_lowercase()) {
                out.push(cleaned);
            }
        }
    }
    out
}

/// Run external `UnRAR.exe t` or `7z.exe t` integrity test at BELOW_NORMAL priority.
pub fn run_integrity_test(archive_path: &Path, custom_extractor: Option<&str>) -> Result<(i32, Vec<String>), String> {
    let ext = find_extractor(custom_extractor);
    let Some(exe) = ext.path else {
        return Err("Neither WinRAR (UnRAR.exe) nor 7-Zip (7z.exe) was found.".into());
    };
    let kind = ext.kind.unwrap_or_default();
    let mut cmd = Command::new(exe);
    if kind == "unrar" {
        cmd.args(["t", "-p-", "-y"]).arg(archive_path);
    } else {
        cmd.args(["t", "-p", "-y"]).arg(archive_path);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    configure_background_child_command(&mut cmd);

    let out = cmd.output().map_err(|e| format!("Failed spawning tester: {e}"))?;
    let mut lines: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(String::from)
        .collect();
    lines.extend(
        String::from_utf8_lossy(&out.stderr)
            .lines()
            .map(String::from),
    );
    let bad = parse_corrupt_names_from_lines(&lines);
    Ok((out.status.code().unwrap_or(-1), bad))
}

pub fn merge_ranges(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    if ranges.is_empty() {
        return Vec::new();
    }
    ranges.sort_unstable_by_key(|r| r.0);
    let mut merged = vec![ranges[0]];
    for (start, end) in ranges.into_iter().skip(1) {
        let last = merged.last_mut().unwrap();
        if start <= last.1.saturating_add(1) {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }
    merged
}

pub fn build_patch_plan(
    report: &ArchiveScanReport,
    corrupt_names: &[String],
    chunk_size: u64,
) -> PatchPlan {
    let mut matched_ranges = Vec::new();
    let mut matched_names = Vec::new();
    let mut unmatched_names = Vec::new();

    for cname in corrupt_names {
        let c_norm = cname.replace('\\', "/").trim().to_ascii_lowercase();
        let mut found = false;
        for entry in &report.entries {
            let e_low = entry.name.replace('\\', "/").to_ascii_lowercase();
            if e_low == c_norm
                || e_low.ends_with(&format!("/{c_norm}"))
                || e_low.ends_with(&c_norm)
            {
                matched_ranges.push((entry.start, entry.end));
                matched_names.push(entry.name.clone());
                found = true;
            }
        }
        if !found {
            unmatched_names.push(cname.clone());
        }
    }

    let mut all_ranges = report.gaps.clone();
    all_ranges.extend(matched_ranges);
    let regions = merge_ranges(all_ranges);

    let csize = chunk_size.max(64 * 1024);
    let mut chunks = Vec::new();
    let mut total_patch_bytes = 0u64;
    for &(r_start, r_end) in &regions {
        total_patch_bytes += r_end.saturating_sub(r_start) + 1;
        let mut pos = r_start;
        while pos <= r_end {
            let c_end = (pos + csize - 1).min(r_end);
            chunks.push((pos, c_end));
            pos = c_end.saturating_add(1);
        }
    }

    PatchPlan {
        archive_path: report.archive_path.clone(),
        file_size: report.file_size,
        fmt: report.format.clone(),
        regions,
        chunks,
        matched_names,
        unmatched_names,
        total_patch_bytes,
    }
}

/// Patch ONLY corrupted byte regions in-place using dual/multi-network adapters
/// and 8 MiB parallel sub-parts with `patch_state.json` crash recovery.
#[allow(clippy::too_many_arguments)]
pub async fn patch_corrupted_regions<FLog, FProg>(
    archive_path: &Path,
    plan: &PatchPlan,
    url: &str,
    adapter_urls: &HashMap<String, String>,
    dual_network_enabled: bool,
    preselected_adapters: Option<Vec<NetworkAdapterInfo>>,
    control: &TransferControl,
    mut on_log: FLog,
    mut on_progress: FProg,
) -> Result<(usize, usize), String>
where
    FLog: FnMut(String),
    FProg: FnMut(usize, usize, u64, u64),
{
    if plan.chunks.is_empty() {
        return Ok((0, 0));
    }
    let state_path = archive_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("patch_state.json");

    let state = if state_path.is_file() {
        fs::read_to_string(&state_path)
            .ok()
            .and_then(|s| serde_json::from_str::<PatchState>(&s).ok())
            .filter(|st| st.archive_path == plan.archive_path && st.file_size == plan.file_size)
            .unwrap_or_else(|| PatchState {
                archive_path: plan.archive_path.clone(),
                file_size: plan.file_size,
                fmt: plan.fmt.clone(),
                chunks: plan.chunks.clone(),
                completed: Vec::new(),
            })
    } else {
        PatchState {
            archive_path: plan.archive_path.clone(),
            file_size: plan.file_size,
            fmt: plan.fmt.clone(),
            chunks: plan.chunks.clone(),
            completed: Vec::new(),
        }
    };

    let mut candidates = match preselected_adapters {
        Some(a) => a,
        None if dual_network_enabled => detect_working_adapters(true).await,
        None => vec![NetworkAdapterInfo {
            id: "default".into(),
            name: "Default Route".into(),
            ..Default::default()
        }],
    };
    if !dual_network_enabled && candidates.len() > 1 {
        candidates.truncate(1);
    }

    let mut active_clients = Vec::new();
    let hdrs = HashMap::new();
    for ad in candidates {
        let u = ad
            .local_ip
            .as_ref()
            .and_then(|ip| adapter_urls.get(ip))
            .cloned()
            .or(ad.url)
            .unwrap_or_else(|| url.to_string());
        match probe_url_on_adapter(&u, ad.local_ip.as_deref(), &hdrs, Some(plan.file_size), None)
            .await
        {
            Ok(meta) if meta.supports_range => {
                let c = build_http_client_for_ip(
                    ad.local_ip.as_deref(),
                    None,
                    20.0,
                    30.0,
                    THREADS_PER_ADAPTER + 2,
                )?;
                on_log(format!(
                    "[Fixer] Bound adapter {} ({}) for patching.",
                    ad.name,
                    ad.local_ip.as_deref().unwrap_or("Default")
                ));
                active_clients.push((ad.name, u, c));
            }
            Ok(_) => on_log(format!("[Fixer] Skipping {}: Range unsupported.", ad.name)),
            Err(e) => on_log(format!("[Fixer] Adapter {} skipped: {e}", ad.name)),
        }
    }

    if active_clients.is_empty() {
        return Err("No active network adapter accepted the mirror URL with exact file size.".into());
    }

    let completed_set: HashSet<usize> = state.completed.iter().copied().collect();
    let q = Arc::new(Mutex::new(VecDeque::from_iter(
        (0..state.chunks.len()).filter(|i| !completed_set.contains(i)),
    )));
    let file_lock = Arc::new(Mutex::new(()));
    let state_arc = Arc::new(Mutex::new(state.clone()));
    let total_chunks = state.chunks.len();

    let mut handles = Vec::new();
    for (_ad_name, ad_url, client) in active_clients {
        let q_c = q.clone();
        let fl_c = file_lock.clone();
        let st_c = state_arc.clone();
        let sp_c = state_path.clone();
        let ap_c = archive_path.to_path_buf();
        let ctrl_c = control.clone();
        let hdrs_c = hdrs.clone();

        handles.push(tokio::spawn(async move {
            apply_background_io_thread_priority();
            loop {
                if ctrl_c.is_cancelled() {
                    return Ok::<(), String>(());
                }
                let idx = match q_c.lock().unwrap().pop_front() {
                    Some(i) => i,
                    None => return Ok(()),
                };
                let (c_start, c_end) = st_c.lock().unwrap().chunks[idx];
                let expected_len = (c_end - c_start + 1) as usize;
                let mut chunk_buf = vec![0u8; expected_len];

                // Fetch 8 MiB sub-parts
                let mut sub_start = c_start;
                while sub_start <= c_end {
                    let sub_end = (sub_start + BLOCK_SIZE - 1).min(c_end);
                    let sub_len = (sub_end - sub_start + 1) as usize;
                    let rel = (sub_start - c_start) as usize;
                    let expected_fsize = st_c.lock().unwrap().file_size;

                    let (resp, ok) = open_stream_range(
                        &client,
                        &ad_url,
                        sub_start,
                        Some(sub_end),
                        Some(expected_fsize),
                        &hdrs_c,
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                    if !ok {
                        return Err("Server ignored byte range during patch.".into());
                    }
                    let mut reader = StreamReader::new(resp, sub_start, &ctrl_c, 0.0);
                    let bytes = reader.read_exact(sub_len).await.map_err(|e| e.to_string())?;
                    chunk_buf[rel..rel + sub_len].copy_from_slice(&bytes);
                    sub_start = sub_end + 1;
                }

                {
                    let _guard = fl_c.lock().unwrap();
                    let mut f = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&ap_c)
                        .map_err(|e| e.to_string())?;
                    f.seek(SeekFrom::Start(c_start)).map_err(|e| e.to_string())?;
                    f.write_all(&chunk_buf).map_err(|e| e.to_string())?;
                    f.flush().and_then(|()| f.sync_all()).map_err(|e| e.to_string())?;

                    let mut st = st_c.lock().unwrap();
                    if !st.completed.contains(&idx) {
                        st.completed.push(idx);
                    }
                    if let Ok(json) = serde_json::to_vec(&*st) {
                        let tmp = PathBuf::from(format!("{}.tmp", sp_c.display()));
                        if fs::write(&tmp, json).is_ok() {
                            let _ = fs::rename(&tmp, &sp_c);
                        }
                    }
                }
            }
        }));
    }

    let mut first_err: Option<String> = None;
    for h in handles {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) if first_err.is_none() => first_err = Some(e),
            Err(e) if first_err.is_none() => first_err = Some(e.to_string()),
            _ => {}
        }
        let st = state_arc.lock().unwrap();
        let done_b: u64 = st
            .completed
            .iter()
            .map(|&i| st.chunks[i].1 - st.chunks[i].0 + 1)
            .sum();
        on_progress(st.completed.len(), total_chunks, done_b, plan.total_patch_bytes);
    }

    if let Some(err) = first_err {
        return Err(err);
    }

    let final_done = state_arc.lock().unwrap().completed.len();
    if final_done >= total_chunks {
        let _ = fs::remove_file(&state_path);
    }
    Ok((final_done, total_chunks))
}

#[allow(dead_code)]
fn _keep_fixer_chunk_const_used() -> u64 {
    FIXER_OUTER_CHUNK_SIZE
}
