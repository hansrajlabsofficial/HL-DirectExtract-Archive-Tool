//! Core dual-network high-throughput streaming & resumable archive extraction engine.
//!
//! Features:
//! - Dual/Multi-Network IPv4 adapter binding (`local_address` per adapter — native `SourceAddressAdapter`)
//! - Torrent-style 8 MiB piece parallel downloading + BLAKE2b verification & crash auto-repair
//! - Low-CPU background priority (`THREAD_PRIORITY_BELOW_NORMAL` + `BELOW_NORMAL_PRIORITY_CLASS`)
//!
//! Original streaming/resumable RAR5 engine concept & initial code by Ayan Maity.
//! Enhanced, refactored to async pipelined Rust, and maintained by Vaghela Hansraj Sinh (HL-Hansraj-Labs).

use crate::constants::{
    BLOCK_SIZE, DISK_WRITE_BUFFER_SIZE, PARALLEL_SAVE_SECS, PARALLEL_THRESHOLD, RAR4_SIGNATURE,
    RAR5_SIGNATURE, RAR5_SIGNATURE_PREFIX, SYNC_INTERVAL_BYTES, SYNC_INTERVAL_SECS,
    UI_PROGRESS_INTERVAL_SECS,
};
use crate::http_stream::{
    build_http_client_for_ip, make_archive_id, open_stream_range, probe_remote_archive,
    StreamError, StreamReader,
};
use crate::io_tuning::{
    apply_background_io_thread_priority, configure_background_child_command, set_keep_awake,
};
use crate::models::{
    AdapterSpeedSample, ArchiveState, ExtractionConfig, ExtractionStatus, ExtractionSummary,
    ExtractorInfo, NetworkAdapterInfo, PendingEntry, ProbeResult, ProgressUpdate, PromptKind,
    TransferControl,
};
use crate::network_adapters::detect_working_adapters;
use crate::rar_parser::{
    end_hdr, inspect_rar5_extra, main_hdr, parse_rar5_file_header, read_vint_buf,
    verify_rar5_raw_header,
};
use crate::state_store::{
    allocate_unique_temp_dir, get_saved_offset, load_state, new_state, record_completed_file,
    save_state, verify_completed_files,
};
use crate::utils::{
    blake_hex, calc_file_crc_prefix, check_compressed_space_with_buffer, check_store_space,
    find_extractor, fmt_bytes, is_same_volume, safe_remove, safe_target_path, RollingSpeedTracker,
};
use chrono::Local;
use crc32fast::Hasher;
use std::collections::{HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct KeepAwakeGuard;
impl Drop for KeepAwakeGuard {
    fn drop(&mut self) {
        set_keep_awake(false);
    }
}

#[derive(Clone)]
pub struct BoundAdapter {
    pub info: NetworkAdapterInfo,
    pub url: String,
    pub client: reqwest::Client,
}

#[derive(Default)]
pub struct DirectExtractEngine;

impl DirectExtractEngine {
    pub fn new() -> Self {
        Self
    }

    pub async fn probe(
        &self,
        url: &str,
        state_dir: Option<&str>,
        headers: &std::collections::HashMap<String, String>,
        proxy_url: Option<&str>,
    ) -> Result<ProbeResult, String> {
        let client = build_http_client_for_ip(None, proxy_url, 30.0, 30.0, 8)?;
        let info = probe_remote_archive(&client, url, headers).await?;
        let archive_id = make_archive_id(&info.filename, info.total_size, &info.etag, url);

        let mut has_saved_state = false;
        let mut saved_completed = false;
        let mut saved_offset = 0;
        let mut saved_completed_count = 0;
        let mut saved_temp_dir = String::new();

        if let Some(sd) = state_dir.map(str::trim).filter(|s| !s.is_empty()) {
            let state_path = Path::new(sd).join(format!("{archive_id}.json"));
            if let Some(st) = load_state(&state_path, None) {
                has_saved_state = true;
                saved_completed = st.completed;
                saved_offset = get_saved_offset(&st);
                saved_completed_count = st.completed_count;
                saved_temp_dir = st.temp_dir.clone();
            }
        }

        Ok(ProbeResult {
            url: url.to_string(),
            supports_range: info.supports_range,
            total_size: info.total_size,
            filename: info.filename,
            etag: info.etag,
            content_disposition: info.content_disposition,
            archive_id,
            has_saved_state,
            saved_completed,
            saved_offset,
            saved_completed_count,
            saved_temp_dir,
        })
    }

    async fn resolve_bound_adapters<FLog: FnMut(String)>(
        config: &ExtractionConfig,
        on_log: &mut FLog,
    ) -> Result<(Vec<BoundAdapter>, crate::http_stream::ProbeMetadata), String> {
        let threads = config.threads_per_adapter.max(1);
        let pool_size = (threads + 4).max(10);
        let proxy_opt = if config.proxy_url.trim().is_empty() {
            None
        } else {
            Some(config.proxy_url.as_str())
        };

        let mut candidates = if let Some(ref pre) = config.preselected_adapters {
            pre.clone()
        } else if config.dual_network_enabled {
            detect_working_adapters(true).await
        } else {
            vec![NetworkAdapterInfo {
                id: "default".into(),
                name: "Primary Route".into(),
                local_ip: None,
                public_ip: "Default".into(),
                url: None,
                enabled: true,
                same_public_ip_warning: false,
            }]
        };

        if !config.dual_network_enabled && candidates.len() > 1 {
            candidates.truncate(1);
        }
        candidates.retain(|c| c.enabled);
        if candidates.is_empty() {
            candidates.push(NetworkAdapterInfo {
                id: "default".into(),
                name: "Default Windows Route".into(),
                local_ip: None,
                public_ip: "Default".into(),
                url: None,
                enabled: true,
                same_public_ip_warning: false,
            });
        }

        if candidates.iter().any(|c| c.same_public_ip_warning) {
            on_log(
                "Warning: Multiple network adapters share the same Public IP. \
                 For true dual-ISP throughput, separate Wi-Fi & 5G USB tethering."
                    .into(),
            );
        }

        let mut probe_set = tokio::task::JoinSet::new();
        for (idx, ad) in candidates.into_iter().enumerate() {
            let ad_url = ad
                .local_ip
                .as_ref()
                .and_then(|ip| config.adapter_urls.get(ip))
                .filter(|u| !u.trim().is_empty())
                .cloned()
                .or_else(|| ad.url.clone())
                .unwrap_or_else(|| config.url.clone());

            let client = build_http_client_for_ip(
                ad.local_ip.as_deref(),
                proxy_opt,
                config.connect_timeout_secs,
                config.read_timeout_secs,
                pool_size,
            )?;
            let hdrs = config.headers.clone();
            probe_set.spawn(async move {
                let res = probe_remote_archive(&client, &ad_url, &hdrs).await;
                (idx, ad, ad_url, client, res)
            });
        }

        let mut results = Vec::new();
        while let Some(Ok(item)) = probe_set.join_next().await {
            results.push(item);
        }
        results.sort_by_key(|item| item.0);

        let mut bound = Vec::new();
        let mut ref_meta: Option<crate::http_stream::ProbeMetadata> = None;

        for (_idx, ad, ad_url, client, res) in results {
            match res {
                Ok(meta) => {
                    if let Some(ref existing_meta) = ref_meta {
                        if let (Some(exp), Some(got)) = (existing_meta.total_size, meta.total_size)
                        {
                            if exp != got {
                                on_log(format!(
                                    "[{}] Skipped: remote size mismatch ({got} != {exp}).",
                                    ad.name
                                ));
                                continue;
                            }
                        }
                    } else {
                        ref_meta = Some(meta);
                    }
                    on_log(format!(
                        "Network adapter ready: {} ({} | Pub: {})",
                        ad.name,
                        ad.local_ip.as_deref().unwrap_or("Default"),
                        ad.public_ip
                    ));
                    bound.push(BoundAdapter {
                        info: ad,
                        url: ad_url,
                        client,
                    });
                }
                Err(e) => {
                    on_log(format!(
                        "Adapter '{}' ({}) probe rejected link: {e}",
                        ad.name,
                        ad.local_ip.as_deref().unwrap_or("Default")
                    ));
                }
            }
        }

        if let (Some(meta), false) = (ref_meta, bound.is_empty()) {
            return Ok((bound, meta));
        }

        // Clean fallback via OS default routing if source-IP probes failed
        let default_client = build_http_client_for_ip(
            None,
            proxy_opt,
            config.connect_timeout_secs,
            config.read_timeout_secs,
            pool_size,
        )?;
        let meta = probe_remote_archive(&default_client, &config.url, &config.headers).await?;
        Ok((
            vec![BoundAdapter {
                info: NetworkAdapterInfo {
                    id: "default".into(),
                    name: "Default Windows Route".into(),
                    local_ip: None,
                    public_ip: "Default".into(),
                    url: Some(config.url.clone()),
                    enabled: true,
                    same_public_ip_warning: false,
                },
                url: config.url.clone(),
                client: default_client,
            }],
            meta,
        ))
    }

    pub async fn run<FLog, FProg, FPrompt>(
        &self,
        config: &ExtractionConfig,
        control: &TransferControl,
        mut on_log: FLog,
        mut on_progress: FProg,
        mut on_prompt: FPrompt,
    ) -> Result<ExtractionSummary, String>
    where
        FLog: FnMut(String),
        FProg: FnMut(ProgressUpdate),
        FPrompt: FnMut(PromptKind, String) -> bool,
    {
        apply_background_io_thread_priority();
        set_keep_awake(true);
        let _awake = KeepAwakeGuard;

        let out_dir = PathBuf::from(&config.out_dir);
        let state_dir = PathBuf::from(&config.state_dir);
        fs::create_dir_all(&out_dir)
            .map_err(|e| format!("Could not create/open output folder ({}): {e}", out_dir.display()))?;
        fs::create_dir_all(&state_dir)
            .map_err(|e| format!("Could not create/open temp/state folder ({}): {e}", state_dir.display()))?;

        let out_abs = fs::canonicalize(&out_dir).unwrap_or(out_dir);
        let state_abs = fs::canonicalize(&state_dir).unwrap_or(state_dir);
        let same_vol = is_same_volume(&out_abs, &state_abs);
        let extractor = find_extractor(config.custom_extractor_path.as_deref());

        on_log(format!("Output folder:       {}", out_abs.display()));
        on_log(format!("Resume/Temp folder:  {}", state_abs.display()));
        if same_vol {
            on_log("Drive mode: SAME volume (temp entry shares space with output drive)".into());
        } else {
            on_log("Drive mode: DIFFERENT volumes (temp entry isolated on separate drive)".into());
        }
        if extractor.available() {
            on_log(format!(
                "Extractor detected:  {} ({})",
                extractor.kind.as_deref().unwrap_or(""),
                extractor.path.as_deref().unwrap_or("")
            ));
        } else {
            on_log("Warning: WinRAR/7-Zip not found. Only Store (m0) entries can be extracted.".into());
        }

        on_progress(ProgressUpdate {
            status: Some(ExtractionStatus::Probing),
            ..Default::default()
        });
        on_log("Probing remote archive & active network adapters...".into());

        let (mut adapters, info) = Self::resolve_bound_adapters(config, &mut on_log).await?;

        let filename = info.filename.clone();
        let total_size = info.total_size;
        let etag = info.etag.clone();
        let archive_id = make_archive_id(&filename, total_size, &etag, &config.url);
        let state_path = state_abs.join(format!("{archive_id}.json"));

        on_log(format!(
            "Archive: {} | Size: {} | Range resume: {} | Active Nets: {} ({} streams/net)",
            filename,
            fmt_bytes(total_size),
            if info.supports_range { "YES" } else { "NO" },
            adapters.len(),
            config.threads_per_adapter.max(1)
        ));

        let allocate_fresh = || -> Result<(ArchiveState, PathBuf), String> {
            let fresh_dir = allocate_unique_temp_dir(&state_abs, &filename)?;
            let mut fresh_state = new_state(
                &archive_id,
                &filename,
                total_size,
                &etag,
                &fresh_dir.to_string_lossy(),
                &config.url,
                &out_abs.to_string_lossy(),
            );
            save_state(&state_path, &mut fresh_state, None)?;
            Ok((fresh_state, fresh_dir))
        };

        let existing = load_state(&state_path, None);
        let (mut state, mut job_temp_dir): (ArchiveState, PathBuf) = match existing {
            Some(st) if st.completed => {
                let prev_temp = st.temp_dir.clone();
                if verify_completed_files(&out_abs, &st) {
                    let msg = format!(
                        "'{filename}' is already completely downloaded and extracted ({} files, {}).\n\n\
                         Do you want to re-download and extract from scratch?",
                        st.completed_count,
                        fmt_bytes(Some(st.total_unpacked_bytes))
                    );
                    on_log("Archive already completed on disk.".into());
                    if !on_prompt(PromptKind::AlreadyCompleted, msg) {
                        on_progress(ProgressUpdate {
                            status: Some(ExtractionStatus::Completed),
                            archive_name: filename.clone(),
                            overall_bytes_done: total_size.unwrap_or(0),
                            overall_bytes_total: total_size,
                            completed_files: st.completed_count,
                            total_unpacked_bytes: st.total_unpacked_bytes,
                            peak_temp_bytes: st.peak_temp,
                            archive_format: st.format.clone(),
                            ..Default::default()
                        });
                        return Ok(ExtractionSummary {
                            status: ExtractionStatus::Completed,
                            message: "Already downloaded and verified on disk.".into(),
                            archive_id,
                            filename,
                            completed_files: st.completed_count,
                            total_unpacked_bytes: st.total_unpacked_bytes,
                            peak_temp_bytes: st.peak_temp,
                            out_dir: out_abs.to_string_lossy().into_owned(),
                            state_dir: state_abs.to_string_lossy().into_owned(),
                            temp_dir: prev_temp,
                        });
                    }
                    allocate_fresh()?
                } else {
                    on_log("Previous completion state found, but files are missing on disk. Starting fresh.".into());
                    allocate_fresh()?
                }
            }
            Some(mut st) => {
                let saved_pos = get_saved_offset(&st);
                let prev_temp = st.temp_dir.clone();
                if !st.etag.is_empty() && !etag.is_empty() && st.etag != etag {
                    on_log("Warning: Server ETag changed since last session (filename & size match).".into());
                }
                if !info.supports_range && saved_pos > 0 {
                    let msg = format!(
                        "The current URL does not support HTTP Range resume, but saved progress exists at {}.\n\n\
                         Restart download from 0%?",
                        fmt_bytes(Some(saved_pos))
                    );
                    if !on_prompt(PromptKind::RangeUnsupportedRestart, msg) {
                        on_log("Paused cleanly without overwriting saved progress.".into());
                        return Ok(ExtractionSummary {
                            status: ExtractionStatus::Paused,
                            message: "Range resume unsupported by link; existing progress kept safe.".into(),
                            archive_id,
                            filename,
                            completed_files: st.completed_count,
                            total_unpacked_bytes: st.total_unpacked_bytes,
                            peak_temp_bytes: st.peak_temp,
                            out_dir: out_abs.to_string_lossy().into_owned(),
                            state_dir: state_abs.to_string_lossy().into_owned(),
                            temp_dir: prev_temp,
                        });
                    }
                    if !prev_temp.is_empty() {
                        safe_remove(&Path::new(&prev_temp).join(format!("{archive_id}.part.rar")));
                    }
                    safe_remove(&state_abs.join(format!("{archive_id}.part.rar")));
                    allocate_fresh()?
                } else {
                    let jdir = if st.temp_dir.is_empty() {
                        let d = allocate_unique_temp_dir(&state_abs, &filename)?;
                        st.temp_dir = d.to_string_lossy().into_owned();
                        d
                    } else {
                        let d = PathBuf::from(&st.temp_dir);
                        fs::create_dir_all(&d)
                            .map_err(|e| format!("Failed restoring session temp dir: {e}"))?;
                        d
                    };
                    st.url = config.url.clone();
                    st.out_dir = out_abs.to_string_lossy().into_owned();
                    st.status = "downloading".into();
                    save_state(&state_path, &mut st, None)?;
                    if saved_pos > 0 {
                        on_log(format!(
                            "Resuming previous session at {} ({} files already extracted).",
                            fmt_bytes(Some(saved_pos)),
                            st.completed_count
                        ));
                    }
                    (st, jdir)
                }
            }
            None => allocate_fresh()?,
        };

        let mut temp_rar = job_temp_dir.join(format!("{archive_id}.part.rar"));
        let legacy_temp = state_abs.join(format!("{archive_id}.part.rar"));
        if legacy_temp.is_file() && !temp_rar.is_file() {
            if fs::rename(&legacy_temp, &temp_rar).is_err() {
                temp_rar = legacy_temp;
            }
        }

        on_log(format!("Session Temp folder: {}", job_temp_dir.display()));

        self.run_rar5_with_resume(
            &mut adapters,
            info.supports_range,
            config,
            &out_abs,
            &state_abs,
            &mut job_temp_dir,
            &state_path,
            &mut temp_rar,
            &mut state,
            total_size,
            &extractor,
            control,
            &mut on_log,
            &mut on_progress,
            &mut on_prompt,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_entry_progress<FProg: FnMut(ProgressUpdate)>(
        on_progress: &mut FProg,
        state: &ArchiveState,
        rel_name: &str,
        mode: &str,
        written: u64,
        data_size: u64,
        data_offset: u64,
        total_size: Option<u64>,
        speed: f64,
        avg_speed: f64,
        peak_speed: f64,
        pieces_done: u64,
        pieces_total: u64,
        adapter_speeds: Vec<AdapterSpeedSample>,
    ) {
        let overall_done = data_offset.saturating_add(written);
        let eta = if speed > 0.0 {
            if let Some(tot) = total_size.filter(|&t| t > overall_done) {
                Some((tot - overall_done) as f64 / speed)
            } else if data_size > written {
                Some((data_size - written) as f64 / speed)
            } else {
                None
            }
        } else {
            None
        };

        on_progress(ProgressUpdate {
            status: Some(ExtractionStatus::Running),
            archive_name: state.filename.clone(),
            current_file: rel_name.to_string(),
            current_mode: mode.to_string(),
            file_bytes_done: written,
            file_bytes_total: data_size,
            overall_bytes_done: overall_done,
            overall_bytes_total: total_size,
            speed_bps: speed,
            avg_speed_bps: avg_speed,
            peak_speed_bps: peak_speed,
            min_speed_bps: 0.0,
            eta_seconds: eta,
            completed_files: state.completed_count,
            total_unpacked_bytes: state.total_unpacked_bytes,
            peak_temp_bytes: state.peak_temp,
            archive_format: state.format.clone(),
            is_solid: state.archive_solid,
            pieces_done,
            pieces_total,
            adapter_speeds,
        });
    }

    /// Fetch exact byte slice using any healthy adapter via HTTP Range.
    async fn fetch_exact_range_any(
        adapters: &[BoundAdapter],
        headers: &std::collections::HashMap<String, String>,
        start_offset: u64,
        length: usize,
        expected_total: Option<u64>,
    ) -> Result<Vec<u8>, StreamError> {
        let mut last_err = None;
        let control = TransferControl::new();
        for ad in adapters {
            match open_stream_range(
                &ad.client,
                &ad.url,
                start_offset,
                Some(start_offset + length as u64 - 1),
                expected_total,
                headers,
            )
            .await
            {
                Ok((resp, true)) => {
                    let mut reader = StreamReader::new(resp, start_offset, &control, 0.0);
                    match reader.read_exact(length).await {
                        Ok(bytes) => return Ok(bytes),
                        Err(e) => last_err = Some(e),
                    }
                }
                Ok((_, false)) => {
                    last_err = Some(StreamError::Protocol("Server ignored Range request.".into()));
                }
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| StreamError::Transport("Range fetch failed on all adapters.".into())))
    }

    /// Verify previously downloaded 8 MiB pieces on disk using BLAKE2b digests,
    /// repairing the compressed RAR5 container prefix if damaged, and marking
    /// corrupted pieces `None` for clean torrent-style re-download.
    pub async fn verify_parallel_pieces_on_disk<FLog: FnMut(String)>(
        adapters: &[BoundAdapter],
        headers: &std::collections::HashMap<String, String>,
        file_path: &Path,
        base_offset: usize,
        pending: &PendingEntry,
        is_store: bool,
        total_size: Option<u64>,
        on_log: &mut FLog,
    ) -> Result<Option<Vec<Option<String>>>, StreamError> {
        if !file_path.is_file() {
            return Ok(None);
        }
        let data_size = pending.data_size;
        let piece_size = pending.piece_size.max(64 * 1024);
        let num_pieces = data_size.div_ceil(piece_size) as usize;
        let mut piece_hashes = pending.piece_hashes.clone();
        if piece_hashes.len() != num_pieces {
            return Ok(None);
        }

        let actual_size = fs::metadata(file_path).map(|m| m.len()).unwrap_or(0);
        if actual_size < base_offset as u64 {
            return Ok(None);
        }

        if !is_store {
            if let Some(ref exp_prefix_hash) = pending.prefix_hash {
                let mut f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(file_path)
                    .map_err(|e| StreamError::Protocol(e.to_string()))?;
                let mut cur_prefix = vec![0u8; base_offset];
                let n = f.read(&mut cur_prefix).unwrap_or(0);
                if n != base_offset || &blake_hex(&cur_prefix) != exp_prefix_hash {
                    on_log("Repairing damaged compressed temp header prefix...".into());
                    let raw_hdr = if let Some(ref hex_str) = pending.raw_hdr_hex {
                        hex_decode(hex_str).ok_or_else(|| {
                            StreamError::Protocol("Corrupt hex header in checkpoint".into())
                        })?
                    } else {
                        let hdr_len = (pending.data_offset - pending.hdr_offset) as usize;
                        Self::fetch_exact_range_any(
                            adapters,
                            headers,
                            pending.hdr_offset,
                            hdr_len,
                            total_size,
                        )
                        .await?
                    };
                    if !verify_rar5_raw_header(&raw_hdr) {
                        return Err(StreamError::OverlapMismatch(
                            "RAR5 header CRC mismatch while repairing prefix.".into(),
                        ));
                    }
                    let mut rebuilt = Vec::with_capacity(base_offset);
                    rebuilt.extend_from_slice(RAR5_SIGNATURE);
                    rebuilt.extend_from_slice(&main_hdr());
                    rebuilt.extend_from_slice(&raw_hdr);
                    if rebuilt.len() != base_offset {
                        return Ok(None);
                    }
                    f.seek(SeekFrom::Start(0))
                        .map_err(|e| StreamError::Protocol(e.to_string()))?;
                    f.write_all(&rebuilt)
                        .and_then(|()| f.flush())
                        .and_then(|()| f.sync_all())
                        .map_err(|e| StreamError::Protocol(e.to_string()))?;
                }
            }
        }

        let mut bad_count = 0usize;
        let saved_indices: Vec<usize> = piece_hashes
            .iter()
            .enumerate()
            .filter_map(|(i, h)| h.as_ref().map(|_| i))
            .collect();

        if !saved_indices.is_empty() {
            let mut f = File::open(file_path).map_err(|e| StreamError::Protocol(e.to_string()))?;
            let mut buf = vec![0u8; piece_size as usize];
            for i in saved_indices {
                let p_len = piece_size.min(data_size - (i as u64) * piece_size) as usize;
                let off = base_offset as u64 + (i as u64) * piece_size;
                if f.seek(SeekFrom::Start(off)).is_err()
                    || f.read_exact(&mut buf[..p_len]).is_err()
                    || blake_hex(&buf[..p_len]) != *piece_hashes[i].as_ref().unwrap()
                {
                    piece_hashes[i] = None;
                    bad_count += 1;
                }
            }
            if bad_count > 0 {
                on_log(format!(
                    "[TORRENT REPAIR] Found {bad_count} damaged 8 MB piece(s) — queuing only those blocks for re-download."
                ));
            }
        }

        Ok(Some(piece_hashes))
    }

    /// Download 8 MiB pieces concurrently across all active IPv4 adapters (`threads_per_adapter` per net),
    /// verifying each 8 MiB block via BLAKE2b before writing to disk and checkpointing every 2s.
    #[allow(clippy::too_many_arguments)]
    async fn download_pieces_parallel<FLog, FProg>(
        adapters: &[BoundAdapter],
        headers: &std::collections::HashMap<String, String>,
        file_path: &Path,
        base_offset: usize,
        state_path: &Path,
        state: &mut ArchiveState,
        pending: &mut PendingEntry,
        total_size: Option<u64>,
        control: &TransferControl,
        threads_per_adapter: usize,
        bandwidth_limit_mbps: f64,
        on_log: &mut FLog,
        on_progress: &mut FProg,
    ) -> Result<bool, StreamError>
    where
        FLog: FnMut(String),
        FProg: FnMut(ProgressUpdate),
    {
        let data_size = pending.data_size;
        let data_offset = pending.data_offset;
        let piece_size = pending.piece_size.max(64 * 1024);
        let num_pieces = pending.piece_hashes.len();
        let mut work_q = VecDeque::new();
        let mut initial_done_bytes = 0u64;
        let mut initial_done_count = 0usize;

        for (i, h) in pending.piece_hashes.iter().enumerate() {
            let p_len = piece_size.min(data_size - (i as u64) * piece_size);
            if h.is_some() {
                initial_done_bytes += p_len;
                initial_done_count += 1;
            } else {
                work_q.push_back(i);
            }
        }
        if work_q.is_empty() {
            return Ok(true);
        }

        let fh = OpenOptions::new()
            .read(true)
            .write(true)
            .open(file_path)
            .map_err(|e| StreamError::Protocol(e.to_string()))?;

        struct SharedParallel {
            queue: VecDeque<usize>,
            file: File,
            piece_hashes: Vec<Option<String>>,
            done_bytes: u64,
            done_count: usize,
            in_flight: Vec<u64>,
            trackers: Vec<RollingSpeedTracker>,
            total_tracker: RollingSpeedTracker,
            dead_adapters: HashSet<usize>,
            last_save: Instant,
            dirty: usize,
            fatal_err: Option<StreamError>,
        }

        let shared = Arc::new(Mutex::new(SharedParallel {
            queue: work_q,
            file: fh,
            piece_hashes: pending.piece_hashes.clone(),
            done_bytes: initial_done_bytes,
            done_count: initial_done_count,
            in_flight: vec![0; adapters.len()],
            trackers: vec![RollingSpeedTracker::new(3.0); adapters.len()],
            total_tracker: RollingSpeedTracker::new(3.0),
            dead_adapters: HashSet::new(),
            last_save: Instant::now(),
            dirty: 0,
            fatal_err: None,
        }));

        let abort_ctrl = TransferControl::new();
        let state_path_own = state_path.to_path_buf();
        let state_clone = state.clone();
        let pending_clone = pending.clone();
        let headers_own = headers.clone();
        let adapter_count = adapters.len();
        let total_threads = threads_per_adapter.max(1);
        let per_worker_rate = if bandwidth_limit_mbps > 0.0 {
            let active_total = (adapters.len() * total_threads).max(1) as f64;
            bandwidth_limit_mbps / active_total
        } else {
            0.0
        };

        let mut handles = Vec::new();
        for (ad_idx, ad) in adapters.iter().enumerate() {
            let q_len = shared.lock().unwrap().queue.len().max(1);
            let spawn_cnt = total_threads.min(q_len);
            for _ in 0..spawn_cnt {
                let shared_c = shared.clone();
                let ad_c = ad.clone();
                let hdrs_c = headers_own.clone();
                let ctrl_c = control.clone();
                let abort_c = abort_ctrl.clone();
                let spath_c = state_path_own.clone();
                let mut st_snap = state_clone.clone();
                let mut pend_snap = pending_clone.clone();

                let h = tokio::spawn(async move {
                    apply_background_io_thread_priority();
                    let mut cancel_rx = ctrl_c.subscribe_cancel();
                    let mut pause_rx = ctrl_c.subscribe_pause();

                    loop {
                        if *cancel_rx.borrow() || abort_c.is_cancelled() {
                            return;
                        }
                        while *pause_rx.borrow() {
                            tokio::select! {
                                _ = cancel_rx.changed() => { if *cancel_rx.borrow() { return; } }
                                r = pause_rx.changed() => { if r.is_err() { break; } }
                            }
                        }

                        let piece_idx = {
                            let mut g = shared_c.lock().unwrap();
                            if g.dead_adapters.contains(&ad_idx) || g.done_count >= num_pieces {
                                return;
                            }
                            match g.queue.pop_front() {
                                Some(idx) => idx,
                                None => return,
                            }
                        };

                        let p_start = data_offset + (piece_idx as u64) * piece_size;
                        let p_len = piece_size.min(data_size - (piece_idx as u64) * piece_size) as usize;
                        let p_end = p_start + p_len as u64 - 1;
                        let mut success = false;
                        let mut expired_hit = false;

                        for attempt in 1..=5u32 {
                            if *cancel_rx.borrow() || abort_c.is_cancelled() {
                                shared_c.lock().unwrap().queue.push_front(piece_idx);
                                return;
                            }

                            let mut got = 0usize;
                            let mut buf = Vec::with_capacity(p_len);
                            match open_stream_range(
                                &ad_c.client,
                                &ad_c.url,
                                p_start,
                                Some(p_end),
                                total_size,
                                &hdrs_c,
                            )
                            .await
                            {
                                Ok((resp, true)) => {
                                    let mut reader = StreamReader::new(resp, p_start, &ctrl_c, per_worker_rate);
                                    let read_res = reader
                                        .stream_to(p_len as u64, |chunk| {
                                            if abort_c.is_cancelled() {
                                                return Err("Aborted".into());
                                            }
                                            buf.extend_from_slice(chunk);
                                            let n = chunk.len() as u64;
                                            got += chunk.len();
                                            let mut g = shared_c.lock().unwrap();
                                            g.in_flight[ad_idx] += n;
                                            g.trackers[ad_idx].add(n);
                                            g.total_tracker.add(n);
                                            Ok(())
                                        })
                                        .await;

                                     match read_res {
                                        Ok(()) if buf.len() == p_len => {
                                            let p_hash = blake_hex(&buf);
                                            let mut g = shared_c.lock().unwrap();
                                            let write_off = base_offset as u64 + (piece_idx as u64) * piece_size;
                                            if let Err(e) = g.file.seek(SeekFrom::Start(write_off)).and_then(|_| g.file.write_all(&buf)) {
                                                g.fatal_err = Some(StreamError::Protocol(format!("Piece write failed: {e}")));
                                                abort_c.request_cancel();
                                                return;
                                            }
                                            let _ = g.file.flush();
                                            g.piece_hashes[piece_idx] = Some(p_hash);
                                            g.done_bytes += p_len as u64;
                                            g.done_count += 1;
                                            g.in_flight[ad_idx] = g.in_flight[ad_idx].saturating_sub(got as u64);
                                            g.dirty += 1;

                                            if g.last_save.elapsed().as_secs_f64() >= PARALLEL_SAVE_SECS {
                                                let _ = g.file.sync_all();
                                                pend_snap.piece_hashes = g.piece_hashes.clone();
                                                pend_snap.synced_data = g.done_bytes;
                                                st_snap.in_progress = Some(pend_snap.clone());
                                                let _ = save_state(&spath_c, &mut st_snap, None);
                                                g.last_save = Instant::now();
                                                g.dirty = 0;
                                            }
                                            success = true;
                                            break;
                                        }
                                        Ok(()) => {
                                            let mut g = shared_c.lock().unwrap();
                                            g.in_flight[ad_idx] = g.in_flight[ad_idx].saturating_sub(got as u64);
                                        }
                                        Err(StreamError::Cancelled) => {
                                            let mut g = shared_c.lock().unwrap();
                                            g.in_flight[ad_idx] = g.in_flight[ad_idx].saturating_sub(got as u64);
                                            g.queue.push_front(piece_idx);
                                            return;
                                        }
                                        Err(_) => {
                                            let mut g = shared_c.lock().unwrap();
                                            g.in_flight[ad_idx] = g.in_flight[ad_idx].saturating_sub(got as u64);
                                        }
                                    }
                                }
                                Ok((_, false)) => {
                                    shared_c.lock().unwrap().fatal_err = Some(StreamError::OverlapMismatch(
                                        "Server ignored Range request in parallel mode.".into(),
                                    ));
                                    abort_c.request_cancel();
                                    return;
                                }
                                Err(StreamError::LinkExpired(_)) => {
                                    expired_hit = true;
                                    break;
                                }
                                Err(e @ StreamError::OverlapMismatch(_)) => {
                                    shared_c.lock().unwrap().fatal_err = Some(e);
                                    abort_c.request_cancel();
                                    return;
                                }
                                Err(_) => {}
                            }

                            if attempt < 5 && !*cancel_rx.borrow() && !abort_c.is_cancelled() {
                                tokio::time::sleep(Duration::from_millis((1500 * attempt as u64).min(8000))).await;
                            }
                        }

                        if !success {
                            let mut g = shared_c.lock().unwrap();
                            g.queue.push_front(piece_idx);
                            let all_dead = {
                                g.dead_adapters.insert(ad_idx);
                                g.dead_adapters.len() >= adapter_count
                            };
                            if all_dead {
                                g.fatal_err = Some(if expired_hit {
                                    StreamError::LinkExpired("Link expired on all adapters.".into())
                                } else {
                                    StreamError::Transport("All network adapters interrupted.".into())
                                });
                                abort_c.request_cancel();
                            }
                            return;
                        }
                    }
                });
                handles.push(h);
            }
        }

        // Non-blocking UI progress monitor (~4 Hz) until all adapter workers complete
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if control.is_cancelled() {
                abort_ctrl.request_cancel();
            }

            let all_finished = handles.iter().all(|h| h.is_finished());
            {
                let mut g = shared.lock().unwrap();
                let paused = control.is_paused();
                let mut ad_speeds = Vec::with_capacity(adapters.len());
                let (tot_speed, avg_speed, peak_speed) = if paused {
                    for tr in &mut g.trackers {
                        tr.reset_window();
                    }
                    g.total_tracker.reset_window();
                    for (i, ad) in adapters.iter().enumerate() {
                        ad_speeds.push(AdapterSpeedSample {
                            id: ad.info.id.clone(),
                            name: ad.info.name.clone(),
                            local_ip: ad.info.local_ip.clone().unwrap_or_else(|| "Default".into()),
                            public_ip: ad.info.public_ip.clone(),
                            speed_bps: 0.0,
                            min_speed_bps: g.trackers[i].min_bps(),
                            peak_speed_bps: g.trackers[i].peak_bps(),
                            bytes_transferred: g.trackers[i].total_bytes(),
                            active: !g.dead_adapters.contains(&i),
                        });
                    }
                    (0.0, g.total_tracker.avg_bps(), g.total_tracker.peak_bps())
                } else {
                    for (i, ad) in adapters.iter().enumerate() {
                        let spd = if g.dead_adapters.contains(&i) {
                            0.0
                        } else {
                            g.trackers[i].current_bps()
                        };
                        ad_speeds.push(AdapterSpeedSample {
                            id: ad.info.id.clone(),
                            name: ad.info.name.clone(),
                            local_ip: ad.info.local_ip.clone().unwrap_or_else(|| "Default".into()),
                            public_ip: ad.info.public_ip.clone(),
                            speed_bps: spd,
                            min_speed_bps: g.trackers[i].min_bps(),
                            peak_speed_bps: g.trackers[i].peak_bps(),
                            bytes_transferred: g.trackers[i].total_bytes(),
                            active: !g.dead_adapters.contains(&i),
                        });
                    }
                    let tot = g.total_tracker.current_bps();
                    let avg = g.total_tracker.avg_bps();
                    let pk = g.total_tracker.peak_bps();
                    (tot, avg, pk)
                };

                let cur_bytes = g
                    .done_bytes
                    .saturating_add(g.in_flight.iter().sum::<u64>())
                    .min(data_size);
                let active_nets = adapters.len().saturating_sub(g.dead_adapters.len()).max(1);
                let mode_str = format!(
                    "Multi-Net ({}x Net · {} streams)",
                    active_nets,
                    active_nets * total_threads
                );
                Self::emit_entry_progress(
                    on_progress,
                    state,
                    &pending.name,
                    &mode_str,
                    cur_bytes,
                    data_size,
                    data_offset,
                    total_size,
                    tot_speed,
                    avg_speed,
                    peak_speed,
                    g.done_count as u64,
                    num_pieces as u64,
                    ad_speeds,
                );
            }

            if all_finished {
                break;
            }
        }

        for h in handles {
            let _ = h.await;
        }

        // Flush final piece state to disk atomically
        let (all_done, final_hashes, final_bytes, fatal_err) = {
            let mut g = shared.lock().unwrap();
            let _ = g.file.flush();
            let _ = g.file.sync_all();
            let all_ok = g.piece_hashes.iter().all(Option::is_some);
            (all_ok, g.piece_hashes.clone(), g.done_bytes, g.fatal_err.take())
        };

        pending.piece_hashes = final_hashes;
        pending.synced_data = final_bytes;
        state.in_progress = Some(pending.clone());
        let _ = save_state(state_path, state, None);

        if control.is_cancelled() {
            return Err(StreamError::Cancelled);
        }
        if let Some(err) = fatal_err {
            on_log(format!("Parallel download interrupted: {err}"));
            return Err(err);
        }
        Ok(all_done)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_parallel_entry<FLog, FProg>(
        adapters: &[BoundAdapter],
        headers: &std::collections::HashMap<String, String>,
        out_dir: &Path,
        temp_dir: &Path,
        state_path: &Path,
        temp_rar: &Path,
        state: &mut ArchiveState,
        mut pending: PendingEntry,
        resuming: bool,
        total_size: Option<u64>,
        extractor: &ExtractorInfo,
        allow_retry: bool,
        control: &TransferControl,
        threads_per_adapter: usize,
        bandwidth_limit_mbps: f64,
        safety_buffer: u64,
        on_log: &mut FLog,
        on_progress: &mut FProg,
    ) -> Result<&'static str, StreamError>
    where
        FLog: FnMut(String),
        FProg: FnMut(ProgressUpdate),
    {
        let rel_name = pending.name.clone();
        let is_store = pending.kind == "store";
        let data_offset = pending.data_offset;
        let data_size = pending.data_size;
        let next_offset = pending.next_offset;
        let unpacked_size = pending.unpacked_size;
        let expected_crc = pending.expected_crc;
        let piece_size = pending.piece_size.max(64 * 1024);
        let num_pieces = data_size.div_ceil(piece_size) as usize;
        let end_bytes = end_hdr();

        let (file_path, base_offset, target_opt) = if is_store {
            let Some(target) = safe_target_path(out_dir, &rel_name) else {
                state.in_progress = None;
                state.next_header_offset = next_offset;
                let _ = save_state(state_path, state, None);
                return Ok("ok");
            };
            if let Some(p) = target.parent() {
                fs::create_dir_all(p).map_err(|e| StreamError::Protocol(e.to_string()))?;
            }
            (PathBuf::from(format!("{}.rarpart", target.display())), 0usize, Some(target))
        } else {
            fs::create_dir_all(temp_dir).map_err(|e| StreamError::Protocol(e.to_string()))?;
            (temp_rar.to_path_buf(), pending.prefix_len, None)
        };

        if resuming {
            let verified_opt = Self::verify_parallel_pieces_on_disk(
                adapters,
                headers,
                &file_path,
                base_offset,
                &pending,
                is_store,
                total_size,
                on_log,
            )
            .await?;
            let Some(verified_hashes) = verified_opt else {
                safe_remove(&file_path);
                return Ok("retry");
            };
            pending.piece_hashes = verified_hashes;
            let done_b: u64 = pending
                .piece_hashes
                .iter()
                .enumerate()
                .filter_map(|(i, h)| {
                    h.as_ref()
                        .map(|_| piece_size.min(data_size - (i as u64) * piece_size))
                })
                .sum();
            pending.synced_data = done_b;
            state.in_progress = Some(pending.clone());
            let _ = save_state(state_path, state, None);

            let actual_sz = fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);
            if is_store {
                check_store_space(out_dir, data_size.saturating_sub(actual_sz), &rel_name, safety_buffer)
                    .map_err(StreamError::Protocol)?;
            } else {
                let target_temp = base_offset as u64 + data_size + end_bytes.len() as u64;
                check_compressed_space_with_buffer(
                    out_dir,
                    temp_dir,
                    target_temp.saturating_sub(actual_sz),
                    unpacked_size,
                    &rel_name,
                    safety_buffer,
                )
                .map_err(StreamError::Protocol)?;
            }
            on_log(format!(
                "Resuming Parallel ({}x Net, 8 MB blocks): {} [{} / {} verified]",
                adapters.len(),
                rel_name,
                fmt_bytes(Some(done_b)),
                fmt_bytes(Some(data_size))
            ));
        } else {
            if is_store {
                check_store_space(out_dir, data_size, &rel_name, safety_buffer)
                    .map_err(StreamError::Protocol)?;
                let mut f = File::create(&file_path).map_err(|e| StreamError::Protocol(e.to_string()))?;
                let _ = f.flush();
                let _ = f.sync_all();
            } else {
                check_compressed_space_with_buffer(
                    out_dir,
                    temp_dir,
                    data_size,
                    unpacked_size,
                    &rel_name,
                    safety_buffer,
                )
                .map_err(StreamError::Protocol)?;
                let raw_hdr = pending
                    .raw_hdr_hex
                    .as_deref()
                    .and_then(hex_decode)
                    .ok_or_else(|| StreamError::Protocol("Missing raw header bytes for parallel temp file".into()))?;
                let mut prefix = Vec::with_capacity(base_offset);
                prefix.extend_from_slice(RAR5_SIGNATURE);
                prefix.extend_from_slice(&main_hdr());
                prefix.extend_from_slice(&raw_hdr);
                let mut f = File::create(&file_path).map_err(|e| StreamError::Protocol(e.to_string()))?;
                f.write_all(&prefix)
                    .and_then(|()| f.flush())
                    .and_then(|()| f.sync_all())
                    .map_err(|e| StreamError::Protocol(e.to_string()))?;
                pending.prefix_hash = Some(blake_hex(&prefix));
            }

            pending.piece_hashes = vec![None; num_pieces];
            pending.synced_data = 0;
            pending.parallel_mode = true;
            state.in_progress = Some(pending.clone());
            let _ = save_state(state_path, state, None);

            on_log(format!(
                "Downloading Parallel ({}x Net, {threads_per_adapter} streams/net, {num_pieces}x {} MB blocks): {rel_name} ({})",
                adapters.len(),
                piece_size / (1024 * 1024),
                fmt_bytes(Some(data_size))
            ));
        }

        let all_done = Self::download_pieces_parallel(
            adapters,
            headers,
            &file_path,
            base_offset,
            state_path,
            state,
            &mut pending,
            total_size,
            control,
            threads_per_adapter,
            bandwidth_limit_mbps,
            on_log,
            on_progress,
        )
        .await?;

        if !all_done {
            return Err(StreamError::Transport("Parallel pieces incomplete".into()));
        }

        if is_store {
            if let Some(exp) = expected_crc {
                on_log(format!("Verifying Store CRC32 for '{rel_name}'..."));
                let calc = calc_file_crc_prefix(&file_path, data_size).map_err(StreamError::Protocol)?;
                if calc != exp {
                    safe_remove(&file_path);
                    if allow_retry {
                        on_log(format!("CRC mismatch on '{rel_name}'; retrying cleanly."));
                        return Ok("retry");
                    }
                    return Err(StreamError::Protocol(format!(
                        "CRC mismatch on '{rel_name}': got {calc:08X}, expected {exp:08X}"
                    )));
                }
            }
            if let Some(target) = target_opt {
                fs::rename(&file_path, &target).map_err(|e| StreamError::Protocol(e.to_string()))?;
            }
            state.in_progress = None;
            state.next_header_offset = next_offset;
            record_completed_file(state, &rel_name, data_size);
            let _ = save_state(state_path, state, None);
            on_log(format!("  [OK] {rel_name}"));
            return Ok("ok");
        }

        // Compressed entry: append RAR5 END_HDR and unpack silently with background CPU priority
        {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&file_path)
                .map_err(|e| StreamError::Protocol(e.to_string()))?;
            let target_end_off = base_offset as u64 + data_size;
            f.set_len(target_end_off)
                .and_then(|()| f.seek(SeekFrom::Start(target_end_off)))
                .and_then(|_| f.write_all(&end_bytes))
                .and_then(|()| f.flush())
                .and_then(|()| f.sync_all())
                .map_err(|e| StreamError::Protocol(e.to_string()))?;
        }

        // Clear download rate to 0 B/s while external extractor runs on local disk
        Self::emit_entry_progress(
            on_progress,
            state,
            &rel_name,
            "Decompressing (Disk)",
            data_size,
            data_size,
            data_offset,
            total_size,
            0.0,
            0.0,
            0.0,
            0,
            0,
            Vec::new(),
        );

        Self::unpack_temp_rar(
            extractor,
            out_dir,
            temp_rar,
            &rel_name,
            resuming,
            allow_retry,
            data_size,
            unpacked_size,
            next_offset,
            state_path,
            state,
            on_log,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn unpack_temp_rar<FLog: FnMut(String)>(
        extractor: &ExtractorInfo,
        out_dir: &Path,
        temp_rar: &Path,
        rel_name: &str,
        resuming: bool,
        allow_retry: bool,
        data_size: u64,
        unpacked_size: u64,
        next_offset: u64,
        state_path: &Path,
        state: &mut ArchiveState,
        on_log: &mut FLog,
    ) -> Result<&'static str, StreamError> {
        let exe_path = extractor
            .path
            .clone()
            .ok_or_else(|| StreamError::Protocol("Extractor executable path unavailable".into()))?;
        let exe_kind = extractor.kind.clone().unwrap_or_default();
        let out_dir_own = out_dir.to_path_buf();
        let temp_rar_own = temp_rar.to_path_buf();

        let unpack_out = tokio::task::spawn_blocking(move || {
            let mut cmd = Command::new(&exe_path);
            if exe_kind == "unrar" {
                cmd.args(["x", "-y", "-o+", "-p-"]).arg(&temp_rar_own);
            } else {
                cmd.args(["x", "-y", "-aoa", "-p"]).arg(&temp_rar_own);
            }
            cmd.current_dir(&out_dir_own)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            configure_background_child_command(&mut cmd);
            cmd.output()
        })
        .await
        .map_err(|e| StreamError::Protocol(format!("Unpack task join error: {e}")))?
        .map_err(|e| StreamError::Protocol(format!("Failed spawning extractor: {e}")))?;

        if !unpack_out.status.success() {
            let stderr = String::from_utf8_lossy(&unpack_out.stderr);
            let stdout = String::from_utf8_lossy(&unpack_out.stdout);
            let err_msg = if !stderr.trim().is_empty() {
                stderr.trim().to_string()
            } else {
                stdout.trim().to_string()
            };
            let code = unpack_out.status.code().unwrap_or(-1);
            if resuming && allow_retry {
                on_log(format!(
                    "[{} error on resumed file] Re-downloading '{rel_name}' cleanly...",
                    extractor.kind.as_deref().unwrap_or("extractor")
                ));
                safe_remove(temp_rar);
                return Ok("retry");
            }
            return Err(StreamError::Protocol(format!(
                "{} failed (exit code {code}) on '{rel_name}': {err_msg}",
                extractor.kind.as_deref().unwrap_or("extractor")
            )));
        }

        if data_size > state.peak_temp {
            state.peak_temp = data_size;
        }
        state.in_progress = None;
        state.next_header_offset = next_offset;
        record_completed_file(state, rel_name, unpacked_size);
        let _ = save_state(state_path, state, None);
        safe_remove(temp_rar);
        on_log(format!("  [OK] {rel_name}"));
        Ok("ok")
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_store_entry<FLog, FProg>(
        reader: Option<&mut StreamReader>,
        out_dir: &Path,
        state_path: &Path,
        state: &mut ArchiveState,
        mut pending: PendingEntry,
        resuming: bool,
        total_size: Option<u64>,
        allow_retry: bool,
        safety_buffer: u64,
        on_log: &mut FLog,
        on_progress: &mut FProg,
    ) -> Result<&'static str, StreamError>
    where
        FLog: FnMut(String),
        FProg: FnMut(ProgressUpdate),
    {
        let rel_name = pending.name.clone();
        let data_offset = pending.data_offset;
        let data_size = pending.data_size;
        let next_offset = pending.next_offset;
        let expected_crc = pending.expected_crc;
        let mut synced_data = if resuming { pending.synced_data } else { 0 };

        let Some(target) = safe_target_path(out_dir, &rel_name) else {
            if let Some(r) = reader {
                if data_size > synced_data {
                    r.discard_exact(data_size - synced_data).await?;
                }
            }
            state.in_progress = None;
            state.next_header_offset = next_offset;
            let _ = save_state(state_path, state, None);
            return Ok("ok");
        };

        let part_path = PathBuf::from(format!("{}.rarpart", target.display()));
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|e| StreamError::Protocol(e.to_string()))?;
        }

        let (mut writer, mut crc_hasher) = if resuming && synced_data > 0 {
            let meta_ok = fs::metadata(&part_path)
                .map(|m| m.len() >= synced_data)
                .unwrap_or(false);
            if !meta_ok {
                on_log(format!(
                    "Partial file '{rel_name}' missing/incomplete; retrying entry cleanly."
                ));
                safe_remove(&part_path);
                return Ok("retry");
            }
            on_log(format!(
                "Resuming (Store): {rel_name} [{} / {} saved]",
                fmt_bytes(Some(synced_data)),
                fmt_bytes(Some(data_size))
            ));
            let prefix_crc =
                calc_file_crc_prefix(&part_path, synced_data).map_err(StreamError::Protocol)?;
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&part_path)
                .map_err(|e| StreamError::Protocol(e.to_string()))?;
            f.set_len(synced_data)
                .map_err(|e| StreamError::Protocol(e.to_string()))?;
            f.seek(SeekFrom::Start(synced_data))
                .map_err(|e| StreamError::Protocol(e.to_string()))?;
            (
                BufWriter::with_capacity(DISK_WRITE_BUFFER_SIZE, f),
                Hasher::new_with_initial(prefix_crc),
            )
        } else {
            check_store_space(out_dir, data_size, &rel_name, safety_buffer)
                .map_err(StreamError::Protocol)?;
            on_log(format!(
                "Extracting (Store): {rel_name} ({})",
                fmt_bytes(Some(data_size))
            ));
            synced_data = 0;
            pending.synced_data = 0;
            let f = File::create(&part_path).map_err(|e| StreamError::Protocol(e.to_string()))?;
            state.in_progress = Some(pending.clone());
            let _ = save_state(state_path, state, None);
            (
                BufWriter::with_capacity(DISK_WRITE_BUFFER_SIZE, f),
                Hasher::new(),
            )
        };

        let mut written = synced_data;
        let mut last_synced = synced_data;
        let start_t = Instant::now();
        let mut last_ui_secs = -1.0_f64;
        let mut last_sync_t = Instant::now();
        let mut speed_tracker = RollingSpeedTracker::new(3.0);

        let stream_res = if written < data_size {
            let remaining = data_size - written;
            let r = reader.ok_or_else(|| {
                StreamError::Protocol("Missing stream reader for remaining data".into())
            })?;
            r.stream_to(remaining, |chunk| {
                writer.write_all(chunk).map_err(|e| e.to_string())?;
                crc_hasher.update(chunk);
                let clen = chunk.len() as u64;
                written += clen;
                speed_tracker.add(clen);
                let now_elapsed = start_t.elapsed().as_secs_f64();

                if (written - last_synced >= SYNC_INTERVAL_BYTES)
                    || (last_sync_t.elapsed().as_secs_f64() >= SYNC_INTERVAL_SECS)
                {
                    writer.flush().map_err(|e| e.to_string())?;
                    writer.get_ref().sync_all().map_err(|e| e.to_string())?;
                    pending.synced_data = written;
                    state.in_progress = Some(pending.clone());
                    save_state(state_path, state, None)?;
                    last_synced = written;
                    last_sync_t = Instant::now();
                }

                if now_elapsed - last_ui_secs >= UI_PROGRESS_INTERVAL_SECS || written == data_size {
                    let speed = speed_tracker.current_bps();
                    let avg_speed = speed_tracker.avg_bps();
                    let peak_speed = speed_tracker.peak_bps();
                    Self::emit_entry_progress(
                        on_progress,
                        state,
                        &rel_name,
                        "Store (m0)",
                        written,
                        data_size,
                        data_offset,
                        total_size,
                        speed,
                        avg_speed,
                        peak_speed,
                        0,
                        0,
                        Vec::new(),
                    );
                    last_ui_secs = now_elapsed;
                }
                Ok(())
            })
            .await
        } else {
            Ok(())
        };

        let _ = writer.flush();
        let _ = writer.get_ref().sync_all();
        drop(writer);
        pending.synced_data = written;
        state.in_progress = Some(pending);

        if let Err(err) = stream_res {
            state.status = if matches!(err, StreamError::Cancelled) {
                "paused".into()
            } else {
                "interrupted".into()
            };
            let _ = save_state(state_path, state, None);
            return Err(err);
        }

        let _ = save_state(state_path, state, None);

        let calc_crc = crc_hasher.finalize();
        if let Some(exp) = expected_crc {
            if calc_crc != exp {
                if resuming && allow_retry {
                    on_log(format!(
                        "CRC mismatch on resumed '{rel_name}'; re-downloading entry cleanly."
                    ));
                    safe_remove(&part_path);
                    return Ok("retry");
                }
                safe_remove(&part_path);
                return Err(StreamError::Protocol(format!(
                    "CRC mismatch on '{rel_name}': got {calc_crc:08X}, expected {exp:08X}"
                )));
            }
        }

        fs::rename(&part_path, &target).map_err(|e| StreamError::Protocol(e.to_string()))?;
        state.in_progress = None;
        state.next_header_offset = next_offset;
        record_completed_file(state, &rel_name, data_size);
        let _ = save_state(state_path, state, None);

        Self::emit_entry_progress(
            on_progress,
            state,
            &rel_name,
            "Store (m0)",
            data_size,
            data_size,
            data_offset,
            total_size,
            0.0,
            0.0,
            0.0,
            0,
            0,
            Vec::new(),
        );
        on_log(format!("  [OK] {rel_name}"));
        Ok("ok")
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_compressed_entry<FLog, FProg>(
        reader: Option<&mut StreamReader>,
        out_dir: &Path,
        temp_dir: &Path,
        state_path: &Path,
        temp_rar: &Path,
        state: &mut ArchiveState,
        mut pending: PendingEntry,
        raw_hdr_bytes: Option<&[u8]>,
        resuming: bool,
        total_size: Option<u64>,
        extractor: &ExtractorInfo,
        allow_retry: bool,
        safety_buffer: u64,
        on_log: &mut FLog,
        on_progress: &mut FProg,
    ) -> Result<&'static str, StreamError>
    where
        FLog: FnMut(String),
        FProg: FnMut(ProgressUpdate),
    {
        let rel_name = pending.name.clone();
        let data_offset = pending.data_offset;
        let data_size = pending.data_size;
        let next_offset = pending.next_offset;
        let unpacked_size = pending.unpacked_size;
        let comp_method = pending.comp_method;
        let prefix_len = pending.prefix_len as u64;
        let mut synced_data = if resuming { pending.synced_data } else { 0 };
        let end_bytes = end_hdr();

        let (mut writer, has_end) = if resuming && synced_data > 0 {
            let meta_ok = fs::metadata(temp_rar)
                .map(|m| m.len() >= prefix_len + synced_data)
                .unwrap_or(false);
            if !meta_ok {
                on_log(format!(
                    "Temp entry '{rel_name}' missing/incomplete; retrying entry cleanly."
                ));
                safe_remove(temp_rar);
                return Ok("retry");
            }

            let temp_needed = data_size.saturating_sub(synced_data);
            check_compressed_space_with_buffer(
                out_dir,
                temp_dir,
                temp_needed,
                unpacked_size,
                &rel_name,
                safety_buffer,
            )
            .map_err(StreamError::Protocol)?;

            if synced_data == data_size {
                on_log(format!(
                    "Resuming extract (m{comp_method}): {rel_name} [download 100% cached]"
                ));
            } else {
                on_log(format!(
                    "Resuming (m{comp_method}): {rel_name} [{} / {} saved]",
                    fmt_bytes(Some(synced_data)),
                    fmt_bytes(Some(data_size))
                ));
            }

            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(temp_rar)
                .map_err(|e| StreamError::Protocol(e.to_string()))?;
            let flen = f.metadata().map(|m| m.len()).unwrap_or(0);
            let already_has_end =
                if synced_data == data_size && flen == prefix_len + data_size + end_bytes.len() as u64 {
                    let mut tail = vec![0u8; end_bytes.len()];
                    f.seek(SeekFrom::Start(prefix_len + data_size)).ok();
                    f.read_exact(&mut tail).is_ok() && tail == end_bytes
                } else {
                    false
                };
            if !already_has_end {
                f.set_len(prefix_len + synced_data)
                    .map_err(|e| StreamError::Protocol(e.to_string()))?;
                f.seek(SeekFrom::Start(prefix_len + synced_data))
                    .map_err(|e| StreamError::Protocol(e.to_string()))?;
            }
            (
                BufWriter::with_capacity(DISK_WRITE_BUFFER_SIZE, f),
                already_has_end,
            )
        } else {
            let hdr_bytes = raw_hdr_bytes
                .ok_or_else(|| StreamError::Protocol("Missing raw RAR5 header bytes".into()))?;
            check_compressed_space_with_buffer(
                out_dir,
                temp_dir,
                data_size,
                unpacked_size,
                &rel_name,
                safety_buffer,
            )
            .map_err(StreamError::Protocol)?;
            on_log(format!(
                "Extracting (m{comp_method}): {rel_name} [packed {} -> unpacked {}]",
                fmt_bytes(Some(data_size)),
                fmt_bytes(Some(unpacked_size))
            ));
            synced_data = 0;
            pending.synced_data = 0;
            if let Some(parent) = temp_rar.parent() {
                fs::create_dir_all(parent).map_err(|e| StreamError::Protocol(e.to_string()))?;
            }
            let mut f = File::create(temp_rar).map_err(|e| StreamError::Protocol(e.to_string()))?;
            f.write_all(RAR5_SIGNATURE)
                .and_then(|()| f.write_all(&main_hdr()))
                .and_then(|()| f.write_all(hdr_bytes))
                .and_then(|()| f.flush())
                .and_then(|()| f.sync_all())
                .map_err(|e| StreamError::Protocol(e.to_string()))?;
            state.in_progress = Some(pending.clone());
            let _ = save_state(state_path, state, None);
            (BufWriter::with_capacity(DISK_WRITE_BUFFER_SIZE, f), false)
        };

        let mut written = synced_data;
        let mut last_synced = synced_data;
        let start_t = Instant::now();
        let mut last_ui_secs = -1.0_f64;
        let mut last_sync_t = Instant::now();
        let mut speed_tracker = RollingSpeedTracker::new(3.0);

        let stream_res = if written < data_size {
            let remaining = data_size - written;
            let r = reader.ok_or_else(|| {
                StreamError::Protocol("Missing stream reader for compressed entry".into())
            })?;
            r.stream_to(remaining, |chunk| {
                writer.write_all(chunk).map_err(|e| e.to_string())?;
                let clen = chunk.len() as u64;
                written += clen;
                speed_tracker.add(clen);
                let now_elapsed = start_t.elapsed().as_secs_f64();

                if (written - last_synced >= SYNC_INTERVAL_BYTES)
                    || (last_sync_t.elapsed().as_secs_f64() >= SYNC_INTERVAL_SECS)
                {
                    writer.flush().map_err(|e| e.to_string())?;
                    writer.get_ref().sync_all().map_err(|e| e.to_string())?;
                    pending.synced_data = written;
                    state.in_progress = Some(pending.clone());
                    save_state(state_path, state, None)?;
                    last_synced = written;
                    last_sync_t = Instant::now();
                }

                if now_elapsed - last_ui_secs >= UI_PROGRESS_INTERVAL_SECS || written == data_size {
                    let speed = speed_tracker.current_bps();
                    let avg_speed = speed_tracker.avg_bps();
                    let peak_speed = speed_tracker.peak_bps();
                    Self::emit_entry_progress(
                        on_progress,
                        state,
                        &rel_name,
                        &format!("Compressed (m{comp_method})"),
                        written,
                        data_size,
                        data_offset,
                        total_size,
                        speed,
                        avg_speed,
                        peak_speed,
                        0,
                        0,
                        Vec::new(),
                    );
                    last_ui_secs = now_elapsed;
                }
                Ok(())
            })
            .await
        } else {
            Ok(())
        };

        if let Err(err) = stream_res {
            let _ = writer.flush();
            let _ = writer.get_ref().sync_all();
            drop(writer);
            pending.synced_data = written;
            state.in_progress = Some(pending);
            state.status = if matches!(err, StreamError::Cancelled) {
                "paused".into()
            } else {
                "interrupted".into()
            };
            let _ = save_state(state_path, state, None);
            return Err(err);
        }

        if !has_end {
            writer
                .write_all(&end_bytes)
                .map_err(|e| StreamError::Protocol(e.to_string()))?;
        }
        writer
            .flush()
            .and_then(|()| writer.get_ref().sync_all())
            .map_err(|e| StreamError::Protocol(e.to_string()))?;
        drop(writer);
        pending.synced_data = written;
        state.in_progress = Some(pending);
        let _ = save_state(state_path, state, None);

        // Clear download rate to 0 B/s while external extractor runs on local disk
        Self::emit_entry_progress(
            on_progress,
            state,
            &rel_name,
            "Decompressing (Disk)",
            data_size,
            data_size,
            data_offset,
            total_size,
            0.0,
            0.0,
            0.0,
            0,
            0,
            Vec::new(),
        );

        Self::unpack_temp_rar(
            extractor,
            out_dir,
            temp_rar,
            &rel_name,
            resuming,
            allow_retry,
            data_size,
            unpacked_size,
            next_offset,
            state_path,
            state,
            on_log,
        )
        .await
    }

    async fn parse_rar4_fresh<FLog, FProg>(
        reader: &mut StreamReader,
        out_dir: &Path,
        total_size: Option<u64>,
        on_log: &mut FLog,
        on_progress: &mut FProg,
    ) -> Result<(ExtractionStatus, String, u64, u64), StreamError>
    where
        FLog: FnMut(String),
        FProg: FnMut(ProgressUpdate),
    {
        on_log(
            "Format: RAR4 (Note: resume, parallel 8M & compressed streaming apply to RAR5 only.)"
                .into(),
        );
        let mut extracted: u64 = 0;
        let mut total_unpacked: u64 = 0;

        loop {
            let base = match reader.read_exact(7).await {
                Ok(b) => b,
                Err(StreamError::Eof(_)) => break,
                Err(e) => return Err(e),
            };
            let head_crc = u16::from_le_bytes([base[0], base[1]]);
            let head_type = base[2];
            let head_flags = u16::from_le_bytes([base[3], base[4]]);
            let head_size = u16::from_le_bytes([base[5], base[6]]) as usize;
            if head_size < 7 {
                return Err(StreamError::Protocol(format!(
                    "Invalid RAR4 header size: {head_size}"
                )));
            }
            let rest = reader.read_exact(head_size - 7).await?;
            let mut hasher = Hasher::new();
            hasher.update(&base[2..]);
            hasher.update(&rest);
            if (hasher.finalize() & 0xFFFF) as u16 != head_crc {
                return Err(StreamError::Protocol("RAR4 header CRC mismatch".into()));
            }

            if head_type == 0x73 {
                if (head_flags & 0x0080) != 0 || (head_flags & 0x0001) != 0 {
                    let msg = "Encrypted or multi-volume RAR4 archives are not supported.".to_string();
                    on_log(format!("STOPPED: {msg}"));
                    return Ok((ExtractionStatus::Stopped, msg, extracted, total_unpacked));
                }
                if (head_flags & 0x8000) != 0 && rest.len() >= 4 {
                    let add = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as u64;
                    reader.discard_exact(add).await?;
                }
            } else if head_type == 0x7B {
                on_log(format!("Finished! Total extracted files: {extracted}"));
                on_progress(ProgressUpdate {
                    status: Some(ExtractionStatus::Completed),
                    overall_bytes_done: reader.offset,
                    overall_bytes_total: total_size,
                    completed_files: extracted,
                    total_unpacked_bytes: total_unpacked,
                    archive_format: Some("rar4".into()),
                    ..Default::default()
                });
                return Ok((
                    ExtractionStatus::Completed,
                    format!("Extracted {extracted} file(s) from RAR4 archive."),
                    extracted,
                    total_unpacked,
                ));
            } else if head_type == 0x74 {
                if rest.len() < 25 {
                    return Err(StreamError::Protocol("Truncated RAR4 file header".into()));
                }
                let mut pack_size = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as u64;
                let mut unp_size = u32::from_le_bytes([rest[4], rest[5], rest[6], rest[7]]) as u64;
                let method = rest[18];
                let name_size = u16::from_le_bytes([rest[19], rest[20]]) as usize;
                let mut name_off = 25usize;
                if (head_flags & 0x0100) != 0 {
                    if rest.len() < 33 {
                        return Err(StreamError::Protocol(
                            "Truncated RAR4 large file header".into(),
                        ));
                    }
                    let high_pack =
                        u32::from_le_bytes([rest[25], rest[26], rest[27], rest[28]]) as u64;
                    let high_unp =
                        u32::from_le_bytes([rest[29], rest[30], rest[31], rest[32]]) as u64;
                    pack_size |= high_pack << 32;
                    unp_size |= high_unp << 32;
                    name_off = 33;
                }
                let raw_name = &rest[name_off..(name_off + name_size).min(rest.len())];
                let clean_bytes = raw_name.split(|&b| b == 0).next().unwrap_or(raw_name);
                let rel_name = String::from_utf8_lossy(clean_bytes).into_owned();

                if (head_flags & 0x00E0) == 0x00E0 {
                    if let Some(target) = safe_target_path(out_dir, &rel_name) {
                        let _ = fs::create_dir_all(target);
                    }
                    if pack_size > 0 {
                        reader.discard_exact(pack_size).await?;
                    }
                    continue;
                }

                if method != 0x30 {
                    let msg = format!(
                        "RAR4 compressed file '{rel_name}' (m{}) is not supported (only RAR5 non-solid compressed archives are supported).",
                        method.saturating_sub(0x30)
                    );
                    on_log(format!("STOPPED: {msg}"));
                    return Ok((ExtractionStatus::Stopped, msg, extracted, total_unpacked));
                }

                let Some(target) = safe_target_path(out_dir, &rel_name) else {
                    reader.discard_exact(pack_size).await?;
                    continue;
                };
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent).map_err(|e| StreamError::Protocol(e.to_string()))?;
                }
                on_log(format!(
                    "Extracting (RAR4 Store): {rel_name} ({})",
                    fmt_bytes(Some(pack_size))
                ));

                let f = File::create(&target).map_err(|e| StreamError::Protocol(e.to_string()))?;
                let mut writer = BufWriter::with_capacity(DISK_WRITE_BUFFER_SIZE, f);
                let mut written: u64 = 0;
                let start_t = Instant::now();
                let mut last_ui_secs = -1.0_f64;
                let mut speed_tracker = RollingSpeedTracker::new(3.0);

                let res = reader
                    .stream_to(pack_size, |chunk| {
                        writer.write_all(chunk).map_err(|e| e.to_string())?;
                        let clen = chunk.len() as u64;
                        written += clen;
                        speed_tracker.add(clen);
                        let elapsed = start_t.elapsed().as_secs_f64();
                        if elapsed - last_ui_secs >= UI_PROGRESS_INTERVAL_SECS || written == pack_size {
                            let speed = speed_tracker.current_bps();
                            let avg_speed = speed_tracker.avg_bps();
                            let peak_speed = speed_tracker.peak_bps();
                            on_progress(ProgressUpdate {
                                status: Some(ExtractionStatus::Running),
                                current_file: rel_name.clone(),
                                current_mode: "RAR4 Store".into(),
                                file_bytes_done: written,
                                file_bytes_total: pack_size,
                                overall_bytes_done: written,
                                overall_bytes_total: total_size,
                                speed_bps: speed,
                                avg_speed_bps: avg_speed,
                                peak_speed_bps: peak_speed,
                                min_speed_bps: 0.0,
                                completed_files: extracted,
                                total_unpacked_bytes: total_unpacked + written,
                                archive_format: Some("rar4".into()),
                                ..Default::default()
                            });
                            last_ui_secs = elapsed;
                        }
                        Ok(())
                    })
                    .await;
                let _ = writer.flush();
                res?;

                extracted += 1;
                total_unpacked += unp_size;
                on_log(format!("  [OK] {rel_name}"));
            } else if head_type == 0x7A {
                let mut pack_size = if rest.len() >= 4 {
                    u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as u64
                } else {
                    0
                };
                if (head_flags & 0x0100) != 0 && rest.len() >= 29 {
                    pack_size |= (u32::from_le_bytes([rest[25], rest[26], rest[27], rest[28]]) as u64) << 32;
                }
                if pack_size > 0 {
                    reader.discard_exact(pack_size).await?;
                }
            } else if (head_flags & 0x8000) != 0 && rest.len() >= 4 {
                let add = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as u64;
                reader.discard_exact(add).await?;
            }
        }

        Ok((
            ExtractionStatus::Completed,
            format!("Extracted {extracted} file(s) from RAR4 archive."),
            extracted,
            total_unpacked,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_rar5_with_resume<FLog, FProg, FPrompt>(
        &self,
        adapters: &mut Vec<BoundAdapter>,
        supports_range: bool,
        config: &ExtractionConfig,
        out_dir: &Path,
        state_dir: &Path,
        job_temp_dir: &mut PathBuf,
        state_path: &Path,
        temp_rar: &mut PathBuf,
        state: &mut ArchiveState,
        total_size: Option<u64>,
        extractor: &ExtractorInfo,
        control: &TransferControl,
        on_log: &mut FLog,
        on_progress: &mut FProg,
        on_prompt: &mut FPrompt,
    ) -> Result<ExtractionSummary, String>
    where
        FLog: FnMut(String),
        FProg: FnMut(ProgressUpdate),
        FPrompt: FnMut(PromptKind, String) -> bool,
    {
        let mut retried_hdrs: HashSet<u64> = HashSet::new();
        let archive_id = state.archive_id.clone();
        let filename = state.filename.clone();
        let threads_per_ad = config.threads_per_adapter.max(1);
        let safety_buf = config.safety_buffer_bytes;

        let make_summary = |st: &ArchiveState,
                            jdir: &Path,
                            status: ExtractionStatus,
                            msg: String,
                            files_ov: Option<u64>,
                            unp_ov: Option<u64>,
                            peak_ov: Option<u64>| ExtractionSummary {
            status,
            message: msg,
            archive_id: archive_id.clone(),
            filename: filename.clone(),
            completed_files: files_ov.unwrap_or(st.completed_count),
            total_unpacked_bytes: unp_ov.unwrap_or(st.total_unpacked_bytes),
            peak_temp_bytes: peak_ov.unwrap_or(st.peak_temp),
            out_dir: out_dir.to_string_lossy().into_owned(),
            state_dir: state_dir.to_string_lossy().into_owned(),
            temp_dir: jdir.to_string_lossy().into_owned(),
        };

        loop {
            if control.is_cancelled() {
                state.status = "paused".into();
                let _ = save_state(state_path, state, None);
                on_log("Paused cleanly — progress saved for instant resume.".into());
                return Ok(make_summary(
                    state,
                    job_temp_dir,
                    ExtractionStatus::Paused,
                    "Extraction paused; progress saved.".into(),
                    None,
                    None,
                    None,
                ));
            }

            let pending_opt = state.in_progress.clone();
            if let Some(pending) = &pending_opt {
                if pending.kind == "compressed" && !extractor.available() {
                    return Err(
                        "WinRAR (UnRAR.exe) or 7-Zip (7z.exe) is required to resume compressed RAR5 entries."
                            .into(),
                    );
                }

                // Resume parallel 8 MB piece entry directly without sequential reader!
                if (pending.parallel_mode || !pending.piece_hashes.is_empty()) && supports_range {
                    let allow_retry = !retried_hdrs.contains(&pending.hdr_offset);
                    let hdr_off = pending.hdr_offset;
                    let res = Self::run_parallel_entry(
                        adapters,
                        &config.headers,
                        out_dir,
                        job_temp_dir,
                        state_path,
                        temp_rar,
                        state,
                        pending.clone(),
                        true,
                        total_size,
                        extractor,
                        allow_retry,
                        control,
                        threads_per_ad,
                        config.bandwidth_limit_mbps,
                        safety_buf,
                        on_log,
                        on_progress,
                    )
                    .await;
                    match res {
                        Ok("retry") => {
                            retried_hdrs.insert(hdr_off);
                            state.in_progress = None;
                            state.next_header_offset = hdr_off;
                            let _ = save_state(state_path, state, None);
                            continue;
                        }
                        Ok(_) => continue,
                        Err(StreamError::Cancelled) => {
                            state.status = "paused".into();
                            let _ = save_state(state_path, state, None);
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Paused,
                                "Extraction paused; parallel 8 MB pieces saved.".into(),
                                None,
                                None,
                                None,
                            ));
                        }
                        Err(e) => {
                            state.status = "interrupted".into();
                            let _ = save_state(state_path, state, None);
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Error,
                                e.to_string(),
                                None,
                                None,
                                None,
                            ));
                        }
                    }
                }

                let remaining = pending.data_size.saturating_sub(pending.synced_data);
                if remaining == 0 {
                    let allow_retry = !retried_hdrs.contains(&pending.hdr_offset);
                    let hdr_off = pending.hdr_offset;
                    let status = if pending.kind == "compressed" {
                        Self::run_compressed_entry(
                            None,
                            out_dir,
                            job_temp_dir,
                            state_path,
                            temp_rar,
                            state,
                            pending.clone(),
                            None,
                            true,
                            total_size,
                            extractor,
                            allow_retry,
                            safety_buf,
                            on_log,
                            on_progress,
                        )
                        .await
                    } else {
                        Self::run_store_entry(
                            None,
                            out_dir,
                            state_path,
                            state,
                            pending.clone(),
                            true,
                            total_size,
                            allow_retry,
                            safety_buf,
                            on_log,
                            on_progress,
                        )
                        .await
                    };
                    match status {
                        Ok("retry") => {
                            retried_hdrs.insert(hdr_off);
                            state.in_progress = None;
                            state.next_header_offset = hdr_off;
                            let _ = save_state(state_path, state, None);
                            continue;
                        }
                        Ok(_) => continue,
                        Err(e) => {
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Error,
                                e.to_string(),
                                None,
                                None,
                                None,
                            ));
                        }
                    }
                }
            } else if temp_rar.exists() {
                safe_remove(temp_rar);
            }

            let stream_start = match &pending_opt {
                Some(p) => p.data_offset.saturating_add(p.synced_data),
                None => state.next_header_offset,
            };

            let primary = &adapters[0];
            let (resp, range_ok) = match open_stream_range(
                &primary.client,
                &primary.url,
                stream_start,
                None,
                total_size,
                &config.headers,
            )
            .await
            {
                Ok(pair) => pair,
                Err(e) => {
                    state.status = "interrupted".into();
                    let _ = save_state(state_path, state, None);
                    on_log(format!("Stream/network interrupted ({e}). Progress saved for resume."));
                    return Ok(make_summary(
                        state,
                        job_temp_dir,
                        ExtractionStatus::Error,
                        e.to_string(),
                        None,
                        None,
                        None,
                    ));
                }
            };

            if stream_start > 0 && !range_ok {
                let msg = "The server ignored the HTTP Range resume header (returned HTTP 200).\n\n\
                           Do you want to restart the download from 0%?"
                    .to_string();
                if !on_prompt(PromptKind::RangeUnsupportedRestart, msg) {
                    state.status = "paused".into();
                    let _ = save_state(state_path, state, None);
                    on_log("Paused cleanly; existing progress remains saved.".into());
                    return Ok(make_summary(
                        state,
                        job_temp_dir,
                        ExtractionStatus::Paused,
                        "Server ignored Range header; saved progress preserved.".into(),
                        None,
                        None,
                        None,
                    ));
                }
                safe_remove(temp_rar);
                *job_temp_dir = allocate_unique_temp_dir(state_dir, &filename)?;
                *temp_rar = job_temp_dir.join(format!("{archive_id}.part.rar"));
                *state = new_state(
                    &archive_id,
                    &filename,
                    total_size,
                    &state.etag,
                    &job_temp_dir.to_string_lossy(),
                    &config.url,
                    &out_dir.to_string_lossy(),
                );
                save_state(state_path, state, None)?;
                continue;
            }

            let mut reader =
                StreamReader::new(resp, stream_start, control, config.bandwidth_limit_mbps);

            enum LoopExit {
                Done(ExtractionSummary),
                RetryLoop,
                SwitchToParallel(PendingEntry),
            }

            let loop_res: Result<LoopExit, StreamError> = async {
                if let Some(pending) = pending_opt {
                    let allow_retry = !retried_hdrs.contains(&pending.hdr_offset);
                    let hdr_off = pending.hdr_offset;
                    let status = if pending.kind == "compressed" {
                        Self::run_compressed_entry(
                            Some(&mut reader),
                            out_dir,
                            job_temp_dir,
                            state_path,
                            temp_rar,
                            state,
                            pending,
                            None,
                            true,
                            total_size,
                            extractor,
                            allow_retry,
                            safety_buf,
                            on_log,
                            on_progress,
                        )
                        .await?
                    } else {
                        Self::run_store_entry(
                            Some(&mut reader),
                            out_dir,
                            state_path,
                            state,
                            pending,
                            true,
                            total_size,
                            allow_retry,
                            safety_buf,
                            on_log,
                            on_progress,
                        )
                        .await?
                    };
                    if status == "retry" {
                        retried_hdrs.insert(hdr_off);
                        state.in_progress = None;
                        state.next_header_offset = hdr_off;
                        let _ = save_state(state_path, state, None);
                        return Ok(LoopExit::RetryLoop);
                    }
                }

                if stream_start == 0 {
                    let sig7 = reader.read_exact(7).await?;
                    if sig7.as_slice() == RAR4_SIGNATURE {
                        let (status, msg, extracted, unpacked) =
                            Self::parse_rar4_fresh(&mut reader, out_dir, total_size, on_log, on_progress)
                                .await?;
                        state.format = Some("rar4".into());
                        state.completed = status == ExtractionStatus::Completed;
                        state.completed_count = extracted;
                        state.total_unpacked_bytes = unpacked;
                        state.status = status.title_label().to_ascii_lowercase();
                        if state.completed {
                            state.completed_at =
                                Some(Local::now().format("%Y-%m-%d %H:%M:%S").to_string());
                        }
                        let _ = save_state(state_path, state, None);
                        return Ok(LoopExit::Done(make_summary(
                            state,
                            job_temp_dir,
                            status,
                            msg,
                            Some(extracted),
                            Some(unpacked),
                            Some(0),
                        )));
                    } else if sig7.as_slice() == RAR5_SIGNATURE_PREFIX {
                        let b8 = reader.read_exact(1).await?;
                        if b8[0] != 0x00 {
                            return Err(StreamError::Protocol(format!(
                                "Unknown RAR signature byte: {:02X}",
                                b8[0]
                            )));
                        }
                        state.format = Some("rar5".into());
                        state.next_header_offset = reader.offset;
                        let _ = save_state(state_path, state, None);
                    } else {
                        return Err(StreamError::Protocol(
                            "Target does not appear to be a RAR archive.".into(),
                        ));
                    }
                } else {
                    on_log(format!(
                        "Resuming archive at {} / {} ({} file(s) already complete)",
                        fmt_bytes(Some(reader.offset)),
                        fmt_bytes(total_size),
                        state.completed_count
                    ));
                }

                let mut archive_solid = state.archive_solid;

                loop {
                    let hdr_offset = reader.offset;
                    let crc_bytes = match reader.read_exact(4).await {
                        Ok(b) => b,
                        Err(StreamError::Eof(rem)) => {
                            if total_size.is_some_and(|tot| hdr_offset >= tot) {
                                break;
                            }
                            return Err(StreamError::Eof(rem));
                        }
                        Err(e) => return Err(e),
                    };

                    let expected_hdr_crc =
                        u32::from_le_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
                    let (hdr_size_u64, hdr_size_raw) = reader.read_vint_raw().await?;
                    let body = reader.read_exact(hdr_size_u64 as usize).await?;

                    let mut hasher = Hasher::new();
                    hasher.update(&hdr_size_raw);
                    hasher.update(&body);
                    if hasher.finalize() != expected_hdr_crc {
                        return Err(StreamError::Protocol(format!(
                            "RAR5 header CRC mismatch at byte {hdr_offset}"
                        )));
                    }

                    let mut raw_hdr_bytes = Vec::with_capacity(4 + hdr_size_raw.len() + body.len());
                    raw_hdr_bytes.extend_from_slice(&crc_bytes);
                    raw_hdr_bytes.extend_from_slice(&hdr_size_raw);
                    raw_hdr_bytes.extend_from_slice(&body);

                    let mut off = 0usize;
                    let (hdr_type, n) = read_vint_buf(&body, off).map_err(StreamError::Protocol)?;
                    off = n;
                    let (hdr_flags, n) = read_vint_buf(&body, off).map_err(StreamError::Protocol)?;
                    off = n;

                    let mut extra_size: usize = 0;
                    if (hdr_flags & 0x0001) != 0 {
                        let (es, n) = read_vint_buf(&body, off).map_err(StreamError::Protocol)?;
                        extra_size = es as usize;
                        off = n;
                    }
                    let mut data_size: u64 = 0;
                    if (hdr_flags & 0x0002) != 0 {
                        let (ds, n) = read_vint_buf(&body, off).map_err(StreamError::Protocol)?;
                        data_size = ds;
                        off = n;
                    }

                    if extra_size > body.len() {
                        return Err(StreamError::Protocol("Invalid RAR5 extra area size".into()));
                    }
                    let extra_area = if extra_size > 0 {
                        &body[body.len() - extra_size..]
                    } else {
                        &[][..]
                    };
                    let data_offset = reader.offset;
                    let next_offset = data_offset.saturating_add(data_size);

                    if hdr_type == 1 {
                        let (arc_flags, _) =
                            read_vint_buf(&body, off).map_err(StreamError::Protocol)?;
                        let is_volume = (arc_flags & 0x0001) != 0;
                        archive_solid = (arc_flags & 0x0004) != 0;
                        on_log(format!(
                            "Format: RAR5 | Solid: {archive_solid} | Multi-volume: {is_volume}"
                        ));
                        if is_volume {
                            let msg =
                                "Multi-volume (.part1.rar) archives are not supported.".to_string();
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(LoopExit::Done(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                Some(0),
                                Some(0),
                                Some(0),
                            )));
                        }
                        if data_size > 0 {
                            reader.discard_exact(data_size).await?;
                        }
                        state.archive_solid = archive_solid;
                        state.next_header_offset = reader.offset;
                        let _ = save_state(state_path, state, None);
                    } else if hdr_type == 4 {
                        let msg = "Archive headers are password-encrypted.".to_string();
                        state.status = "stopped".into();
                        let _ = save_state(state_path, state, None);
                        on_log(format!("STOPPED: {msg}"));
                        return Ok(LoopExit::Done(make_summary(
                            state,
                            job_temp_dir,
                            ExtractionStatus::Stopped,
                            msg,
                            Some(0),
                            Some(0),
                            Some(0),
                        )));
                    } else if hdr_type == 5 {
                        state.completed = true;
                        state.status = "completed".into();
                        state.completed_at =
                            Some(Local::now().format("%Y-%m-%d %H:%M:%S").to_string());
                        state.in_progress = None;
                        state.next_header_offset = reader.offset;
                        let _ = save_state(state_path, state, None);
                        safe_remove(temp_rar);

                        on_log(format!(
                            "Completed! Extracted {} file(s) | Total unpacked: {} | Peak temp used: {}",
                            state.completed_count,
                            fmt_bytes(Some(state.total_unpacked_bytes)),
                            fmt_bytes(Some(state.peak_temp))
                        ));
                        on_progress(ProgressUpdate {
                            status: Some(ExtractionStatus::Completed),
                            overall_bytes_done: total_size.unwrap_or(reader.offset),
                            overall_bytes_total: total_size,
                            completed_files: state.completed_count,
                            total_unpacked_bytes: state.total_unpacked_bytes,
                            peak_temp_bytes: state.peak_temp,
                            archive_format: Some("rar5".into()),
                            is_solid: archive_solid,
                            ..Default::default()
                        });
                        return Ok(LoopExit::Done(make_summary(
                            state,
                            job_temp_dir,
                            ExtractionStatus::Completed,
                            "Archive streamed and extracted successfully.".into(),
                            None,
                            None,
                            None,
                        )));
                    } else if hdr_type == 2 {
                        let (is_enc, is_redir) = inspect_rar5_extra(extra_area);
                        let fh = parse_rar5_file_header(&body, off, hdr_flags, extra_area)
                            .map_err(StreamError::Protocol)?;
                        if is_redir {
                            on_log(format!("Skipping symlink/redirected item: {}", fh.rel_name));
                            if data_size > 0 {
                                reader.discard_exact(data_size).await?;
                            }
                            state.next_header_offset = reader.offset;
                            let _ = save_state(state_path, state, None);
                            continue;
                        }
                        let Some(target) = safe_target_path(out_dir, &fh.rel_name) else {
                            on_log(format!("Skipping unsafe archive path: {}", fh.rel_name));
                            if data_size > 0 {
                                reader.discard_exact(data_size).await?;
                            }
                            state.next_header_offset = reader.offset;
                            let _ = save_state(state_path, state, None);
                            continue;
                        };
                        if fh.is_dir {
                            fs::create_dir_all(&target)
                                .map_err(|e| StreamError::Protocol(e.to_string()))?;
                            if data_size > 0 {
                                reader.discard_exact(data_size).await?;
                            }
                            state.next_header_offset = reader.offset;
                            let _ = save_state(state_path, state, None);
                            continue;
                        }
                        if fh.encrypted || is_enc {
                            let msg = format!("File '{}' is password-encrypted.", fh.rel_name);
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(LoopExit::Done(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                None,
                                None,
                                None,
                            )));
                        }
                        if fh.is_split {
                            let msg = format!(
                                "File '{}' is split across multiple volumes.",
                                fh.rel_name
                            );
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(LoopExit::Done(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                None,
                                None,
                                None,
                            )));
                        }
                        if data_size == 0 && fh.unpacked_size == 0 {
                            if let Some(p) = target.parent() {
                                fs::create_dir_all(p)
                                    .map_err(|e| StreamError::Protocol(e.to_string()))?;
                            }
                            File::create(&target)
                                .map_err(|e| StreamError::Protocol(e.to_string()))?;
                            on_log(format!("Created empty file: {}", fh.rel_name));
                            state.next_header_offset = reader.offset;
                            record_completed_file(state, &fh.rel_name, 0);
                            let _ = save_state(state_path, state, None);
                            continue;
                        }

                        if fh.comp_method == 0 {
                            if (fh.file_flags & 0x0008) == 0 && data_size != fh.unpacked_size {
                                return Err(StreamError::Protocol(format!(
                                    "Unexpected size mismatch in '{}'.",
                                    fh.rel_name
                                )));
                            }
                            let entry_pending = PendingEntry {
                                kind: "store".into(),
                                name: fh.rel_name.clone(),
                                hdr_offset,
                                data_offset,
                                data_size,
                                next_offset,
                                unpacked_size: data_size,
                                synced_data: 0,
                                expected_crc: fh.expected_crc,
                                comp_method: 0,
                                prefix_len: 0,
                                piece_hashes: Vec::new(),
                                prefix_hash: None,
                                raw_hdr_hex: None,
                                parallel_mode: false,
                                piece_size: if data_size >= 16 * 1024 * 1024 {
                                    BLOCK_SIZE
                                } else {
                                    2 * 1024 * 1024
                                },
                            };
                            // Large Store entries switch cleanly to parallel 8 MB torrent-style multi-adapter mode!
                            if supports_range && data_size >= PARALLEL_THRESHOLD {
                                return Ok(LoopExit::SwitchToParallel(entry_pending));
                            }
                            Self::run_store_entry(
                                Some(&mut reader),
                                out_dir,
                                state_path,
                                state,
                                entry_pending,
                                false,
                                total_size,
                                false,
                                safety_buf,
                                on_log,
                                on_progress,
                            )
                            .await?;
                            continue;
                        }

                        if archive_solid || fh.is_solid_file {
                            let msg = format!(
                                "'{}' uses SOLID compression. Solid RAR archives cannot be streamed/resumed entry-by-entry.",
                                fh.rel_name
                            );
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(LoopExit::Done(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                None,
                                None,
                                None,
                            )));
                        }
                        if (hdr_flags & 0x0002) == 0 {
                            let msg = format!(
                                "'{}' is missing packed size in its header.",
                                fh.rel_name
                            );
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(LoopExit::Done(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                Some(0),
                                Some(0),
                                Some(0),
                            )));
                        }
                        if !extractor.available() {
                            let msg = "WinRAR (UnRAR.exe) or 7-Zip (7z.exe) is required for compressed RAR5 entries."
                                .to_string();
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(LoopExit::Done(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                Some(0),
                                Some(0),
                                Some(0),
                            )));
                        }

                        let prefix_len =
                            RAR5_SIGNATURE.len() + main_hdr().len() + raw_hdr_bytes.len();
                        let entry_pending = PendingEntry {
                            kind: "compressed".into(),
                            name: fh.rel_name.clone(),
                            hdr_offset,
                            data_offset,
                            data_size,
                            next_offset,
                            unpacked_size: fh.unpacked_size,
                            comp_method: fh.comp_method,
                            prefix_len,
                            synced_data: 0,
                            expected_crc: None,
                            piece_hashes: Vec::new(),
                            prefix_hash: None,
                            raw_hdr_hex: Some(hex_encode(&raw_hdr_bytes)),
                            parallel_mode: false,
                            piece_size: if data_size >= 16 * 1024 * 1024 {
                                BLOCK_SIZE
                            } else {
                                2 * 1024 * 1024
                            },
                        };
                        if supports_range && data_size >= PARALLEL_THRESHOLD {
                            return Ok(LoopExit::SwitchToParallel(entry_pending));
                        }
                        Self::run_compressed_entry(
                            Some(&mut reader),
                            out_dir,
                            job_temp_dir,
                            state_path,
                            temp_rar,
                            state,
                            entry_pending,
                            Some(&raw_hdr_bytes),
                            false,
                            total_size,
                            extractor,
                            false,
                            safety_buf,
                            on_log,
                            on_progress,
                        )
                        .await?;
                    } else {
                        if data_size > 0 {
                            reader.discard_exact(data_size).await?;
                        }
                        state.next_header_offset = reader.offset;
                        let _ = save_state(state_path, state, None);
                    }
                }

                Ok(LoopExit::Done(make_summary(
                    state,
                    job_temp_dir,
                    ExtractionStatus::Completed,
                    "Archive stream completed.".into(),
                    None,
                    None,
                    None,
                )))
            }
            .await;

            match loop_res {
                Ok(LoopExit::Done(summary)) => return Ok(summary),
                Ok(LoopExit::RetryLoop) => continue,
                Ok(LoopExit::SwitchToParallel(mut entry_pending)) => {
                    drop(reader);
                    entry_pending.parallel_mode = true;
                    let hdr_off = entry_pending.hdr_offset;
                    let res = Self::run_parallel_entry(
                        adapters,
                        &config.headers,
                        out_dir,
                        job_temp_dir,
                        state_path,
                        temp_rar,
                        state,
                        entry_pending,
                        false,
                        total_size,
                        extractor,
                        true,
                        control,
                        threads_per_ad,
                        config.bandwidth_limit_mbps,
                        safety_buf,
                        on_log,
                        on_progress,
                    )
                    .await;
                    match res {
                        Ok("retry") => {
                            retried_hdrs.insert(hdr_off);
                            state.in_progress = None;
                            state.next_header_offset = hdr_off;
                            let _ = save_state(state_path, state, None);
                            continue;
                        }
                        Ok(_) => continue,
                        Err(StreamError::Cancelled) => {
                            state.status = "paused".into();
                            let _ = save_state(state_path, state, None);
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Paused,
                                "Extraction paused; parallel 8 MB pieces saved.".into(),
                                None,
                                None,
                                None,
                            ));
                        }
                        Err(e) => {
                            state.status = "interrupted".into();
                            let _ = save_state(state_path, state, None);
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Error,
                                e.to_string(),
                                None,
                                None,
                                None,
                            ));
                        }
                    }
                }
                Err(StreamError::Cancelled) => {
                    state.status = "paused".into();
                    let _ = save_state(state_path, state, None);
                    on_log("Paused cleanly — progress saved for instant resume.".into());
                    return Ok(make_summary(
                        state,
                        job_temp_dir,
                        ExtractionStatus::Paused,
                        "Extraction paused; progress saved.".into(),
                        None,
                        None,
                        None,
                    ));
                }
                Err(e @ (StreamError::Transport(_) | StreamError::Eof(_) | StreamError::LinkExpired(_))) => {
                    state.status = "interrupted".into();
                    let _ = save_state(state_path, state, None);
                    on_log(format!(
                        "Stream/network interrupted ({e}). Progress saved for resume."
                    ));
                    return Ok(make_summary(
                        state,
                        job_temp_dir,
                        ExtractionStatus::Error,
                        format!(
                            "Connection interrupted: {e}. Progress is saved — click Start/Resume to continue."
                        ),
                        None,
                        None,
                        None,
                    ));
                }
                Err(StreamError::Protocol(err) | StreamError::OverlapMismatch(err)) => {
                    return Err(err);
                }
            }
        }
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn hex_decode(hex: &str) -> Option<Vec<u8>> {
    if hex.len() % 2 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let b = hex.as_bytes();
    for i in (0..b.len()).step_by(2) {
        let pair = std::str::from_utf8(&b[i..i + 2]).ok()?;
        let val = u8::from_str_radix(pair, 16).ok()?;
        out.push(val);
    }
    Some(out)
}
