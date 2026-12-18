//! Core high-throughput streaming & resumable archive extraction engine.
//!
//! Original streaming/resumable RAR5 engine concept & initial code by Ayan Maity.
//! Enhanced, refactored to async pipelined Rust, and maintained by Vaghela Hansraj Sinh (HL-Hansraj-Labs).

use crate::constants::{
    DISK_WRITE_BUFFER_SIZE, RAR4_SIGNATURE, RAR5_SIGNATURE, RAR5_SIGNATURE_PREFIX,
    SYNC_INTERVAL_BYTES, SYNC_INTERVAL_SECS, UI_PROGRESS_INTERVAL_SECS,
};
use crate::http_stream::{
    build_http_client, make_archive_id, open_stream, probe_remote_archive, StreamError,
    StreamReader,
};
use crate::io_tuning::{apply_background_io_thread_priority, configure_background_child_command};
use crate::models::{
    ArchiveState, ExtractionConfig, ExtractionStatus, ExtractionSummary, ExtractorInfo,
    PendingEntry, ProbeResult, ProgressUpdate, PromptKind, TransferControl,
};
use crate::rar_parser::{end_hdr, main_hdr, parse_rar5_file_header, read_vint_buf};
use crate::state_store::{
    allocate_unique_temp_dir, get_saved_offset, load_state, new_state, record_completed_file,
    save_state, verify_completed_files,
};
use crate::utils::{
    calc_file_crc_prefix, check_compressed_space, find_extractor, fmt_bytes, get_free_space,
    is_same_volume, safe_remove, safe_target_path,
};
use chrono::Local;
use crc32fast::Hasher;
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Instant;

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
        let client = build_http_client(proxy_url, 30.0, 30.0)?;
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
        on_log("Probing remote archive URL...".into());

        let client = build_http_client(
            Some(config.proxy_url.as_str()),
            config.connect_timeout_secs,
            config.read_timeout_secs,
        )?;
        let info = probe_remote_archive(&client, &config.url, &config.headers).await?;

        let filename = info.filename.clone();
        let total_size = info.total_size;
        let etag = info.etag.clone();
        let archive_id = make_archive_id(&filename, total_size, &etag, &config.url);
        let state_path = state_abs.join(format!("{archive_id}.json"));

        on_log(format!(
            "Archive: {} | Size: {} | Range resume: {}",
            filename,
            fmt_bytes(total_size),
            if info.supports_range { "YES" } else { "NO" }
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
            &client,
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
            eta_seconds: eta,
            completed_files: state.completed_count,
            total_unpacked_bytes: state.total_unpacked_bytes,
            peak_temp_bytes: state.peak_temp,
            archive_format: state.format.clone(),
            is_solid: state.archive_solid,
        });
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
            let needed = data_size.saturating_add(1024 * 1024);
            if let Some(free) = get_free_space(out_dir) {
                if free < needed {
                    return Err(StreamError::Protocol(format!(
                        "Insufficient disk space for '{rel_name}'! Available: {}, Needed: ~{}",
                        fmt_bytes(Some(free)),
                        fmt_bytes(Some(needed))
                    )));
                }
            }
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
        let mut session_bytes: u64 = 0;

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
                session_bytes += clen;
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
                    let speed = session_bytes as f64 / now_elapsed.max(0.001);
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
                    );
                    last_ui_secs = now_elapsed;
                }
                Ok(())
            })
            .await
        } else {
            Ok(())
        };

        // Always flush + sync + persist checkpoint on normal exit or interruption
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
            check_compressed_space(out_dir, temp_dir, temp_needed, unpacked_size, &rel_name)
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
            let already_has_end = if synced_data == data_size && flen == prefix_len + data_size + end_bytes.len() as u64 {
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
            check_compressed_space(out_dir, temp_dir, data_size, unpacked_size, &rel_name)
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
        let mut session_bytes: u64 = 0;

        let stream_res = if written < data_size {
            let remaining = data_size - written;
            let r = reader.ok_or_else(|| {
                StreamError::Protocol("Missing stream reader for compressed entry".into())
            })?;
            r.stream_to(remaining, |chunk| {
                writer.write_all(chunk).map_err(|e| e.to_string())?;
                let clen = chunk.len() as u64;
                written += clen;
                session_bytes += clen;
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
                    let speed = session_bytes as f64 / now_elapsed.max(0.001);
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

        // Run external unpacker asynchronously on blocking pool with BELOW_NORMAL_PRIORITY_CLASS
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
                cmd.args(["x", "-y", "-p"]).arg(&temp_rar_own);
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
        record_completed_file(state, &rel_name, unpacked_size);
        let _ = save_state(state_path, state, None);
        safe_remove(temp_rar);

        Self::emit_entry_progress(
            on_progress,
            state,
            &rel_name,
            &format!("Compressed (m{comp_method})"),
            data_size,
            data_size,
            data_offset,
            total_size,
            0.0,
        );
        on_log(format!("  [OK] {rel_name}"));
        Ok("ok")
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
            "Format: RAR4 (Note: resume & compressed single-file streaming apply to RAR5 only.)"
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
                let clean_bytes = raw_name
                    .split(|&b| b == 0)
                    .next()
                    .unwrap_or(raw_name);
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

                let res = reader
                    .stream_to(pack_size, |chunk| {
                        writer.write_all(chunk).map_err(|e| e.to_string())?;
                        written += chunk.len() as u64;
                        let elapsed = start_t.elapsed().as_secs_f64();
                        if elapsed - last_ui_secs >= UI_PROGRESS_INTERVAL_SECS || written == pack_size {
                            let speed = written as f64 / elapsed.max(0.001);
                            on_progress(ProgressUpdate {
                                status: Some(ExtractionStatus::Running),
                                current_file: rel_name.clone(),
                                current_mode: "RAR4 Store".into(),
                                file_bytes_done: written,
                                file_bytes_total: pack_size,
                                overall_bytes_done: written,
                                overall_bytes_total: total_size,
                                speed_bps: speed,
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
        client: &reqwest::Client,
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
            let stream_start = if let Some(pending) = &pending_opt {
                if pending.kind == "compressed" && !extractor.available() {
                    return Err(
                        "WinRAR (UnRAR.exe) or 7-Zip (7z.exe) is required to resume compressed RAR5 entries."
                            .into(),
                    );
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
                pending.data_offset.saturating_add(pending.synced_data)
            } else {
                if temp_rar.exists() {
                    safe_remove(temp_rar);
                }
                state.next_header_offset
            };

            let (resp, range_ok) =
                match open_stream(client, &config.url, stream_start, &config.headers).await {
                    Ok(pair) => pair,
                    Err(e) => {
                        state.status = "interrupted".into();
                        let _ = save_state(state_path, state, None);
                        on_log(format!("Stream/network interrupted ({e}). Progress saved for resume."));
                        return Ok(make_summary(
                            state,
                            job_temp_dir,
                            ExtractionStatus::Error,
                            e,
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

            let mut reader = StreamReader::new(
                resp,
                stream_start,
                control,
                config.bandwidth_limit_mbps,
            );

            let loop_res: Result<ExtractionSummary, StreamError> = async {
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
                        return Err(StreamError::Protocol("__RETRY_LOOP__".into()));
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
                        return Ok(make_summary(
                            state,
                            job_temp_dir,
                            status,
                            msg,
                            Some(extracted),
                            Some(unpacked),
                            Some(0),
                        ));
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
                    let (hdr_type, n) =
                        read_vint_buf(&body, off).map_err(StreamError::Protocol)?;
                    off = n;
                    let (hdr_flags, n) =
                        read_vint_buf(&body, off).map_err(StreamError::Protocol)?;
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
                            let msg = "Multi-volume (.part1.rar) archives are not supported.".to_string();
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                Some(0),
                                Some(0),
                                Some(0),
                            ));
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
                        return Ok(make_summary(
                            state,
                            job_temp_dir,
                            ExtractionStatus::Stopped,
                            msg,
                            Some(0),
                            Some(0),
                            Some(0),
                        ));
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
                        return Ok(make_summary(
                            state,
                            job_temp_dir,
                            ExtractionStatus::Completed,
                            "Archive streamed and extracted successfully.".into(),
                            None,
                            None,
                            None,
                        ));
                    } else if hdr_type == 2 {
                        let fh = parse_rar5_file_header(&body, off, hdr_flags, extra_area)
                            .map_err(StreamError::Protocol)?;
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

                        if fh.encrypted {
                            let msg = format!("File '{}' is password-encrypted.", fh.rel_name);
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                None,
                                None,
                                None,
                            ));
                        }

                        if fh.is_split {
                            let msg =
                                format!("File '{}' is split across multiple volumes.", fh.rel_name);
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                None,
                                None,
                                None,
                            ));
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
                            };
                            Self::run_store_entry(
                                Some(&mut reader),
                                out_dir,
                                state_path,
                                state,
                                entry_pending,
                                false,
                                total_size,
                                false,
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
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                None,
                                None,
                                None,
                            ));
                        }

                        if (hdr_flags & 0x0002) == 0 {
                            let msg =
                                format!("'{}' is missing packed size in its header.", fh.rel_name);
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                Some(0),
                                Some(0),
                                Some(0),
                            ));
                        }

                        if !extractor.available() {
                            let msg = "WinRAR (UnRAR.exe) or 7-Zip (7z.exe) is required for compressed RAR5 entries."
                                .to_string();
                            state.status = "stopped".into();
                            let _ = save_state(state_path, state, None);
                            on_log(format!("STOPPED: {msg}"));
                            return Ok(make_summary(
                                state,
                                job_temp_dir,
                                ExtractionStatus::Stopped,
                                msg,
                                Some(0),
                                Some(0),
                                Some(0),
                            ));
                        }

                        let entry_pending = PendingEntry {
                            kind: "compressed".into(),
                            name: fh.rel_name.clone(),
                            hdr_offset,
                            data_offset,
                            data_size,
                            next_offset,
                            unpacked_size: fh.unpacked_size,
                            comp_method: fh.comp_method,
                            prefix_len: RAR5_SIGNATURE.len() + main_hdr().len() + raw_hdr_bytes.len(),
                            synced_data: 0,
                            expected_crc: None,
                        };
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

                Ok(make_summary(
                    state,
                    job_temp_dir,
                    ExtractionStatus::Completed,
                    "Archive stream completed.".into(),
                    None,
                    None,
                    None,
                ))
            }
            .await;

            match loop_res {
                Ok(summary) => return Ok(summary),
                Err(StreamError::Protocol(ref msg)) if msg == "__RETRY_LOOP__" => continue,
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
                Err(StreamError::Transport(err)) => {
                    state.status = "interrupted".into();
                    let _ = save_state(state_path, state, None);
                    on_log(format!(
                        "Stream/network interrupted ({err}). Progress saved for resume."
                    ));
                    return Ok(make_summary(
                        state,
                        job_temp_dir,
                        ExtractionStatus::Error,
                        format!(
                            "Connection interrupted: {err}. Progress is saved — click Start/Resume to continue."
                        ),
                        None,
                        None,
                        None,
                    ));
                }
                Err(StreamError::Eof(rem)) => {
                    let msg = format!("Stream interrupted unexpectedly ({rem} bytes remaining)");
                    state.status = "interrupted".into();
                    let _ = save_state(state_path, state, None);
                    on_log(format!(
                        "Stream/network interrupted ({msg}). Progress saved for resume."
                    ));
                    return Ok(make_summary(
                        state,
                        job_temp_dir,
                        ExtractionStatus::Error,
                        format!(
                            "Connection interrupted: {msg}. Progress is saved — click Start/Resume to continue."
                        ),
                        None,
                        None,
                        None,
                    ));
                }
                Err(StreamError::Protocol(err)) => return Err(err),
            }
        }
    }
}
