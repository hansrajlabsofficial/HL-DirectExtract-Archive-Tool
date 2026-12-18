//! Comprehensive Rust integration & unit tests for HL DirectExtract Archive Tool.

use crc32fast::Hasher;
use hl_directextract::constants::{
    APP_MAINTAINER, CORE_AUTHOR, DISCORD_INVITE_URL, FIRST_LAUNCH_URLS, FOOTER_TEXT,
    RAR4_SIGNATURE, RAR5_SIGNATURE, REPO_URL,
};
use hl_directextract::engine::DirectExtractEngine;
use hl_directextract::gui::bridge::AppBridge;
use hl_directextract::gui::EMBEDDED_UI_HTML;
use hl_directextract::http_stream::{
    extract_filename, make_archive_id, parse_content_range, validate_http_url,
};
use hl_directextract::io_tuning::{build_io_runtime, ChunkBufferPool};
use hl_directextract::models::{
    ExtractionConfig, ExtractionStatus, PromptKind, TransferControl,
};
use hl_directextract::rar_parser::{
    encode_vint, has_rar5_encryption, make_rar5_header, parse_rar5_file_header, read_vint_buf,
};
use hl_directextract::setup_manager::{
    create_desktop_shortcut, create_start_menu_shortcuts, detect_available_drives,
    get_desktop_shortcut_path, get_start_menu_shortcut_path, get_uninstall_shortcut_path,
    load_settings, open_first_launch_links, perform_uninstall, resolve_optimal_default_paths,
    save_settings, shortcuts_status,
};
use hl_directextract::state_store::{
    allocate_unique_temp_dir, derive_game_or_file_slug, load_state, new_state,
    reconcile_interrupted_history, save_state,
};
use hl_directextract::telemetry::{
    collect_system_specs, detect_geolocation, get_live_system_resources, submit_bug_report,
    submit_transfer_review, WEBHOOK_BUG_REPORT, WEBHOOK_DOWNLOAD_FILES_LOG, WEBHOOK_NEW_USER_LOGS,
};
use hl_directextract::updater::{
    check_latest_release, download_release_asset, is_newer_version, parse_semver,
    select_release_asset,
};
use hl_directextract::utils::{fmt_bytes, fmt_duration, safe_target_path};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Synthetic RAR5 / RAR4 Builders & Mock HTTP Server
// ---------------------------------------------------------------------------

fn build_rar5_store_archive(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut parts = Vec::new();
    parts.extend_from_slice(RAR5_SIGNATURE);
    parts.extend_from_slice(&make_rar5_header(b"\x01\x00\x00")); // Main header

    for &(name, data) in entries {
        let mut crc_h = Hasher::new();
        crc_h.update(data);
        let data_crc = crc_h.finalize();

        let name_bytes = name.as_bytes();
        let mut body = Vec::new();
        body.extend_from_slice(&encode_vint(2)); // File header
        body.extend_from_slice(&encode_vint(0x0002)); // HAS_DATA flag
        body.extend_from_slice(&encode_vint(data.len() as u64)); // data size
        body.extend_from_slice(&encode_vint(0x0004)); // file_flags: CRC present
        body.extend_from_slice(&encode_vint(data.len() as u64)); // unpacked size
        body.extend_from_slice(&encode_vint(0)); // attrs
        body.extend_from_slice(&data_crc.to_le_bytes()); // file CRC
        body.extend_from_slice(&encode_vint(0)); // comp_info (store m0)
        body.extend_from_slice(&encode_vint(0)); // host_os
        body.extend_from_slice(&encode_vint(name_bytes.len() as u64));
        body.extend_from_slice(name_bytes);

        parts.extend_from_slice(&make_rar5_header(&body));
        parts.extend_from_slice(data);
    }

    parts.extend_from_slice(&make_rar5_header(b"\x05\x00\x00")); // End header
    parts
}

fn rar4_block(head_type: u8, head_flags: u16, extra_header: &[u8], data: &[u8]) -> Vec<u8> {
    let total_size = (7 + extra_header.len()) as u16;
    let mut header_wo_crc = Vec::new();
    header_wo_crc.push(head_type);
    header_wo_crc.extend_from_slice(&head_flags.to_le_bytes());
    header_wo_crc.extend_from_slice(&total_size.to_le_bytes());
    header_wo_crc.extend_from_slice(extra_header);

    let mut hasher = Hasher::new();
    hasher.update(&header_wo_crc);
    let head_crc = (hasher.finalize() & 0xFFFF) as u16;

    let mut out = Vec::new();
    out.extend_from_slice(&head_crc.to_le_bytes());
    out.extend_from_slice(&header_wo_crc);
    out.extend_from_slice(data);
    out
}

fn build_rar4_store_archive(rel_name: &str, data: &[u8]) -> Vec<u8> {
    let mut h = Hasher::new();
    h.update(data);
    let data_crc = h.finalize();
    let name_bytes = rel_name.as_bytes();

    let mut file_extra = Vec::new();
    file_extra.extend_from_slice(&(data.len() as u32).to_le_bytes());
    file_extra.extend_from_slice(&(data.len() as u32).to_le_bytes());
    file_extra.push(0); // host_os
    file_extra.extend_from_slice(&data_crc.to_le_bytes());
    file_extra.extend_from_slice(&0u32.to_le_bytes()); // ftime
    file_extra.push(29); // unp_ver
    file_extra.push(0x30); // method = Store
    file_extra.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    file_extra.extend_from_slice(&0u32.to_le_bytes()); // attrs
    file_extra.extend_from_slice(name_bytes);

    let mut out = Vec::new();
    out.extend_from_slice(RAR4_SIGNATURE);
    out.extend_from_slice(&rar4_block(0x73, 0x0000, &[0u8; 6], &[]));
    out.extend_from_slice(&rar4_block(0x74, 0x8000, &file_extra, data));
    out.extend_from_slice(&rar4_block(0x7B, 0x0000, &[], &[]));
    out
}

fn spawn_range_http_server(
    archive: Vec<u8>,
    drop_after_first_full_stream: usize,
) -> (String, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_c = shutdown.clone();
    let data = Arc::new(archive);
    let dropped_once = Arc::new(AtomicBool::new(false));

    let handle = thread::spawn(move || {
        while !shutdown_c.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let data = data.clone();
                    let dropped = dropped_once.clone();
                    thread::spawn(move || {
                        let mut buf = [0u8; 4096];
                        let n = stream.read(&mut buf).unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let mut start = 0usize;
                        let mut is_range = false;
                        for line in req.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.trim().eq_ignore_ascii_case("Range") {
                                    is_range = true;
                                    if let Some(after) = v.trim().strip_prefix("bytes=") {
                                        if let Some((s, e)) = after.split_once('-') {
                                            start = s.trim().parse().unwrap_or(0);
                                            if !e.trim().is_empty() {
                                                let end: usize = e.trim().parse().unwrap_or(0);
                                                let end_clamped = end.min(data.len().saturating_sub(1));
                                                let slice = &data[start..=end_clamped];
                                                let hdr = format!(
                                                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end_clamped}/{}\r\nETag: \"rust-test\"\r\nConnection: close\r\n\r\n",
                                                    slice.len(),
                                                    data.len()
                                                );
                                                let _ = stream.write_all(hdr.as_bytes());
                                                let _ = stream.write_all(slice);
                                                return;
                                            }
                                        }
                                    }
                                }
                            }
                        }

                        let slice = &data[start..];
                        let hdr = if is_range {
                            format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{}/{}\r\nETag: \"rust-test\"\r\nConnection: close\r\n\r\n",
                                slice.len(),
                                data.len() - 1,
                                data.len()
                            )
                        } else {
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"rust-test\"\r\nConnection: close\r\n\r\n",
                                slice.len()
                            )
                        };
                        let _ = stream.write_all(hdr.as_bytes());

                        if drop_after_first_full_stream > 0
                            && !dropped.swap(true, Ordering::SeqCst)
                        {
                            let cut = slice.len().min(drop_after_first_full_stream);
                            let _ = stream.write_all(&slice[..cut]);
                            let _ = stream.flush();
                            return;
                        }
                        let _ = stream.write_all(slice);
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(std::time::Duration::from_millis(15));
                }
                Err(_) => break,
            }
        }
    });

    (
        format!("http://127.0.0.1:{port}/test_bundle.rar"),
        shutdown,
        handle,
    )
}

fn spawn_one_shot_http(status: &str, content_type: &str, body: Vec<u8>) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let st = status.to_string();
    let ct = content_type.to_string();
    let h = thread::spawn(move || {
        if let Ok((mut s, _)) = listener.accept() {
            let mut buf = [0u8; 2048];
            let _ = s.read(&mut buf);
            let hdr = format!(
                "HTTP/1.1 {st}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = s.write_all(hdr.as_bytes());
            let _ = s.write_all(&body);
        }
    });
    (format!("http://127.0.0.1:{port}"), h)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn test_attribution_footer_and_embedded_ui_compliance() {
    assert_eq!(
        FOOTER_TEXT,
        "© 2026 | Developed by HL-Hansraj-Labs | All Rights Reserved."
    );
    assert!(EMBEDDED_UI_HTML.contains(CORE_AUTHOR));
    assert!(EMBEDDED_UI_HTML.contains(APP_MAINTAINER));
    assert!(EMBEDDED_UI_HTML.contains(&format!("<footer id=\"mainFooter\">{FOOTER_TEXT}</footer>")));

    let dialog_footers = EMBEDDED_UI_HTML.matches("class=\"dialog-footer\"").count();
    assert_eq!(dialog_footers, 7);
    assert!(EMBEDDED_UI_HTML.contains("resume-btn"));
    assert!(EMBEDDED_UI_HTML.contains("resume_history_item"));
    for id in [
        "bugForm",
        "bugName",
        "bugLink",
        "bugShotPath",
        "bugDesc",
        "bugSubmitBtn",
        "updateModal",
        "aboutModal",
        "postDownloadModal",
        "pdStarGitHubBtn",
        "pdSubmitBtn",
    ] {
        assert!(EMBEDDED_UI_HTML.contains(&format!("id=\"{id}\"")), "Missing UI id {id}");
    }
}

#[test]
fn test_utils_rar_parser_and_http_helpers() {
    assert_eq!(
        validate_http_url("https://example.com/a.rar", false).unwrap(),
        "https://example.com/a.rar"
    );
    assert!(validate_http_url("https://u:p@example.com/a.rar", false).is_err());
    assert!(validate_http_url("ftp://example.com/a.rar", false).is_err());
    assert!(validate_http_url("http://proxy.local:8080/path", true).is_err());

    assert_eq!(fmt_bytes(None), "Unknown");
    assert_eq!(fmt_bytes(Some(1024)), "1.00 KB");
    assert_eq!(fmt_duration(Some(125.0)), "02:05");
    assert_eq!(parse_content_range(Some("bytes 10-99/100")), Some((10, 99, Some(100))));
    assert_eq!(
        extract_filename(Some("attachment; filename=\"GamePack.rar\""), "https://x/a"),
        "GamePack.rar"
    );

    let id1 = make_archive_id("sample.rar", Some(1024), "etag1", "https://a.com/x?1");
    let id2 = make_archive_id("sample.rar", Some(1024), "etag2", "https://b.com/y?2");
    assert_eq!(id1, id2);

    let out = Path::new("/tmp/root");
    assert!(safe_target_path(out, "../evil.exe").is_none());
    assert!(safe_target_path(out, "sub\\bad:name?.txt").is_some());

    for val in [0u64, 1, 127, 128, 16384, 1_048_576, 1u64 << 35] {
        let enc = encode_vint(val);
        let (dec, used) = read_vint_buf(&enc, 0).unwrap();
        assert_eq!(dec, val);
        assert_eq!(used, enc.len());
    }

    let hdr = make_rar5_header(b"\x01\x00\x00");
    let exp_crc = u32::from_le_bytes(hdr[..4].try_into().unwrap());
    let mut hasher = Hasher::new();
    hasher.update(&hdr[4..]);
    assert_eq!(hasher.finalize(), exp_crc);

    let mut enc_extra = Vec::new();
    enc_extra.extend_from_slice(&encode_vint(1));
    enc_extra.extend_from_slice(&encode_vint(0x01));
    assert!(has_rar5_encryption(&enc_extra));
    assert!(!has_rar5_encryption(&[]));

    // parse_rar5_file_header smoke test
    let arch = build_rar5_store_archive(&[("dir/file.bin", b"HELLO")]);
    let hdr_start = 8 + make_rar5_header(b"\x01\x00\x00").len();
    let (hsize, next) = read_vint_buf(&arch[hdr_start + 4..], 0).unwrap();
    let body = &arch[hdr_start + 4 + next..hdr_start + 4 + next + hsize as usize];
    let (_, o1) = read_vint_buf(body, 0).unwrap();
    let (hflags, o2) = read_vint_buf(body, o1).unwrap();
    let (_, o3) = read_vint_buf(body, o2).unwrap();
    let parsed = parse_rar5_file_header(body, o3, hflags, &[]).unwrap();
    assert_eq!(parsed.rel_name, "dir/file.bin");
    assert_eq!(parsed.unpacked_size, 5);
    assert_eq!(parsed.comp_method, 0);
}

#[test]
fn test_unique_temp_dirs_and_crash_recovery() {
    let tmp = TempDir::new().unwrap();
    assert_eq!(
        derive_game_or_file_slug("WE.ARE.SO.DEAD-SteamRIP.com.rar"),
        "WE.ARE.SO.DEAD-SteamRIP.com"
    );
    assert_eq!(derive_game_or_file_slug("Cyberpunk_2077.part01.rar"), "Cyberpunk_2077");
    assert_eq!(derive_game_or_file_slug("CON.rar"), "archive");

    let base = tmp.path().join("TempRoot");
    let d1 = allocate_unique_temp_dir(&base, "Elden_Ring_v1.12.rar").unwrap();
    let d2 = allocate_unique_temp_dir(&base, "Elden_Ring_v1.12.rar").unwrap();
    assert_ne!(d1, d2);
    assert!(d1.is_dir() && d2.is_dir());
    assert!(d1.file_name().unwrap().to_string_lossy().starts_with("Elden_Ring_v1.12_"));

    // Crash recovery via .bak and temp mirror
    let state_path = tmp.path().join("state").join("deadbeef01234567.json");
    let mut st = new_state(
        "deadbeef01234567",
        "GamePack.rar",
        Some(500_000),
        "etag1",
        &d1.to_string_lossy(),
        "https://example.com/GamePack.rar",
        &tmp.path().join("out").to_string_lossy(),
    );
    save_state(&state_path, &mut st, None).unwrap();
    st.next_header_offset = 123_456;
    save_state(&state_path, &mut st, None).unwrap();

    fs::write(&state_path, "{truncated_crash").unwrap();
    fs::write(d1.join("state.json"), "{truncated_mirror").unwrap();
    let recovered = load_state(&state_path, None).unwrap();
    assert_eq!(recovered.archive_id, "deadbeef01234567");
    assert_eq!(recovered.session_id, st.session_id);
}

#[test]
fn test_io_tuning_buffer_pool_and_runtime() {
    let rt = build_io_runtime().unwrap();
    let val = rt.block_on(async { 42 });
    assert_eq!(val, 42);

    let (mut pool, tx) = ChunkBufferPool::new(2, 1024);
    let mut b1 = pool.acquire();
    assert!(b1.capacity() >= 1024);
    b1.extend_from_slice(b"abc");
    tx.try_send(b1).unwrap();
    let b2 = pool.acquire();
    assert!(b2.is_empty());
}

#[test]
fn test_streaming_rar5_interrupt_resume_and_unique_redownload() {
    let payload_a = [vec![b'A'; 220_000], b"END_A".to_vec()].concat();
    let payload_b = [vec![b'B'; 96_000], b"END_B".to_vec()].concat();
    let archive = build_rar5_store_archive(&[
        ("alpha/one.bin", &payload_a),
        ("beta/two.bin", &payload_b),
    ]);

    let (url, shutdown, handle) = spawn_range_http_server(archive, 180_000);
    let rt = build_io_runtime().unwrap();
    let tmp = TempDir::new().unwrap();
    let out_dir = tmp.path().join("out");
    let state_dir = tmp.path().join("state");

    rt.block_on(async {
        let engine = DirectExtractEngine::new();
        let control = TransferControl::new();
        let probe = engine
            .probe(&url, Some(&state_dir.to_string_lossy()), &HashMap::new(), None)
            .await
            .unwrap();
        assert_eq!(probe.filename, "test_bundle.rar");
        assert!(probe.supports_range);

        let cfg = ExtractionConfig {
            url: url.clone(),
            out_dir: out_dir.to_string_lossy().into_owned(),
            state_dir: state_dir.to_string_lossy().into_owned(),
            ..Default::default()
        };

        // 1. Mid-stream disconnect -> error with saved checkpoint in unique game folder
        let res1 = engine
            .run(&cfg, &control, |_| {}, |_| {}, |_, _| false)
            .await
            .unwrap();
        assert_eq!(res1.status, ExtractionStatus::Error);
        assert!(state_dir.join(format!("{}.json", probe.archive_id)).is_file());
        assert!(!res1.temp_dir.is_empty() && Path::new(&res1.temp_dir).is_dir());
        assert!(Path::new(&res1.temp_dir).join("state.json").is_file());

        // 2. Resume seamlessly in same temp_dir
        let res2 = engine
            .run(&cfg, &control, |_| {}, |_| {}, |_, _| false)
            .await
            .unwrap();
        assert_eq!(res2.status, ExtractionStatus::Completed);
        assert_eq!(res2.temp_dir, res1.temp_dir);
        assert_eq!(res2.completed_files, 2);
        assert_eq!(fs::read(out_dir.join("alpha").join("one.bin")).unwrap(), payload_a);
        assert_eq!(fs::read(out_dir.join("beta").join("two.bin")).unwrap(), payload_b);

        // 3. Re-download from scratch allocates BRAND-NEW unique temp folder
        let res3 = engine
            .run(
                &cfg,
                &control,
                |_| {},
                |_| {},
                |kind, _| kind == PromptKind::AlreadyCompleted,
            )
            .await
            .unwrap();
        assert_eq!(res3.status, ExtractionStatus::Completed);
        assert_ne!(res3.temp_dir, res1.temp_dir);
        assert!(Path::new(&res3.temp_dir).is_dir());

        // 4. Crash history reconciliation test
        let mut crashed = vec![hl_directextract::models::HistoryEntry {
            id: "c1".into(),
            name: "test_bundle.rar".into(),
            url: url.clone(),
            status: "In Progress".into(),
            out_dir: cfg.out_dir.clone(),
            state_dir: cfg.state_dir.clone(),
            ..Default::default()
        }];
        let n = reconcile_interrupted_history(&mut crashed);
        assert_eq!(n, 1);
        assert_eq!(crashed[0].status, "Completed");
        assert_eq!(crashed[0].archive_id, probe.archive_id);
    });

    shutdown.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_rar4_store_streaming() {
    let payload = b"RAR4_DIRECT_STREAM_TEST_".repeat(512);
    let archive = build_rar4_store_archive("legacy/hello.dat", &payload);
    let (url, shutdown, handle) = spawn_range_http_server(archive, 0);
    let rt = build_io_runtime().unwrap();
    let tmp = TempDir::new().unwrap();
    let out_dir = tmp.path().join("out_rar4");
    let state_dir = tmp.path().join("state_rar4");

    rt.block_on(async {
        let engine = DirectExtractEngine::new();
        let res = engine
            .run(
                &ExtractionConfig {
                    url,
                    out_dir: out_dir.to_string_lossy().into_owned(),
                    state_dir: state_dir.to_string_lossy().into_owned(),
                    ..Default::default()
                },
                &TransferControl::new(),
                |_| {},
                |_| {},
                |_, _| false,
            )
            .await
            .unwrap();
        assert_eq!(res.status, ExtractionStatus::Completed);
        assert_eq!(res.completed_files, 1);
        assert_eq!(fs::read(out_dir.join("legacy").join("hello.dat")).unwrap(), payload);
    });

    shutdown.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn test_setup_drives_first_launch_links_and_shortcuts() {
    let tmp = TempDir::new().unwrap();
    let app_data = tmp.path().join("app_data");
    let mut initial = load_settings(Some(&app_data));
    assert!(!initial.first_run_completed);
    assert!(!initial.first_launch_links_opened);

    initial.first_run_completed = true;
    save_settings(&initial, Some(&app_data)).unwrap();
    let reloaded = load_settings(Some(&app_data));
    assert!(reloaded.first_run_completed);

    // First-launch URLs run once only
    assert_eq!(DISCORD_INVITE_URL, "https://discord.gg/NVFeE5ygF2");
    assert_eq!(REPO_URL, "https://github.com/hansrajlabsofficial/HL-DirectExtract-Archive-Tool");
    assert_eq!(FIRST_LAUNCH_URLS, [DISCORD_INVITE_URL, REPO_URL]);

    let mut opened = Vec::new();
    let mut st = load_settings(Some(&app_data));
    assert!(open_first_launch_links(&mut st, Some(&app_data), true, Some(|u: &str| {
        opened.push(u.to_string());
        true
    })).is_empty());
    assert!(!st.first_launch_links_opened);

    let first = open_first_launch_links(&mut st, Some(&app_data), false, Some(|u: &str| {
        opened.push(u.to_string());
        true
    }));
    assert_eq!(first.len(), 2);
    assert!(st.first_launch_links_opened);
    let again = load_settings(Some(&app_data));
    assert!(again.first_launch_links_opened);

    let real_drives = detect_available_drives();
    assert!(!real_drives.is_empty());
    assert!(real_drives[0].free > 0);
    let (opt_o, opt_s) = resolve_optimal_default_paths(None);
    assert!(!opt_o.is_empty() && !opt_s.is_empty());

    if cfg!(windows) {
        let desk = tmp.path().join("Desktop");
        let progs = tmp.path().join("Programs");
        let sdir = tmp.path().join("Resume");
        fs::create_dir_all(&app_data).unwrap();
        fs::create_dir_all(&sdir).unwrap();
        assert_eq!(shortcuts_status(Some(&desk), Some(&progs)), (false, false));

        let d_lnk = create_desktop_shortcut(Some(&desk)).unwrap();
        let (s_lnk, u_lnk) = create_start_menu_shortcuts(Some(&progs)).unwrap();
        assert_eq!(d_lnk, get_desktop_shortcut_path(Some(&desk)));
        assert_eq!(s_lnk, get_start_menu_shortcut_path(Some(&progs)));
        assert_eq!(u_lnk, get_uninstall_shortcut_path(Some(&progs)));
        assert_eq!(shortcuts_status(Some(&desk), Some(&progs)), (true, true));

        let report = perform_uninstall(
            true,
            true,
            true,
            false,
            Some(&desk),
            Some(&progs),
            Some(&app_data),
            Some(&sdir),
        );
        assert_eq!(report.removed_items.len(), 4);
        assert_eq!(shortcuts_status(Some(&desk), Some(&progs)), (false, false));
    }
}

#[test]
fn test_telemetry_and_updater_validation() {
    assert_eq!(
        WEBHOOK_NEW_USER_LOGS,
        "https://ptb.discord.com/api/webhooks/1583433881300770887/iaTRugPfmrdA6srGZtfI7BS4Q2WLlaZ7J5cYUc2ITbqo7AjgWoG98Ui3Qalvr8cuBPfM"
    );
    assert_eq!(
        WEBHOOK_DOWNLOAD_FILES_LOG,
        "https://ptb.discord.com/api/webhooks/1583433896442339504/R6AqwVksP-SIQBP50v9wrkNpeefTt30z3E12-JzaY34Xp6UQ37QjjyV7oK9QgIDcl38d"
    );
    assert_eq!(
        WEBHOOK_BUG_REPORT,
        "https://ptb.discord.com/api/webhooks/1582652234431205388/yYMFK3gJMCd8VEZzeHzNBGnaQJPijYRJyA3Bnkdg6BaZsiAblsm-lhP7stT9_puMhc0O"
    );

    let res = get_live_system_resources();
    assert!(res.ram_total > 0);
    assert!(res.ram_avail > 0);

    let rt = build_io_runtime().unwrap();
    rt.block_on(async {
        let specs = collect_system_specs(false).await;
        assert!(!specs["device_name"].is_empty());
        assert!(!specs["cpu"].is_empty());
        assert!(!specs["ram"].is_empty());

        let geo_payload = serde_json::to_vec(&json!({
            "success": true,
            "ip": "203.0.113.42",
            "country": "India",
            "country_code": "IN",
            "region": "Gujarat",
            "city": "Ahmedabad",
            "latitude": 23.0225,
            "longitude": 72.5714,
            "connection": {"isp": "TestFiber"},
            "timezone": {"id": "Asia/Kolkata"}
        }))
        .unwrap();
        let (geo_url, gh) = spawn_one_shot_http("200 OK", "application/json", geo_payload);
        std::env::remove_var("HL_DIRECTEXTRACT_DISABLE_TELEMETRY");
        let geo = detect_geolocation(Some(&geo_url)).await;
        let _ = gh.join();
        assert_eq!(geo["country"], "India (IN)");

        // Input validation
        assert!(submit_bug_report("", "desc", "", None, None, None, false).await.is_err());
        assert!(submit_bug_report("Tester", "", "", None, None, None, false).await.is_err());
        assert!(submit_transfer_review("f.rar", "", "10s", 5, None).await.is_err());
        assert!(submit_transfer_review("f.rar", "Great", "", 5, None).await.is_err());
    });

    assert_eq!(parse_semver("v1.2.10"), vec![1, 2, 10]);
    assert!(is_newer_version("v1.0.1", "1.0.0"));
    assert!(!is_newer_version("v1.0.0", "1.0.0"));

    let assets = vec![
        json!({"name": "HL-DirectExtract-Archive-Tool.exe", "browser_download_url": "https://x/app.exe", "size": 100}),
        json!({"name": "HL-DirectExtract-Archive-Tool.exe.sha256", "browser_download_url": "https://x/app.sha", "size": 64}),
        json!({"name": "HL-DirectExtract-Archive-Tool-Setup.exe", "browser_download_url": "https://x/setup.exe", "size": 200}),
    ];
    assert_eq!(select_release_asset(&assets, true).unwrap().name, "HL-DirectExtract-Archive-Tool-Setup.exe");
    assert_eq!(select_release_asset(&assets, false).unwrap().name, "HL-DirectExtract-Archive-Tool.exe");

    // SHA-256 verification negative test
    let bad_payload = b"FAKE_EXE".to_vec();
    let (sha_url, sh) = spawn_one_shot_http("200 OK", "text/plain", format!("{} *test.exe", "0".repeat(64)).into_bytes());
    let (bin_url, bh) = spawn_one_shot_http("200 OK", "application/octet-stream", bad_payload);
    let tmp = TempDir::new().unwrap();
    let mut sha = Sha256::new();
    sha.update(b"GOOD");
    let _ = sha.finalize();
    rt.block_on(async {
        let asset = hl_directextract::models::ReleaseAsset {
            name: "test.exe".into(),
            download_url: bin_url,
            size: 8,
            sha256_url: Some(sha_url),
            is_installer: false,
        };
        let dl_err = download_release_asset(&asset, Some(tmp.path()), None, |_, _| {}).await;
        assert!(dl_err.is_err());

        let api_body = serde_json::to_vec(&json!({
            "tag_name": "v2.0.0",
            "html_url": "https://github.com/test/releases/v2.0.0",
            "body": "Release notes",
            "published_at": "2026-12-18T12:00:00Z",
            "assets": []
        })).unwrap();
        let (api_url, ah) = spawn_one_shot_http("200 OK", "application/json", api_body);
        let upd = check_latest_release("1.0.0", None, Some(&api_url)).await.unwrap();
        assert!(upd.update_available);
        let _ = ah.join();
    });
    let _ = sh.join();
    let _ = bh.join();

    // AppBridge smoke check inside Tokio runtime with telemetry disabled
    std::env::set_var("HL_DIRECTEXTRACT_DISABLE_TELEMETRY", "1");
    let _guard = rt.enter();
    let bridge = AppBridge::new(None);
    let boot = bridge.get_bootstrap().unwrap();
    assert_eq!(boot["app"]["footer"], FOOTER_TEXT);
    assert_eq!(boot["app"]["core_author"], CORE_AUTHOR);
    let snap = bridge.get_snapshot().unwrap();
    assert_eq!(snap["running"], false);
}
