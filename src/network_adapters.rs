//! Dual-network IPv4 adapter discovery, source-IP binding (`SourceAddressAdapter` equivalent),
//! and per-adapter public IP verification + link assignment.

use crate::constants::THREADS_PER_ADAPTER;
use crate::http_stream::{build_http_client_for_ip, probe_remote_archive};
use crate::io_tuning::apply_background_io_thread_priority;
use crate::models::{AdapterSpeedSample, NetworkAdapterInfo, SpeedTestReport, TransferControl};
use crate::utils::RollingSpeedTracker;
use std::collections::{HashMap, HashSet};
use std::net::Ipv4Addr;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Parse Windows `ipconfig` output to extract active adapters possessing both
/// an IPv4 address (`!= 127.*` and `!= 169.254.*`) and a non-empty Default Gateway.
pub fn parse_ipconfig_adapters(output: &str) -> Vec<(String, String)> {
    let mut adapters = Vec::new();
    let mut cur_name: Option<String> = None;
    let mut cur_ip: Option<String> = None;
    let mut has_gw = false;
    let mut in_gw = false;

    for line in output.lines() {
        let trimmed_end = line.trim_end();
        if !line.is_empty()
            && !line.chars().next().is_some_and(char::is_whitespace)
            && trimmed_end.ends_with(':')
        {
            if let (Some(name), Some(ip)) = (cur_name.take(), cur_ip.take()) {
                if has_gw {
                    adapters.push((name, ip));
                }
            }
            cur_name = Some(trimmed_end.trim_end_matches(':').to_string());
            cur_ip = None;
            has_gw = false;
            in_gw = false;
            continue;
        }

        if cur_name.is_none() {
            continue;
        }

        let stripped = line.trim();
        if stripped.is_empty() {
            in_gw = false;
            continue;
        }

        if line.to_ascii_lowercase().contains("ipv4 address") {
            if let Some((_, rhs)) = line.split_once(':') {
                let candidate = rhs
                    .trim()
                    .trim_end_matches("(Preferred)")
                    .trim();
                if let Ok(ipv4) = candidate.parse::<Ipv4Addr>() {
                    let oct = ipv4.octets();
                    if oct[0] != 127 && !(oct[0] == 169 && oct[1] == 254) {
                        cur_ip = Some(ipv4.to_string());
                    }
                }
            }
            in_gw = false;
            continue;
        }

        if line.contains("Default Gateway") {
            in_gw = true;
            if let Some((_, val)) = line.split_once(':') {
                if !val.trim().is_empty() {
                    has_gw = true;
                }
            }
            continue;
        }

        if in_gw && stripped.parse::<Ipv4Addr>().is_ok() {
            has_gw = true;
        }
    }

    if let (Some(name), Some(ip)) = (cur_name, cur_ip) {
        if has_gw {
            adapters.push((name, ip));
        }
    }

    adapters
}

/// Read active IPv4 adapters + gateways from Windows `ipconfig`, falling back to
/// PowerShell `Get-NetIPConfiguration` so non-English locales, USB 5G tethering (RNDIS),
/// and Wi-Fi + LAN multi-NIC setups are all detected.
pub fn get_ipv4_adapters() -> Vec<(String, String)> {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        let mut results = Vec::new();
        let mut seen_ips = HashSet::new();

        let mut cmd = Command::new("ipconfig");
        cmd.creation_flags(0x0800_0000);
        if let Ok(out) = cmd.output() {
            let text = String::from_utf8_lossy(&out.stdout);
            for (name, ip) in parse_ipconfig_adapters(&text) {
                if seen_ips.insert(ip.clone()) {
                    results.push((name, ip));
                }
            }
        }

        // Supplement via PowerShell NetTCPIP for virtual/RNDIS/localized interfaces
        let ps_script = concat!(
            "Get-NetIPConfiguration -ErrorAction SilentlyContinue | ",
            "Where-Object { $_.NetAdapter.Status -eq 'Up' -and $_.IPv4Address -and $_.IPv4DefaultGateway } | ",
            "ForEach-Object { ",
            "$ip = ($_.IPv4Address | Select-Object -First 1 -ExpandProperty IPAddress); ",
            "if ($ip) { Write-Output ($_.InterfaceAlias + '|' + $ip) } ",
            "}"
        );
        let mut ps = Command::new("powershell");
        ps.args(["-NoProfile", "-NonInteractive", "-Command", ps_script]);
        ps.creation_flags(0x0800_0000);
        if let Ok(out) = ps.output() {
            let text = String::from_utf8_lossy(&out.stdout);
            for line in text.lines() {
                if let Some((alias, ip_raw)) = line.split_once('|') {
                    let ip_s = ip_raw.trim();
                    if let Ok(v4) = ip_s.parse::<Ipv4Addr>() {
                        let oct = v4.octets();
                        if oct[0] != 127 && !(oct[0] == 169 && oct[1] == 254) {
                            let ip_clean = v4.to_string();
                            if seen_ips.insert(ip_clean.clone()) {
                                results.push((alias.trim().to_string(), ip_clean));
                            }
                        }
                    }
                }
            }
        }

        return results;
    }
    #[cfg(not(windows))]
    Vec::new()
}

/// Query an adapter's external IPv4 route by binding sockets directly to `local_ip`.
pub async fn get_public_ip_for_adapter(local_ip: Option<&str>) -> Option<String> {
    const ENDPOINTS: &[&str] = &[
        "https://api4.ipify.org",
        "https://ipv4.icanhazip.com",
        "https://ifconfig.me/ip",
    ];
    let client = build_http_client_for_ip(local_ip, None, 3.0, 3.5, THREADS_PER_ADAPTER + 2).ok()?;
    for ep in ENDPOINTS {
        if let Ok(resp) = client.get(*ep).header("Connection", "close").send().await {
            if resp.status().is_success() {
                if let Ok(body) = resp.text().await {
                    let pub_ip = body.trim();
                    if pub_ip.parse::<Ipv4Addr>().is_ok() {
                        return Some(pub_ip.to_string());
                    }
                }
            }
        }
    }
    None
}

/// Detect ALL active outgoing IPv4 adapters (LAN / Wi-Fi / USB 5G / Hotspot) concurrently.
/// Keeps every gateway-backed adapter even if external `ipify` lookup times out so the
/// engine can test them directly against the download server and bind them all simultaneously.
pub async fn detect_working_adapters(test_public_ip: bool) -> Vec<NetworkAdapterInfo> {
    let raw = get_ipv4_adapters();
    if raw.is_empty() {
        return vec![NetworkAdapterInfo {
            id: "default".into(),
            name: "Default Windows Route".into(),
            local_ip: None,
            public_ip: "Default".into(),
            url: None,
            enabled: true,
            same_public_ip_warning: false,
        }];
    }

    let mut working = Vec::with_capacity(raw.len());
    let mut seen_pub = HashSet::new();

    if test_public_ip {
        let mut set = tokio::task::JoinSet::new();
        for (idx, (name, ip)) in raw.into_iter().enumerate() {
            set.spawn(async move {
                let pub_ip = get_public_ip_for_adapter(Some(&ip)).await;
                (idx, name, ip, pub_ip)
            });
        }
        let mut collected = Vec::new();
        while let Some(Ok(item)) = set.join_next().await {
            collected.push(item);
        }
        collected.sort_by_key(|item| item.0);
        for (_idx, name, ip, pub_opt) in collected {
            let pub_str = match pub_opt {
                Some(p) => {
                    seen_pub.insert(p.clone());
                    p
                }
                None => "Route Ready".to_string(),
            };
            working.push(NetworkAdapterInfo {
                id: format!("net_{}", ip.replace('.', "_")),
                name,
                local_ip: Some(ip),
                public_ip: pub_str,
                url: None,
                enabled: true,
                same_public_ip_warning: false,
            });
        }
    } else {
        for (name, ip) in raw {
            working.push(NetworkAdapterInfo {
                id: format!("net_{}", ip.replace('.', "_")),
                name,
                local_ip: Some(ip),
                public_ip: "Untested".into(),
                url: None,
                enabled: true,
                same_public_ip_warning: false,
            });
        }
    }

    if working.is_empty() {
        return vec![NetworkAdapterInfo {
            id: "default".into(),
            name: "Default Windows Route".into(),
            local_ip: None,
            public_ip: "Default".into(),
            url: None,
            enabled: true,
            same_public_ip_warning: false,
        }];
    }

    let dup_pub = test_public_ip && working.len() >= 2 && seen_pub.len() == 1;
    if dup_pub {
        for ad in &mut working {
            ad.same_public_ip_warning = true;
        }
    }
    working
}

/// Verify `url` works cleanly from `local_ip` and optionally matches `expected_size`.
pub async fn probe_url_on_adapter(
    url: &str,
    local_ip: Option<&str>,
    extra_headers: &HashMap<String, String>,
    expected_size: Option<u64>,
    proxy_url: Option<&str>,
) -> Result<crate::http_stream::ProbeMetadata, String> {
    let client = build_http_client_for_ip(local_ip, proxy_url, 15.0, 20.0, 4)?;
    let meta = probe_remote_archive(&client, url, extra_headers).await?;
    if let (Some(exp), Some(got)) = (expected_size, meta.total_size) {
        if exp != got {
            return Err(format!(
                "Size mismatch! Expected {} bytes, got {} bytes.",
                exp, got
            ));
        }
    }
    Ok(meta)
}

/// Default CDN endpoints used for live multi-adapter Internet speed measurement (zero disk writes).
const DEFAULT_SPEEDTEST_URLS: &[&str] = &[
    "https://speed.cloudflare.com/__down?bytes=25000000",
    "https://proof.ovh.net/files/10Mb.dat",
];

/// Run a real-time concurrent multi-adapter Internet speed test across all active IPv4
/// network adapters for 10s (or until `control.is_cancelled()`).
pub async fn run_live_speed_test<FProg>(
    control: &TransferControl,
    streams_per_adapter: usize,
    proxy_url: Option<&str>,
    on_progress: FProg,
) -> Result<SpeedTestReport, String>
where
    FProg: FnMut(f64, f64, f64, f64, Vec<AdapterSpeedSample>),
{
    let adapters = detect_working_adapters(true).await;
    let urls: Vec<String> = DEFAULT_SPEEDTEST_URLS.iter().map(|s| (*s).to_string()).collect();
    run_live_speed_test_with_options(
        adapters,
        &urls,
        Duration::from_secs(10),
        streams_per_adapter,
        proxy_url,
        control,
        on_progress,
    )
    .await
}

/// Configurable real-time speed test helper allowing preselected adapters and test URLs.
pub async fn run_live_speed_test_with_options<FProg>(
    adapters: Vec<NetworkAdapterInfo>,
    test_urls: &[String],
    max_duration: Duration,
    streams_per_adapter: usize,
    proxy_url: Option<&str>,
    control: &TransferControl,
    mut on_progress: FProg,
) -> Result<SpeedTestReport, String>
where
    FProg: FnMut(f64, f64, f64, f64, Vec<AdapterSpeedSample>),
{
    if adapters.is_empty() || test_urls.is_empty() {
        return Err("No active network adapters or test endpoints available.".into());
    }
    let streams = streams_per_adapter.clamp(1, 8);

    struct SharedSpeedState {
        trackers: Vec<RollingSpeedTracker>,
        total_tracker: RollingSpeedTracker,
        active_flags: Vec<bool>,
    }

    let shared = Arc::new(Mutex::new(SharedSpeedState {
        trackers: vec![RollingSpeedTracker::new(3.0); adapters.len()],
        total_tracker: RollingSpeedTracker::new(3.0),
        active_flags: vec![true; adapters.len()],
    }));

    let stop_ctrl = TransferControl::new();
    let mut handles = Vec::new();
    let urls_own = test_urls.to_vec();

    for (ad_idx, ad) in adapters.iter().enumerate() {
        let client = build_http_client_for_ip(
            ad.local_ip.as_deref(),
            proxy_url,
            5.0,
            12.0,
            streams + 2,
        )?;
        for _ in 0..streams {
            let cli_c = client.clone();
            let shared_c = shared.clone();
            let ctrl_c = control.clone();
            let stop_c = stop_ctrl.clone();
            let urls_c = urls_own.clone();

            let h = tokio::spawn(async move {
                apply_background_io_thread_priority();
                let mut cancel_rx = ctrl_c.subscribe_cancel();
                let mut stop_rx = stop_c.subscribe_cancel();
                let mut url_idx = 0usize;
                let mut fail_streak = 0u32;

                loop {
                    if *cancel_rx.borrow() || *stop_rx.borrow() {
                        break;
                    }
                    let target_url = &urls_c[url_idx % urls_c.len()];
                    let send_fut = cli_c.get(target_url).send();
                    let resp_res = tokio::select! {
                        biased;
                        _ = cancel_rx.changed() => break,
                        _ = stop_rx.changed() => break,
                        r = send_fut => r,
                    };

                    match resp_res {
                        Ok(mut resp) if resp.status().is_success() => {
                            fail_streak = 0;
                            loop {
                                if *cancel_rx.borrow() || *stop_rx.borrow() {
                                    return;
                                }
                                let chunk_res = tokio::select! {
                                    biased;
                                    _ = cancel_rx.changed() => return,
                                    _ = stop_rx.changed() => return,
                                    c = resp.chunk() => c,
                                };
                                match chunk_res {
                                    Ok(Some(bytes)) if !bytes.is_empty() => {
                                        let n = bytes.len() as u64;
                                        let mut g = shared_c.lock().unwrap();
                                        g.trackers[ad_idx].add(n);
                                        g.total_tracker.add(n);
                                    }
                                    Ok(Some(_)) => {}
                                    Ok(None) | Err(_) => break,
                                }
                            }
                        }
                        _ => {
                            fail_streak += 1;
                            url_idx += 1;
                            if fail_streak >= (urls_c.len() as u32 * 2) {
                                shared_c.lock().unwrap().active_flags[ad_idx] = false;
                                return;
                            }
                            tokio::select! {
                                _ = cancel_rx.changed() => return,
                                _ = stop_rx.changed() => return,
                                _ = tokio::time::sleep(Duration::from_millis(120)) => {}
                            }
                        }
                    }
                }
            });
            handles.push(h);
        }
    }

    let started = Instant::now();
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let all_done = handles.iter().all(|h| h.is_finished());
        let timed_out = started.elapsed() >= max_duration;
        if control.is_cancelled() || timed_out {
            stop_ctrl.request_cancel();
        }

        let (cur_bps, avg_bps, peak_bps, min_bps, samples) = {
            let mut g = shared.lock().unwrap();
            let mut list = Vec::with_capacity(adapters.len());
            for (i, ad) in adapters.iter().enumerate() {
                let cur = g.trackers[i].current_bps();
                list.push(AdapterSpeedSample {
                    id: ad.id.clone(),
                    name: ad.name.clone(),
                    local_ip: ad.local_ip.clone().unwrap_or_else(|| "Default".into()),
                    public_ip: ad.public_ip.clone(),
                    speed_bps: cur,
                    min_speed_bps: g.trackers[i].min_bps(),
                    peak_speed_bps: g.trackers[i].peak_bps(),
                    bytes_transferred: g.trackers[i].total_bytes(),
                    active: g.active_flags[i],
                });
            }
            (
                g.total_tracker.current_bps(),
                g.total_tracker.avg_bps(),
                g.total_tracker.peak_bps(),
                g.total_tracker.min_bps(),
                list,
            )
        };
        on_progress(cur_bps, avg_bps, peak_bps, min_bps, samples);

        if control.is_cancelled() || timed_out || all_done {
            stop_ctrl.request_cancel();
            break;
        }
    }

    for h in handles {
        let mut h = h;
        if tokio::time::timeout(Duration::from_millis(150), &mut h).await.is_err() {
            h.abort();
        }
    }

    let duration_secs = started.elapsed().as_secs_f64();
    let stopped_early = control.is_cancelled();

    let report = {
        let mut g = shared.lock().unwrap();
        let mut list = Vec::with_capacity(adapters.len());
        let mut pub_ips = HashSet::new();
        let mut active_cnt = 0usize;

        for (i, ad) in adapters.iter().enumerate() {
            let cur = g.trackers[i].current_bps();
            let avg = g.trackers[i].avg_bps().max(cur);
            let peak = g.trackers[i].peak_bps().max(avg);
            let min_v = g.trackers[i].min_bps().min(avg);
            let bytes = g.trackers[i].total_bytes();
            if g.active_flags[i] && bytes > 0 {
                active_cnt += 1;
            }
            if !ad.public_ip.is_empty()
                && ad.public_ip != "Default"
                && ad.public_ip != "Untested"
                && ad.public_ip != "Route Ready"
            {
                pub_ips.insert(ad.public_ip.clone());
            }
            list.push(AdapterSpeedSample {
                id: ad.id.clone(),
                name: ad.name.clone(),
                local_ip: ad.local_ip.clone().unwrap_or_else(|| "Default".into()),
                public_ip: ad.public_ip.clone(),
                speed_bps: avg,
                min_speed_bps: min_v,
                peak_speed_bps: peak,
                bytes_transferred: bytes,
                active: g.active_flags[i],
            });
        }

        let tot_cur = g.total_tracker.current_bps();
        let avg_bps = g.total_tracker.avg_bps().max(tot_cur);
        let top_speed_bps = g.total_tracker.peak_bps().max(avg_bps);
        let lowest_speed_bps = g.total_tracker.min_bps().min(avg_bps);
        let total_bytes = g.total_tracker.total_bytes();

        SpeedTestReport {
            avg_speed_bps: avg_bps,
            top_speed_bps,
            lowest_speed_bps,
            total_bytes,
            duration_secs,
            connected_devices_count: adapters.len(),
            active_adapters_count: active_cnt,
            distinct_public_ips: pub_ips.len(),
            same_public_ip_warning: adapters.iter().any(|a| a.same_public_ip_warning),
            stopped_early,
            adapters: list,
        }
    };
    Ok(report)
}
