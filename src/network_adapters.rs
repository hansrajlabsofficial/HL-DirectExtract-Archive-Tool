//! Dual-network IPv4 adapter discovery, source-IP binding (`SourceAddressAdapter` equivalent),
//! and per-adapter public IP verification + link assignment.

use crate::constants::THREADS_PER_ADAPTER;
use crate::http_stream::{build_http_client_for_ip, probe_remote_archive};
use crate::models::NetworkAdapterInfo;
use std::collections::{HashMap, HashSet};
use std::net::Ipv4Addr;
use std::process::Command;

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
