//! Application-wide constants, attribution metadata, and dual-network/piece configuration.

pub const APP_NAME: &str = "HL DirectExtract Archive Tool";
pub const APP_SHORT_NAME: &str = "HL DirectExtract";
pub const APP_VERSION: &str = "1.1.1";
pub const APP_TAGLINE: &str = "Zero-Bloat Dual-Network Streaming & Resumable Archive Extractor";
pub const REPO_URL: &str = "https://github.com/hansrajlabsofficial/HL-DirectExtract-Archive-Tool";
pub const DISCORD_INVITE_URL: &str = "https://discord.gg/NVFeE5ygF2";
pub const FIRST_LAUNCH_URLS: [&str; 2] = [DISCORD_INVITE_URL, REPO_URL];

// Credits & Attribution
pub const CORE_AUTHOR: &str = "Ayan Maity";
pub const APP_MAINTAINER: &str = "HL-Hansraj-Labs";
pub const APP_AUTHOR: &str = "Vaghela Hansraj Sinh";
pub const ATTRIBUTION_LINE: &str =
    "Core Architecture by Ayan Maity | Enhanced & Developed by Vaghela Hansraj Sinh";
pub const ATTRIBUTION_STATEMENT: &str =
    "Core Architecture by Ayan Maity | Enhanced & Developed by Vaghela Hansraj Sinh. \
     Packaging, publishing, and ongoing maintenance by HL-Hansraj-Labs.";
pub const FOOTER_TEXT: &str = "© 2026 | Developed by HL-Hansraj-Labs | All Rights Reserved.";

// Dual-Network & Torrent-Style Parallel Piece Constants
pub const THREADS_PER_ADAPTER: usize = 8; // Parallel TCP HTTP streams per active IPv4 adapter
pub const BLOCK_SIZE: u64 = 8 * 1024 * 1024; // 8 MiB parallel piece size + BLAKE2b piece hash
pub const PARALLEL_THRESHOLD: u64 = 4 * 1024 * 1024; // >= 4 MiB uses multi-thread + multi-net
pub const FIXER_OUTER_CHUNK_SIZE: u64 = 100 * 1024 * 1024; // 100 MiB outer resumable patch chunk
pub const PARALLEL_SAVE_SECS: f64 = 2.0; // Flush + fsync + state checkpoint interval in parallel mode
pub const OVERLAP_BYTES: u64 = 64 * 1024; // 64 KiB overlap check on sequential resume
pub const SAFETY_BUFFER_BYTES: u64 = 512 * 1024 * 1024; // 512 MiB safe free disk buffer
pub const MAX_AUTO_RETRIES: usize = 10;

// Sequential Streaming, Buffering & Crash-Safe Checkpoint Constants
pub const SYNC_INTERVAL_BYTES: u64 = 2 * 1024 * 1024; // Persist sequential checkpoint every 2 MiB
pub const SYNC_INTERVAL_SECS: f64 = 2.0; // Or every 2 seconds
pub const STREAM_CHUNK_SIZE: usize = 262_144; // 256 KiB aligned network chunks
pub const DISK_WRITE_BUFFER_SIZE: usize = 524_288; // 512 KiB sequential BufWriter coalesce
pub const PIPELINE_QUEUE_DEPTH: usize = 8; // Max ~2 MiB in-flight sequential pipeline RAM
pub const UI_PROGRESS_INTERVAL_SECS: f64 = 0.25; // Throttle UI updates (~4 Hz)

// Filesystem & Archive Format Constants
pub const INVALID_PATH_CHARS: &[char] = &['<', '>', ':', '"', '|', '?', '*'];
pub const RAR4_SIGNATURE: &[u8; 7] = b"Rar!\x1a\x07\x00";
pub const RAR5_SIGNATURE_PREFIX: &[u8; 7] = b"Rar!\x1a\x07\x01";
pub const RAR5_SIGNATURE: &[u8; 8] = b"Rar!\x1a\x07\x01\x00";

pub const DEFAULT_USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) \
     AppleWebKit/537.36 (KHTML, like Gecko) \
     Chrome/131.0.0.0 Safari/537.36";
