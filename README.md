<p align="center">
  <img src="assets/icon.png" alt="HL DirectExtract Archive Tool Icon" width="128" />
</p>

<h1 align="center">HL DirectExtract Archive Tool</h1>

<p align="center">
  An open-source native Windows desktop application built in <strong>Rust</strong> to <strong>stream and extract large remote archives on the fly</strong>, eliminating the 2× disk space overhead of traditional download-then-extract workflows while minimizing CPU footprint during background gameplay.
</p>

---

## Video Tutorial

[![Watch 5-Act Tutorial Video](docs/screenshots/tutorial-preview.png)](https://github.com/hansrajlabsofficial/HL-DirectExtract-Archive-Tool/blob/main/docs/HL-DirectExtract-Tutorial.mp4)

> **5-Act Overview (1080p · 40s):** Eliminating the 2× double-space tax → Rust on-the-fly streaming engine → Dual-network binding (`SourceAddressAdapter`) + 8 MiB BLAKE2b verification → Game-safe priority & headless CLI → Instant playability.  
> [Watch on GitHub](docs/HL-DirectExtract-Tutorial.mp4) · [Direct MP4 Download](https://github.com/hansrajlabsofficial/HL-DirectExtract-Archive-Tool/raw/main/docs/HL-DirectExtract-Tutorial.mp4)

---

## Screenshots

### Dashboard & Multi-Network Live Combiner (v1.1.4)
![HL DirectExtract Dashboard](docs/screenshots/dashboard.png)

### Universal Archive Fixer (RAR5 / RAR4 / ZIP64)
![Universal Archive Fixer](docs/screenshots/archive-fixer.png)

### Bug Report System
![Submit a Bug Report](docs/screenshots/bug-report.png)

| About & Auto-Updater | Settings & Multi-Net Configuration |
| :---: | :---: |
| ![About HL DirectExtract](docs/screenshots/about.png) | ![Settings](docs/screenshots/settings.png) |

---

## Key Features

- **Dual-Network & Multi-Adapter Binding:** Automatically detects active Windows IPv4 adapters with Default Gateways (LAN / Wi-Fi / USB 5G), binds outgoing HTTP streams per adapter (`reqwest::ClientBuilder::local_address` — Rust equivalent of `SourceAddressAdapter`), supports per-adapter alternate URLs for IP-locked hosts, and fails over cleanly if an adapter drops.
- **Torrent-Style 8 MiB BLAKE2b Piece Verification:** Entries >= 16 MiB split into 8 MiB blocks downloaded across `6` parallel streams per adapter, verified with 128-bit BLAKE2b piece digests and periodic `sync_all()`, re-queuing only damaged blocks on crash/resume.
- **Universal Game Archive Fixer (RAR5 / RAR4 / ZIP64):** Built-in scanner + `UnRAR.exe` / `7z.exe` integrity checker that isolates corrupt byte spans into 100 MiB chunks (fetched in 8 MiB sub-parts across multiple adapters) and patches corrupted archive files in-place with `patch_state.json` resume.
- **Async Pipelined Rust I/O Engine:** Uses a compact Tokio I/O runtime, TCP keep-alive/nodelay connection pooling, preallocated 256 KiB reusable chunk buffer pool, bounded backpressure (2 MiB max in-flight queue), and 512 KiB sequential disk buffering (`BufWriter`) for full line-speed throughput.
- **Game-Safe CPU & Priority Isolation:** Sets `THREAD_PRIORITY_BELOW_NORMAL` on streaming threads and spawns external extractors with `BELOW_NORMAL_PRIORITY_CLASS | CREATE_NO_WINDOW`, plus zero-CPU `watch`-channel pause & async token-bucket rate limiting so active games never stutter.
- **Store Mode (`m0`) — Zero Extra Storage:** Streams file payloads into `<target>.rarpart` inside the output directory, computes hardware-accelerated SIMD CRC32 (`crc32fast`), fsyncs checkpoints every 2 MiB / 2 seconds, and atomically renames on completion.
- **Compressed Non-Solid RAR5 (`m1`–`m5`) — Isolated Unique Temp Directories:** Allocates a unique folder named after each specific file/game (`<GameOrFile>_<timestamp>_<hex>`) inside the configured Resume/Temp drive—never reusing existing folders for new downloads—and cleans up intermediate `.part.rar` entries immediately after extraction.
- **Crash & Network-Drop Resilient:** Persists dual atomic checkpoints (`<state_dir>/<archive_id>.json` + `<temp_dir>/state.json` + `.bak` recovery) and reconciles interrupted transfers in history on restart so interrupted downloads resume at the exact byte offset.
- **Native WebView2 Shell & System Tray:** Single native Rust executable embedding Edge WebView2 (`wry` + `tao`), Windows system tray controls (`tray-icon`), first-time setup wizard, Desktop/Start Menu shortcuts, Discord telemetry/bug reporting, and GitHub Releases auto-updater.
- **Security First:** Sanitizes archive member paths to prevent directory traversal (`..`) and invalid Windows filename characters.

---

## Architecture Overview

```text
HL-DirectExtract-Archive-Tool/
├── Cargo.toml                  # Rust crate manifest & release LTO profile
├── build.rs                    # Windows PE icon & copyright resource compiler
├── ui/
│   └── index.html              # Embedded HTML5 UI (Inter + Lucide + Dark/Light)
├── installer/
│   └── HL-DirectExtract.iss    # Inno Setup script for Windows Setup installer
├── assets/
│   ├── icon.ico                # Multi-resolution Windows app icon
│   └── icon.png                # Application emblem
├── src/
│   ├── constants.rs            # App metadata, attribution, buffer & sync constants
│   ├── models.rs               # Typed DTOs, settings, history, and TransferControl
│   ├── io_tuning.rs            # Thread/process priority tuning, Tokio I/O pool, ChunkBufferPool
│   ├── utils.rs                # Volume checks, disk space guards, SIMD CRC32, path sanitizer
│   ├── rar_parser.rs           # RAR5/RAR4 binary header codecs & encryption inspection
│   ├── http_stream.rs          # Pooled reqwest streaming, per-IP binding, host headers, rate limit
│   ├── network_adapters.rs     # Active Windows IPv4 + gateway detection & public IP probing
│   ├── archive_fixer.rs        # Universal RAR5/RAR4/ZIP64 scanner & in-place byte patcher
│   ├── state_store.rs          # Atomic .tmp+.bak+mirror state & unique game temp dirs
│   ├── engine.rs               # Async DirectExtractEngine (RAR5 Store/Compressed + RAR4)
│   ├── setup_manager.rs        # Drive detection, shortcuts, settings/history, uninstall
│   ├── telemetry.rs            # System specs, geolocation, and Discord webhooks
│   ├── updater.rs              # GitHub Releases updater with SHA-256 verification
│   ├── cli.rs                  # Headless CLI & Windows setup/uninstall flags
│   └── gui/
│       ├── mod.rs              # tao + wry Edge WebView2 host & IPC dispatcher
│       ├── bridge.rs           # Thread-safe RPC bridge & crash-recovery history manager
│       └── tray.rs             # Native system tray controller
├── tests/
│   └── integration_tests.rs    # Engine, state/crash-recovery, setup, telemetry & bridge tests
└── .github/workflows/
    ├── ci.yml                  # Automated cargo test CI
    └── build-release.yml       # Automated Rust release .exe & Inno Setup build
```

---

## Building & Running from Source

### Prerequisites
- **Rust stable toolchain** (1.85+) with MSVC target on Windows (`x86_64-pc-windows-msvc`)
- Optional for compressed RAR5 entries: **WinRAR (`UnRAR.exe`)** or **7-Zip (`7z.exe`)** installed (auto-detected, or selectable in the UI). Store (`m0`) entries require no external extractor.

### Test & Launch
```bash
cargo test
cargo run --release
```

### Build Standalone `.exe` & Installer
```bash
cargo build --release
copy target\release\HL-DirectExtract-Archive-Tool.exe dist\HL-DirectExtract-Archive-Tool.exe
iscc installer\HL-DirectExtract.iss
```

### CLI Commands
```bash
# Headless extraction mode (dual-network, 6 streams/adapter by default)
HL-DirectExtract-Archive-Tool.exe --cli --url "<DIRECT_ARCHIVE_URL>" --out "D:\Extracted" --state "E:\ResumeTemp"

# Scan or repair a corrupted RAR5 / RAR4 / ZIP64 archive in-place
HL-DirectExtract-Archive-Tool.exe --fix-archive "D:\Downloads\Game.rar" --url "<DIRECT_ARCHIVE_URL>"

# Create Desktop & Start Menu shortcuts
HL-DirectExtract-Archive-Tool.exe --setup-shortcuts

# Open the uninstallation cleanup workflow
HL-DirectExtract-Archive-Tool.exe --uninstall
```

---

## Credits & Attribution

**Core Architecture by Ayan Maity | Enhanced & Developed by Vaghela Hansraj Sinh**

See [CREDITS.md](CREDITS.md) and [LICENSE](LICENSE) for full details.

---

**© 2026 | Developed by HL-Hansraj-Labs | All Rights Reserved.**
