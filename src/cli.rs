//! CLI and desktop application dispatcher for HL DirectExtract Archive Tool.

use crate::archive_fixer::{
    build_patch_plan, patch_corrupted_regions, run_integrity_test, scan_archive,
};
use crate::constants::{
    APP_NAME, APP_VERSION, ATTRIBUTION_LINE, FIXER_OUTER_CHUNK_SIZE, FOOTER_TEXT,
    THREADS_PER_ADAPTER,
};
use crate::engine::DirectExtractEngine;
use crate::gui::launch_gui;
use crate::io_tuning::build_io_runtime;
use crate::models::{ExtractionConfig, ExtractionStatus, PromptKind, TransferControl};
use crate::setup_manager::{
    create_desktop_shortcut, create_start_menu_shortcuts, perform_uninstall,
};
use clap::Parser;
use std::collections::HashMap;
use std::io::{self, Write};
use std::path::Path;

#[derive(Debug, Parser)]
#[command(
    name = "hl-directextract",
    about = "HL DirectExtract Archive Tool — Zero-Bloat High-Throughput Streaming Archive Extractor",
    after_help = "Core Architecture by Ayan Maity | Enhanced & Developed by Vaghela Hansraj Sinh | © 2026 | Developed by HL-Hansraj-Labs | All Rights Reserved.",
    disable_version_flag = true
)]
pub struct CliArgs {
    /// Print version and attribution info
    #[arg(long)]
    pub version: bool,

    /// Launch uninstallation cleanup workflow
    #[arg(long)]
    pub uninstall: bool,

    /// Create Desktop and Start Menu shortcuts and exit
    #[arg(long)]
    pub setup_shortcuts: bool,

    /// Launched automatically at Windows sign-in (starts in tray if enabled)
    #[arg(long)]
    pub startup: bool,

    /// Run in headless CLI mode instead of launching the GUI
    #[arg(long)]
    pub cli: bool,

    /// Direct archive download URL
    #[arg(long)]
    pub url: Option<String>,

    /// Output extraction directory
    #[arg(long = "out")]
    pub out_dir: Option<String>,

    /// Resume/temp state directory
    #[arg(long = "state")]
    pub state_dir: Option<String>,

    /// Optional path to UnRAR.exe or 7z.exe
    #[arg(long = "extractor")]
    pub extractor_path: Option<String>,

    /// Automatically answer Yes to interactive prompts
    #[arg(long)]
    pub yes: bool,

    /// Disable dual/multi-network adapter binding (use single default route)
    #[arg(long)]
    pub single_net: bool,

    /// Parallel HTTP range streams per network adapter (1-16)
    #[arg(long)]
    pub threads: Option<usize>,

    /// Scan or repair corrupted local archive (RAR5/RAR4/ZIP64) using --url
    #[arg(long = "fix-archive")]
    pub fix_archive: Option<String>,
}

pub fn run_cli_with_args(args: CliArgs) -> i32 {
    if args.version {
        println!("{APP_NAME} v{APP_VERSION}");
        println!("{ATTRIBUTION_LINE}");
        println!("{FOOTER_TEXT}");
        return 0;
    }

    if args.setup_shortcuts {
        match (create_desktop_shortcut(None), create_start_menu_shortcuts(None)) {
            (Ok(d), Ok((s, u))) => {
                println!("Created Desktop shortcut: {}", d.display());
                println!("Created Start Menu shortcut: {}", s.display());
                println!("Created Uninstall shortcut: {}", u.display());
                return 0;
            }
            (Err(e), _) | (_, Err(e)) => {
                eprintln!("Shortcut setup error: {e}");
                return 1;
            }
        }
    }

    if args.uninstall {
        let report = perform_uninstall(true, true, false, false, None, None, None, None);
        println!("Uninstall cleanup removed {} item(s).", report.removed_items.len());
        return 0;
    }

    if let Some(fix_path) = args.fix_archive {
        let p = Path::new(&fix_path);
        let report = match scan_archive(p, &mut |m| println!("{m}")) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Archive scan error: {e}");
                return 1;
            }
        };
        let (_rc, corrupt) = match run_integrity_test(p, args.extractor_path.as_deref()) {
            Ok(res) => res,
            Err(e) => {
                eprintln!("Integrity check error: {e}");
                return 1;
            }
        };
        let plan = build_patch_plan(&report, &corrupt, FIXER_OUTER_CHUNK_SIZE);
        println!(
            "Format: {} | Entries: {} | Corrupt files: {} | Patch chunks: {} ({} bytes)",
            report.format,
            report.entries.len(),
            corrupt.len(),
            plan.chunks.len(),
            plan.total_patch_bytes
        );
        if plan.chunks.is_empty() {
            println!("No corrupted byte regions found.");
            return 0;
        }
        let Some(url) = args.url else {
            println!("Pass --url <DIRECT_URL> with --fix-archive to patch in-place.");
            return 0;
        };
        let rt = match build_io_runtime() {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Runtime init error: {e}");
                return 1;
            }
        };
        let control = TransferControl::new();
        let adapter_urls = HashMap::new();
        return match rt.block_on(patch_corrupted_regions(
            p,
            &plan,
            &url,
            &adapter_urls,
            !args.single_net,
            None,
            &control,
            |m| println!("{m}"),
            |done, total, db, tb| {
                println!("Patched chunk {done}/{total} ({db}/{tb} bytes)");
            },
        )) {
            Ok((done, total)) => {
                println!("Archive patch completed: {done}/{total} chunk(s).");
                println!("{FOOTER_TEXT}");
                0
            }
            Err(e) => {
                eprintln!("Archive patch error: {e}");
                1
            }
        };
    }

    if !args.cli {
        if let Err(e) = launch_gui(args.startup) {
            eprintln!("GUI error: {e}");
            return 1;
        }
        return 0;
    }

    let (Some(url), Some(out_dir), Some(state_dir)) = (args.url, args.out_dir, args.state_dir) else {
        eprintln!("Error: --cli mode requires --url, --out, and --state");
        return 2;
    };

    let rt = match build_io_runtime() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("Runtime init error: {e}");
            return 1;
        }
    };

    let cfg = ExtractionConfig {
        url,
        out_dir,
        state_dir,
        custom_extractor_path: args.extractor_path,
        dual_network_enabled: !args.single_net,
        threads_per_adapter: args.threads.unwrap_or(THREADS_PER_ADAPTER).clamp(1, 16),
        ..Default::default()
    };
    let engine = DirectExtractEngine::new();
    let control = TransferControl::new();

    let res = rt.block_on(engine.run(
        &cfg,
        &control,
        |msg| println!("{msg}"),
        |_| {},
        |_kind: PromptKind, msg: String| -> bool {
            if args.yes {
                return true;
            }
            print!("\n{msg} [y/N]: ");
            let _ = io::stdout().flush();
            let mut input = String::new();
            if io::stdin().read_line(&mut input).is_ok() {
                return input.trim().eq_ignore_ascii_case("y");
            }
            false
        },
    ));

    match res {
        Ok(summary) => {
            println!("\nStatus: {} — {}", summary.status.title_label(), summary.message);
            println!("{FOOTER_TEXT}");
            if matches!(
                summary.status,
                ExtractionStatus::Completed | ExtractionStatus::Paused
            ) {
                0
            } else {
                1
            }
        }
        Err(e) => {
            eprintln!("\nError: {e}");
            1
        }
    }
}
