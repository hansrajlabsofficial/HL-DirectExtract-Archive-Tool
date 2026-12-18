//! CLI and desktop application dispatcher for HL DirectExtract Archive Tool.

use crate::constants::{APP_NAME, APP_VERSION, ATTRIBUTION_LINE, FOOTER_TEXT};
use crate::engine::DirectExtractEngine;
use crate::gui::launch_gui;
use crate::io_tuning::build_io_runtime;
use crate::models::{ExtractionConfig, ExtractionStatus, PromptKind, TransferControl};
use crate::setup_manager::{
    create_desktop_shortcut, create_start_menu_shortcuts, perform_uninstall,
};
use clap::Parser;
use std::io::{self, Write};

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
