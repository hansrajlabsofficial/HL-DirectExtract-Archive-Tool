#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use clap::Parser;
use hl_directextract::cli::{run_cli_with_args, CliArgs};

fn attach_parent_console_if_cli(args: &[String]) {
    #[cfg(windows)]
    {
        let wants_console = args.iter().any(|a| {
            matches!(
                a.as_str(),
                "--version" | "--help" | "-h" | "--cli" | "--setup-shortcuts" | "--uninstall"
            )
        });
        if wants_console {
            use windows_sys::Win32::System::Diagnostics::Debug::OutputDebugStringA;
            #[link(name = "kernel32")]
            extern "system" {
                fn AttachConsole(dwProcessId: u32) -> i32;
            }
            const ATTACH_PARENT_PROCESS: u32 = u32::MAX;
            unsafe {
                let _ = AttachConsole(ATTACH_PARENT_PROCESS);
                let _ = OutputDebugStringA;
            }
        }
    }
    #[cfg(not(windows))]
    let _ = args;
}

fn main() {
    let raw_args: Vec<String> = std::env::args().collect();
    attach_parent_console_if_cli(&raw_args);
    let parsed = CliArgs::parse();
    std::process::exit(run_cli_with_args(parsed));
}
