//! Low-overhead OS priority tuning, buffer pooling, and gaming-friendly I/O primitives.
//!
//! Ensures download streaming and archive extraction achieve full disk/network throughput
//! while yielding CPU scheduler priority so background gameplay and desktop interactivity
//! remain uninterrupted.

use std::process::Command;

/// Apply below-normal CPU priority to the current background I/O or decompression thread
/// so active games and foreground UI threads never experience micro-stutter or starvation.
pub fn apply_background_io_thread_priority() {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::{
            GetCurrentThread, SetThreadPriority, THREAD_PRIORITY_BELOW_NORMAL,
        };
        // SAFETY: Setting the calling thread's own scheduling priority is thread-safe.
        unsafe {
            let handle = GetCurrentThread();
            let _ = SetThreadPriority(handle, THREAD_PRIORITY_BELOW_NORMAL);
        }
    }
}

/// Configure an external archive unpacker child process (`UnRAR.exe` / `7z.exe`) to run
/// silently with `BELOW_NORMAL_PRIORITY_CLASS` and `CREATE_NO_WINDOW` on Windows,
/// preventing decompression bursts from interfering with active games.
pub fn configure_background_child_command(cmd: &mut Command) {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const BELOW_NORMAL_PRIORITY_CLASS: u32 = 0x0000_4000;
        cmd.creation_flags(CREATE_NO_WINDOW | BELOW_NORMAL_PRIORITY_CLASS);
    }
    #[cfg(not(windows))]
    let _ = cmd;
}

/// Prevent Windows from entering standby sleep while high-throughput extraction is running
/// (`SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)`).
pub fn set_keep_awake(enable: bool) {
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Power::{
            SetThreadExecutionState, ES_CONTINUOUS, ES_SYSTEM_REQUIRED,
        };
        let flags = if enable {
            ES_CONTINUOUS | ES_SYSTEM_REQUIRED
        } else {
            ES_CONTINUOUS
        };
        // SAFETY: Setting current thread execution state flags has no memory safety invariants.
        unsafe {
            let _ = SetThreadExecutionState(flags);
        }
    }
    #[cfg(not(windows))]
    let _ = enable;
}

/// Create a minimal-footprint Tokio multi-threaded runtime optimized for I/O-bound workloads
/// without spawning excessive CPU-hogging worker threads.
pub fn build_io_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(4)
        .thread_name("hl-directextract-io")
        .on_thread_start(|| {
            apply_background_io_thread_priority();
        })
        .enable_all()
        .build()
}

/// Reusable preallocated buffer pool for zero-churn streaming I/O pipelines.
pub struct ChunkBufferPool {
    chunk_capacity: usize,
    recycle_rx: tokio::sync::mpsc::Receiver<Vec<u8>>,
    recycle_tx: tokio::sync::mpsc::Sender<Vec<u8>>,
}

impl ChunkBufferPool {
    pub fn new(pool_depth: usize, chunk_capacity: usize) -> (Self, tokio::sync::mpsc::Sender<Vec<u8>>) {
        let (recycle_tx, recycle_rx) = tokio::sync::mpsc::channel(pool_depth + 2);
        for _ in 0..pool_depth {
            let _ = recycle_tx.try_send(Vec::with_capacity(chunk_capacity));
        }
        let tx_clone = recycle_tx.clone();
        (
            Self {
                chunk_capacity,
                recycle_rx,
                recycle_tx,
            },
            tx_clone,
        )
    }

    pub fn acquire(&mut self) -> Vec<u8> {
        match self.recycle_rx.try_recv() {
            Ok(mut buf) => {
                buf.clear();
                buf
            }
            Err(_) => Vec::with_capacity(self.chunk_capacity),
        }
    }

    pub fn sender(&self) -> tokio::sync::mpsc::Sender<Vec<u8>> {
        self.recycle_tx.clone()
    }
}
