//! HL DirectExtract Archive Tool — Pure Rust High-Throughput Streaming Archive Extractor.
//!
//! Core Architecture by Ayan Maity | Enhanced & Developed by Vaghela Hansraj Sinh.
//! Packaging, publishing, and ongoing maintenance by HL-Hansraj-Labs.

pub mod archive_fixer;
pub mod cli;
pub mod constants;
pub mod engine;
pub mod gui;
pub mod http_stream;
pub mod io_tuning;
pub mod models;
pub mod network_adapters;
pub mod rar_parser;
pub mod setup_manager;
pub mod state_store;
pub mod telemetry;
pub mod updater;
pub mod utils;
