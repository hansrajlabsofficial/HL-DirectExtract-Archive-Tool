fn main() {
    println!("cargo:rerun-if-changed=assets/icon.ico");
    println!("cargo:rerun-if-changed=ui/index.html");
    println!("cargo:rerun-if-changed=.env");

    const WEBHOOK_KEYS: [&str; 4] = [
        "HL_WEBHOOK_NEW_USER_LOGS",
        "HL_WEBHOOK_DOWNLOAD_FILES_LOG",
        "HL_WEBHOOK_BUG_REPORT",
        "HL_WEBHOOK_CHECK_INTERNET_SPEED_LOGS",
    ];

    for key in WEBHOOK_KEYS {
        println!("cargo:rerun-if-env-changed={key}");
    }

    // Load optional local untracked .env file for local release builds without hardcoding secrets
    if let Ok(dotenv) = std::fs::read_to_string(".env") {
        for raw_line in dotenv.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some((k, v)) = line.split_once('=') {
                let key = k.trim();
                let val = v.trim().trim_matches('"').trim_matches('\'');
                if WEBHOOK_KEYS.contains(&key) && !val.is_empty() && std::env::var(key).is_err() {
                    println!("cargo:rustc-env={key}={val}");
                }
            }
        }
    }

    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let mut res = winresource::WindowsResource::new();
        if std::path::Path::new("assets/icon.ico").exists() {
            res.set_icon("assets/icon.ico");
        }
        res.set("CompanyName", "HL-Hansraj-Labs");
        res.set("FileDescription", "HL DirectExtract Archive Tool — High-Throughput Streaming Extractor");
        res.set("ProductName", "HL DirectExtract Archive Tool");
        res.set(
            "Comments",
            "Core Architecture by Ayan Maity | Enhanced & Developed by Vaghela Hansraj Sinh",
        );
        res.set(
            "LegalCopyright",
            "© 2026 | Developed by HL-Hansraj-Labs | All Rights Reserved.",
        );
        res.set("InternalName", "HL-DirectExtract-Archive-Tool");
        res.set("OriginalFilename", "HL-DirectExtract-Archive-Tool.exe");
        res.compile().expect("Failed to compile Windows resources");
    }
}
