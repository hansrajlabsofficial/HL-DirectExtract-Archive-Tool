fn main() {
    println!("cargo:rerun-if-changed=assets/icon.ico");
    println!("cargo:rerun-if-changed=ui/index.html");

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
