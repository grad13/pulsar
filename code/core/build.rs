//! Embed `code/RELEASE` into `PULSAR_RELEASE_VERSION` so patch bumps propagate to binaries.

use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let release_file = manifest_dir.join("../RELEASE");
    println!("cargo:rerun-if-changed={}", release_file.display());
    if let Ok(raw) = std::fs::read_to_string(&release_file) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            println!("cargo:rustc-env=PULSAR_RELEASE_VERSION={trimmed}");
        }
    }
}
