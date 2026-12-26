//! Puts the built Flight Deck console into the binary.
//!
//! `LUMEN_TRACE_CONSOLE_DIST` names the output of `pnpm --filter @lumen-trace/console run build`; `mise run
//! build` sets it. Without it the binary builds as before, needs no Node, and `serve` links to a console served
//! elsewhere.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::{env, fs, io};

fn main() -> io::Result<()> {
    println!("cargo::rerun-if-env-changed=LUMEN_TRACE_CONSOLE_DIST");
    let mut table = String::from("&[\n");
    if let Some(dist) = env::var_os("LUMEN_TRACE_CONSOLE_DIST").filter(|dist| !dist.is_empty()) {
        let dist = PathBuf::from(dist);
        assert!(
            dist.is_absolute() && dist.join("index.html").is_file(),
            "LUMEN_TRACE_CONSOLE_DIST must be the absolute path of a built console, not {}",
            dist.display()
        );
        println!("cargo::rerun-if-changed={}", dist.display());
        let mut files = Vec::new();
        collect(&dist, &mut files)?;
        files.sort();
        for file in files {
            let path = file.strip_prefix(&dist).expect("under dist");
            let url = path.to_str().expect("UTF-8 name").replace('\\', "/");
            let _ = writeln!(
                table,
                "    Asset {{ path: {url:?}, content_type: {:?}, bytes: include_bytes!({:?}) }},",
                content_type(path),
                file.to_str().expect("UTF-8 path")
            );
        }
    }
    table.push_str("]\n");
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    fs::write(out.join("console.rs"), table)
}

fn collect(dir: &Path, files: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            collect(&path, files)?;
        } else {
            files.push(path);
        }
    }
    Ok(())
}

fn content_type(path: &Path) -> &'static str {
    match path.extension().and_then(|extension| extension.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("wasm") => "application/wasm",
        Some("svg") => "image/svg+xml",
        Some("json" | "map") => "application/json",
        _ => "application/octet-stream",
    }
}
