//! Measurement gates from `docs/design.md` section 6, as reproducible code. `cargo run --release -p
//! lumen-trace-gates` runs every gate and exits non-zero when one misses its target.

pub mod gates;
pub mod loopback;
pub mod stats;
pub mod workload;
