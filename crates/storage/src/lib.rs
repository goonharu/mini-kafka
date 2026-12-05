//! `mk-storage`: the broker's on-disk commit log, one log per topic-partition.
//!
//! Built against the M0 draft `docs/contracts/storage.md` (not yet decided).
//! Unix-only: positional file I/O comes from `std::os::unix::fs::FileExt`
//! (Linux containers and macOS laptops, P5).

// Crate-internal until `Log` (M1 step 3) uses them; the public API is §11's.
#[allow(dead_code)]
mod index;
#[allow(dead_code)]
mod segment;
