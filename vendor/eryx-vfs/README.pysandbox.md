This directory vendors `eryx-vfs` 0.15.0 from crates.io, redistributed under its
original MIT OR Apache-2.0 license.

The local changes are limited to what pysandbox needs:

- Readonly directory and file overlays (`RealDir::overlay_directory` and
  `RealDir::overlay_file`), used to mount Python packages. The changes are in
  `src/hybrid.rs` and the real-directory listing in `src/hybrid_host.rs`.
- Per-entry `Metadata::readable` and `Metadata::writable`, enforced when a
  storage entry is opened or created (`src/hybrid_host.rs`).
- A standalone `Cargo.toml`, with `rust-version` set to the workspace toolchain
  and `futures` held below 0.3.34, whose `futures-executor` does not resolve.
