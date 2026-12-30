# Vendored BtrLog

Source: https://github.com/maxi-k/btrlog, directory `prototype/`, commit
`e4140b06e6fcfed955ffec4bb1011eebf61e6a1e` ("Update readme", 2026-06-25).
`dep/perfevent` is the upstream submodule https://github.com/maxi-k/perfevent-rs
at `83db1fa7dbacd875f99cc2bc5d38bce7f7baf37c`.

Only what is needed to build the library is kept: `Cargo.toml`, `Cargo.lock`,
`rust-toolchain.toml`, `src/`, `dep/`. Left out: `cmp/` (baselines),
`control/` (deployment scripts), nix files, and the TLA+ spec.

## Local changes

`src/io/uring.rs` is patched to run on Linux 5.15 (see `kernel-5.15.patch`):
- `setup_single_issuer()` (Linux >= 6.0) and `setup_submit_all()` (>= 5.18)
  are disabled.
- Sends use `IORING_OP_SENDMSG` (>= 5.3) instead of `IORING_OP_SEND` with a
  destination address (>= 6.0).

Used by `io/btrlog/ffi` (the C API milliscale links against), only when
building with `-DWITH_BTRLOG=ON`.
