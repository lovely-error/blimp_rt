# blimp_rt

A from-scratch async runtime for Linux, built directly on `io_uring` with no `liburing`
and exactly one dependency (`libc`).

Its distinguishing choice is **page-granularity scheduling**: tasks are stored inline in
64-byte cells, 63 to a 4 KiB page, and work is shared between workers a whole page at a
time rather than a task at a time.

## Workload fit

This is a deliberate trade, not a general-purpose runtime. See [ABOUT.md](ABOUT.md) for the
full rationale.

Good fit:
- **Abundant work** — enough tasks to saturate the machine (roughly >1000 active).
- **Non needle-in-haystack** — most tasks (roughly >70%) are runnable rather than parked
  on I/O, timers, or channels.

Poor fit:
- Latency-sensitive workloads.
- Sparse workloads, where page-granular sharing moves mostly-idle pages around.

## Requirements

- Linux (io_uring), x86-64.
- Nightly Rust — `src/lib.rs` enables 9 unstable features. The exact nightly is pinned in
  [rust-toolchain.toml](rust-toolchain.toml).

## Building

`.cargo/config.toml` targets `x86_64-unknown-linux-musl`, so builds on a non-Linux host are
cross-compiles and the resulting test binaries will not run locally.

```bash
cargo build
cargo test
```

## Status

Early. The runtime does not currently free its memory on drop — it is expected to live for
the lifetime of the process. See [TODOS.md](TODOS.md).
