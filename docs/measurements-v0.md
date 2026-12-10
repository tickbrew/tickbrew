# Measurements v0 (walking skeleton)

Reference machine: Fedora Asahi ARM64, 8 cores, 7.3 GiB RAM, 16 KiB pages, 16 GiB swap file. Date: 2026-12-10.
Method (spec S9): release build; peak build memory from the cgroup of a `systemd-run --user --scope` that runs the
build; PSS from `/proc/<pid>/smaps_rollup`. Numbers are single samples on a desktop with other apps open, not
benchmarks.

## Build

| Measure | Value |
| --- | --- |
| Command | `CARGO_BUILD_JOBS=2 cargo build --release -p tickbrew` (clean `target/release`) |
| Wall time | 217 s |
| Peak memory (cgroup `memory.peak`) | 2,202,370,048 B (2.05 GiB) |
| Peak swap (cgroup `memory.swap.peak`) | 21 MiB |
| Binary size (`target/release/tickbrew`, one binary for serve, engine and CLI) | 29.9 MB |

The release profile uses thin LTO and 4 codegen units. Before the build only 1.7 GiB were available (other
desktop apps, 5.5 GiB of swap already in use), so part of the peak may reflect memory pressure.

## Runtime (release, `scripts/demo.sh`)

| Process | Idle (after start) | After one filled order with the client open |
| --- | --- | --- |
| Gateway (`tickbrew serve`, 2 threads) | 3.3 MB PSS (6.6 MB RSS) | 4.1 MB PSS |
| Engine (`tickbrew engine`, NautilusTrader `LiveNode`, 12 threads) | 18.4 MB PSS (21.9 MB RSS) | 18.9 MB PSS |

## Client (Chromium)

System `chromium-browser` driven by the Playwright MCP server (headed, isolated profile), one tab on the client,
after one order went Submitted → Accepted → Filled:

| Process | PSS |
| --- | --- |
| Whole Chromium tree (12 processes) | 431 MB |
| Browser process | 192 MB |
| GPU process | 93 MB |
| Renderers (3; the page is one of them) | 60 MB, 23 MB, 88 MB |

Earlier T3 sample (Playwright's bundled Chromium, mock Gateway): tab ~240 MB (renderer + GPU), all processes
~345 MB. The client dominates the footprint; the server side (Gateway + engine) stays under 25 MB PSS. A Tauri
WebView or a lighter shell is the lever for the client number, not the Rust side.
