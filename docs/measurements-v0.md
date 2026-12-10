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

PSS in MiB (procfs reports KiB). Two demo runs; each row is one sample.

| Process | Idle (client open) | After one order |
| --- | --- | --- |
| Gateway (`tickbrew serve`, 2 threads) | 3.2 / 3.7 | 4.0 / 3.7 |
| Engine (`tickbrew engine`, NautilusTrader `LiveNode`, 12 threads) | 18.0 / 18.0 | 18.5 / 18.4 |

## Client (Chromium)

System `chromium-browser` driven by the Playwright MCP server (headed, isolated profile). Each column is one pass
over the whole process tree (the total is the sum of the rows). The page renderer is the one that grew when the tab
navigated from `about:blank` to the client (renderer client id 6).

| Process (PSS, MiB) | `about:blank` | Client idle | After one accepted order |
| --- | --- | --- | --- |
| Browser process | 190.6 | 191.5 | 185.2 |
| GPU process | 81.4 | 89.3 | 89.5 |
| Renderer: the client page | 46.0 | 85.7 | 88.7 |
| Two other renderers | 86.5 | 82.8 | 78.0 |
| Zygotes (3), utilities (2), helpers (2) | 96.3 | 100.2 | 99.6 |
| **Whole tree (12 processes)** | **500.8** | **549.4** | **541.0** |

The client page itself costs about 40 MiB of renderer and 8 MiB of GPU memory over an empty tab (the tree grows
~49 MiB); most of the Chromium footprint is the browser shell. An earlier note in this file reported a 431 MB tree
total that did not match its own breakdown (two separate passes); it is replaced by the table above.

Earlier T3 sample (Playwright's bundled Chromium, mock Gateway): tab ~240 MB (renderer + GPU), all processes
~345 MB. The server side (Gateway + engine) stays under 23 MiB PSS. A Tauri WebView or a lighter shell is the lever
for the client number, not the Rust side.
