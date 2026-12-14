# egui-charts spike: measurements

Spike task T4, spec S6 of `odd/tasks/egui-spike.md`. Native client `spikes/egui/tickbrew-egui` (egui-charts
0.3.0-alpha.2, eframe 0.37 with glow), measured on the maintainer's machine: Fedora Asahi, ARM64, 7.3 GiB RAM,
16 KiB pages.

## Build

Clean builds of `-p tickbrew-egui` from an empty `spikes/egui/target`, with `CARGO_BUILD_JOBS=2`, measured with
`/usr/bin/time -v` (2026-12-14, code at b220cdf).

| Profile | Wall time | Peak RSS | Crates |
| --- | --- | --- | --- |
| dev | 1:04 | 1.59 GiB | 178 |
| release | 2:27 | 1.99 GiB | 178 |

Peak RSS is the largest single process (`getrusage` of children), not the sum of the two parallel jobs. T2 code gave
the same figures within 3% (dev 1:03 and 1.61 GiB, release 2:24 and 1.98 GiB), so the T3 adapter adds no measurable
build cost.

## Binary

| Artifact | Size |
| --- | --- |
| release `tickbrew-egui` | 17,856,224 bytes (17.0 MiB) |
| stripped | 12,994,888 bytes (12.4 MiB) |

## Runtime

Pending: needs the live demo feed, so it runs while the market is open. Runtime RSS, CPU and frame rate come from
`TICKBREW_EGUI_STATS=1` (frames per second and CPU time per frame from `eframe::Frame::info().cpu_usage`) and from
`ps` on the process.

Observed so far, outside market hours: about 65 MB RSS with the chart of EURUSD open and no quotes arriving (T2 and
T3 maintainer tests).

## Comparison with the Vela web client

Pending: the same runtime numbers for the web client in the maintainer's browser, on the same instrument and feed.
