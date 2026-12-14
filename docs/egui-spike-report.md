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
| release with the system clipboard (3698eca) | 19,675,120 bytes (18.8 MiB) |
| stripped, with the system clipboard | 14,109,592 bytes (13.5 MiB) |

The build table was measured at b220cdf. The live test found that the window could not paste the token: eframe's
default features were off and `clipboard` was left out. Turning it on (3698eca) adds six crates (calloop,
calloop-wayland-source, smithay-client-toolkit, smithay-clipboard, wayland-protocols-experimental,
wayland-protocols-misc) and about 1.1 MiB to the stripped binary; the incremental release build took 1:46.

## Runtime

Measured on 2026-12-14 between 17:15 and 17:35 CST (Monday evening, after the New York close), with the Gateway
on `127.0.0.1:7620` from this branch, the cTrader demo 49906084 (Fusion Markets demo login 10161651) and EURUSD.
Each run lasts 60 s with the chart of EURUSD and the `CT-1` account open, the window visible and not touched.
CPU comes from `/proc/<pid>/stat` and `/proc/<pid>/schedstat` over the whole run, as a percentage of one core;
RSS from `ps` every 5 s; frames and CPU time per frame from `TICKBREW_EGUI_STATS=1`.

| Run | Quotes in 60 s | RSS | CPU (one core) | Frames | CPU per frame |
| --- | --- | --- | --- | --- | --- |
| egui 1 | about 60 (about 1 per second, from a 15 s count before the run) | 74.8 MiB, flat | 1.38 % | 285 (4.75 fps) | 2.39 ms mean, 6.40 ms max |
| egui 2 | 5 | 73.9 MiB, flat | 0.37 % | 88 (1.5 fps) | 1.93 ms mean, 5.88 ms max |

egui repaints only when something changes, so the frame rate follows the feed and the pointer: between quotes it
drew 0.1 to 5 frames per second. Each run has one stretch of 4 to 5 s at 44 to 57 fps; in run 2 it matches the
maintainer placing the window, and in run 1 the pointer is the likely cause but is not confirmed. The feed was too
slow to load the client: this table shows the idle cost with a live chart, not the cost under a busy market.

## Comparison with the Vela web client

The same page as the web client of `main` (Vela 0.11.2, built with `vite build`), served by the same Gateway, in an
isolated Chromium (empty profile in a scratch directory, extensions off), one tab, the same instrument and
account, the window visible and not touched, 60 s, 8 quotes. The maintainer's zen-browser was measured first but
is not used: it loads the maintainer's other tabs and extensions, and its tab process showed no CPU at all, the
sign of a covered window that the browser stops painting.

| Client | RSS (sum of processes) | PSS (sum) | CPU (one core) |
| --- | --- | --- | --- |
| egui native (run 2) | 73.9 MiB (one process) | not measured | 0.37 % |
| Vela, tab renderer only | 177 MiB | 68.6 MiB | 2.31 % |
| Vela, whole Chromium (browser, GPU, network, renderers, zygotes) | 1.23 GiB | 488 MiB | 3.67 % |

The tab renderer alone used 1.39 s of CPU in 60 s with 8 quotes, about six times egui's 0.22 s with 5 quotes.
The web client has no frame counter, so its frame rate is not measured. RSS sums count shared pages several times;
PSS is the fairer total for Chromium.

Reading: with a quiet feed the native egui client uses between a sixth (against Chromium's PSS) and a seventeenth
(against its RSS) of the memory of a browser running the web client, and between a sixth (tab renderer only) and a
tenth (whole browser) of its CPU. A busy market (London or New York session) would show how both scale with
the quote rate; that run was not done: the maintainer judged the idle numbers enough for the spike.
