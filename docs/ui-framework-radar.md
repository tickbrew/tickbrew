# UI framework radar

Status: passive watch, not blocking. Owner: architect. The first production client stays on egui-charts
(VISION.md § Client decision). NSH gets a bounded trial with the
agents delivery of phase 2 (§ Log, 2026-12-25); the others are watched until the order write path, custody, brackets and
portfolio, and the active-market stress tests (phases 1-3) are done. Nothing here is a migration.

## Watch list

| Project | What it is | Why we watch it | License file |
| --- | --- | --- | --- |
| [`zed-industries/gpui`](https://github.com/zed-industries/gpui) | GPU-accelerated Rust UI framework of Zed and Delta; macOS, Windows, Linux, FreeBSD, WebAssembly. Pre-1.0, breaking releases, tracks the latest stable Rust (no MSRV). | The native-only alternative named in VISION. | `LICENSE-APACHE` (GitHub reports `NOASSERTION`) |
| [`longbridge/gpui-kit`](https://github.com/longbridge/gpui-kit) (formerly `gpui-component`) | Component framework on GPUI: `gpui-base` (unstyled behavior and state), `gpui-component` (styled catalog, 75+ components), `gpui-shell` (optional JavaScript extension host with explicit capabilities). Pins one GPUI release (`gpui = "=0.3.0"` at the time of writing). | Per its README, built for and used in Longbridge Pro, a shipped trading desktop: virtual data tables, dock layout, charts, themes, headless UI tests, agent skills. | `LICENSE-APACHE` (GitHub reports `NOASSERTION`) |
| [`longbridge/nsh`](https://github.com/longbridge/nsh) ([nsh.dev](https://nsh.dev)), Native Shell | Native UI framework in Rust for iOS, Android, macOS, Windows, Linux and the web; apps in TSX or Rust; renders with native views, HTML, GPUI (`nsh-platform-gpui`, embeds in GPUI and GPUI Kit apps) or a terminal (ratatui). | The only candidate here that reaches mobile; signed, sandboxed run-time TSX modules and AI-generated screens. | `LICENSE-APACHE` (GitHub reports `NOASSERTION`) |

Longbridge's open-source organization (`github.com/longbridge`) is what we watch, not the commercial product at
`longbridge.com`.

## What to check each month

Once a month, by hand at the start of a working session (no scheduled job), to give the projects time to move and
keep token use low (maintainer choice, 2026-12-16: "Mensual (Recomendado)"). Keep it to a few minutes per project; record only changes that move a decision, in this file's § Log.

- Releases and breaking changes (GPUI is pre-1.0; gpui-kit pins one GPUI version, so a GPUI bump means a gpui-kit
  bump).
- Linux on Wayland and ARM64 (our development machine is Fedora Asahi ARM64), and WebAssembly status.
- Activity and ownership: last push, maintainers, license changes.
- For gpui-kit: data table, dock layout and chart components, theming, headless UI testing.
- For NSH: the GPUI backend, desktop maturity on Linux (GTK 4.14+), the sandbox model for run-time modules.

## Reference patterns for later (not adopted)

- **Behavior apart from look.** gpui-kit splits `gpui-base` (behavior, state, accessibility) from `gpui-component`
  (visual system); NSH's `nsh/base` gives controls behavior and structure while the app owns colors, typography and
  motion. TickBrew's theming should keep the same split whatever the UI: themes are data, behavior is code.
- **Serializable dock layout.** gpui-kit's dock (resizable panels, draggable tabs, nested splits, edge docks) is
  serializable, as our workspace document's arrangement tree is (`docs/client-core-contract.md` § Workspace
  document). Its format is a reference for the split/tab tree, not a format to adopt.
- **Large virtual tables.** Virtual scrolling with fixed and resizable columns over hundreds of thousands of rows is
  what the orders, executions and journal views will need; it informs phase 3 stress targets.
- **Headless UI tests.** Rendering real components in headless windows and asserting state, focus, layout and
  accessibility is the kind of test the client needs beyond Playwright; compare with egui's own test harness first.
- **Agent skills and model-readable docs.** Both repositories ship agent skills (`skills/gpui-kit`,
  `skills/gpui-kit-design-guides`, `skills/nsh`, `skills/nsh-design-guides`) and NSH publishes `llms.txt`. A UI
  layer that agents can build against matches VISION's "AI-native" principle; useful as a model for TickBrew's own
  agent-facing documentation of the Gateway.
- **Capability-scoped extensions.** gpui-shell grants a script each capability explicitly; NSH runs signed TSX
  modules in a host-configured sandbox. Relevant to user scripting (OpenScript, VISION § Preferences) and to agents
  acting through the Gateway: capabilities granted one by one, like our `read`/`execute` grants.

## Why this confirms the egui-free client core

`tickbrew-client-core` holds the Gateway transport, the stores, the workspace document and the translation of
gestures into intents, and does not depend on egui (`docs/client-core-contract.md`). Every framework above draws
views over state that lives elsewhere: GPUI views render plain Rust structs, gpui-kit separates behavior from look,
and NSH runs the same reactive state on native, web, GPUI and terminal renderers. A future native client on any of
them is therefore one more view layer over the same stores, the same Gateway operations and the same
`scheme:/path` names, as long as the core keeps these rules:

- No UI framework type crosses the core's API; decimals stay strings, timestamps integer nanoseconds.
- The thin egui-charts adapter is the only code that imports egui; a second adapter (GPUI, gpui-kit or NSH) would sit
  beside it, not inside the core.
- Workspace layout and themes are data in the workspace document, never framework widgets.

## Log

- 2026-12-16: radar opened. GPUI was already on passive watch (VISION). Added `longbridge/gpui-kit` and
  `longbridge/nsh` at the maintainer's request. Observed today: all three repositories active this week, each with a `LICENSE-APACHE` file,
  gpui-kit pins `gpui = "=0.3.0"`, NSH has a GPUI backend (`nsh-platform-gpui`, Linux needs Vulkan).
- 2026-12-16: cadence set to monthly, by hand, no scheduled job (maintainer: "Mensual (Recomendado)"). Next review:
  2027-01-16 or the first session after it.
- 2026-12-25: maintainer decision: a bounded trial of NSH opens with the agents delivery of phase 2 (VISION.md § Next phases), before the end of phase 3. NSH v0.11.0 (2026-12-23) has Canvas, WGSL Shader and DockArea elements and Linux ARM64 archives; no candle chart found.
- 2026-12-25: `nsh.dev/apps` read at the maintainer's pointer. Longbridge Pro is listed: "Its asset features, Price Alerts and Message Center are built with Native Shell and in production", so parts of the app, not its charts by that text. About 90 apps; candidates to study
  for the conversation pane: Eta (MIT; ACP and MCP), OpenBitFun (MIT; Rust runtime, MCP), pipi (ACP; no license seen). Before the trial: Canvas records the whole drawing again on each change, so live candles probably need Shader or GPUI; Wayland and ARM64 are not mentioned in its Linux page.
- 2026-12-29: maintainer decisions for the NSH trial, still in the agents delivery of phase 2. (1) A short check on Android is added: open the conversation pane and the candle chart and measure how smooth they are. (2) egui-charts is not ported as a
  work plan; it is the reference, the only one in Rust and the closest to what could be reached on NSH. If the trial goes well, the modules or panes TickBrew uses are built step by step, each when TickBrew needs it. Verbatim: "podríamos idear un plan
  escalonado ordenado en el que según lo que vayamos usando para TickBrew (y desarrollando), se vayan construyendo los módulos o panes necesarios sin necesidad de portar todo." The stepped plan is designed with that delivery; no migration is decided.
