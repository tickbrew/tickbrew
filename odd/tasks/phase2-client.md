# Phase 2: client core and the first graphic sketch, with the panic close button

Objective: `tickbrew-client-core` (no egui) and a first native window on egui-charts: price, positions, orders and the panic close, in modules the user arranges.
Branch: `feat/phase2-client` from `main`. Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`), in the build worktrees.

## Specs

- **S1 - Origin and scope.** VISION.md § Client decision and § Next phases, phase 2; `docs/client-core-contract.md`; maintainer request in L1. This is a first graphic sketch: it is meant to be used, judged and changed.
  - Not in scope: order entry from the chart, brackets, crossed-stop policy, bars other than time bars, history from the venue, drawings and indicators, the DOM, workspaces in the Gateway, sharing, extra windows, the browser build,
    the development control channel.
- **S2 - Client core.** A crate with no egui: names, HTTP and WebSocket transport, the two lanes, and stores for instruments, quotes, orders, positions, balance and link state. It follows § Transport lanes of the contract: quotes are read once per frame with
  the count folded; the strict lane loses nothing; a lost link keeps the last records with a mark; a closed watch acts by its code; nothing is ever resent. Prices are decimal strings; only the adapter converts, to paint.
  The code of `spikes/egui/tickbrew-client` is the starting point; the spike is removed when the new client replaces it.
- **S3 - Look: TradingView.** The first theme mimics the UX/UI of TradingView in layout, density, colors, spacing and behavior: top bar with symbol, interval and account; chart in the center with its legend and price axis; watchlist on the right;
  account panel at the bottom with tabs; a dark and a light variant. Colors, sizes and fonts are tokens of a theme, never written in a widget. TradingView's name, logos, icons and other files are not copied: the brand is TickBrew's
  (`assets/branding`) and the icons have a free license.
- **S4 - Modules: Quantower.** Every part is a module (chart, watchlist, positions, orders, account) that the user adds, removes, moves by dragging, splits, stacks in tabs and resizes, as in Quantower. Views that share a link group follow the
  same instrument. The arrangement is the `layout` of the contract's workspace document, kept in a local file until the Gateway stores it, and it comes back the same after a restart. An unknown module kind is kept and shown as a placeholder.
  "Add module" opens the new module in a pane of its own, splitting the active one along its longer side (L37).
- **S5 - Panic close.** A button always visible in the account's bar, never inside a module that can be closed. It follows `docs/account-authority.md` and the CLI: the confirmation states the exact scope, and
  `warnings_confirm` off skips it. One click sends one `panic_close`; each result is shown as the Gateway gives it, `unknown` and accounts that could not be checked included, never as success. While it runs the button cannot send another.
- **S6 - State in sight.** `account_link`, the loss of the engine link and of the Gateway, custody and unknown outcomes are shown where the data they affect is; old data is marked as old, never hidden.
- **S7 - Tests without a screen.** The rules live in the core and are tested against a real Gateway with the simulator. The window is tested with `egui_kittest`: find by accessible name, click, drag a module, press the panic close, and
  compare images of the dark and light themes. The client connects only to the Gateway and stores no token in a file.

## Tasks

| Task | Specs | Route | Risk | Status |
| --- | --- | --- | --- | --- |
| K1 | S2 | core crate: names, transport, lanes and closes | item 4 | written `7c9c641` (Sonnet), reviewed; batch `8121aa9` |
| K2 | S2, S6 | core stores: quotes, orders, positions, balance, link | item 4 | written `aa88c98` (Gemini), reviewed; batch `bc306d7` |
| K3 | S4 | core workspace document: layout tree, link groups, local file, round trip | item 1 (the user's file) | written `02bf62f` (Gemini), reviewed; batch `bc306d7` |
| K4 | S3, S4, S7 | app shell: theme tokens, modules, docking, headless tests | none | written `67c7ce6` (Gemini), reviewed; batches `cc77d62`, `57d7847`, `6102cb5`, reviewed |
| K5a | S3, S6 | live data in the watchlist, positions, orders and account modules; symbol and account selection | none | written `91f95da` (Gemini), reviewed; batches `cc77d62`, `57d7847`, `6102cb5`, reviewed |
| K5b | S3, S6 | time bars from the quotes in the core, the egui-charts adapter and the chart module | none | written `75057a7` (Sonnet), reviewed; batch `49bbf31` |
| K6 | S5 | panic close in the core and its button | item 4 | written `2f941a7` (Sonnet), reviewed; batch `49bbf31` |
| K8a | S3, S4, S6 | client: L34, engine link loss, chart link strip, watchlist widths, place of a new module | item 4 | Gemini Neon, running |
| K8b | S6 | Gateway: `<account>/link` tells the loss of the engine link for every account | item 3 | Sonnet high, running |
| K7 | S1-S7 | cross reviews, verifier, session for the maintainer | none | in progress: L28-L36; S6 reopened by L34 and L36, S3 and S4 by L36 and L37 |

## Notes

- Pins that match egui-charts `0.3.0-alpha.2` (egui 0.37): `egui_tiles` 0.18 or `egui_dock` 0.22, `egui_kittest` 0.37. The contract said that a docking container waits until a need appears: the maintainer's request is that need.
- Bars: until the engine builds them, the chart makes time bars from the quotes it receives since it opened, and says so on the screen.

## Log

- **L1 (2026-12-24, maintainer, verbatim).** Next feature, chosen in an options window: "Base del cliente y botón CLX (Recomendado)", with the note: "De acuero, pero hay que tratarlo como un primer boceto gráfico..  No dejes la idea de que el primer "theme" a construir debe mimetizar el UX/UI de TradingView pero con la capacidad de armado dinámico de módulos como sucede en Quantower..."
- **L2 (2026-12-24, maintainer, verbatim).** Writers, chosen in an options window: "Sonnet escribe y otro Sonnet revisa (Recomendado)", with the note: "Tienes razón, descuidamos Gemini y ahora es este el agente con el reset de cuota mas lejano.  Ve cual es la mejor manera de poder terminar la fase y dejamos en espera de lo que siga hasta el lunes.."
  - Applied: until the Gemini weekly quota resets (Monday 2026-12-28 16:11), Sonnet writes and a fresh Sonnet that edits nothing reviews; the ledger rows note the turn skipped for quota. Gemini makes a cross review before anything is published. (Dates changed by L3.)
  - Pushing this branch, opening a pull request and merging it need a new permission from the maintainer.
- **L3 (2026-12-24, maintainer, verbatim).** "La idea sería que tanto Claude como Gemini tengan sus refrescos semanales a la par para que no pase lo de estos momentos.   Planifica como concluir con la fase 2 con lo que tenemos y luego ajustar los "relojes" de ambos proveedores agénticos para que no estén tan dispares y puedas controlar mucho mejor la iterancia entre sus cuotas..."
  - Chosen in an options window: "Gemini espera al jueves 31 (Recomendado)" and "Tres entregas en orden (Recomendado)".
  - **Clocks.** No Gemini role runs (writer, reviewer, scout, digest, verifier) until Thursday 2026-12-31 17:00, the weekly reset of Claude; its first use then should start its week. Assumption, not proven: in agy a week starts with the first use after the
    reset (its Claude quota moved from 09:27 local on 12-11 to 14:40 on 12-25). Check on 2026-12-25 after 14:40, before any use of agy: if its Claude week already counts down without use, the premise is false and Gemini returns on Monday 12-28 at 16:11.
  - **Phase 2 in three deliveries**, each tested by the maintainer before the next: (1) this feature; (2) brackets and the crossed-stop policy, Claude and Gemini in turns; (3) range, tick and volume bars, custody and portfolio overlays, automated control
    of the client. Deliveries 2 and 3 get their own feature documents.
- **L4 (2026-12-24).** Gemini's weekly quota was filled again before its date: at 17:23 `tokscale` and `agy usage` both showed 100% left, with the same reset (12-28 16:11). The turns resume until that reset, since the pause of L3 is the time between it and
  12-31 17:00. K2 goes to Gemini Neon (the Claude session had 28% left, below the 35% floor).
- **L5 (2026-12-24), K1.** `7c9c641`, Sonnet high, 29 min, about 1,200 new lines and 1,740 ported from the spike. Observed by the orchestrator: 11 + 26 + 17 tests passed, clippy and fmt clean. Writer: 3 tests with the real Gateway, 20 runs in a row; 22 of the
  26 supervisor tests failed first against a supervisor that only forwarded. The real Gateway answers a watcher's pings. Decided by the writer, accepted: a `4410` whose new path cannot be composed is `Failed`; a rename before any message waits first.
- **L6 (2026-12-24), K1 review.** Neon: no blockers, 3 majors, 4 minors. Majors: a read canceled while the ping is being sent could later drop a live link (the supervisor never cancels one); two tests of the ping rules pass without the behavior they name.
  The batch waits for the Claude session to reset (about 20:20), since the batch goes to the unit's writer.
- **L7 (2026-12-24), K2.** `aa88c98`, Gemini Neon, 18 min. Observed by the orchestrator: 71 tests of the crate and 8 with the real Gateway passed, clippy and fmt clean. A simulated account's link watch opens and sends nothing: shown as "no link reported".
  K3 goes to Gemini too: the Claude session is below its floor, so the turn is skipped for quota. The Sonnet reviews of K2 and K3 wait for the reset.
- **L8 (2026-12-24), scope of the third delivery.** The workspace document in the Gateway (scheme, grants, live operations, privacy masking) was missing from the plan of L3; it is proposed for delivery 3. Until then the document lives in a local file (K3).
- **L9 (2026-12-24), K3.** `02bf62f`, Gemini Neon, 11 min; turn skipped for quota. Observed by the orchestrator: 108 tests of the crate passed, clippy and fmt clean; Windows and macOS not run. Found while reading, for its correction batch: a file of a newer
  `schema` whose structure this version cannot read is moved aside as damaged; it must stay in its place, read-only.
- **L10 (2026-12-24), K4.** Goes to Gemini Neon, for the same quota reason. Docking with `egui_tiles` 0.18: its tree of splits and tab stacks is the one of the contract's document (`egui_dock` splits in two only). Image tests are behind a feature that is off, since
  they need a GPU adapter that CI does not have.
- **L11 (2026-12-24), K4.** `67c7ce6`, Gemini Neon, 18 min; turn skipped for quota. Observed by the orchestrator: 14 tests and the image test passed, clippy and fmt clean, both images looked at. The root `Cargo.lock` gains 260 crates of egui, eframe and the test
  renderer. K5 is split in two: the data of the modules first (K5a), then the bars and the chart (K5b). The contract gains the watchlist's symbols, relative to the selected account, and the rule for that selection.
- **L12 (2026-12-24), K5a.** `91f95da`, Gemini Neon, 24 min; turn skipped for quota. Observed by the orchestrator: 32 tests of the client, 1 with the real Gateway (6 runs) and 8 of the core with it passed, clippy and fmt clean, images looked at.
- **L13 (2026-12-24, maintainer, verbatim).** "AHora es navidad, con este chat cierra las labores por hoy y dejemos pendiente para mañana continuar...   cierra todo lo que puedas en refrencia a este thread y dame el handoff para reanudar mañana actividades..."
  - Not run today: the correction batch of K1 (prompt `k1b-prompt.md`), the Sonnet reviews of K2, K3, K4 and K5a, and the full suite. The ledger rows of those four units have empty review columns until then.
  - Next: K1 batch; reviews and their batches; K5b (bars and chart); K6 (panic close button); K7.
- **L14 (2026-12-25), K1 batch.** `8121aa9`, Sonnet high, 10 min. The seven findings of L6 are fixed; the tests that passed without their behavior now fail against a planted defect. Observed by the orchestrator: 112 tests of the crate, clippy and fmt pass. Writer: `tests/follow.rs` 40 times,
  half of them with two busy cores, and 8 tests with the real Gateway. Left open: `retry_wait` in `account.rs` also spins with a first wait of zero (goes in the K2 batch).
- **L15 (2026-12-25), Sonnet reviews of K2-K5a** (read-only, nothing executed; the blockers, majors and K2's findings were checked in the source by the orchestrator).
  - K2 and K3: no blocker or major, 7 minors, plus the newer schema file of L9. "No link reported" while loading is not a defect: nothing on the screen shows it.
  - K4: a split made by dragging can be saved as tabs (blocker); a second user inherits and overwrites the first one's workspace (major); 3 minors. K5a: an empty token while connected leaves frozen data shown as current (blocker); the account module shows 0 when the number is not known, and a mixed
    position shows its net (majors); 5 minors.
  - Two correction batches go to Gemini, their writer, after the quota check of L3. K5b is written meanwhile by Sonnet.
- **L16 (2026-12-25), K5b, decided by the orchestrator.** Bars are built in the core from every quote, at the bid, as base bars of one second kept for 24 hours; every interval is an exact aggregation in UTC. A bar with a hole, conflated quotes or an unseen start is `partial`. egui-charts only paints.
- **L17 (2026-12-25).** The maintainer's `ideas-25dec2026.md` was compared with VISION.md and answered in the chat. Nothing in K1-K7 changes; VISION.md changes only after the maintainer decides.
- **L18 (2026-12-25, maintainer, verbatim).** Four decisions on the ideas of L17, chosen in an options window, each with its note:
  - Description, "Meta-arnés, útil sin IA (Recomendado)": "Es una terminal funcional sin necesidad de tener IA's registradas.  Con agentes registrados, TickBrew se comporta como un meta-harnes financiero para los agentes.  Partiendo de esta idea es como debemos describirnos."
  - Order, "Agentes y prueba de NSH (Recomendado)": "En la página de nsh.dev/apps/ esta ya listado "Longbridge Pro", también tienen bastantes apps con fuente en github que justamente son interfaces agénticas, file managers, etc.. que bien nos pueden servir por usar el mismo framework.  Incluso el mismo Zed-Editor el motor rust GUI del cual parte el framework NSH."
  - Closed modules, "Aislados y con permiso (Recomendado)": "Hoy no es el caso, pero debemos dejar listo el framework de TickBrew para poder recibir a futuro esto cuando fuese el caso."
  - Secrets, "Cifradas en reposo (Recomendado)": "De acuerdo.   Lo que corre en servidor es en gran medida responsabilidad del administrador del servidor, si pasan llaves en memoria por aquí al usuario se le debe dar un disclaimer del funcionamiento interno y canales de comunicación de TickBrew.."
  - Applied to VISION.md. Deliveries: (1) this one; (2) brackets and crossed stops; (3) agents (MCP, read only first, then a conversation pane) and a bounded trial of Native Shell; (4) the former third (range, tick and volume bars, overlays, workspace in the Gateway, automation).
- **L19 (2026-12-25), K5b.** `75057a7`, Sonnet medium, 15 min. Observed by the orchestrator: 119 tests of the core, 38 of the client, 1 with the real Gateway, clippy and fmt pass; dark and link lost images looked at. Writer: one frame with about 1,436 bars on screen takes 753 us (release, no window, no GPU).
  Known limits, accepted for the sketch: the bars of a symbol are lost when no group and no watchlist uses it; the interval is one for all charts; an interval without quotes leaves no blank space on the axis.
- **L20 (2026-12-25), K6.** `2f941a7`, Sonnet high, 23 min. Observed by the orchestrator: 133 tests of the core, 53 of the client, 11 with the real Gateway, clippy and fmt pass; confirmation and unknown panel looked at. Stricter than the CLI on purpose: a 4xx without the Gateway's error body, or a reply whose
  `accounts` is not exactly the requested one, is unknown. Open for K7: closing the window during a CLX was tested with an injected event only, not with a real window manager.
- **L21 (2026-12-25), quota check of L3.** agy's Claude week refilled at 14:40. Unused, at 14:42 and 14:46 it showed 100% left and no reset date: it does not count down until the first use, so the premise holds and the plan stands (no Gemini role from 12-28 16:11 to 12-31 17:00).
  For Gemini it is inferred: read it twice on 12-28 after 16:11, before any use.
- **L22 (2026-12-25), K2 and K3 batch.** `bc306d7`, Gemini Neon, about 12 min. Observed by the orchestrator: 143 tests of the core, 55 of the client, clippy and fmt pass; diff read.
- **L23 (2026-12-25), Neon reviews of K5b and K6.** No blocker. K5b: 6 majors, 5 minors; K6: 3 majors (settings of an old session after a fast reconnection; "Close anyway" could abort a request not yet written; results of one account path on two servers confused), 3 minors. Majors checked in the source.
  One batch for both, Sonnet high on agy. Not taken: the copy of the bars once per frame (about 115 KiB for a day of 1m bars).
- **L24 (2026-12-25, maintainer, verbatim).** "Verifica que le podemos delegar a la cuota Claude de agy, porque el escritor se la come demasiado pronto, podria usarse para scouting o algo de esfuerzo medio...   No se, estoy especulando pero tu si puedes definir mejor como orquestador que le podriamos delegar para aprovecharlo."
  - Measured: in its first 3 min the batch of L23 took 15 points of agy's Claude week and 31 of its 5 hour window, with 94 lines written.
- **L25 (2026-12-25), K5b and K6 batch.** `49bbf31`, Sonnet high: items 1-9 on agy until its 5 hour window ended (10.5 min, half of the week), the rest on Pro (6 min). All 11 findings of K5b, less the per-frame copy, and the 6 of K6 are done. Observed by the orchestrator before the merge with L22: 100 tests of the core, 72 of the client,
  the image test and clippy pass. Known limit: a CLX whose connection is still not open 2 s after closing the window can be aborted; ending the client by a signal does not wait.
- **L26 (2026-12-25), use of agy's Claude quota (answer to L24), proposed.** A week is two 5 hour windows, about 20 min of a writer: not for whole units, nor for scouting (Gemini Hydrogen does it well). Proposal: read-only cross reviews of code written by Gemini, Sonnet medium, which today spend Pro. To be measured with the first review
  after its window returns (about 19:58) before rule 6 of CLAUDE.md changes.
- **L27 (2026-12-25), K4 and K5a batch.** `cc77d62`, Gemini Neon high, 14 items, both blockers included. It was written over L22, so the same writer resolved three conflicts with L25; that gave one change more: a chart bound to the old account says "Loading..." only while the account switch waits for the new list. Observed by the
  orchestrator on the merged code, before landing it: 88 tests of the client (2 of images), 147 of the core, `client_app`, clippy and fmt pass; no test of either side was lost. The full suite waits for K7.
  - For its review: the workspace file moved to `tickbrew/workspaces/<server>/<user>/main.json` (item 3; no file of the old path exists here), so `default_workspace_path` in `config.rs` has no caller but may still be public; a pending change that cannot be saved on a switch is reported and lost; `convert_tile` and `attach_sibling_tabs` with
    stacks of three or more and nested splits.
- **L28 (2026-12-27), review of `cc77d62` by Sonnet medium on agy.** No blocker, 1 major, 6 minors. Taken after reading the source: siblings of a stack follow the dragged tab instead of the pane it was dropped on (major); a blocked save not reported on a switch; the default watchlist emptied without a list of instruments; "Loading..." for
  ever over a faulty list; three functions without a caller; `.` and `..` sharing the file of `default`. Not taken: the split axis in the key of the unknown fields (cosmetic; with it a flip would lose them) and a migration of the old file path (no such file exists).
  - Quota of agy's Claude group: a first run lost its whole answer after 2 min because of one mistyped path (headless agy cancels on a denied read): 21 points of the 5 hour window and 10 of the week. The complete run, 1.6 min: 17 and 8. So a week holds about ten reviews of this size, if none is lost.
- **L29 (2026-12-27), K7 so far.** At `26d46fc`: full suite 1508 passed, 0 failed; 7 of 7 with Valkey; clippy and fmt pass. `spikes/egui` removed (`136b97d`), `features.csv` and the status of the client contract updated.
  - Closing a real window (niri, Wayland) while a panic close waits for a frozen engine: the close is held back and asks; "Keep open" ends in Done and "Close anyway" ends the client, and in both the order was canceled and the position closed. Without a panic close running the window closes at once. The open point of L20 is settled.
- **L30 (2026-12-27), batch of L28.** `57d7847`, Gemini Neon, 8.6 min, six points. Recheck by Sonnet on agy (59 s; 10 points of the 5 hour window, 5 of the week): all fixed, no new defect. Full suite, 7 of 7 with Valkey, clippy, fmt and the image tests pass on it.
- **L31 (2026-12-27), independent verification, first pass at `57d7847`.** S2 and S4 (Gemini's code, high risk) by a fresh read-only Sonnet: both FAIL, with two majors confirmed in the source: an account renamed by the venue (`4410`) left the window blank; after an unreadable workspace file was moved aside nothing was saved for the
  rest of the session. Batch `6102cb5`, Gemini Neon: both, plus the interval written to one chart only and a lost refresh of the instruments. A strict-lane message that cannot be decoded already kept its stream `Failed` until a snapshot. Observed by the orchestrator: 97 tests of the client, 148 of the core, 11 with the real
  Gateway, the images, clippy and fmt pass; diff read. Full suite on it: 1520 passed, 0 failed; 7 of 7 with Valkey. Its recheck is pending, and S2 and S4 stay FAIL until then.
  - Not taken: a file edited by hand without a new `revision`, unknown fields of a split that collapses, the active tab of a stack (not in the schema).
  - The run of Helium over S1-S7 gave no verdict: the model called an invented command and agy cancelled it. To repeat on the final code in three shorter runs.
- **L32 (2026-12-27), recheck of `6102cb5`** by Sonnet medium on agy, read-only; diff read by the orchestrator. The four points of L31 are fixed; no blocker or major, 3 minors. With a rename, a confirmation in progress is given up and the old path is never sent; a panic close already sent keeps its path and shows its result;
  no quote feed is doubled; bindings of other accounts are untouched. Quota: 16 points of agy's 5 hour window, 8 of its week.
  - Not taken now: the confirmation closes without a notice when the account is renamed (safe; to be judged after the session of the maintainer); a rejected batch of bindings would not be reported (no way to reach it was found); the bars of a feed that had not followed the rename are rebuilt.
  - Release binaries of this code: the window test of L29 repeated with them, same three results.
- **L33 (2026-12-27), verdict of S1-S7 by Helium** on the code of `6102cb5`, three parallel runs of 94 to 145 s with the evidence of the orchestrator: S1, S2, S3, S4, S5, S6 and S7 PASS; no blocker or major. With L32, the FAIL of S2 and S4 in L31 is closed.
  - Minors kept for one batch together with the feedback of the maintainer: with the venue link degraded and the streams current, the chart does not say it (the top bar, positions, orders and account do; checked in the source, the closest to S6); the image tests only prove that the images differ, with no baseline;
    one lost quote stream dims the whole watchlist; the Gateway badge looks at three streams only; the confirm button says "Close everything" when the authority is not known; one icon font size outside the tokens; an extra read of the instruments while closing; `settings` of a chart that is not an object.
  - The probes it proposes (15) are in its reports, to be given to the writer of that batch.
- **L34 (2026-12-27, maintainer, verbatim), guided session.** "Estos fueron los commandos que ejecuté mientras el cliente esta corriendo, aún sigue corriendo..  solo que ya no tengo servidor activo..  :" followed by the commands and their output, all as expected: `orders.sh`, `orders.sh SIM-003`, `orders.sh` twice, `freeze.sh`,
  `freeze.sh off` and the stop of the Gateway. The maintainer has not yet given an opinion, nor said what each step showed.
  - **S6 reopened.** With the Gateway stopped, the window of that session showed the connection form over empty modules ("No account selected"), not the last data marked as old. Cause, read in the source: any manual attempt to connect (the form or "Retry") drops the feeds and the client first
    (`GatewayWorker::connect`), and `sync_and_snapshot_feeds` clears the data unless the state is `Connected`. If the attempt fails, the data is gone and nothing retries by itself. The runs of L31-L33 did not see it.
  - Expected: a failed attempt to the same server with the same token keeps the last data, marked, and the automatic reconnection goes on; another server or token clears it. Test first, then the fix; it is the first item of the batch.
  - The window was connected again 10 s after the Gateway came back; it is not known whether by itself or by a click on "Retry".
- **L35 (2026-12-27, maintainer, verbatim), answers to the five questions of the session** (1: were the old data marked before any click; 2: did it reconnect by itself; 3: CLX results; 4: arrangement after reopening; 5: opinion).
  - "1. No entiendo."
  - "2. No recuerdo."
  - "3. Volví a realizar la prueba, y si pasó como me dijiste que pasaría con el "Outcome unknown" solo que lo hice rápido, antes de los 10segundos..   el tema es que al apagar el freeze, los datos ya no regresan, no hay mas simulador activo...  ya no veo barras pintandose... "
  - "4. Esto no lo probé"
  - "5. Hasta el momento lo único extraño es que al presionar "+ Add Module" este se va en automático como un "Tab" al primer pane activo (superior izquierda) y luego hay que reacomodarlo, esto mas adelante puede estar mucho mejor presentado, pero en lo genreal me gustó el formato que elegiste para acomodar los panes (módulos).  El linezo principal tambíén considero debe ser el módulo que recebibe al workspace y este debería poder dejar acomodar elementos que se muestren o no con la justificación que el usuario decida, superior, izquierda, derecha, inferior, etc...  "
  - "Dicho esto, te propongo automatices lo mismo que yo hice con el mismo cliente que actualmente corre y realices las mismas acciones que me propusiste para que verifiques lo que ya te he comentado."
- **L36 (2026-12-27), the session automated** with the same release binaries in a second window and Gateway (scripts and images in the scratch of K7, not in the repository).
  - Pass: arrangement identical after closing and reopening; CLX "Cancel" sends nothing; CLX "Done" on SIM-001 and SIM-003 with orders canceled and positions closed; Gateway stopped and nobody touching the window: data kept and marked, reconnected by itself 1.1 s after it came back; engine frozen 5 s: CLX "Done" and quotes go on;
    engine frozen 10 s: CLX "Outcome unknown".
  - **S6, major: the loss of the engine link is not shown.** After the engine link is lost (10 s of silence), the top bar and the status bar say "Connected" in green and the watchlist, the chart and the balance show frozen values as current; only positions and orders say `Unknown`. Seen in the window of the maintainer 13 min after the loss,
    and repeated. The quote watches stay open and silent, so the client has no signal: the Gateway must give one, and the client must show it.
  - **The Gateway never reconnects to its engine**, although the engine is alive and, in the case of the maintainer, had executed the closes. It is what `docs/gateway-api-v1.md` § Configuration says, not a defect of this feature; today the way out is to restart the Gateway.
  - Watchlist: at its default width the bid, ask and spread are cut ("2649.8", "1.0849"), so a price can be read wrong. Major for the look (S3).
  - Minor: an account chosen through accessibility leaves the list open, so the next press closes it. With a mouse not tested.
  - Not automated: dragging modules (covered by the headless tests) and the failed manual attempt of L34 (the token field does not take text through accessibility), proven by the image of the window and the source.
- **L37 (2026-12-27, maintainer, verbatim)**, two decisions in an options window:
  - Reconnection of the Gateway to its engine: "Entrega propia, enseguida (Recomendado)": right after this delivery and before the brackets, with its own feature document. This delivery only shows the loss.
  - Modules: "Panel propio ahora, lienzo después (Recomendado)", with the note: "Nota e idea de diseño:  Si, el diseño del "lienzo principal" o el módulo administrativo debe ser aparte, podemos tratarlo o diseñarlo similar a la "Barra de Menús" de macOS y justo podemos diseñar de una forma muy similar el acceso y control a todos los settings de TickBrew diseñandole su simil "Centro de Control".   Esto le daría un entendimiento de como usuar la terminal a los usuarios, aparte de que podemos hacer muy customizable la "barra de menús" para mostrar datos que hoy escribamos o mañana puedan presentarse con modulos nuevos añadidos al sistema.  Dime que opinas y recomiendas al respecto.."
- **L38 (2026-12-27), how the loss of the engine link is told (decided by the orchestrator).** The Gateway already turns `<account>/link` into `unknown` and not connected when it loses the engine, but only for accounts with a venue link, so a simulated account says nothing. Now every account reports it from that moment.
  No new message or path; `unknown` is only produced by the Gateway, for this cause, so the client can name it: "Engine link lost". Without a loss a simulated account still has no link (`404`).
  - Two units, two worktrees: K8a (client, Gemini, turn B) and K8b (Gateway, Sonnet, turn A). For the reconnection feature: the reported loss of a simulated account must be taken back when the engine returns.
- **L39 (2026-12-27, maintainer, verbatim), a limit of the design, not of the tests.** "Me salta el mensaje que me das de que no pudiste automatizar el arrastre de módulos y esto debería también ser un aviso sobre nuestro diseño.  Recuerda que "Todo en TickBrew debe poder ser administrado por un agente" y esta es una clara limitante, toma nota."
  - What exists: the arrangement is a document with operations (`add_view`, `arrange`, `set_view`, `bind`), so a move is not a gesture in the core. What is missing: no agent can send those operations to a running client, since the control channel of VISION.md § Client decision is not built and was left out of S1. Accessibility is a detour: it cannot drag,
    and it does not type the token.
  - Rule for every design from now on: each thing the user can do in the client is a named operation on an object, with its rights and its author; the gesture, the button and the agent call the same operation. A review of a new part of the client asks: how does an agent do this, and how does it read the result?
  - Order to propose to the maintainer at the close: the control channel before the menu bar and the Control Center, which must be born on it, instead of in the fourth delivery. VISION.md changes only after that decision.
