# Phase 2: control of a running client

Objective: an agent reads and drives a running client through named operations, with `rwx` rights per module given by the user.
Branch: `feat/phase2-control-channel`, on `main` (`fc7de90`). Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`) with Valkey, in the build worktrees.

## Specs

Contract: `docs/client-control.md`; its § Not in this feature is out of scope.

- **S1 - Off by default.** § Turning it on: no socket without `--control`; private socket, same system user, visible mark.
- **S2 - Permissions.** § Permissions. The maintainer: "Todos los módulos en TickBrew deben tener permiso de lectura, escritura, ejecución (Como en UNIX) agéntica dada por el usuario". Nothing granted by default; enforced before dispatch.
- **S3 - Settings without a panel.** § Settings file and `tickbrew control`. The maintainer: "toda configuración y seguridad debe ir diseñada desde ahora, indepenientemente de que pueda ser manipulable cuando llegue el diseño de nuestro Panel de Control para el UX/UI".
- **S4 - Named operations.** § Requests: what a user does in the window has an operation, the arrangement of modules included; no raw input; the token of the Gateway stays out, and its address is only read.
- **S5 - Panic close.** § Panic close: `open` never sends; `confirm` needs `x`, `--control-clx` and the value of that attempt.
- **S6 - Order and lost requests.** § Order and lost requests.
- **S7 - Record.** § Record: author of each change, no secrets.
- **S8 - Screen.** Frame and accessibility tree of a live window, with `r` on every module.

## Tasks

| Task | Specs | Route | Risk | Status |
| --- | --- | --- | --- | --- |
| C0 | all | design: cross review by the other provider, approval of the maintainer | none | done (L4, L5, L6) |
| C1 | S2, S3 | client core: modules, rights, settings file, record | item 2 | done, Gemini (`77be992`, `fcada06`) |
| C2a | S1, S6, S7 | client: one function for every change, queue in `logic`, socket, `client:/session` | items 2, 4 | done, Sonnet (`8267fbf`, `29c2020`) |
| C2b | S4 | client: `workspaces:`, `client:/window`, `client:/views` | item 2 | done, Gemini (`a4ecc26`, `75c2741`) |
| C3 | S5 | client: panic close | items 2, 4 | done, Sonnet (`b23d8a2`, `09e2dc6`) |
| C4 | S3 | `tickbrew control`: administration, and `read`, `watch`, `exec` on a client | item 2 | done, Sonnet (`2d07247`, `4e9d782`) |
| C5 | S8 | client: frame and tree | item 2 | done, Sonnet (`5df39e4`, `207eac2`) |
| C6 | all | proofs with the real programs, verifier, close with the maintainer | none | pending |

## Log

- **L1 (2026-12-30), the maintainer chooses the feature by options**: "Canal de control (Recomendado)", offered as: "Entrega 3: el cliente se maneja con operaciones con nombre y con permisos, sin depender del ratón. [...] Empiezo por el diseño y te traigo sus decisiones antes de programar." Earlier, `phase2-client.md` L39: "Todo en TickBrew debe poder ser administrado por un agente".
- **L2 (2026-12-30), three decisions by options, with notes, verbatim.**
  - Entry: "Socket local del cliente (Recomendado)". Note: "Quiero entender que el socket local es un parche temporal, la idea de que pase todo por el gateway es la idea original de parecernos a Plan9 / RedoxOS me supongo.  Corrigeme si estoy mal o no estoy entendiendo del todo tu diseño."
  - Activation: "Opción al arrancar (Recomendado)", which carried the new wording of `VISION.md` § Client decision, layer 3. Note: "Me supongo esta es la parte de seguridad agéntica que define el usuario.  Recuerda que toda configuración y seguridad debe ir diseñada desde ahora, indepenientemente de que pueda ser manipulable cuando llegue el diseño de nuestro Panel de Control para el UX/UI."
  - Panic close: "Solo con permiso aparte (Recomendado)". Note: "Todos los módulos en TickBrew deben tener permiso de lectura, escritura, ejecución (Como en UNIX) agéntica dada por el usuario, integra esto en el plan de diseño."
- **L3 (2026-12-30), what the code says.** Window actions already go through one enum, `Action` (`crates/tickbrew-client/src/state.rs:132`), applied by `TickBrewApp::apply_action`; the panic close goes apart. `Clx::start` sends at once when the settings of the account ask for no confirmation (`crates/tickbrew-client/src/clx.rs`, `poll`), so an agent must not reach it as it is. The layer 3 of `VISION.md` speaks of gestures "through the same path as the mouse": read here as the same `Action`, never raw clicks.
- **L4 (2026-12-30), the design reviewed by Gemini Neon, twice** (security; what the present code allows): 16 findings, many in both. Taken: rights of every operation of an `apply` and of `session`; the account named in the panic close, its random value of one use, and nobody cancels what another opened; rights checked when the request is applied; an invalid settings file closes everything; `views/<id>` as in its contract, and what a view shows in `client:/views`; operations for focus, tabs, theme, interval, filters and range; `dispatched` before acting; drags and read-only workspaces.
  - Not taken: "a hidden window cannot answer". eframe 0.37 calls `App::logic` with the window hidden (`epi.rs:156-170`); C2a measures it on Wayland. Nor hiding the server address: the status bar always shows it (`ui/status_bar.rs`) and `parse_base` refuses credentials in it; the contradiction is solved the other way.
  - Defects of today, seen in passing: `Action::FocusView` does not activate the tab (`state.rs:1265`), corrected in C2b; edits are accepted when `save_blocked` is true, corrected in C2a.
- **L5 (2026-12-30), recheck of the points of L4**: 4 solved; the rest taken by simpler rules, read by the orchestrator without another review. The screen needs `r` on every module, because a chart, a notice or a result can show any of them; the document of the workspace needs only `r` on `workspace`; every `exec` has two lines in the record; the confirmation of an agent closes by itself; after an agent selects an account, the next CLX of a person asks for confirmation. Waits for the approval of the maintainer.
- **L6 (2026-12-30), the design is approved** by options: "Sí, apruebo y empieza (Recomendado)", the confirmation of the next CLX after an agent selects an account included. Local work only: no publication and no demo run without asking.
- **L7 (2026-12-30), C1 written, reviewed and corrected** (`77be992`, `fcada06`, Gemini). Review by a Sonnet sub-agent: 0 blockers, 1 major (a token sent inside a path was written to the record), 6 minors, all taken; the corrections were read by the orchestrator. Suite at `0cc904b`: 2001 passed, 0 failed, Valkey 12 of 12.
  - The suite before it had 1 failure, of a test of `phase2-engine-outlives`: it took the settings lock to see who had it, and the engine, which tries once, left. `0cc904b` looks at `/proc/locks` instead. It compares the device too, which on Btrfs does not match: C2a corrects it.
  - 4,500 lines, half of them tests, against the 400 of the planning heuristic: rights, settings and record are one contract, and each rule has its test.
- **L8 (2026-12-30), C2a written, reviewed and corrected** (`8267fbf`, `29c2020`, Sonnet high). Suite before the review: 2029 passed, 0 failed. Review by Gemini Neon: 3 blockers, 4 majors, 3 minors, all real: a refused `exec` could be recorded later as `dispatched`; the record could stay refusing; a removed agent could keep its connection, without effect; a workspace that cannot be saved stopped following its account; the queue went before the feeds and the panic close. One batch; Gemini rechecked the 3 blockers: solved, nothing new. Suite at `29c2020`: 2049 passed, 0 failed, 13 ignored, Valkey 12 of 12.
  - Hidden window, with the real programs on the simulator, 40 reads and one `select_account` in each state, all answered: visible, median 2 ms (maximum 30); behind a fullscreen window, 151 ms (168); in another workspace, 151 ms (177), and 151 ms (187) 20 s later. niri has no minimized state, so that one is not measured; nor any other desktop.
  - Without a test that fails: the race of the busy state of the record, and the reading of settings on another thread.
- **L9 (2026-12-30), C2b written, not reviewed yet** (Gemini Neon high, 23 min; `8f85eb5` in the build worktree, not in this branch). Suite: 2061 passed, 1 failed, 13 ignored, Valkey 12 of 12, clippy and fmt clean.
  - The failure is of an older test, `a_killed_server_comes_back_and_an_open_client_recovers_with_no_command_twice` (`crates/tickbrew/tests/guard.rs`): it reads the command log of the engine as soon as the client shows the order, but the Gateway shows it as `forwarded` before the engine reads it. Read from the code and the contract; alone it passed 6 of 6 and the failure was not reproduced. It goes in the correction batch of C2b: wait for a state that comes from the engine.
  - Pending: review by a Claude Sonnet sub-agent, one correction batch, suite.
  - Turns: Gemini has 8.6% of its week until 2027-01-04, so Claude writes C3, C4 and C5 and Gemini reviews them (rule 9).
- **L10 (2026-12-30), C2b reviewed and corrected** (`a4ecc26`, `75c2741`, Gemini). Review by a Sonnet sub-agent: 0 blockers, 3 majors, 6 minors. The majors: a chart lost its zoom at a reconnection, also without `--control`; a resize was lost when the window lost the focus before the release was drawn; a range that the chart refuses was answered `ok`. One batch, with the race of L9; a second sub-agent read it again: no blocker or major. Suite: 2071 passed, 0 failed, 13 ignored, Valkey 12 of 12, clippy and fmt clean.
  - Two minors of that reading go to C3, which touches the same files: a resize not yet committed when the window is hidden and an agent changes the arrangement; a chart that is added and read in the same frame. Not corrected, by decision: the first `apply` right after the window is hidden during a drag can be `conflict`; the next one is not.
  - Settled in the contract: what a view answers without data, the limit of bars and the form of its deltas, ranges, unknown ids without `r`.
  - Settled for C3, the contract leaves it open: with the window hidden an agent can also open and confirm the panic close. Told to the maintainer.
  - Gemini has 4.4% of its week until 2027-01-04: it is kept for the review of C3. Beyond that, reviews by a fresh Sonnet sub-agent.
- **L11 (2026-12-30), the maintainer leaves the session unattended, verbatim**: "Voy a dejar desatendida la terminal, se queda prendido todo con Caffeine ON, si necesitas alguna decisión mía hazmela saber ahora, si no sigue hasta donde consideres pertinente." Told before leaving: the panic close with the window hidden stays allowed until they confirm it; no window is opened on their desktop, so the demonstration of C6 waits for them.
- **L12 (2026-12-30), C3 written, reviewed and corrected** (`b23d8a2`, `09e2dc6`, Sonnet high). Suite before the review: 2094 passed, 0 failed. Review by Gemini Neon: 0 blockers, 1 major (the value of a confirmation sent inside a path was written to the record), 2 minors; the writer reported three more: a settings file replaced while it is opened was read as invalid and closed every connection (since C1), a tie between a person and an agent in one frame went to the agent, and the dialog of an agent could appear under a click. One batch, read by the orchestrator. Suite at `09e2dc6`: 2102 passed, 0 failed, 13 ignored, Valkey 12 of 12.
  - Known limit, in the contract: a `confirm` served between the press and the release of a click goes first.
  - Not tried yet: a real window, and the end of the client with a `confirm` on its way. They go to C6.
- **L13 (2026-12-30), C4 written, reviewed and corrected** (`2d07247`, `4e9d782`, Sonnet medium). Review by another Sonnet sub-agent, because Gemini had 1.9% of its week: 1 blocker, 3 minors. The blocker: each command opened its own connection, and the panic close needs one for `open` and `confirm`; `exec PATH -` is now a session, tested on the real channel in process. `--timeout`, which nobody asked for, was removed. Suite: 2124 passed, 0 failed, 13 ignored, Valkey 12 of 12.
  - The suite before it had 1 failure, of a new test: bash starts asynchronous commands with SIGINT ignored, and the test counted on the default. Reproduced and corrected.
  - Not tried: a real `tickbrew-client` process with a window, another system user, a build off Unix. The first goes to C6.
- **L14 (2026-12-30), the panic close with the window hidden, decided by the maintainer by options**: "Sí, se permite (Recomendado)": an agent with `x` on `clx`, in a client started with `--control-clx`, may open and confirm it with the window hidden. It closes the question of L10 and L11; no code changes.
- **L15 (2026-12-30), C5 written, reviewed and corrected** (`5df39e4`, `207eac2`, Sonnet medium). Suite before the review: 2142 passed, 0 failed. Review by another Sonnet sub-agent (Gemini had 2.4% of its week): 0 blockers, no major of C5, 5 minors. Corrected in one batch: two pictures waiting by reusing an id; a screen reader that starts could be turned off; a tree of a pass that is discarded; and, older than C5, the client did not compile off Unix (`person_acts`), corrected but not compiled there. Suite at `207eac2`: 2150 passed, 0 failed, 13 ignored, Valkey 12 of 12, clippy and fmt clean.
  - The connect form cannot be in a picture: eframe with `glow` gives the picture right after it paints that same frame, in the UI thread (read in its source). With `wgpu` it would have to be looked at again.
  - Settled: a picture or tree given has one line in the record; an agent that does not read keeps its one picture until it reads or leaves.
  - For C6: a real picture, and whether a visible window is ever answered as hidden when the compositor is late.
