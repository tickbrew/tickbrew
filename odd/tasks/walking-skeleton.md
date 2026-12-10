# Walking skeleton

Objective: a user submits one simulated order from a minimal chart client, through the Gateway, to NautilusTrader, and
sees the authoritative order state. Branch: `feat/walking-skeleton`. Delivery: `ask-on-risk`. Test runner: `cargo test`
(Rust); Playwright for the browser client (T5).

## Specs

- **S1 — Outcome.** "un usuario pueda enviar una orden simulada desde un cliente gráfico mínimo, a través del Gateway,
  y ver el estado que devuelve NautilusTrader. Usa simulación local con datos sintéticos." Seeded, deterministic
  synthetic quotes for a fictional instrument `SYN` (tick size 0.25). No live routing, no broker, no packaging.
  - AC1: one command starts engine, Gateway and client on Fedora Asahi; the chart shows synthetic prices.
- **S2 — Chart gesture.** Right-click on the chart opens a menu `Buy limit 1 @ <price>` / `Sell limit 1 @ <price>`
  with the price snapped to the tick. Side is explicit, never inferred.
  - AC2: one gesture produces exactly one command and one order.
- **S3 — Order states.** "distinguir envío, aceptación, ejecución y resultado desconocido."
  - Sending (client-local, not authoritative); Submitted (`OrderSubmitted`); Accepted (`OrderAccepted`, solid working
    line); Filled (`OrderFilled`, marker at the engine's fill price); Refused (Gateway, e.g. 403) / Denied (engine
    risk) / Rejected (venue), terminal with reason; Unknown (Gateway forwarded and lost the engine link or the
    deadline expired, or the client lost its request without a response).
  - Nothing is resent automatically. A late authoritative event resolves Unknown and is marked late.
  - A client-generated `command_id` makes submit idempotent: a repeated `command_id` never creates a second order.
  - AC3: Submitted → Accepted → Filled each from an authoritative engine event with `ts_event`.
  - AC4: a denied or rejected order shows the engine's reason.
  - AC5: killing the engine after forwarding (simulation-only fault switch) yields Unknown; the engine log shows
    exactly one submit.
- **S4 — Delegated permissions.** "cada usuario pueda asignar permisos de ejecución o lectura a otros usuarios para
  cada módulo de Tickbrew." and "poder agregar un módulo de 'stream' con el cual un usuario pueda compartir su
  ejecución en tiempo real a otros."
  - Every resource has an owner. The owner grants `read` or `execute` on a path (and its children) to another user
    and can revoke it. Grantees cannot re-grant. Installation administration is a separate role without trading
    rights.
  - Sharing live execution is a `read` grant on `/accounts/<id>`; the full `stream` module comes later.
  - Assumption (architect): `execute` grants on accounts are modelled but not enabled in the skeleton.
  - Dev users: `alice` owns `SIM-001`, `bob` owns `SIM-002`, static dev tokens.
  - AC6a: `bob` without a grant gets 403 on `watch` and `exec` over `/accounts/SIM-001` (watch: its only watchable
    path `/accounts/SIM-001/orders`, L32); the engine receives 0
    commands. AC6b: after `alice` grants `bob` `read`, `bob` sees `alice`'s order events live and `exec submit`
    stays 403. AC6c: after `alice` revokes, `bob`'s `watch` closes with `grant_revoked` within 1 s. No token: 401.
- **S5 — Namespace modularity.** "el nucleo, worker, gateway, etc.. debe ser diseñado de tal suerte que admita modulos
  adicionales a futuro sin tanto problema o complejidad de adaptabilidad."
  - The Gateway routes by path prefix to modules (`/market`, `/accounts`). Operations: `read`, `watch`, `exec`.
    `read` right allows `read`/`watch`; `execute` allows `exec`.
  - Authorization is central and runs before dispatch; a module never receives an unauthorized request.
  - Engine and future external modules speak one versioned NDJSON envelope (`docs/protocol-v0.md`): `command_id`,
    decimal strings for prices and quantities, integer nanosecond timestamps.
- **S6 — Rust server side.** "La idea es escribir lo mas que se pueda en rust [...] Python solo para wrappers o
  envolver facilidad donde se requiera." Engine on `nautilus-live` `LiveNode` in sandbox mode, separate process from
  the Gateway (axum). If the Rust engine spike fails, stop and present options; Python only as a thin wrapper.
- **S7 — Deployment topologies.** "un cliente con el servidor embedido, un cliente separado del servidor en el mismo
  equipo, o solo el cliente sin servidor alguno para ser apuntado a un servidor instalado en otro equipo."
  - Skeleton: one `tickbrew` binary with `serve`, `engine`, `read`, `watch`, `exec`; `serve` binds `127.0.0.1` by
    default and supervises the engine as a child process; the client knows only `server_url` and a token.
  - Later: installer onboarding wizard, Tauri sidecar (embedded), TLS and real auth (remote).
- **S8 — Programmable.** The same operations work from a CLI with NDJSON output, composable with pipes (AC7).
  - Architect design (approved L19): `tickbrew read <path>` prints one JSON line; `tickbrew watch <path>` prints one
    JSON line per frame, flushed per line, and prints the final `closed` message before exiting; `tickbrew exec <path>
    [<json>|-]` reads the body from the argument or stdin and generates `command_id` for a `submit` that lacks one.
    Paths with or without a leading `/`. Server from `--server` or `TICKBREW_SERVER` (default
    `http://127.0.0.1:7600`); token only from `TICKBREW_TOKEN` or `--token-file`, never an argv value. Exit codes: 0
    success, 2 usage, 3 refused (401/403/404/400/409; contract error JSON on stderr), 4 `engine_unavailable` (known
    not forwarded), 5 unknown (exec sent, response lost or deadline expired; prints the `command_id`, never resends).
    6 denied or rejected (authoritative engine or venue outcome; the printed order carries the reason; L28).
    Plain HTTP only in v0 (no TLS); no heavy new dependencies without justification.
  - AC7: a CLI `watch` read through a pipe sees an order submitted by CLI `exec`; 401/403 map to exit 3; with the
    fault switch, `exec` exits 5 and the engine log shows exactly one submit.
- **S9 — Measured footprint.** Record PSS of client, Gateway and engine, plus peak build memory, on the reference
  machine (Fedora Asahi ARM64, 7.3 GiB RAM, 16 KiB pages) (AC8). Build with `CARGO_BUILD_JOBS=2`.
  - Method (L19): release build; peak build memory from the cgroup `memory.peak` of a `systemd-run --user --scope`
    running the build; PSS from `/proc/<pid>/smaps_rollup` for engine, Gateway and Chromium (tab and all processes),
    idle and after the demo. Results in `docs/measurements-v0.md`.
- **S10 — Automated proof.** A headless end-to-end test covers AC3, AC5 and AC6; Playwright captures the client
  states (AC9).
  - Design (L19): a Playwright project `real` runs against `tickbrew serve` (release) with a `mktemp -d` runtime
    directory, covering AC3, AC4, AC5, AC6a/b/c (alice and bob in separate browser contexts) and one CLI step (AC7);
    `scripts/demo.sh` is the single command of AC1.
- **S11 — Role chain.** Opus orchestrates and writes orchestration artifacts only; agy Hydrogen scouts (plan mode,
  read-only); Sonnet writes code and tests, through agy first (`tools/agy/write.sh`, Claude Sonnet via agy) and the
  Claude Code `tickbrew-writer` sub-agent as fallback (L22); agy Hydrogen writes only specified boilerplate; agy Neon
  reviews the diff before closing substantial tasks; a Claude Code Sonnet sub-agent is the independent verifier for
  units that name a high-risk item. Configured in this repository (`CLAUDE.md`, `.claude/agents/`, `tools/agy/`).
- **S12 — Legacy.** Reuse only branding (logos, colours, graphics) from `../tickbrew-legacy`; no architecture or
  pinned versions.

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T0 | S11 | inline (orchestration artifacts) | done | `060e549` (main), T0 commit on `feat/walking-skeleton`; agy scout verified (L4); review check in L6 |
| T1 | S1, S3, S5, S6, S9 | delegated `tickbrew-writer` (Sonnet); scout via agy; review via agy Neon | done | `58d0441`, fix `756843f`; contract `docs/protocol-v0.md` (`1aca42c`); 31 tests; Neon re-check NO BLOCKERS (L12) |
| T2 | S3, S4, S5, S7 | delegated Sonnet, parallel with T3 (writer trigger: independent units); independent verifier (security, risk item 2) | done | `1350565`, `75dec3d`, fixes `f99cba5`, `bb67596`; 46 Rust tests; verifier + Neon re-check NO BLOCKERS (L18) |
| T3 | S2, S3, S12 | delegated Sonnet, parallel with T2 | done | `731c38e`, fix `e81bc42`; Vitest 50, Playwright 8; Neon re-check NO BLOCKERS (L16) |
| H1 | S4, S7 (L18 follow-ups) | delegated Sonnet (fallback after agy 429); independent verifier Sonnet sub-agent (risk items 2 and 4); Neon review | done | `b2a97b3`, fix `59d905d`; e2e 9; verifier NO BLOCKERS, Neon re-check NO BLOCKERS (L25) |
| T4 | S8 | `tickbrew-writer` (agy write.sh failed, L24/L29); Neon review | done | `0ac9f51`, probes `cced11e`, fix `228db7c`; cli 17, e2e 12; Neon re-check NO BLOCKERS (L31) |
| T5 | S1, S9, S10 | agy Sonnet writer (L32), `tickbrew-writer` for the fix (L34); orchestrator ran the demo and measurements; Neon review | done | `66790ca`, fix `87214a6`, measurements `06d5dc0`, `700718c`; test:real 5, Vitest 51; Neon re-check NO BLOCKERS (L35) |

## Log

- **L1 (2026-12-09, original request, verbatim):**

  > Eres el arquitecto y orquestador de TickBrew. Conversa conmigo en español
  > de México y redacta los artefactos técnicos en inglés.
  >
  > Lee VISION.md en esta carpeta. La visión ya define la dirección del producto.
  > Tu primera tarea es proponer cómo construir y comprobar el Walking Skeleton.
  >
  > El resultado elegido es que un usuario pueda enviar una orden simulada desde
  > un cliente gráfico mínimo, a través del Gateway, y ver el estado que devuelve
  > NautilusTrader. Usa simulación local con datos sintéticos. Propón el gesto
  > mínimo en el gráfico que valga la pena demostrar y cómo distinguir envío,
  > aceptación, ejecución y resultado desconocido. Indica qué comprobación mínima
  > de ámbito de usuario y cuenta incluirías.
  >
  > Tú decides qué diseño técnico conviene. Vela es el candidato gráfico
  > preferente. Evalúa Tauri con Vela y una GUI nativa en Rust según la interacción
  > con el gráfico, la memoria en Fedora Asahi ARM64 y la portabilidad. Explica
  > qué decisión hace falta para el primer incremento y cuál puede esperar.
  > Si te sirve, consulta ../tickbrew-legacy/README.md y referencias puntuales
  > del legacy. El legacy está congelado y se conserva como referencia histórica.
  >
  > Usa el flujo ODD instalado. Tú diriges el diseño y la integración. Para la
  > implementación posterior, usa Sonnet cuando ODD justifique delegar y reserva
  > Gemini Neon High, mediante agy, para revisar el candidato concreto. Señala
  > si ese traspaso requiere intervención manual. Usa las suscripciones existentes.
  >
  > Esta primera sesión es de diseño. Devuélveme en el chat una propuesta breve
  > con el recorrido del usuario, los criterios de aceptación, las decisiones
  > técnicas necesarias y la primera unidad de trabajo que recomiendas autorizar.
  > Incluye cuándo conviene inicializar Git. Por ahora, deja los archivos del
  > proyecto, las dependencias y Git para la siguiente autorización.

- **L2 (2026-12-09, maintainer corrections, verbatim):**

  > 1. OBSERVACIÓN:  Creo que sería buena idea implementar permisibilidad no tanto de administaración total a un usuario u otro, sino que cada usuario pueda asignar permisos de ejecución o lectura a otros usuarios para cada módulo de Tickbrew.  Otra idea sería poder agregar un módulo de 'stream' con el cual un usuario pueda compartir su ejecución en tiempo real a otros., es importante hacer notar esto porque puede ser decisión de diseño base.
  >
  > 2. OBSERVACION:  Estoy indagando para que nos puede servir Gemini Hydrogen en nuestro actual arnés de desarrollo y pensé en delegarle la capacidad de "Explorador / Context Scout".  De esta manera nuestra delegación de roles quedaría algo así:
  > - **Optimización de Roles y Protección de Cuota (4 Modelos):** Ajustar `CLAUDE.md` y la configuración de subagentes para operar con esta cadena de mando exacta, evitando saturar mi ventana de 5 horas de Claude Pro con lecturas masivas o *boilerplate*:
  >   a. **Orquestador / Arquitecto (Tú — `Claude Opus 5.5 High`):** Solo planificas en modo lectura, divides en chunks atómicos (`odd/tasks/<feature>.md`) y coordinas.
  >   b. **Explorador / Context Scout (`agy --model gemini-4-hydrogen-medium --mode plan --disable-slash-commands`):** Antes de leer múltiples archivos, logs largos o repositorios de referencia dentro de Claude Code, delega la exploración a `agy` (Hydrogen) para que devuelva únicamente un resumen compacto con las firmas, interfaces y rutas exactas necesarias.
  >   c. **Ejecutor Principal de Código (`Claude Sonnet 5.5`):** Delega la escritura de lógica crítica, tipos complejos y bucles de compilación a un subagente interno configurado con el modelo `sonnet` (reservando `agy --model gemini-4-hydrogen-medium --mode auto` únicamente para generar *boilerplate* repetitivo, esquemas o suites de pruebas unitarias ya especificadas).
  >   d. **Revisor / Auditor Cruzado (`agy --model gemini-4-neon-high --mode plan --disable-slash-commands`):** Audita el `git diff` en modo solo lectura buscando bugs lógicos, concurrencia, seguridad y portabilidad multi-OS antes de cerrar cualquier tarea sustancial.
  >
  > 3. OBSERVACIÓN:  Estoy de acuerdo con descartar el GUI Rust al 100%, es mucho trabajo de escritura y no aprovechariamos a Vela y otros modulos ya hechos.  El gateway y todo lo que viva en server side sin embargo, si sería ideal construirlos en rust por eficiencia, memoria y seguridad.
  >
  > 4. DUDA:  ¿Porque el worker en python..?  La idea es escribir lo mas que se pueda en rust para aprovechar seguridad, velocidad y consumo de memoria.  Si tu idea es bocetar con python la funcionalidad, está bien. Pero recuerda que Rust es nuestro primer objetivo, Python solo para wrappers o envolver facilidad donde se requiera.
  >
  > 5. DUDA:  ¿No sería necesario un onboarding de instalación..?  Dado que somos un proyecto cliente-servidor, este debería preguntar al usuario si instala un cliente con el servidor embedido, un cliente separado del servidor en el mismo equipo, o solo el cliente sin servidor alguno para ser apuntado a un servidor instalado en otro equipo comunicado mediante red.
  >
  > 6. OBSERVACIÓN:  Siguendo la filosofía 'UNIX' RedoxOS, etc..  recuerda que coforme avancemos en el desarrollo del proyecto, el nucleo, worker, gateway, etc.. debe ser diseñado de tal suerte que admita modulos adicionales a futuro sin tanto problema o complejidad de adaptabilidad.
  >
  > 7. OBSERVACIÓN:  No te fies de legacy, aunque lo que se intentó diseñar antes era bueno, hoy queremos empezar de lo mas sencillo pero importante y progresivamente agregar modularidad a TickBrew.  Aparte muchos proyectos con los que nos basamos en aquel entonces ya han sido actualizados.  Cosas que nos sirven de legacy y mantendremos,  los logos, colores, gráficos...  ajustaremos si acaso los README's y las documentaciones para que reflejen lo que se va desarrollando sobre la marcha.

- **L3 (2026-12-09, decisions):** the orchestrator writes only orchestration artifacts; the role chain lives in this
  repository. Plan revision 2 approved; it authorizes T0 and T1.
- **L4 (2026-12-09, agy evidence, T0):** both `gemini-4-hydrogen-medium` and `gemini-4-neon-high` answer without
  manual login. `--print` takes the prompt as its value. `--mode plan` is ignored when `--disable-slash-commands` is
  set (agy warning), so plan-mode wrappers omit that flag. Headless mode cancels the run when a tool needs an
  ungranted permission and still exits 0; the global gentle-ai `GEMINI.md` makes Gemini call Engram first. Fixes:
  `tools/agy/readonly-settings.json` (read-only command, context7 and Engram read grants) and `run_agy` in
  `tools/agy/lib.sh` (exit 3 when no answer). `tools/agy/scout.sh` verified end to end.
- **L5 (2026-12-09):** `git init` was denied by the Claude Code auto-mode classifier; T0 waits for the maintainer.
  Engram mirror `odd/walking-skeleton/tasks` is **pending**: auto mode could not review `mem_save` because a hook
  rewrites its input.
- **L6 (2026-12-09):** the maintainer left auto mode; Git initialized (`main` at `060e549`), branch
  `feat/walking-skeleton` created, T0 committed.
- **L7 (2026-12-09):** Neon review of T0 (`tools/agy/review.sh main`) returned 14 findings on the wrappers and
  rules (stdout/stderr mixing and unanchored cancel detection, nested `.env` exclusion, two-dot range, argument
  validation, Bash 3.2 empty arrays, TTY hang, committed-only review rule). One correction batch: `95cf226`.
- **L8 (2026-12-09, maintainer, verbatim):** "necesito que corrigamos ese error del Hook bloqueante, en default
  pudiste correr muy bien git, pero tengo mis dudas sobre Engram y este es necesario para nuestro correcto
  funciónar del arnés de desarrollo." Cause: Engram's PreToolUse hook rewrites `session_id` through `updatedInput`,
  and the auto-mode classifier refuses rewritten calls (engram `docs/PLUGINS.md`, issue #2231). Fix approved and
  applied: `engram setup claude-code --allow-memory-writes` (24 exact allow entries, no delete or merge). `mem_save`
  verified working.
- **L9 (2026-12-09, T1):** T0 review re-check: NO BLOCKERS; Engram mirror refreshed. Scout (Hydrogen) mapped
  nautilus 0.69: `LiveNode::builder(trader_id, Environment::Sandbox)`, `add_simulated_exec_client` with
  `SandboxExecutionClientFactory` (requires an explicit fee model), one simulated exec client per venue (spot-checked
  `builder.rs:535`, `:844`), so two accounts need two venues; `LiveNode` is `!Send` and the msgbus is thread-local,
  so external commands need a channel bridge on the node thread; synthetic quotes go through
  `get_data_event_sender()` as `DataEvent::Data(Data::Quote)`; order events via `subscribe_order_events` on
  `events.order.*`. 282 crates to build, including `aws-lc-sys` (C build). Contract written: `docs/protocol-v0.md`.
- **L10 (2026-12-09, T1 evidence):** writer (Sonnet) delivered `tickbrew-proto` and `tickbrew-engine`; all files
  inside the declared surfaces; commit `58d0441`. Orchestrator spot check: `CARGO_BUILD_JOBS=2 cargo test --workspace`
  passed (5 + 8 + 11 tests). Stop conditions not triggered: sandbox driven by in-process synthetic quotes, two
  accounts on venues SIM1/SIM2. Denied reason comes from NautilusTrader
  (`PRICE_PRECISION_EXCEEDS_MAXIMUM ...`). Measurements (debug, 2 jobs): first full build 1:13, peak single-process
  RSS ~1.06 GiB; engine PSS ~29.6 MB (RSS 31.5 MB, 11 threads) with the random walk; startup ~0.25 s.
- **L11 (2026-12-09):** Neon review of `58d0441`: 1 blocker (confirmed: `command_received` and the idempotency
  entry were committed before NautilusTrader accepted the order, so a node-side failure answered both
  `command_received` and `error`), 6 major (socket permission window, unconditional stale unlink, fault race,
  case-sensitive UUID idempotency, lossy UTF-8, `ready` before the first quote), 6 minor. One correction batch sent
  to the same writer.
- **L12 (2026-12-09, T1 close):** writer fixed all 13 findings (none rejected), commit `756843f`; orchestrator spot
  check: `CARGO_BUILD_JOBS=2 cargo test --workspace` passed (7 + 13 + 11), `cargo fmt --all --check` clean; clippy
  not installed (not run). Contract notes added (`1aca42c`): exactly one of `command_received` or `error`; duplicate
  answers may precede the original's `command_received`; known limitation for a duplicate that arrives while the
  original is pending. Neon re-check: all earlier findings resolved, NO BLOCKERS.
  Follow-ups for T2 (minor, not corrected per the one-batch rule): publish the socket with `hard_link` instead of
  `rename` (TOCTOU with a concurrent start), shorter temporary socket directory name (`sun_path` limit), abort the
  detached per-connection writer task when `run()` is used as a library. Observations: NautilusTrader prints a
  startup banner and logs to stdout (the `tickbrew serve` supervisor must capture them); a harmless warning about
  accounts sharing the issuer `SIM`.
- **L13 (2026-12-09):** maintainer authorized T2 and T3 in parallel. Contract written: `docs/gateway-api-v0.md`
  (namespace ops, bearer and WebSocket-subprotocol auth, owner grants, order states incl. `unknown`, `late`).
  Surfaces: T2 `Cargo.toml`, `Cargo.lock`, `crates/tickbrew-gateway/**`, `crates/tickbrew/**`,
  `crates/tickbrew-engine/**` (T1 follow-ups only); T3 `client/**`. Writer trigger: two independent units with
  disjoint surfaces, several hundred lines each.
- **L14 (2026-12-09, T3 evidence):** commit `731c38e`. Chart core `@luxalgo/vela` 0.11.2 (license Apache-2.0
  verified in `node_modules`), behind `ChartPort`; no Pine or Pro modules. Orchestrator spot check: `tsc --noEmit`
  clean, Vitest 39 passed. Writer: Playwright 6 passed against the mock Gateway, screenshots per state
  (git-ignored, regenerable). Measurements: bundle 1.44 MB JS (397 kB gzip); Chromium tab ~240 MB PSS (renderer +
  GPU), all processes ~345 MB. Findings to keep: Chromium replays a POST on a dead connection (safe thanks to
  `command_id` idempotency; tests must not assume one wire request); a POST error with a contract `error.code`
  shows as Refused, otherwise Unknown; branding colours are provisional.
- **L15 (2026-12-09, T2 evidence):** commits `1350565` (engine follow-ups) and `75dec3d` (Gateway + `tickbrew`).
  Seam check by the orchestrator: `CARGO_BUILD_JOBS=2 cargo test --workspace` passed (e2e 3, engine 8 + 13,
  gateway 5, proto 11), `cargo fmt --all --check` clean. Gateway PSS ~4.2 MB idle with one watch (debug). Writer
  deviations accepted: extra `--runtime-dir` and `--engine-log` flags; `--dev-users` JSON format; no engine
  reconnect after link loss (v0 non-goal); malformed exec JSON gets 400 before authorization (no module call);
  engine child is orphaned if the Gateway is SIGKILLed (no parent-death signal yet). Worker scratch removed.
- **L16 (2026-12-09, T3 close):** Neon review of `731c38e`: no blockers, 6 major (stale watch frames after close,
  concurrent `connect()` race, in-flight submit leaking across account switch, lost late mark after a client-side
  Unknown, `crypto.randomUUID` missing on non-secure origins, mock diverging from the contract), 5 minor. Its
  finding on the mock exposed a real Gateway leak (see L17). One correction batch: `e81bc42`; orchestrator spot check
  `tsc --noEmit` clean, Vitest 50 passed; writer: Playwright 8 passed. Neon re-check: NO BLOCKERS. Untested: the
  server-URL switch reload; new tests were not shown to fail on the old code.
- **L17 (2026-12-09, T2 review):** independent verifier (Sonnet) and Neon both found two blockers: (D1) the global
  `command_id` map returned another account's order as a duplicate (reproduced: bob received alice's SIM-001 order);
  (D2) order updates could reach a grantee after the revoke response (2 of 15 runs). Contract fixed first
  (`78dd884`: cross-account `command_id` → 409 `conflict`). Majors: oversized submit recorded as forwarded; `serve`
  could attach to an orphaned engine; engine orphaned after SIGKILL of `serve` (portable fix: engine exits on stdin
  EOF). Verifier passes: AC3-AC6 behaviour, path tricks, 401 table, 0700/0600 runtime files. One correction batch
  sent to the T2 writer with eight regression tests.
- **L18 (2026-12-09, T2 close):** writer fixed all findings (none rejected): `f99cba5` (engine
  `--exit-on-stdin-eof`, documented in `docs/protocol-v0.md`) and `bb67596` (Gateway: per-account `command_id` with
  409, per-frame re-authorization with biased select, encode before record, no attach to a live/orphaned engine,
  stdin pipe, 403 before validation, dev-user validation, per-topic hub, `rustix` =1.1.6 for euid, engine log 0600).
  Orchestrator spot check: `CARGO_BUILD_JOBS=2 cargo test --workspace` passed (e2e 6, serve 1, engine 8 + 13,
  gateway 7, proto 11), fmt clean, no stray processes. Neon re-check: both blockers resolved, NO BLOCKERS. The D2
  regression test was not shown to fail on the old code.
  Follow-ups (new findings, not corrected per the one-batch rule): (major) `serve` removes the socket path on
  shutdown even if a later `serve` owns it now, and (minor) concurrent `serve` starts on one runtime dir can race;
  both are fixed by an exclusive lock on `<runtime_dir>/serve.lock`; (minor) a read-only grantee sending a malformed
  `exec` gets 400 instead of 403 (check for `execute`, not any right); (minor) retry stdin reads on `EINTR`.
- **L19 (2026-12-09, new session, maintainer request, verbatim):**

  > Propón y pídeme autorización para T4 (CLI read/watch/exec), T5 (demo de
  > punta a punta con Playwright contra el Gateway real y medición de memoria)
  > y la unidad de endurecimiento pendiente (serve.lock, 403 para exec de
  > solo lectura, EINTR).

  Maintainer chose "H1 → T4 → T5 en orden". Sequential because H1 and T4 share `crates/tickbrew/Cargo.toml` and
  `Cargo.lock` (the orchestrator does not edit them) and T5 depends on both. H1 scope: exclusive `flock` on
  `<runtime_dir>/serve.lock` before touching the socket (a second `serve` on the same directory fails fast with a
  clear message; shutdown removes the socket only while holding the lock); `exec` checks the `execute` right before
  validating the body (read-only grantee + malformed body → 403); engine retries stdin reads on `EINTR`. Each H1
  regression test must be shown to fail on the base code. No push.
- **L20 (2026-12-09, maintainer, verbatim):**

  > En mi cuenta Google AI Pro, tengo cuota separada para usar modelos Claude mediante 'agy' un poco mas limitados
  > a este que usamos para orquestación y ejecución, el punto es que se quedan ociosos con su propio contador de 5h
  > y semanal.  ¿Crees que podamos agregar su uso en algun tipo de delagación específica para nuestro actual
  > arnés..?

  > Includo creo hay también modelos GPT,  si es así GPT podría ser revisor adicional, no se que modelos cuente
  > también.

  Evidence: `agy models` lists Gemini and `claude-opus-5-5-{low,medium,high}`, `claude-sonnet-5-5-{low,medium,high}`;
  no GPT. Codex CLI 0.166 is installed and logged in (GPT route). Maintainer chose "Verificador con agy Opus" and,
  for GPT via Codex, "No por ahora". New `tools/agy/verify.sh`: `claude-opus-5-5-high`, auto mode, sandboxed, on
  `git archive` copies of HEAD and the merge base (no `.git`, privacy rule) under `~/.cache/tickbrew-verify`
  (`/tmp` is a 3.7 GiB tmpfs; a target dir is ~3 GiB), isolated `CARGO_TARGET_DIR`, offline cargo, shared verify
  method copied in. Pilot: H1. First pilot run printed one line and exited 0: agy has no auto mode on this account
  ("--mode auto is not available for this account; continuing in the default mode", also for Gemini, so
  `boilerplate.sh` was affected too) and the default headless mode cancels on the first unapproved tool. A probe
  showed `--mode accept-edits` with a `--settings` allow-list works, and that `--sandbox` does not confine writes
  (a `bash -c touch` outside the workspace succeeded). Fix: both wrappers use `accept-edits`; the verifier gets
  `tools/agy/verify-settings.json` (cargo, curl, kill, ps and read-only commands; no shell), writes multi-process
  probes as cargo tests in its copies, and `verify.sh` exits 4 when the answer lacks a `## Verdict` line.
- **L21 (2026-12-09, H1 evidence):** writer delivered the three fixes inside the surfaces (`Cargo.lock`
  unchanged), RED shown on the base for the lock test (`serve.lock` missing), the 403 test (`(400, "invalid")`) and
  the EINTR unit test (stopped after 1 of 3 reads). Accepted deviations: an existing test now starts its second
  serve on another runtime dir with `--engine-socket` (the lock now refuses first); the 403 pre-check also refuses
  `grant`/`revoke` from a read-only grantee (owner-only anyway). Orchestrator spot check: `cargo test -p tickbrew
  --test e2e` 8 passed, fmt clean, no stray processes. Commit `b2a97b3` (with contract wording in
  `docs/gateway-api-v0.md`). Verifier (agy Opus) and Neon review running.
- **L22 (2026-12-09, maintainer, verbatim):**

  > Vi ahoira que usaste opus por agy y se comió su cuota limitada de gemini muy rápido, casi bajo al 51%.  Creo que
  > la mejor opción será usarlo como respaldo del ejecutor, escritor sonnet, sugiero usarlo primero antes que el
  > propio de claude para que agote su cuota primero el de gemini, dado que es mas mecánico su uso y no redunda para
  > una revisión de una implementación del mismo modelo pero en otro canal 'agy'.

  Decision: new `tools/agy/write.sh` (default `claude-sonnet-5-5-high`, `write-settings.json` allow-list, writer
  rules from `.claude/agents/tickbrew-writer.md`, exit 4 without a `## Report`) is the primary writer; the
  `tickbrew-writer` sub-agent is the fallback. The independent verifier returns to a Claude Code Sonnet sub-agent.
  The agy Opus pilot on H1 was stopped before it wrote anything (maintainer: its quota was about to run out);
  `tools/agy/verify.sh` and `verify-settings.json` were removed. H1 order changed: Neon fixes first (the binary
  does not build, any verifier would hit it), then the Claude Code verifier on the corrected commit.
- **L23 (2026-12-09, H1 Neon review):** (blocker, confirmed by the orchestrator with `cargo check -p tickbrew --bin
  tickbrew`: E0277) `rustix` lacks the `std` feature, so `std::fs::File` is not `rustix::fd::AsFd` and the binary
  does not build; tests passed only because the dev-dependency `tempfile` unifies `rustix/std`. Lesson: spot checks
  also run `cargo build` (non-test). (major, accepted) `--no-spawn-engine` still locks the runtime dir; lock only when
  `serve` spawns the engine. (minor, accepted) retry `flock` on `EINTR`. (minor, deferred) socket removal race when
  `--engine-socket` points outside the runtime dir into another serve's directory. Pre-existing: `gone()` in e2e
  reads `/proc` (Linux-only).
- **L24 (2026-12-09, H1 correction):** `tools/agy/write.sh` failed over as designed (exit 3, no files touched):
  "5-hour third-party usage limit reached ... Resets in 4h50m40s" (429). Fallback `tickbrew-writer` fixed the
  three accepted L23 findings: rustix `std` feature (RED: E0277/E0599 on `cargo check --bin`), lock only when
  spawning the engine (RED: "serve never reported its address"), `flock` retried on `EINTR` (no deterministic test).
  Deviation accepted: the new test's second serve talks to a stub engine because the real engine accepts one client.
  Orchestrator spot check: `cargo build -p tickbrew` ok, e2e 9 passed, fmt clean, no stray processes.
- **L25 (2026-12-09, H1 close):** Neon re-check of the three L23 findings: all resolved, no regression, NO
  BLOCKERS. Independent verifier (Claude Code Sonnet sub-agent, `git archive` copies under `~/.cache`, live worktree
  clean before and after): all four H1 requirements met, NO BLOCKERS. Evidence: 5 racing runs with exactly one
  winner and the loser exiting 1 in 2 ms without touching the socket, log or engine; `serve.lock` 0600, never
  unlinked, absent from the engine child's fds; restart after `kill -9`; about 25 authorization requests on head and
  base, the only differences being the intended 400 → 403 for a read-only grantee (malformed op, non-JSON, empty
  body, malformed revoke) and the engine receiving exactly one command (alice's valid submit). Orchestrator spot
  check of that claim against the verifier's raw results (head 403, base 400). Verifier scratch (3.0 GiB) removed.
  Advisories: the deferred L23 socket race; a stale `engine.sock` after `kill -9` until the next serve (harmless).
  Verifier probes to add as regression tests (handed to the T4 writer, committed separately from T4):
  `grantee_is_forbidden_before_body_is_parsed_for_every_op` (S4), `engine_child_does_not_inherit_serve_lock` (S7),
  `serve_lock_survives_restart_after_sigkill` (S7).
- **L26 (2026-12-09, T4 launch):** agy quota still spent, so T4 went straight to `tickbrew-writer`. Design
  clarifications given to the writer (architect, within S8): a connection failure before the request is written
  exits 4 (known not forwarded); exit 1 is a transport failure of `read`/`watch`; an exec response reporting the
  order state `unknown` exits 5; a closed stdout pipe ends quietly with 0; `--token` and `https://` are usage errors;
  `--timeout` default longer than the Gateway submit deadline; dependencies preferably already in `Cargo.lock`.
- **L27 (2026-12-09, T4 evidence):** writer delivered `crates/tickbrew/src/client/**` (~540 lines), test helpers
  moved to `tests/common/mod.rs`, `tests/cli.rs` (8 tests) and the three L25 probes in `e2e.rs` (pass on the current
  code, as expected). Dependencies hyper, hyper-util, http-body-util, tokio-tungstenite 0.29, futures-util, uuid: no
  new package in `Cargo.lock`. RED: the 8 CLI tests failed against the stub (implementation written before that run,
  so not strictly test-first). Accepted deviations: `exec submit` polls the order list every 100 ms until the order
  leaves `forwarded`/`received` (a 202 is only `forwarded`; `unknown` comes after the Gateway's 3 s deadline), so
  `--timeout` (default 10 s) covers the whole exec; denied/rejected/refused orders print the order and exit 0 (S8
  gives them no exit code; open question for the maintainer); a client deadline expiring before the TCP connection
  exists exits 4; `--timeout` only on `exec`; `--token-file` wins over `TICKBREW_TOKEN`. Orchestrator spot check:
  `cargo build -p tickbrew` clean, `cargo test -p tickbrew` (unit 1, cli 8, e2e 12) passed, fmt clean, no stray
  processes. Contract: new "CLI" section in `docs/gateway-api-v0.md`. Claude Pro window at ~10%: Neon only, no
  further Claude launch until it resets.
- **L28 (2026-12-09, T4 Neon review):** 1 blocker, 3 major, 5 minor, all accepted for one correction batch:
  (blocker, confirmed in code) `unknown_line` returns 0 on a closed stdout pipe, masking exit 5; (major) invalid
  `--server`/path/token builds fail after connecting and exit 4 instead of 2; (major) a `watch` handshake failure
  after connecting exits 4 instead of 1, and the selected subprotocol is not checked; (major) the new
  `serve_lock_survives_restart_after_sigkill` probe can race the old engine's exit; (minor) empty `--token-file` is
  not "no token", non-`tchar` tokens in the subprotocol; (minor, confirmed) a non-contract 503 on `exec` exits 4
  instead of 5; (minor) non-UTF-8 `--token-file` path; (minor) `--help` panics on a closed pipe; (minor) `/proc`
  probes not gated to Linux. Pre-existing: top-level `--help` panics on a closed pipe (included in the batch).
  Maintainer decision on the open question, verbatim choice: "Nuevo código 6" — exit 6 = denied or rejected
  (authoritative engine or venue outcome). Correction waits for a quota reset (Claude Pro ~10%).
- **L29 (2026-12-10, T4 correction launch):** quotas renewed. `tools/agy/write.sh` ran first and stopped with
  exit 3 and no file touched: "a tool required the \"command\" permission that headless mode cannot prompt for, so
  it was auto-denied" (the agy log does not name the command; likely a compound `cd ... &&` call or `cp`). Fallback
  `tickbrew-writer` launched with the same prompt. `write.sh` hardened: more read-only/helper commands allowed
  (`cp`, `echo`, `pwd`, `sort`, ...) and an explicit rule of one simple command per call, no `cd`, no chaining, and
  RED shown by writing the test first (no `git stash`).
- **L30 (2026-12-10, T4 correction evidence):** `tickbrew-writer` fixed all ten L28 items inside the surfaces
  (`Cargo.toml`/`Cargo.lock` untouched). RED: 8 of the 17 CLI tests failed on the previous code (closed-pipe exit 5,
  pre-connect usage errors, empty token file, 503 mapping, distinct option messages, `--help` broken pipe, exit 6,
  help layout). Not RED: the watch handshake test (those failures already mapped to 1) and the restart probe (timing
  race; 3 green runs). Not exercised: a venue `rejected` order (same code path as `denied`). Note: a repeated
  `command_id` that returns an existing denied order also exits 6. The writer used `git stash` for RED (stash list
  empty afterwards). Orchestrator spot check: `cargo build -p tickbrew` clean, `cargo test -p tickbrew` (unit 1, cli
  17, e2e 12) passed, fmt clean, no stray processes. Contract wording added to the CLI section.
- **L31 (2026-12-10, T4 close):** commit `228db7c`. Neon re-check: all nine L28 findings and the exit-6 rule
  resolved, NO BLOCKERS. New minor findings, not corrected per the one-batch rule (follow-ups): the restart probe's
  `/proc` wait is not gated to Linux; `parse_server` accepts malformed hosts (`[bad]`, control characters) and a
  `+`-prefixed port, so `read`/`exec` exit 4 where `watch` exits 2; the non-UTF-8 `--token-file` test is not
  portable to macOS. Pre-existing: older e2e tests read `/proc` ungated; `tickbrew serve --help` uses `println!`; a
  non-UTF-8 `TICKBREW_TOKEN` is treated as empty.
  S9 build measurement (orchestrator): clean `cargo build --release -p tickbrew` with `CARGO_BUILD_JOBS=2` inside a
  `systemd-run --user --scope`: 217 s, cgroup `memory.peak` 2,202,370,048 B (2.05 GiB), `memory.swap.peak` 21 MiB;
  binary 29.9 MB. Machine state: 1.7 GiB available before the build, other desktop apps running (a ChatGPT app
  ~770 MB RSS), 5.5 GiB of a 16 GiB swap file already used.
- **L32 (2026-12-10, T5 evidence):** `tools/agy/write.sh` worked this time (after `6b8d7fd`: backticks in the
  preamble had been run by bash in the first attempt, which never reached agy). Writer (agy Claude Sonnet) delivered
  `scripts/demo.sh`, `client/playwright.real.config.ts` (two `tickbrew serve` instances, normal with a sawtooth
  quote script and fault `exit-after-receive`, each with a `mkdtemp` runtime dir and command log), `client/e2e-real/`
  (AC3 with WebSocket frame gating so each state is visible, AC4 via an API submit at 99.755, AC5, AC6a/b/c, AC7 CLI
  child process) and `test:real`; 3 runs 5/5. Writer finding: `watch` on the bare `/accounts/SIM-001` is 404
  "only /orders can be watched" for every user; the orchestrator checked that `requirement()` is a pure policy query
  (no module operation runs before authorization), so the invariant holds and AC6a's wording was clarified. Related
  pre-existing follow-up: an unknown account answers 404 before authorization while another user's account answers
  403, which lets a user enumerate account ids. Orchestrator: `chmod +x scripts/demo.sh`, `bash -n` ok; live demo:
  one command, client HTML and `/v0/whoami` (alice) served, a right-click Buy limit 1 @ 100.25 went forwarded →
  submitted → accepted → filled at 100.25 in the browser, stop left no process. `npm run typecheck` ok, `npm run
  test:real` 5 passed (11.1 s). Finding for the correction batch: every `test:real` run leaves a
  `/tmp/tickbrew-real-*` directory (removed by the orchestrator). S9 runtime measurements in
  `docs/measurements-v0.md`: Gateway 3.3 → 4.1 MB PSS, engine 18.4 → 18.9 MB PSS, Chromium tree 431 MB PSS.
- **L33 (2026-12-10, T5 Neon review):** first run cancelled (a denied command; `review.sh` now lists the commands
  the reviewer may run, `9334029`). Rerun: no blockers; 6 major, 4 minor. (major, orchestrator's) the Chromium
  breakdown summed above its tree total (two passes) and lacked the idle sample and the page renderer: re-measured in
  one pass per column (about:blank 500.8 MiB, client idle 549.4 MiB, after an order 541.0 MiB; page renderer ~86-89
  MiB), `700718c`. Accepted for one correction batch: scratch dir leak and reuse of `TICKBREW_REAL_DIR`; fixed ports;
  `openApp` returning before the new user's accounts load (root cause: pre-existing `App.connect()` keeps the
  previous user's state while loading; fixed in the client with a test); submits before the orders `snapshot`;
  missing cleanup on failure and an unbounded wait on the CLI; AC6b marker matched by price only; `demo.sh` ignores
  `CARGO_TARGET_DIR` and prints the wrong CLI server for a custom listen; cwd-relative paths and long socket paths;
  swallowed WebSocket and spawn errors. Out of scope: Windows quoting and `.exe` (the server is Unix-only today).
- **L34 (2026-12-10, T5 correction):** `tools/agy/write.sh` stopped at once with 429 "Third-party quota reached
  ... Resets in 26h32m" (the agy Claude weekly quota), no file touched; fallback `tickbrew-writer` fixed all nine
  items: `globalSetup` spawns both serves without a shell on `127.0.0.1:0`, passes URLs via env, and its teardown
  stops them and removes the `tbr-*` scratch root (nothing created at import or by `--list`); `App.connect()`
  clears the account list and shows `connecting` while loading (RED Vitest `app-connect.test.ts`: "expected
  'connected' not to be 'connected'"); `ordersReady` waits for the orders snapshot before submits; a `Scope` with
  try/finally cleans contexts, CLI children and bob's grant; `cliExit` bounded at 5 s; markers and lines matched by
  `command_id`; `demo.sh` honours `CARGO_TARGET_DIR` and prints `TICKBREW_SERVER`; paths from `import.meta.dirname`;
  WebSocket and spawn errors surface. Orchestrator spot check: `bash -n` ok, typecheck ok, Vitest 51 passed,
  `test:real` 5 passed, no scratch dir and no `tickbrew` process left.
- **L35 (2026-12-10, T5 close; walking skeleton complete):** commit `87214a6`. Neon re-check: all nine L33 findings
  resolved, NO BLOCKERS. New minor findings (follow-ups): `global-setup.ts` may match a `listening on` line split
  across stdout chunks; startup-failure races (`exit` before `stderr` drains; a timed-out child not awaited before
  removing the scratch root); a `runCli` spawn error is not surfaced by `cliExit`.
  Consolidated follow-ups for the next feature: (L23) socket-removal race with an `--engine-socket` in another
  serve's runtime dir; (L31) `parse_server` accepts malformed hosts and `+`-prefixed ports, ungated `/proc` probes,
  non-portable non-UTF-8 token-file test, `serve --help` `println!`, non-UTF-8 `TICKBREW_TOKEN` treated as empty;
  (L32) account-id enumeration through 404 vs 403 before authorization; (L35) the three test-infrastructure items
  above; Windows support (server is Unix-only); agy harness: the denied command in L29 was never identified.
  Acceptance: AC1 (live demo, `scripts/demo.sh`), AC2 (one gesture, one command), AC3-AC7 and AC9 (`npm run
  test:real`, Rust e2e and CLI suites), AC8 (`docs/measurements-v0.md`). Push and pull request remain the
  maintainer's decision; the branch exceeds the ~400-line slice, so the `ask-on-risk` strategy asks for a chain
  strategy when publishing.
- **L36 (2026-12-10, publication):** maintainer chose "Tramos del historial por tarea" and "Stacked a main", and,
  verbatim: "Antes de subir, hay que reorganizar github remote, tickbrew/tickbrew debe volverse
  tickbrew/tickbrew-legacy y nuestro nuevo desarrollo debe convertirse en tickbrew/tickbrew"; "Privado"; "Sí,
  archivarlo". Done: the old repository was renamed to `tickbrew/tickbrew-legacy` and archived (local
  `../tickbrew-legacy` origin updated); a new private `tickbrew/tickbrew` holds `main` (`060e549`) and six stacked
  pull requests, each ending at the commit that closes its task: #1 `ws/01-harness` (`38dd0a7`, T0), #2
  `ws/02-engine` (`46c68f8`, T1), #3 `ws/03-gateway-client` (`a159c3a`, T2+T3), #4 `ws/04-hardening` (`1f409e1`,
  H1), #5 `ws/05-cli` (`fdbf1ba`, T4), #6 `ws/06-demo` (T5 and this entry). Over-budget slices (#2, #3, #5, #6)
  carry their rationale in the body; no labels were created. Merge in order with merge commits so the cited hashes
  survive; merging is the maintainer's decision.
