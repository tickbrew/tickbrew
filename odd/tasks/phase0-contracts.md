# Phase 0: tickbrew-client-core contract and progress inventory

Objective: fix the base contract of `tickbrew-client-core` (workspace document, namespace address, rights, transport
lanes, custody states) and start a format-checked capability inventory. Branch: `feat/phase0-contracts` from `main`
`229f8da`. Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`).

## Specs

- **S1 — Origin and scope.** VISION.md § Next phases, phase 0. Maintainer request, verbatim (L1): "(T1) el contrato
  de tickbrew-client-core en docs/: documento de workspace versionado y listo para docking (ids de instancias de
  vista, grupos de enlace por instrumento, serializable y expuesto como recurso del Gateway), su dirección en el
  namespace, permisos read/execute, los dos carriles de transporte (datos de mercado agrupados por frame; eventos de
  órdenes, ejecuciones y custodia sin descartes ni reenvíos) y los estados de custodia (venue, Local, Local inactiva,
  Pending, Unknown)". Not in scope, verbatim: "Sin sitio web, badges, despliegue a Pages ni capturas." This is a
  contract only: no crate, storage or Gateway code in this feature (phase 2 implements it).
- **S2 — Workspace document: layout plus live views.** Versioned (schema version and a revision), docking-ready:
  every view instance has a stable id, views join link groups by instrument, the whole document serializes to JSON
  and is a Gateway resource. Maintainer choice (L3), verbatim: "Una rama: layout + vistas vivas". The maintainer's
  model (L2), verbatim: "Aquí conviene hacer una distinción entre que un workspace es solamente el orden o "layout"
  que se da entre los módulos de interface para usuario en TickBrew y/o, que un workspace sea un objeto
  estrictamente ligado a un usuario, lo que este desplega en vivo y este se pueda exportar como video, acceso reomoto
  tipo RCP, o screenshots para compartir, etc... Creo que "workspace" obtiene estos dos atributos a la vez, sus
  "settings" pueden ser globales y compartidas para ser usadas por cada usuario cada cual con su dominio propio y la
  otra el dominio propiio del usuario haciendo uso de dicho workspace queriendo otorgar permisos de solo lectura o
  acceso remoto a otro usuario." The layout carries no account binding; live views bind to instruments of the
  owner's accounts.
- **S3 — Namespace address.** Maintainer choice (L2), verbatim: "workspaces:/<usuario>/<workspace>", with the note:
  "Aunue la lógica cabe perfecto en settings:, tu recomendación me suena lógica toda vez que los workspaces pueden
  ser objetos compartidos que por su peculiaridad, pueden generar mayor o menor popularidad entre usuarios." Layout
  at `workspaces:/<user>/<workspace>/layout`, live views at `workspaces:/<user>/<workspace>/views/<id>`. Publishing a
  layout to every user is reserved for later.
- **S4 — Rights.** Maintainer choice (L2), verbatim: "read y execute (solo el documento)": `read` reads and watches,
  `execute` changes the document and never grants trading rights. Maintainer choice (L3), verbatim: "El grant no da
  datos de cuentas", with the note: "El sistema de permisos de los usuarios debe ser coherente, como sugerencia bajo
  tu análisis TickBrew puede mandar un warning message (pop-up) donde pida la consesión de ciertos derechos. Otra
  opción que podemos definir es que mostrar datos delicados como Numeros de cuenta, montos PnL dinerable en divisa $,
  capacidad de compara y valor de portafolio sean escondidos o suplantados en el cliente remoto, video compartido o
  screenshot exportado con un texto que defina que el usuario decidió no mostrar cada campo seleccionado. (mas
  settings pero mas control al usuario)". Masking is a display preference, not an authorization boundary;
  confidentiality comes only from grants.
- **S5 — Concurrent edits.** Maintainer choice (L3), verbatim: "Ops en orden + revisión al reemplazar": small live
  operations applied in server order, each raising the revision and reaching every watcher; replacing the whole
  document or layout requires the base revision, else `409` `conflict`.
- **S6 — Two transport lanes.** Market data conflated per frame; order, execution and custody events delivered
  without drops and never resent automatically (S1 wording). Consistent with `docs/namespace-v2.md` § Data streams
  (raw by default, explicit `conflate_ms`, `1013` `lagged`) and `docs/gateway-api-v1.md` (snapshot then updates).
- **S7 — Custody states.** venue, Local, Local inactive, Pending, Unknown (S1 wording; VISION § Client decision,
  "Order custody is visible"). Behaviors that phase 1 must verify on demo 49906084 stay marked as open, not assumed.
- **S8 — Progress inventory.** Maintainer request, verbatim (L1): "(T2) el inventario docs/progress/features.csv con
  columnas area, group, feature, status, spec, source, issues; estados verified, unverified, incomplete y missing
  (verified solo si yo lo probé como usuario al cerrar una feature y quedó en el Log, o con veredicto por S# de un
  verificador independiente; los checks del orquestador o de los escritores solo llegan a unverified); filas de las
  fases 1 y 2 sembradas como missing". Maintainer choice (L2), verbatim: "Sí, con estado según el Log": delivered
  capabilities are rows too, each `verified` only with the evidence above, else `unverified`.
- **S9 — Format test.** Verbatim (L1): "un test de Rust dentro de cargo test que valide solo el formato (columnas,
  estados, filas únicas y ordenadas, rutas de source existentes, filas missing sin source; nunca porcentajes)".
  Format details fixed by the orchestrator: header exactly `area,group,feature,status,spec,source,issues`; no quoting,
  so no field contains `,` or `"`; several values in one field are separated by `;`; rows sorted and unique by
  (`area`, `group`, `feature`), byte order; `source` paths are repository-relative and must exist. No new dependency.
- **S10 — Ownership rule.** Verbatim (L1): "una regla en CLAUDE.md: el orquestador actualiza las filas al cerrar cada
  tarea y los escritores no tocan el archivo."

## Tasks

| ID | Specs | Route | Status | Commit |
| --- | --- | --- | --- | --- |
| T1 | S1-S7 | orchestrator (design contract, CLAUDE.md role chain); Neon cross review (protocol); Risk: none (new contract, nothing consumes it yet) | done (Neon: 3 blockers fixed, recheck NO BLOCKERS) | `33fb00a`, `48de7e4`, close commit |
| T2a | S8, S10 | orchestrator (inventory rows and CLAUDE.md are orchestrator artifacts; S10 forbids writers); scout maps delivered capabilities | done (Neon recheck FIXED) | `fce7f67`, `48de7e4` |
| T2b | S9 | writer: `tools/agy/write.sh` first (quota spent, exit 3, no diff), then `tickbrew-writer` (CLAUDE.md rules 3 and 6); Risk: none (new standalone test file, no shared code changed) | done (RED/GREEN by `tickbrew-writer`; Neon recheck FIXED) | `fce7f67`, `48de7e4` |

Route evidence: T1 and T2a are orchestrator artifacts by the role chain. T2b is one small unit (one test file);
no writer parallelism reason, it goes to a writer only because CLAUDE.md rule 3 says so. Forecast: about 550 authored
changed lines (T1 about 300, T2a about 80, T2b about 170): above 400, the delivery strategy applies when the
maintainer asks to publish.

## Log

- **L1 (2026-12-16, maintainer, verbatim).** "Tarea: empieza la Fase 0. Crea su documento de feature en odd/tasks/
  (rama nueva desde main) con dos tareas: (T1) el contrato de tickbrew-client-core en docs/: documento de workspace
  versionado y listo para docking (ids de instancias de vista, grupos de enlace por instrumento, serializable y
  expuesto como recurso del Gateway), su dirección en el namespace, permisos read/execute, los dos carriles de
  transporte (datos de mercado agrupados por frame; eventos de órdenes, ejecuciones y custodia sin descartes ni
  reenvíos) y los estados de custodia (venue, Local, Local inactiva, Pending, Unknown); (T2) el inventario
  docs/progress/features.csv con columnas area, group, feature, status, spec, source, issues; estados verified,
  unverified, incomplete y missing (verified solo si yo lo probé como usuario al cerrar una feature y quedó en el Log,
  o con veredicto por S# de un verificador independiente; los checks del orquestador o de los escritores solo llegan
  a unverified); filas de las fases 1 y 2 sembradas como missing; un test de Rust dentro de cargo test que valide solo
  el formato (columnas, estados, filas únicas y ordenadas, rutas de source existentes, filas missing sin source; nunca
  porcentajes); y una regla en CLAUDE.md: el orquestador actualiza las filas al cerrar cada tarea y los escritores no
  tocan el archivo. Sin sitio web, badges, despliegue a Pages ni capturas. El código va al escritor
  (tools/agy/write.sh primero, tickbrew-writer de respaldo) y los mapeos de rutas al scout. Si algo del contrato es
  una decisión de producto, pregúntame con AskUserQuestion y tu recomendación primero. Después de la Fase 0 sigue la
  Fase 1 (bloqueante): verificar en la demo 49906084 el OrderEmulator de nautilus-live 0.69 con el adaptador de
  cTrader, qué pasa con las órdenes emuladas si se caen los datos o el enlace con el broker, la respuesta de cTrader
  a stops más allá del mercado, si un stop emulado ya cruzado se libera de inmediato y la base de datos del cache del
  engine."
- **L2 (2026-12-16, AskUserQuestion, verbatim).** Address: "workspaces:/<usuario>/<workspace>" (note quoted in S3).
  Rights: "read y execute (solo el documento)" (note quoted in S2). Concurrency: "Analiza mis comentarios de la
  pregunta 1 y 2, creo que definirian esta respuesta con el scope mas claro." Inventory: "Sí, con estado según el
  Log".
- **L3 (2026-12-16, AskUserQuestion after the orchestrator's analysis of L2, verbatim).** Model: "Una rama: layout +
  vistas vivas". Account data: "El grant no da datos de cuentas" (note quoted in S4). Concurrency: "Ops en orden +
  revisión al reemplazar".
- **L4 (orchestrator).** Branch created. Scout launched to map delivered capabilities and their Log evidence for
  T2a (raw output in `/var/tmp/tickbrew-phase0/`, untrusted).
- **L5 (orchestrator).** Scout inventory (`/var/tmp/tickbrew-phase0/scout-inventory.md`, untrusted) spot-checked
  against the Logs: verifier verdicts in `gateway-v1.md` L30 ("S1-S12 met ... NO BLOCKERS"), `raw-ticks.md` ("S2-S6
  PASS, no blocker"), `lag-followups.md` and `conflated-cadence.md` ("S1, S2, S3 PASS"), `ctrader-adapter.md` ("S5
  PASS"), `ctrader-probe.md` ("S1-S4 pass"); maintainer tests in `ctrader-adapter.md` ("Listo, ya funciona") and
  `egui-spike.md` ("listo, conecté y se ve el gráfico de EURUSD."). Superseded capabilities (Gateway v0, v1 paths)
  are not rows. egui-spike frame stats stay `unverified`: "Basta con reposo" is a scope decision, not a test.
  Inventory: 61 rows (25 verified, 9 unverified, 27 missing).
- **L6 (T2b).** `tools/agy/write.sh` exit 3: agy Claude quota spent (resets in about 43 h), no diff left. Relaunched
  on `tickbrew-writer`: RED observed (9 rule tests failed against a stub), GREEN 11 passed; `cargo fmt --all --check`
  ok; clippy not installed (unavailable, not run). Diff inside the declared surface. Orchestrator spot check:
  `cargo test -p tickbrew --test progress_inventory` 11 passed. Accepted nit: a file without a final newline reports
  only that error.
- **L7 (T1, T2a).** Contract written (`docs/client-core-contract.md`); one orchestrator correction before commit:
  `live.bindings` keyed by link group only, unlinked views bind in `live.views.<id>.instrument`. CLAUDE.md §
  Progress inventory added. RDD off (global); `gentle-ai review assess` on `229f8da..fce7f67`: medium, review not due
  (`under_budget`). Neon cross review launched on `229f8da` (output `/var/tmp/tickbrew-phase0/review-neon.md`).
- **L8 (Neon review of `229f8da..fce7f67`, raw output `/var/tmp/tickbrew-phase0/review-neon.md`, untrusted).**
  3 blockers, 5 major, 2 minor; all checked against the sources and accepted, fixed in one batch: (1) redaction per
  reader at send time on every snapshot and update, bindings written only by `bind`, `403` alike for unknown and
  foreign accounts; (2) grants only on the workspace (`read`, `execute`) and on `.../layout` (`read`), others `400`
  `grant_not_supported`, filtered `layout_update` and `view_update` schemas; (3) `delete` removes the subtree's
  grants and closes watches (`deleted`, `4404`); (4) the owner is never redacted, grantees cannot bind to accounts
  the owner cannot read; (5) op table, exec responses, `409` body with `revision`, `from` only `.../layout` and `403`
  alike; (6) `conflate_ms` and last-value conflation on `quotes` only, close-code table (`1013`, `4410`, `4403`,
  `4404`); (7) custody (`venue`/`local`/`local_inactive`, field `custody`, absent = `venue`) split from the Pending
  and Unknown command overlay; (8) egui-spike rows `native chart and search`, `read-only broker overlay`, `wasm
  browser transport` to `unverified` (maintainer tests at L14-L30 preceded the L36 fix batch; the close had only the
  orchestrator's Playwright check, L37); (9) spec anchors corrected (`walking-skeleton.md#S2`, `#S1`,
  `conflated-cadence.md#S2`, `ctrader-probe.md#S3;#S4`); (10) `tickbrew-writer` rejects `\`, `.`, prefix, root and
  parent components in `source` (RED: `.` accepted by the old check; GREEN 11 passed). Inventory: 61 rows (22
  verified, 12 unverified, 27 missing).
- **L9 (Neon recheck, `/var/tmp/tickbrew-phase0/review-neon-recheck.md`).** 9 of 10 FIXED, NO BLOCKERS. Still open:
  (7) the Pending overlay omitted in-flight states; second and last correction: order `state` `forwarded`,
  `received`, `pending_update`, `pending_cancel`, or a command `forwarded`, `received`, `pending` (checked against
  `docs/gateway-api-v1.md` command states). Minor (4) clarified: only `bind` among `apply` ops writes instruments; an
  owner `replace` with non-canonical bindings is `400` `invalid` and may keep a not-yet-connected account's binding.
  Accepted nit, not fixed: `Path::components()` normalizes interior `.` (`crates/./x` passes rule 6); such a path
  stays inside the repository and the file is orchestrator-owned.
- **L10 (close).** Checks: `cargo test -p tickbrew --test progress_inventory` 11 passed; `cargo fmt --all --check`
  ok; clippy unavailable (Fedora `clippy` package not installed; maintainer authorized installing it, needs
  `sudo dnf install clippy`). No maintainer user test applies: the deliverables are a design contract and a
  format-checked file. Inventory rows for this feature: `infra,progress,inventory format check` `unverified`.
  Next: maintainer decides push and PR; then phase 1.
- **L11 (2026-12-16, after the PR).** The maintainer installed clippy (`clippy-1.100.0-1.fc45`, the CI toolchain
  version). `cargo clippy --workspace --all-targets`: no warning in `crates/tickbrew/tests/progress_inventory.rs`;
  baseline of 19 pre-existing warnings in 11 files, no errors (`-D warnings` stops at `tickbrew-proto`
  `manual implementation of .is_multiple_of()`). Cleaning them and adding clippy to CI is a separate decision.
- **L12 (2026-12-16, follow-up, maintainer choice verbatim).** "Limpiar y agregar a la CI": `tickbrew-writer` fixed
  the 19 baseline warnings without behavior changes (four `large_enum_variant` kept with `#[expect]` and a reason)
  and CI runs `cargo clippy --workspace --all-targets --locked -- -D warnings`; 501 tests passed, clippy clean.
  Branch `chore/clippy`. Risk: item 5 (CI), checked by the PR's CI run.
