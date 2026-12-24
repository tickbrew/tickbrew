# Phase 2 follow-ups: the five minors of the closed CLX and netting feature

Objective: fix the five minors of L106 of `odd/tasks/phase2-clx-netting.md`, as the first units measured in turns. Branch: `fix/phase2-followups` from
`main` `8cdf2f2`. Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`), in the build worktrees, never in the main checkout.

## Specs

The safety invariants S2 of `odd/tasks/phase2-clx-netting.md` still hold: nothing is resent, a lost answer is `unknown`, only demo 49906084.

- **S1 - One new close after the catch-up.** Minor: "a panic close that adopted another one's close after the catch-up may send one extra close when the
  venue refuses it, against `docs/reconnect-reconciliation.md` § Panic close". After the catch-up, a position gets one new close in total from all the panic
  closes that run at once; if the venue refuses it, none sends another unless the position changed. What already holds stays: a client's close that is refused gets
  one close from the panic close; a close sent before the end of the catch-up and refused after it gets one new close.
- **S2 - Silence and blocked writes.** Minor: "the write deadline of the silence probe counts from the last frame, and no test covers a blocked write".
  The deadline stays (counting from the write would double the time to notice a dead link); the contract now says so. A frame already there when the time
  passes wins over the deadline. A test covers a blocked write.
- **S3 - The order id tag.** Minor: "the order id tag has 24 bits, so \"never share\" means a chance of about 6 in 100 million for two starts on one day".
  The contract states the chance; the format of the ids, which are persisted, does not change.
- **S4 - `<account>/link` through the CLI and after a rename.** Minor: "no test reads `<account>/link` through the CLI, nor after a rename". Tests only,
  unless they find a defect.

## Tasks

| Task | Specs | Class, route and turn | Risk | Status |
| --- | --- | --- | --- | --- |
| F1 | S1 | delicate; writer B (Gemini Neon high), reviewer Claude Sonnet | item 4 | in progress |
| F2 | S2 | delicate; writer A (Claude Sonnet high), reviewer Gemini Neon | item 4 | in progress |
| F3 | S4 | bounded; writer B (Gemini Neon high), reviewer Claude Sonnet | none | pending |
| F4 | S3 | orchestrator, contract text | none | done with this document |

## Log

- **L1 (2026-12-24, maintainer, verbatim; the part about this feature).** "Corrige las cinco observaciones menores de L106, en una rama nueva desde main. Son las primeras tareas
  medidas: Claude y Gemini se turnan para escribir, revisa el otro, y cada tarea deja su fila en docs/progress/writer-units.csv."
- **L2 (2026-12-24, orchestrator).** Turns: the last unit of each class in the ledger was written by Claude (T11f1 delicate, T11f2 bounded), so each class starts with B. F1 and F2
  run at the same time: one is on agy and they touch different crates.
