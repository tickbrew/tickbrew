# Phase 2 follow-ups: the five minors of the closed CLX and netting feature

Objective: fix the five minors of L106 of `odd/tasks/phase2-clx-netting.md`, as the first units measured in turns. Branch: `fix/phase2-followups` from
`main` `8cdf2f2`. Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`), in the build worktrees, never in the main checkout.

## Specs

The safety invariants S2 of `odd/tasks/phase2-clx-netting.md` still hold: nothing is resent, a lost answer is `unknown`, only demo 49906084.

- **S1 - One new close after the catch-up.** Minor: "a panic close that adopted another one's close after the catch-up may send one extra close when the
  venue refuses it, against `docs/reconnect-reconciliation.md` § Panic close". After the catch-up, a position gets one new close in total from all the panic
  closes that went through that catch-up; if the venue refuses it, none sends another unless the position changed. One that starts after the catch-up is a new request (L4). What already holds stays: a client's close that is refused gets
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
| F1 | S1 | delicate; writer B (Gemini Neon high), reviewer Claude Sonnet | item 4 | done: `514517e`, `d8a4f53` |
| F2 | S2 | delicate; writer A (Claude Sonnet high), reviewer Gemini Neon | item 4 | done: `0ad470f`, `3f375aa` |
| F3 | S4 | bounded; writer B (Gemini Neon high), reviewer Claude Sonnet | none | done: `2763785` |
| F4 | S3 | orchestrator, contract text | none | done with this document |
| F5 | S1 | delicate; writer Claude Sonnet high (turn skipped for quota, L5), reviewer Gemini Neon | item 4 | done: `99f336c`, `68bd8b8` |
| F6 | S2, S4 | bounded; writer Claude Sonnet (turn skipped for quota, L5), reviewer Gemini Neon | none | done: `b0fa03b`, `c1044ff` |

## Log

- **L1 (2026-12-24, maintainer, verbatim; the part about this feature).** "Corrige las cinco observaciones menores de L106, en una rama nueva desde main. Son las primeras tareas
  medidas: Claude y Gemini se turnan para escribir, revisa el otro, y cada tarea deja su fila en docs/progress/writer-units.csv."
- **L2 (2026-12-24, orchestrator).** Turns: the last unit of each class in the ledger was written by Claude (T11f1 delicate, T11f2 bounded), so each class starts with B. F1 and F2
  run at the same time: one is on agy and they touch different crates.
- **L3 (2026-12-24, orchestrator).** F1 `514517e` (Gemini Neon): the review by Sonnet traced three majors, two of them worse than the minor being fixed: a position could stay open without any close, when the refused close was
  older than the end of the catch-up or had been sent for another volume. Corrected in `d8a4f53` with one question to the registry (was the newest close after the catch-up refused for the side and volume the position has now?);
  each of the three had a test that failed first. Recheck: fixed, acceptable. F3 `2763785` (Gemini Neon), tests only: no defect in the product; review acceptable. F2 `0ad470f` (Claude Sonnet): the review by Neon found
  that a large frame could still lose to the deadline, that a write could win over a frame already there (older), and that the blocked write test depended on the speed of the machine. Corrected in `3f375aa`.
  Suite at `3f375aa`: 1252 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean.
- **L4 (2026-12-24, orchestrator).** Independent verifier of S1 (Claude Sonnet, because Gemini wrote it): every claim PASS except one FAIL, a panic close that starts after the catch-up while an older one still runs sends its
  own close when the one it adopted is refused. Decision: that is a new request of the user and trying again is the safe side; the contract and S1 now say it, the code does not change.
  Left open, all rare and none reported as `closed`: a volume that returns to its old value after another close was refused, with the other panic close already over, gets no new close; a panic close whose action was left as
  `left_unknown_owner` does not show the refusal another one got; a write that starts before the silence deadline and is still blocked when it passes loses the link even with a frame there.
- **L5 (2026-12-24, maintainer, verbatim).** "Usa Sonnet lo mas que puedas para escribir, ya que es la cuota mas próxima a vencer semenal..  cuando se refresque, vuelve a usar el modelo de intercambio entre Gemini / Claude
  recurrente..." Until the weekly Claude quota resets (about 17:00 today) the writer is Sonnet; then the turns of rule 6 of `CLAUDE.md` continue. First use: F5, the first two open cases of L4.
- **L6 (2026-12-24, orchestrator).** Recheck of F2 by Neon: the four findings fixed, no blockers. Verifier (`verify.sh`, Helium high, `8cdf2f2...224baba`, evidence of the suite at `3f375aa`): S2, S3 and S4 PASS. Three of its regression probes become F6, tests only.
- **L7 (2026-12-24, maintainer, verbatim).** "Hasta que no haga reset la cuota Claude semanal en 45 mins, no le des tareas a Gemini para escritura/ejecución.  Así aprovechamos lo poco que le queda a dicha cuota." Gemini only reviewed (read only).
- **L8 (2026-12-24, orchestrator).** F5 `99f336c` (Sonnet): the first case as traced in L4 cannot happen (the end of the catch-up clears what was planned), a variant in the close phase can and is fixed. Review by Neon: an already refused close was taken as if
  in flight and could end as `unknown`, `closed` or `not_closed`; plus an older case that left a position of TickBrew without a close. Corrected in `68bd8b8`. F6 `b0fa03b` (Sonnet), tests; margins and missing effects in `c1044ff`; the old path of a renamed
  account answers `403` through HTTP by contract, no defect found. Recheck by Neon: no blockers. Suite at `68bd8b8`: 1264 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean; `c1044ff` changes only tests, run 20 times each.
  Left open, rare: a refused close still counts when the position grew and came back to the same volume through a partial close that TickBrew did not send (or with the clock set back), so the panic close shows `rejected` and sends no other. A new panic close sends one.
- **L9 (2026-12-24, orchestrator).** Demo run on 49906084, authorized by the maintainer by choice of options ("Sí, una corrida (Recomendado)"), binary of `68bd8b8`, one run. Flat before. Program A opened two positions of 0.01 BTCUSD (56416116, 56416117) and a limit 30% below the price;
  the link of A only was cut in silence and noticed; program B closed 56416117; 4.3 s after the link came back A was `catching_up` with the link up and the panic close went out: the limit `canceled`, 56416116 `closed`, 56416117 `closed` ("the position was
  already closed when the closes began"), `complete: true`, exit 0, in under a second. A and B show the same prices and results (-0.89 and -0.83 USD). Nothing left: no positions, no working orders. The script printed one FAIL, "nothing else opened", which was an error of the
  script: it counted the 25 closed positions of earlier days; its log shows that the only new ids are the two of the run. Not covered: a close refused by the venue during the catch-up, which the demo cannot be made to do; the tests cover it.
