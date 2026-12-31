# TickBrew

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/branding/tickbrew-horizontal-colour-dark-surface.svg">
  <img src="assets/branding/tickbrew-horizontal-colour-light-surface.svg" alt="TickBrew" width="420">
</picture>

**A free and open-source, chart-first trading workspace for self-directed traders, with NautilusTrader as its trading
engine.**

TickBrew is being built so that traders create and manage orders from the chart and see authoritative order, execution
and position state beside prices. Users control their installation, data, settings and broker connections, and run client and
server on one machine or apart. Every order, execution, position and risk check belongs to
[NautilusTrader](https://nautilustrader.io/); TickBrew adds the Gateway, the permission boundary and the user
interface. Prices are exact decimals, timestamps keep their nanoseconds, and an outcome that cannot be established
stays visible as unknown instead of being guessed.

Every capability is a named resource in the Gateway's namespace, reached with three operations (`read`, `watch`,
`exec`) under one permission model. The graphical client, the `tickbrew` CLI, scripts and the user's own AI agents all use
the same operations and rights, so what a chart shows can also be read and watched as structured data.

See [VISION.md](VISION.md) for the product principles and direction.

## Status

Early development, not ready for real money. The server and the command line work today; the graphical client is the
next large piece.

**What works**

- **Simulation.** Market, limit, stop and stop-limit orders, partial fills, cancel, modify and position close, through
  the Gateway to a NautilusTrader simulated venue with synthetic quotes.
- **cTrader, demo accounts only.** A cTrader Open API adapter for NautilusTrader, written in Rust: live quotes (every
  tick, with the venue and receive timestamps), balance, orders and positions, and the order path (submit, modify,
  cancel and close). It refuses live accounts.
- **Order custody.** An order rests at the venue, or is held by NautilusTrader's `OrderEmulator` in the engine, and says
  which. With a cache database (Valkey), held orders survive an engine restart.
- **Command line.** `tickbrew read`, `watch` and `exec` reach every resource with structured JSON output and exit codes
  that tell refused, rejected and unknown outcomes apart.

**In progress**

- **Panic close (CLX):** one operation that cancels every working order and closes every open position of an account.
- **Netting over hedging:** one virtual position over the several positions a hedging broker reports.

**Next: the client.** It will be native Rust on [egui-charts](https://github.com/userFRM/egui-charts), on Linux, macOS and
Windows, and in the browser through WebAssembly. A first native window with chart, watchlist, positions, orders, account
and the panic close is being built in `crates/tickbrew-client`; it follows a read-only spike that ran natively and in
the browser ([report](docs/egui-spike-report.md), [code](https://github.com/tickbrew/tickbrew/tree/37f788d/spikes/egui)).
We shared the results with its author and offered TickBrew as a test bed
([discussion](https://github.com/userFRM/egui-charts/discussions/4996)). The web client in `client/` is a retired
prototype and will not be developed further.

## Try it

The server is Rust, built and tested first on Linux (Fedora Asahi, ARM64).

```sh
CARGO_BUILD_JOBS=2 cargo build --release -p tickbrew
./target/release/tickbrew serve        # Gateway on 127.0.0.1:7600, simulated accounts, no broker
```

To keep the server running across crashes without resending orders, run `./target/release/tickbrew guard` instead of
`serve` directly. systemd can take the place of the guard; in the container example the guard is the first process
(see [Gateway recovery](docs/gateway-recovery.md)).

In another terminal, as the built-in development user:

```sh
export TICKBREW_TOKEN=dev-alice
account=adapter:/sim/TickBrew/sim/SIM-001

./target/release/tickbrew exec "$account/orders" \
  '{"op":"submit","instrument":"cfd/SYN","side":"buy","order_type":"market","quantity":"1"}'
./target/release/tickbrew read "$account/positions"
./target/release/tickbrew watch "$account/orders"
```

### Agents on a running client

A client started with `tickbrew-client --control` can be read and driven by an agent, with the `r`, `w` and `x` rights
you give it module by module (Linux and other Unix systems; [contract](docs/client-control.md)). Nothing is granted by
default.

```sh
export TICKBREW_AGENT_TOKEN=$(./target/release/tickbrew control agent add helper)   # the token is shown only once
./target/release/tickbrew control grant helper session r--
./target/release/tickbrew control read client:/session
./target/release/tickbrew control watch client:/session
./target/release/tickbrew control revoke helper
```

`tickbrew control exec PATH JSON` sends an operation; `exec PATH -` sends one per line of stdin on one connection, which
the panic close needs (`open`, then `confirm` with the value of its answer, to `client:/clx`). `agent list` shows who has which rights, and `--help` on each
command says the rest. `x` on `clx`, which confirms the panic close, also needs the client to run with `--control-clx`.

Design contracts live in [`docs/`](docs/): the [Gateway API](docs/gateway-api-v1.md), the
[namespace](docs/namespace-v2.md) and the [engine protocol](docs/protocol-v1.md). The state of every capability is in
[`docs/progress/features.csv`](docs/progress/features.csv).

## License

- Code and documentation: **AGPL-3.0-only** ([LICENSE](LICENSE)).
- Logo and branding artwork: **CC BY-SA 4.0** ([statement](assets/branding/README.md),
  [full text](LICENSES/CC-BY-SA-4.0.txt)).

## Acknowledgements

- **[NautilusTrader](https://nautilustrader.io/)** (LGPL-3.0): the trading engine behind every order, execution,
  position and risk check.
- **[egui-charts](https://github.com/userFRM/egui-charts)** by userFRM (MIT OR Apache-2.0): the charting library chosen
  for the TickBrew client, built on [egui](https://github.com/emilk/egui).
