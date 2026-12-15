# TickBrew

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/branding/tickbrew-horizontal-colour-dark-surface.svg">
  <img src="assets/branding/tickbrew-horizontal-colour-light-surface.svg" alt="TickBrew" width="420">
</picture>

**A free and open-source, chart-first trading workspace for self-directed traders, with NautilusTrader as its trading
engine.**

TickBrew lets traders create and manage orders from the chart and see authoritative order, execution and position
state beside prices. Users control their installation, data, settings and broker connections, and run client and
server on one machine or apart. Every order, execution, position and risk check belongs to
[NautilusTrader](https://nautilustrader.io/); TickBrew adds the Gateway, the permission boundary and the user
interface. Prices are exact decimals, timestamps keep their nanoseconds, and an outcome that cannot be established
stays visible as unknown instead of being guessed.

Every capability is a named resource in the Gateway's namespace, reached with three operations (`read`, `watch`,
`exec`) under one permission model. The web client, the `tickbrew` CLI, scripts and the user's own AI agents all use
the same operations and rights, so what a chart shows can also be read and watched as structured data.

See [VISION.md](VISION.md) for the product principles and direction.

## Status

Early development. What works today:

- **Simulation.** The web client places an order from the chart through the Gateway to a NautilusTrader sandbox
  and shows the engine's order, execution and position state, with synthetic data.
- **cTrader, read-only, demo accounts only.** A cTrader Open API adapter for NautilusTrader streams live quotes
  (every tick, with the venue and receive timestamps) and the account's balance, orders and positions. It refuses
  live accounts and every request that would change trading state; order routing to brokers is not available yet.
- **Clients.** The web client is built on Vela. A spike evaluated [egui-charts](https://github.com/userFRM/egui-charts)
  as a native and WebAssembly client over the same Gateway API ([report](docs/egui-spike-report.md),
  [`spikes/egui`](spikes/egui)).

The server is Rust, built and tested on Linux (Fedora Asahi, ARM64) first. One command builds the web client and
the server and runs the simulation demo:

```sh
scripts/demo.sh                        # Gateway and web client on http://127.0.0.1:7600
```

Or build and run the server alone:

```sh
CARGO_BUILD_JOBS=2 cargo build --release -p tickbrew
./target/release/tickbrew serve        # Gateway on 127.0.0.1:7600
```

Design contracts live in [`docs/`](docs/): the [Gateway API](docs/gateway-api-v1.md), the
[namespace](docs/namespace-v2.md) and the [engine protocol](docs/protocol-v1.md).

## License

- Code and documentation: **AGPL-3.0-only** ([LICENSE](LICENSE)).
- Logo and branding artwork: **CC BY-SA 4.0** ([statement](assets/branding/README.md),
  [full text](LICENSES/CC-BY-SA-4.0.txt)).

## Acknowledgements

- **[egui-charts](https://github.com/userFRM/egui-charts)** by userFRM (MIT OR Apache-2.0): the chart widget of the
  native and WebAssembly client spike, built on [egui](https://github.com/emilk/egui).
- **[NautilusTrader](https://nautilustrader.io/)** (LGPL-3.0): the trading engine behind every order, execution,
  position and risk check.
- **[Vela](https://www.npmjs.com/package/@luxalgo/vela)** by LuxAlgo (Apache-2.0): the chart core of the web client.
