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

See [VISION.md](VISION.md) for the product principles and direction.

## Status

Early development. The current build runs a local simulation with synthetic data: a minimal web client submits an
order through the Gateway to a NautilusTrader sandbox and shows the engine's order state. Live broker access is not
available yet; the first broker adapter under evaluation is cTrader
([evaluation](docs/ctrader-adapter-eval.md), work in progress).

The server is Rust, built and tested on Linux (Fedora Asahi, ARM64) first:

```sh
CARGO_BUILD_JOBS=2 cargo build --release -p tickbrew
./target/release/tickbrew serve        # Gateway on 127.0.0.1:7600
```

Design contracts live in [`docs/`](docs/).

## License

- Code and documentation: **AGPL-3.0-only** ([LICENSE](LICENSE)).
- Logo and branding artwork: **CC BY-SA 4.0** ([statement](assets/branding/README.md),
  [full text](LICENSES/CC-BY-SA-4.0.txt)).

## Acknowledgements

- **[NautilusTrader](https://nautilustrader.io/)** (LGPL-3.0): the trading engine behind every order, execution,
  position and risk check.
- **[Vela](https://www.npmjs.com/package/@luxalgo/vela)** by LuxAlgo (Apache-2.0): the chart core of the client.
