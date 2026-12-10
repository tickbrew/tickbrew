# TickBrew Vision

## Purpose

TickBrew is a modular financial workspace for self-directed retail traders. It starts with chart-based trading and grows into a workspace for execution, research, and review. Users control their installation, data, settings, and connections.

## Product principles

- **Trade from the chart.** Users can create and manage orders in the context of the chart and see authoritative order and execution state beside prices and market data. Chart interactions express user intent. NautilusTrader owns operational orders, executions, positions, and risk. The Gateway is the shared boundary through which clients reach server capabilities.
- **Support local and remote clients.** Users can run a client and a server on the same machine or deploy them separately. A multi-user server scopes access to each user's authorized accounts and resources. Administration of an installation and authority to trade are separate permissions.
- **Make capabilities programmable.** Graphical and programmatic clients use the same server-side operations and permission boundaries. Commands should expose structured output that users can compose with pipes and other tools. Plan 9 namespaces and Redox schemes are references for addressing resources. Resource naming and transport remain design choices.
- **Show positions as each source reports them, and the true breakeven.** For the selected account, the chart can show the broker's raw position report (isolated positions by id on hedging accounts, one line on netting accounts and on futures routes such as CME), TickBrew's own record of the same positions, or both, as configured. This applies to every connector that reports positions by id, not only cTrader. TickBrew keeps its own internal virtual portfolio per account as a ledger to cross-check what each connector reports; the NautilusTrader portfolio used in simulation is the first candidate for it. A campaign opens with the first position on an instrument and closes only when no position on it remains open; adding to or partially closing positions does not end it, and the trader or algorithm decides when it ends. The campaign breakeven is the price at which the campaign's real portfolio PnL is zero: realized PnL of the partial closes plus unrealized PnL of the positions still open, with or without commissions (reported by the broker or modeled by the engine), labeled by source. Its scope is a setting: the campaign, or a trading session cut at a daily boundary. A breakeven that counts only the positions still open misleads a discretionary trader who scales in and then takes partials.
- **Prefer Rust where it fits.** Rust is the default consideration for new core components. Components can use other languages when integration, maintainability, or proven libraries justify it. Target Linux, macOS, and Windows across ARM64 and x86_64 progressively. Fedora Asahi ARM64 is the initial development environment.

## First demonstrable outcome

In a local simulation with synthetic data, a user can submit one order from a minimal graphical client. The order goes through the Gateway to NautilusTrader. The client displays the resulting simulated order state from the engine. The demo distinguishes submission, acceptance, and execution and shows when the outcome cannot be established.

The architect will propose the smallest useful chart interaction and user/account scoping check for this workflow. Live order routing, external broker access, production multi-user administration, and desktop packaging are outside the first demonstration.

## Preferences and open decisions

- **Client and charting.** Vela Charts is the preferred candidate. TickBrew owns the integration that turns chart gestures into trading intents and displays authoritative order state. Evaluate Tauri with Vela alongside a native Rust interface based on chart interaction, responsiveness, memory use on the reference machine, and portability.
- **Broker adapters.** Evaluate cTrader as the first candidate for custom Rust data and execution adapters for NautilusTrader. Consider Ironbeam later for US futures. Interactive Brokers is an existing NautilusTrader integration.
- **Scripting.** Evaluate PineTS and OpenScript when the product needs user-authored indicators, strategies, or automation.

## Future directions

Copy trading: an execution on one chart is replicated on selected accounts, on the same instrument or, as a setting, on another one; on another instrument, limit orders become market orders because the exact price does not carry over. It is designed together with the campaign breakeven and the internal portfolio.

Extend the trading workspace with a journal, portfolio management, tax estimation, prop firm simulation, and optional agent assistance. The product remains usable by people without a connected AI agent. Core trading, visual projections, and derived analytical or accounting views preserve their distinct sources and authority.
