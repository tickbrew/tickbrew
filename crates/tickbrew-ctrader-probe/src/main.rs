use std::path::PathBuf;
use std::time::Duration;

use ctrader_probe::{Options, ProbeError, config, run, validate_url};

const HELP: &str = "\
ctrader-probe: probe the cTrader Open API with a DEMO account (JSON lines on stdout, diagnostics on stderr)

USAGE: ctrader-probe [OPTIONS]

OPTIONS:
  --config <PATH>     credentials file (default ~/.config/tickbrew/ctrader-demo.toml); must be mode 600
                      with environment = \"demo\", client_id, client_secret, access_token, refresh_token
  --account <ID>      ctidTraderAccountId to use; without it the demo accounts are listed and the probe exits
  --symbol <NAME>     symbol to load and watch (default EURUSD)
  --seconds <N>       seconds of spots to record (default 60)
  --trade             place one minimum-volume LIMIT order far from the market, amend it, cancel it
                      (demo only; never a market order)
  --stops-beyond-market
                      measure cTrader's answers to stops already beyond the market: new STOP orders, an
                      amended STOP order and an amended position stop loss (demo only; opens and closes one
                      minimum-volume position with a market order; never on a live account). Runs after --trade
  --hedging-volume    measure how cTrader treats volume on a hedged position: a same-side market order carrying
                      the position id of an open position (added, new position or rejected) and a partial
                      close by volume (demo only; opens and closes minimum-volume positions, plus at most one
                      double-minimum position; never on a live account). Runs after --trade and --stops-beyond-market
  --label-check       measure what cTrader does with the order label: which label a position keeps after a
                      same-side add and a partial close, and whether a resting limit order carries it (demo only;
                      only on an account with no positions and no orders; opens minimum-volume positions one
                      case at a time and one limit order 30% below the bid, and closes or cancels them). Runs last
  --timeout <SECS>    per-request and connect timeout; a request without a response is reported as unknown (default 10)
  --url <WS-URL>      WebSocket endpoint (default wss://demo.ctraderapi.com:5035). Only wss://demo.ctraderapi.com[:port]
                      and loopback test servers ws://127.0.0.1:<port> / ws://[::1]:<port> are accepted
  -h, --help          print this help

Live accounts are listed as refused and never authenticated. Requests are never resent.
Exit codes: 0 ok, 1 error, 2 usage, 3 token invalidated (refresh it), 4 some outcome stayed unknown.
";

fn usage(msg: &str) -> ! {
    eprintln!("ctrader-probe: {msg}\n\n{HELP}");
    std::process::exit(2);
}

fn main() {
    let mut opts = Options::default();
    let mut path: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut val = |n: &str| {
            args.next()
                .unwrap_or_else(|| usage(&format!("{n} needs a value")))
        };
        match a.as_str() {
            "-h" | "--help" => {
                print!("{HELP}");
                return;
            }
            "--config" => path = Some(val("--config").into()),
            "--account" => {
                opts.account = Some(
                    val("--account")
                        .parse()
                        .unwrap_or_else(|_| usage("--account must be an integer")),
                )
            }
            "--symbol" => opts.symbol = val("--symbol"),
            "--seconds" => {
                opts.spot_window = Duration::from_secs(
                    val("--seconds")
                        .parse()
                        .unwrap_or_else(|_| usage("--seconds must be an integer")),
                )
            }
            "--timeout" => {
                opts.timeout = Duration::from_secs(
                    val("--timeout")
                        .parse()
                        .unwrap_or_else(|_| usage("--timeout must be an integer")),
                )
            }
            "--url" => opts.url = val("--url"),
            "--trade" => opts.trade = true,
            "--stops-beyond-market" => opts.stops_beyond_market = true,
            "--hedging-volume" => opts.hedging_volume = true,
            "--label-check" => opts.label_check = true,
            other => usage(&format!("unknown argument {other}")),
        }
    }
    if let Err(e) = validate_url(&opts.url) {
        usage(&e.to_string());
    }
    let path = path.unwrap_or_else(|| {
        let home =
            std::env::var_os("HOME").unwrap_or_else(|| usage("HOME is not set; pass --config"));
        PathBuf::from(home).join(".config/tickbrew/ctrader-demo.toml")
    });
    let code = match go(&opts, &path) {
        Ok(0) => 0,
        Ok(n) => {
            eprintln!("ctrader-probe: {n} request(s) with unknown outcome; nothing was resent");
            4
        }
        Err(e) => {
            eprintln!("ctrader-probe: {e}");
            e.exit_code()
        }
    };
    std::process::exit(code);
}

fn go(opts: &Options, path: &std::path::Path) -> Result<usize, ProbeError> {
    let creds = config::load(path)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| ProbeError::Connect(e.to_string()))?;
    let mut out = std::io::stdout();
    rt.block_on(run(opts, &creds, &mut out)).map(|s| s.unknown)
}
