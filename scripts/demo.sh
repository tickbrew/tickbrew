#!/usr/bin/env bash
# TickBrew walking-skeleton demo (AC1): one command starts the engine, the Gateway and the web client.
#
#   scripts/demo.sh
#
# Builds the client (client/dist) and the `tickbrew` release binary (reusing an up-to-date build), then runs
# `tickbrew serve`, which supervises the simulation engine and serves the client from the same origin.
# Ctrl-C (or SIGTERM) stops the Gateway and its engine. Nothing is installed outside this repository.
#
# Optional: TICKBREW_DEMO_LISTEN=<host:port> (default 127.0.0.1:7600), CARGO_BUILD_JOBS (default 2),
# CARGO_TARGET_DIR (where the release binary is built and looked up).

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
listen="${TICKBREW_DEMO_LISTEN:-127.0.0.1:7600}"
bin="${CARGO_TARGET_DIR:-$root/target}/release/tickbrew"

need() {
  command -v "$1" >/dev/null 2>&1 || { echo "demo: '$1' is required but was not found in PATH" >&2; exit 1; }
}
need npm
need cargo

echo "demo: building the client (client/dist)"
cd "$root/client"
if [ ! -d node_modules ]; then
  echo "demo: client/node_modules is missing, running npm ci"
  npm ci
fi
npm run build

echo "demo: building tickbrew (release, CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2}; an up-to-date build is reused)"
cd "$root"
CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}" cargo build --release -p tickbrew

cat <<EOF

TickBrew demo (simulated orders on a synthetic instrument, SYN)

  Open:   http://${listen}/
  Users:  alice  token dev-alice   (owns account SIM-001)
          bob    token dev-bob     (owns account SIM-002)
          Pick the user in the page header. Right-click the chart to place a limit order.
  CLI:    TICKBREW_SERVER=http://${listen} TICKBREW_TOKEN=dev-alice '${bin}' watch adapter:/sim/TickBrew/sim/SIM-001/orders
  Names:  accounts live under adapter:/sim/TickBrew/sim/<account>; find them with
          TICKBREW_SERVER=http://${listen} TICKBREW_TOKEN=dev-alice '${bin}' read 'search:?kind=account'
  Stop:   press Ctrl-C (stops the Gateway and its engine)

EOF

# exec: the Gateway becomes this process, so Ctrl-C and SIGTERM reach it directly and no wrapper is left behind.
exec "$bin" serve --listen "$listen" --static-dir "$root/client/dist"
