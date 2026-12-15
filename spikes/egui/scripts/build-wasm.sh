#!/usr/bin/env bash
# Builds the egui spike for the browser into spikes/egui/target/wasm-dist (index.html, tickbrew-egui.js and
# tickbrew-egui_bg.wasm). Needs the wasm32-unknown-unknown rust-std and a `wasm-bindgen` CLI whose version is the
# `wasm-bindgen` of Cargo.lock. Serve the directory with the Gateway: `--static-dir <this directory>`.
set -euo pipefail
cd "$(dirname "$0")/.."

dist=target/wasm-dist
CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}" cargo build --release --target wasm32-unknown-unknown -p tickbrew-egui
rm -rf "$dist"
mkdir -p "$dist"
wasm-bindgen --target web --no-typescript --out-dir "$dist" \
  target/wasm32-unknown-unknown/release/tickbrew-egui.wasm
cp tickbrew-egui/web/index.html "$dist/index.html"
ls -l "$dist"
