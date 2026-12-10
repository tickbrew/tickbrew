//! Compiles the vendored cTrader Open API protos with `protox` (pure Rust, no system `protoc`)
//! and generates Rust messages with `prost-build`.

const PROTOS: [&str; 4] = [
    "OpenApiCommonModelMessages.proto",
    "OpenApiCommonMessages.proto",
    "OpenApiModelMessages.proto",
    "OpenApiMessages.proto",
];

fn main() {
    println!("cargo:rerun-if-changed=proto");
    let fds = protox::compile(PROTOS, ["proto"]).expect("compile cTrader protos");
    prost_build::Config::new()
        .compile_fds(fds)
        .expect("generate Rust from cTrader descriptors");
}
