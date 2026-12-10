use tickbrew_engine::args::{Args, USAGE};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = match Args::parse(std::env::args_os().skip(1)) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("tickbrew-engine: {e}\n{USAGE}");
            std::process::exit(2);
        }
    };
    let code = match tickbrew_engine::run(args).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("tickbrew-engine: {e:#}");
            1
        }
    };
    std::process::exit(code);
}
