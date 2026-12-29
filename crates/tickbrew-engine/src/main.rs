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
    let (result, _lock) = tickbrew_engine::run(args).await;
    let code = match result {
        Ok(code) => code,
        Err(e) => {
            eprintln!("tickbrew-engine: {e:#}");
            1
        }
    };
    // `_lock` stays in scope across `exit`, so the settings-file lock is released only by the OS on process exit.
    std::process::exit(code);
}
