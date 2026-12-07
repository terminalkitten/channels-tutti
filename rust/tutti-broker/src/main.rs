use clap::Parser;
use tutti_broker::config::Config;

fn main() -> std::process::ExitCode {
    let config = Config::parse();
    // ponytail: no server yet, Phase 1 adds listeners.
    eprintln!("tutti-broker: server not implemented yet (Phase 1). Config: {config:?}");
    std::process::ExitCode::FAILURE
}
