//! `snout-pheme-connect`: with no argument the supervisor of every connector in `PHEME_CONNECTORS`,
//! which hands them over and runs again as `--supervise` without that variable or `PHEME_API_TOKEN`
//! (`--feed` carries them across); with `--child <id>` one connector, its spec and token read from
//! STDIN.

use std::future::Future;

use pheme::connect::{child, supervisor};
use tracing_subscriber::EnvFilter;

fn main() {
	tracing_subscriber::fmt()
		.json()
		.with_writer(std::io::stderr)
		.with_env_filter(
			EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
		)
		.init();
	let args: Vec<String> = std::env::args().skip(1).collect();
	// The hand-over execs, so it runs before any runtime has threads.
	let result = match args.first().map(String::as_str) {
		None => supervisor::hand_over(),
		Some("--feed") => supervisor::feed(),
		Some("--supervise") => runtime(supervisor::run()),
		Some("--child") => runtime(child::run(args.get(1).map(String::as_str))),
		Some(other) => Err(format!(
			"unknown argument {other}; run with no argument, or --child <id>"
		)),
	};
	if let Err(e) = result {
		tracing::error!(error = %e, "snout-pheme-connect");
		std::process::exit(1);
	}
}

fn runtime(work: impl Future<Output = Result<(), String>>) -> Result<(), String> {
	tokio::runtime::Builder::new_multi_thread()
		.enable_all()
		.build()
		.map_err(|e| format!("starting the runtime: {e}"))?
		.block_on(work)
}
