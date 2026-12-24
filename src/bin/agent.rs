//! `snout-pheme-agent <settings.json>`: copies a MySQL the internet cannot reach into a SnoutData project, from
//! inside the network it is in. It listens on nothing.

use std::path::Path;

use pheme::connect::agent::{Settings, run};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
	tracing_subscriber::fmt()
		.json()
		.with_writer(std::io::stderr)
		.with_env_filter(
			EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
		)
		.init();
	let result = match std::env::args().nth(1) {
		Some(path) => match Settings::read(Path::new(&path)) {
			Ok(settings) => run(settings).await,
			Err(e) => Err(e),
		},
		None => Err("usage: snout-pheme-agent <settings.json>".to_string()),
	};
	if let Err(e) = result {
		tracing::error!(error = %e, "snout-pheme-agent");
		std::process::exit(2);
	}
}
