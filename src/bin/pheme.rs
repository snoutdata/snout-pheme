//! snout-pheme: the one program of its image. How it is started says what it is.
//!
//! With no argument, what the environment says, as in a Cloud pod:
//!
//! - `PHEME_PROCESS=core` (or unset): the core, everything read from the environment;
//! - `PHEME_PROCESS=connect`: the supervisor of every connector in `PHEME_CONNECTORS`, each a process of its own.
//!   It hands them over and runs again as `--supervise` without that variable or `PHEME_API_TOKEN` (`--feed`
//!   carries them across); `--child <id>` is one connector, its spec and token read from STDIN.
//!
//! With one:
//!
//! - `snout-pheme <settings.json>`: the source and the destination in the file, with no core and no stored log
//!   (`connect/settings.rs`); of the environment only `PHEME_LOG` is read;
//! - `snout-pheme check <settings.json>`: everything that would stop that copy, on both sides, in one list on stdout.
//!   Nothing is copied or changed. It ends with 0 when the copy can start, 1 when not, 2 when it could not look;
//! - `snout-pheme write-credentials`: the host's refresher, the S3 credentials JSON on stdin,
//!   written whole to `PHEME_AWS_CREDENTIALS_FILE` (the image has no shell to do it with).

use std::future::Future;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use pheme::connect::settings::{self, Settings};
use pheme::connect::{child, supervisor};

fn credentials_file() -> PathBuf {
	PathBuf::from(
		std::env::var("PHEME_AWS_CREDENTIALS_FILE")
			.unwrap_or_else(|_| "/run/pheme/aws.json".into()),
	)
}

/// Credentials, with `leftOut` beside them or not, or `leftOut` alone (the connectors' file when none of a project's
/// SQS connectors may be given a session): connector ids to why.
fn written_shape(text: &str) -> Result<(), String> {
	let value: serde_json::Value =
		serde_json::from_str(text).map_err(|e| format!("not credentials: {e}"))?;
	let left_out = match value.get("leftOut") {
		None => true,
		Some(l) => l
			.as_object()
			.is_some_and(|m| m.values().all(serde_json::Value::is_string)),
	};
	if !left_out {
		return Err("not credentials: leftOut is not connector ids to text".into());
	}
	let only_left_out = value
		.as_object()
		.is_some_and(|m| m.len() == 1 && m.contains_key("leftOut"));
	if only_left_out {
		return Ok(());
	}
	serde_json::from_value::<pheme::sigv4::Credentials>(value)
		.map(|_| ())
		.map_err(|e| format!("not credentials: {e}"))
}

/// Read the JSON, check it is the credentials' shape, write it beside the file and rename it over,
/// readable by this user only.
fn write_credentials() -> Result<(), String> {
	let mut text = String::new();
	std::io::stdin()
		.read_to_string(&mut text)
		.map_err(|e| format!("reading stdin: {e}"))?;
	written_shape(&text)?;
	let path = credentials_file();
	let tmp = path.with_extension("json.tmp");
	{
		use std::io::Write;
		let mut file = std::fs::OpenOptions::new()
			.write(true)
			.create(true)
			.truncate(true)
			.mode(0o600)
			.open(&tmp)
			.map_err(|e| format!("{}: {e}", tmp.display()))?;
		file.write_all(text.as_bytes())
			.map_err(|e| format!("{}: {e}", tmp.display()))?;
	}
	std::fs::rename(&tmp, &path).map_err(|e| format!("{}: {e}", path.display()))
}

fn main() {
	let args: Vec<String> = std::env::args_os()
		.skip(1)
		.map(|a| a.to_string_lossy().into_owned())
		.collect();
	let connectors = std::env::var("PHEME_PROCESS").as_deref() == Ok("connect");
	match args.first().map(String::as_str) {
		// The hand-over execs, so it runs before any runtime has threads.
		None if connectors => connect(supervisor::hand_over),
		None => run("PHEME_LOG", core()),
		Some("--feed") => connect(supervisor::feed),
		Some("--supervise") => run("RUST_LOG", or_exit(supervisor::run())),
		Some("--child") => {
			let id = args.get(1).map(String::as_str);
			run("RUST_LOG", or_exit(child::run(id)));
		}
		Some("write-credentials") => {
			if let Err(e) = write_credentials() {
				eprintln!("{e}");
				std::process::exit(1);
			}
		}
		Some("check") => match args.get(1) {
			Some(file) => run("PHEME_LOG", check(Path::new(file))),
			None => {
				eprintln!("check what? Give the settings file: snout-pheme check <settings.json>");
				std::process::exit(2);
			}
		},
		Some(other) if other.starts_with('-') => {
			eprintln!("unknown argument {other}; run with a settings file, or with none");
			std::process::exit(2);
		}
		Some(file) => run("PHEME_LOG", from_file(Path::new(file))),
	}
}

/// The log on stderr, as the variable `filter` says: `PHEME_LOG`, and `RUST_LOG` for the connectors.
fn log(filter: &str) {
	tracing_subscriber::fmt()
		.with_env_filter(
			tracing_subscriber::EnvFilter::try_from_env(filter).unwrap_or_else(|_| "info".into()),
		)
		.json()
		.with_writer(std::io::stderr)
		.init();
}

fn run(filter: &str, work: impl Future<Output = ()>) {
	log(filter);
	match tokio::runtime::Runtime::new() {
		Ok(runtime) => runtime.block_on(work),
		Err(e) => failed(&format!("starting the runtime: {e}"), 1),
	}
}

fn failed(why: &str, code: i32) -> ! {
	tracing::error!("{why}");
	std::process::exit(code);
}

fn connect(work: fn() -> Result<(), String>) {
	log("RUST_LOG");
	if let Err(e) = work() {
		failed(&e, 1);
	}
}

async fn or_exit(work: impl Future<Output = Result<(), String>>) {
	if let Err(e) = work.await {
		failed(&e, 1);
	}
}

async fn from_file(path: &Path) {
	let result = match Settings::read(path) {
		Ok(settings) => settings::run(settings).await,
		Err(e) => Err(e),
	};
	if let Err(e) = result {
		failed(&e, 2);
	}
}

async fn check(path: &Path) {
	let checked = match Settings::read(path) {
		Ok(settings) => settings::check(settings).await,
		Err(e) => Err(e),
	};
	match checked {
		Ok(checked) => {
			print!("{}", checked.text());
			std::process::exit(i32::from(!checked.passed()));
		}
		Err(e) => {
			println!("Could not check: {e}");
			std::process::exit(2);
		}
	}
}

async fn core() {
	let config = match pheme::config::CoreConfig::from_env() {
		Ok(c) => c,
		Err(e) => failed(&e, 2),
	};
	if let Err(e) = pheme::run::run(config).await {
		failed(&e.to_string(), 1);
	}
}

#[cfg(test)]
mod tests {
	use super::written_shape;

	#[test]
	fn takes_credentials_with_or_without_left_out_and_left_out_alone() {
		assert!(written_shape(r#"{"accessKeyId":"A","secretAccessKey":"S"}"#).is_ok());
		assert!(
			written_shape(r#"{"accessKeyId":"A","secretAccessKey":"S","leftOut":{"c1":"why"}}"#)
				.is_ok()
		);
		assert!(written_shape(r#"{"leftOut":{"c1":"why"}}"#).is_ok());
		assert!(written_shape(r#"{}"#).is_err());
		assert!(written_shape(r#"{"leftOut":{"c1":1}}"#).is_err());
		assert!(written_shape(r#"{"accessKeyId":"A"}"#).is_err());
		assert!(written_shape("not json").is_err());
	}
}
