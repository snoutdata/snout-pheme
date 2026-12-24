//! snout-pheme. One image runs both services, so this binary is its entrypoint:
//!
//! - `PHEME_PROCESS=core` (or unset): the core, everything read from the environment;
//! - `PHEME_PROCESS=connect`: the connectors' supervisor (`snout-pheme-connect`, beside this binary);
//! - `snout-pheme write-credentials`: the host agent's refresher, the S3 credentials JSON on stdin,
//!   written whole to `PHEME_AWS_CREDENTIALS_FILE` (the image has no shell to do it with).

use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;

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
	if std::env::args().nth(1).as_deref() == Some("write-credentials") {
		if let Err(e) = write_credentials() {
			eprintln!("{e}");
			std::process::exit(1);
		}
		return;
	}
	if std::env::var("PHEME_PROCESS").as_deref() == Ok("connect") {
		let connect = std::env::current_exe()
			.ok()
			.and_then(|p| p.parent().map(|d| d.join("snout-pheme-connect")))
			.unwrap_or_else(|| PathBuf::from("/snout-pheme-connect"));
		let e = std::process::Command::new(&connect).exec();
		eprintln!("starting {}: {e}", connect.display());
		std::process::exit(1);
	}
	core();
}

#[tokio::main]
async fn core() {
	tracing_subscriber::fmt()
		.with_env_filter(
			tracing_subscriber::EnvFilter::try_from_env("PHEME_LOG")
				.unwrap_or_else(|_| "info".into()),
		)
		.json()
		.with_writer(std::io::stderr)
		.init();
	let config = match pheme::config::CoreConfig::from_env() {
		Ok(c) => c,
		Err(e) => {
			tracing::error!("{e}");
			std::process::exit(2);
		}
	};
	if let Err(e) = pheme::run::run(config).await {
		tracing::error!("{e}");
		std::process::exit(1);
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
