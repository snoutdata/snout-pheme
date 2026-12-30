//! Pheme started from a settings file (`snout-pheme <settings.json>`), beside a database the internet cannot reach: no
//! core and no stored log. The file names a source and a destination, by the connectors' own kinds and settings, and what
//! it does not name is off.
//!
//! This is the one place a private address is allowed, for the source in the file alone. `address.rs` is not changed and
//! has no switch: what is started from the environment, as in a Cloud pod, never makes a `Private`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;
use tokio::signal::unix::{SignalKind, signal};

use crate::api_types::ConnectorSpec;
use crate::connect::mysql::MySqlSource;
use crate::connect::mysql::check::Checked;
use crate::connect::place::{SCHEMA, Target};

const CHECK_WITHIN: Duration = Duration::from_secs(600);

/// The settings file. No password in it: each is a file of its own.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
	/// The source's name in the destination: the same name goes on from the same place.
	pub name: String,
	pub source: Source,
	pub destination: Destination,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Source {
	MySql(MySql),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Destination {
	Cluster(Cluster),
}

/// The `mysql` connector's settings and secret. It has no `tls`: always on here.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MySql {
	pub host: String,
	#[serde(default = "mysql_port")]
	pub port: u16,
	pub database: String,
	pub tables: Vec<String>,
	/// Of this program alone among everything that reads the server's binlog.
	pub server_id: u32,
	/// For the second reader, which copies tables added later until they join the others. Without it, one is made from `server_id`.
	#[serde(default)]
	pub added_server_id: Option<u32>,
	/// `stop` (the default) or `null`.
	#[serde(default = "zero_dates")]
	pub zero_dates: String,
	/// By table, the columns to leave out: `{"users": ["password"]}`.
	#[serde(default)]
	pub skip_columns: BTreeMap<String, Vec<String>>,
	pub username: String,
	pub password_file: PathBuf,
	/// The authority that signed MySQL's certificate, as PEM; without it, the public ones.
	#[serde(default)]
	pub ca_file: Option<PathBuf>,
}

fn zero_dates() -> String {
	"stop".to_string()
}

fn mysql_port() -> u16 {
	3306
}

/// The `cluster` connector's settings and secret.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
	/// `postgres://<ref>.db.snoutdata.com:5432/<ref>`, without a login.
	pub target_url_public: String,
	/// MySQL database to schema there; one not listed keeps its name.
	#[serde(default)]
	pub schema_map: BTreeMap<String, String>,
	pub username: String,
	pub password_file: PathBuf,
}

impl Settings {
	pub fn read(path: &Path) -> Result<Settings, String> {
		let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
		Settings::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
	}

	pub fn parse(text: &str) -> Result<Settings, String> {
		let s: Settings = serde_json::from_str(text).map_err(|e| e.to_string())?;
		let (Source::MySql(mysql), Destination::Cluster(cluster)) = (&s.source, &s.destination);
		if s.name.trim().is_empty() {
			return Err("name is empty".to_string());
		}
		if mysql.tables.is_empty() {
			return Err("source.tables is empty: name the tables to copy".to_string());
		}
		if mysql.server_id == 0 {
			return Err(
				"source.server_id must be a number above 0 that no other reader of this MySQL uses"
					.to_string(),
			);
		}
		if mysql
			.added_server_id
			.is_some_and(|id| id == 0 || id == mysql.server_id)
		{
			return Err(
				"source.added_server_id must be a number above 0 that no other reader of this MySQL uses, source.server_id among them"
					.to_string(),
			);
		}
		let schema = cluster
			.schema_map
			.get(&mysql.database)
			.unwrap_or(&mysql.database);
		if schema == SCHEMA {
			return Err(format!(
				"the tables would go to the schema {SCHEMA}, where Pheme keeps its place: name another one in destination.schema_map"
			));
		}
		Ok(s)
	}
}

/// Copy, then follow, for good. Only a setting that cannot work comes back.
pub async fn run(settings: Settings) -> Result<(), String> {
	let source = source_of(settings)?;
	let target = source.target();
	let mut term = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
	tokio::select! {
		() = source.run() => {}
		_ = term.recv() => {}
		_ = tokio::signal::ctrl_c() => {}
	}
	// Whatever it was writing is cut off, as by a kill, and its connections with it.
	if let Some(target) = target
		&& let Err(e) = target.let_go().await
	{
		tracing::warn!(error = %e, "stopped without letting go of its place: the next start waits up to a minute for it");
	}
	Ok(())
}

/// Everything in the way of that, on both sides. Nothing is copied or changed.
pub async fn check(settings: Settings) -> Result<Checked, String> {
	let mut source = source_of(settings)?;
	tokio::time::timeout(CHECK_WITHIN, source.check())
		.await
		.map_err(|_| "the check did not end in 10 minutes".to_string())?
}

fn source_of(settings: Settings) -> Result<MySqlSource, String> {
	let (Source::MySql(mysql), Destination::Cluster(cluster)) =
		(&settings.source, &settings.destination);
	let ca = match &mysql.ca_file {
		Some(path) => Some(std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?),
		None => None,
	};
	let target = Target::new(
		&settings.name,
		&cluster.target_url_public,
		&cluster.username,
		&password(&cluster.password_file)?,
		cluster.schema_map.clone(),
	)?;
	let spec: ConnectorSpec = serde_json::from_value(json!({
		"id": settings.name, "kind": "mysql", "role": "source", "pipeline": settings.name,
		"settings": { "host": mysql.host, "port": mysql.port, "database": mysql.database, "tables": mysql.tables,
			"server_id": mysql.server_id, "added_server_id": mysql.added_server_id, "zero_dates": mysql.zero_dates, "skip_columns": mysql.skip_columns },
		"secret": { "username": mysql.username, "password": password(&mysql.password_file)? },
	}))
	.map_err(|e| e.to_string())?;
	MySqlSource::from_file(&spec, target, Private::of(mysql), ca)
}

/// A password from its file, without the line's end.
pub fn password(path: &Path) -> Result<String, String> {
	let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
	let password = text.trim_end_matches(['\n', '\r']).to_string();
	if password.is_empty() {
		return Err(format!("{} is empty", path.display()));
	}
	Ok(password)
}

/// The one MySQL the settings file names, wherever it is: its host and port and no other.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Private {
	host: String,
	port: u16,
}

impl Private {
	pub fn of(mysql: &MySql) -> Private {
		Private {
			host: mysql.host.clone(),
			port: mysql.port,
		}
	}

	/// The address of that host and port; any other is refused, private or not.
	pub async fn resolve(&self, host: &str, port: u16) -> Result<SocketAddr, String> {
		if host != self.host || port != self.port {
			return Err(format!(
				"{host}:{port} is not the MySQL in the settings ({}:{})",
				self.host, self.port
			));
		}
		let all: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
			.await
			.map_err(|e| format!("resolving {host}: {e}"))?
			.collect();
		// A name may have an address nobody answers at (IPv6 in a network without it): the first that does.
		for addr in &all {
			let dialled = tokio::net::TcpStream::connect(addr);
			if let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(5), dialled).await {
				return Ok(*addr);
			}
		}
		all.first()
			.copied()
			.ok_or_else(|| format!("{host} resolves to no address"))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const GOOD: &str = r#"{"name":"shop",
		"source":{"kind":"mysql","host":"127.0.0.1","port":3307,"database":"shop","tables":["orders"],
			"server_id":77,"username":"pheme","password_file":"/run/m"},
		"destination":{"kind":"cluster","target_url_public":"postgres://x.db.snoutdata.com:5432/x",
			"schema_map":{"shop":"public"},"username":"copy","password_file":"/run/p"}}"#;

	#[test]
	fn settings_say_what_is_wrong() {
		let Source::MySql(mysql) = Settings::parse(GOOD).unwrap().source;
		assert_eq!(mysql.port, 3307);
		// A word it does not know is an error, a check switched off among them.
		let bad = |from: &str, to: &str| Settings::parse(&GOOD.replace(from, to)).unwrap_err();
		assert!(bad(r#""server_id":77"#, r#""server_id":77,"tls":"disable""#).contains("tls"));
		assert!(bad(r#"["orders"]"#, "[]").contains("source.tables is empty"));
		assert!(bad(r#""server_id":77"#, r#""server_id":0"#).contains("server_id"));
		assert!(bad("password_file", "password").contains("password_file"));
		assert!(bad(r#""kind":"mysql""#, r#""kind":"oracle""#).contains("expected `mysql`"));
		assert!(bad(r#""kind":"cluster""#, r#""kind":"webhook""#).contains("expected `cluster`"));
		assert!(bad(r#""destination""#, r#""destinations""#).contains("destination"));
	}

	#[test]
	fn the_tables_never_go_where_the_place_is_kept() {
		for (from, to) in [
			(r#"{"shop":"public"}"#, r#"{"shop":"pheme"}"#),
			(r#""database":"shop""#, r#""database":"pheme""#),
		] {
			let said = Settings::parse(&GOOD.replace(from, to)).unwrap_err();
			assert!(said.contains("the schema pheme"), "{said}");
		}
		// The core's own schema is another one.
		assert_ne!(SCHEMA, "snout_pheme");
	}

	/// The private address is the settings file's alone, and only for the host and port in it.
	#[tokio::test]
	async fn one_private_address() {
		let Source::MySql(mysql) = Settings::parse(GOOD).unwrap().source;
		let only = Private::of(&mysql);
		assert!(only.resolve("127.0.0.1", 3307).await.is_ok());
		assert!(only.resolve("127.0.0.1", 3306).await.is_err());
		assert!(only.resolve("127.0.0.2", 3307).await.is_err());
		assert!(only.resolve("8.8.8.8", 3307).await.is_err());
	}
}
