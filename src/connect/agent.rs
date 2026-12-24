//! `snout-pheme-agent`, the program that runs in the customer's own network:
//! it reads a MySQL there and writes into the project through its
//! public address. Its settings file, and the one place a private address is allowed.
//!
//! `address.rs` is not changed and has no switch: the pod's programs never make a `Private`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;

use crate::api_types::ConnectorSpec;
use crate::connect::mysql::MySqlSource;
use crate::connect::place::Target;

/// The settings file. No password in it: each is a file of its own.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
	/// The source's name in the project: the same name goes on from the same place.
	pub name: String,
	pub mysql: MySql,
	pub project: Project,
}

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
	pub username: String,
	pub password_file: PathBuf,
	/// `stop` (the default) or `null`, as the source's own setting.
	#[serde(default = "zero_dates")]
	pub zero_dates: String,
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

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
	/// `postgres://<ref>.db.snoutdata.com:5432/<ref>`, without a login.
	pub url: String,
	pub username: String,
	pub password_file: PathBuf,
	/// MySQL database to schema here; one not listed keeps its name.
	#[serde(default)]
	pub schema_map: BTreeMap<String, String>,
}

impl Settings {
	pub fn read(path: &Path) -> Result<Settings, String> {
		let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
		Settings::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
	}

	pub fn parse(text: &str) -> Result<Settings, String> {
		let s: Settings = serde_json::from_str(text).map_err(|e| e.to_string())?;
		if s.name.trim().is_empty() {
			return Err("name is empty".to_string());
		}
		if s.mysql.tables.is_empty() {
			return Err("mysql.tables is empty: name the tables to copy".to_string());
		}
		if s.mysql.server_id == 0 {
			return Err(
				"mysql.server_id must be a number above 0 that no other reader of this MySQL uses"
					.to_string(),
			);
		}
		Ok(s)
	}
}

/// Copy, then follow, for good. Only a setting that cannot work comes back.
pub async fn run(settings: Settings) -> Result<(), String> {
	let ca = match &settings.mysql.ca_file {
		Some(path) => Some(std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?),
		None => None,
	};
	let target = Target::new(
		&settings.name,
		&settings.project.url,
		&settings.project.username,
		&password(&settings.project.password_file)?,
		settings.project.schema_map.clone(),
	)?;
	let (mysql, private) = (&settings.mysql, Private::of(&settings));
	let spec: ConnectorSpec = serde_json::from_value(json!({
		"id": settings.name, "kind": "mysql", "role": "source", "pipeline": settings.name,
		"settings": { "host": mysql.host, "port": mysql.port, "database": mysql.database, "tables": mysql.tables,
			"server_id": mysql.server_id, "zero_dates": mysql.zero_dates },
		"secret": { "username": mysql.username, "password": password(&mysql.password_file)? },
	}))
	.map_err(|e| e.to_string())?;
	MySqlSource::inside(&spec, target, private, ca)?.run().await;
	Ok(())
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

/// The one MySQL this program was told of, wherever it is: its host and port and no other.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Private {
	host: String,
	port: u16,
}

impl Private {
	pub fn of(settings: &Settings) -> Private {
		Private {
			host: settings.mysql.host.clone(),
			port: settings.mysql.port,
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
	use crate::connect::address;

	const GOOD: &str = r#"{"name":"shop","mysql":{"host":"127.0.0.1","port":3307,"database":"shop","tables":["orders"],
		"server_id":77,"username":"pheme","password_file":"/run/m"},
		"project":{"url":"postgres://x.db.snoutdata.com:5432/x","username":"copy","password_file":"/run/p"}}"#;

	#[test]
	fn settings_say_what_is_wrong() {
		assert_eq!(Settings::parse(GOOD).unwrap().mysql.port, 3307);
		// A word it does not know is an error, a check switched off among them.
		let bad = |from: &str, to: &str| Settings::parse(&GOOD.replace(from, to)).unwrap_err();
		assert!(bad(r#""server_id":77"#, r#""server_id":77,"tls":"disable""#).contains("tls"));
		assert!(bad(r#"["orders"]"#, "[]").contains("mysql.tables is empty"));
		assert!(bad(r#""server_id":77"#, r#""server_id":0"#).contains("server_id"));
	}

	/// The private address is this program's alone, and only for the host and port in its settings.
	#[tokio::test]
	async fn one_private_address() {
		let only = Private::of(&Settings::parse(GOOD).unwrap());
		assert!(only.resolve("127.0.0.1", 3307).await.is_ok());
		assert!(only.resolve("127.0.0.1", 3306).await.is_err());
		assert!(only.resolve("127.0.0.2", 3307).await.is_err());
		assert!(only.resolve("8.8.8.8", 3307).await.is_err());
		if std::env::var_os("PHEME_TEST_PRIVATE_DESTINATIONS").is_none() {
			assert!(address::resolve("127.0.0.1", 3307).await.is_err());
		}
	}
}
