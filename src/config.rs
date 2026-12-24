//! The core's environment.

use std::path::PathBuf;

use crate::api_types::Config;

/// Where a database is and as whom: a node, or the home from `PHEME_DATABASE_URL`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Database {
	pub host: String,
	pub port: u16,
	pub user: String,
	pub password: String,
	pub dbname: String,
}

impl Database {
	/// `postgres://user:password@host:port/dbname`, percent-decoded.
	pub fn parse_url(url: &str) -> Result<Database, String> {
		let rest = url
			.strip_prefix("postgres://")
			.or_else(|| url.strip_prefix("postgresql://"))
			.ok_or("the database URL is not postgres://")?;
		let rest = rest.split('?').next().unwrap_or(rest);
		let (auth, location) = rest
			.rsplit_once('@')
			.ok_or("the database URL has no login")?;
		let (user, password) = auth.split_once(':').unwrap_or((auth, ""));
		let (hostport, dbname) = location.split_once('/').unwrap_or((location, "postgres"));
		let (host, port) = match hostport.rsplit_once(':') {
			Some((h, p)) => (
				h,
				p.parse::<u16>()
					.map_err(|_| "the database URL's port is not a number")?,
			),
			None => (hostport, 5432),
		};
		Ok(Database {
			host: decode(host),
			port,
			user: decode(user),
			password: decode(password),
			dbname: decode(dbname),
		})
	}

	/// The same login on another node.
	pub fn at(&self, host: &str, port: u16, dbname: &str) -> Database {
		Database {
			host: host.to_string(),
			port,
			dbname: dbname.to_string(),
			..self.clone()
		}
	}

	pub fn pg_config(&self, application_name: &str) -> tokio_postgres::Config {
		let mut c = tokio_postgres::Config::new();
		c.host(&self.host)
			.port(self.port)
			.user(&self.user)
			.password(&self.password)
			.dbname(&self.dbname)
			.application_name(application_name);
		c
	}

	pub fn replication_target(&self, application_name: &str) -> crate::replication::Target {
		crate::replication::Target {
			host: self.host.clone(),
			port: self.port,
			user: self.user.clone(),
			password: self.password.clone(),
			database: self.dbname.clone(),
			application_name: application_name.to_string(),
		}
	}
}

fn decode(s: &str) -> String {
	let bytes = s.as_bytes();
	let mut out = Vec::with_capacity(bytes.len());
	let mut i = 0;
	while i < bytes.len() {
		if bytes[i] == b'%'
			&& i + 2 < bytes.len()
			&& let Ok(b) =
				u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""), 16)
		{
			out.push(b);
			i += 3;
			continue;
		}
		out.push(bytes[i]);
		i += 1;
	}
	String::from_utf8_lossy(&out).into_owned()
}

/// Everything the core reads at start.
#[derive(Debug, Clone)]
pub struct CoreConfig {
	pub project_ref: String,
	pub database: Database,
	pub config: Config,
	pub api_port: u16,
	pub api_token: String,
	pub data_dir: PathBuf,
	pub local_bytes: u64,
	pub s3_bucket: String,
	pub s3_region: String,
	pub s3_prefix: String,
	pub s3_endpoint: Option<String>,
	pub credentials_file: PathBuf,
}

/// The local budget when none is given.
pub const DEFAULT_LOCAL_BYTES: u64 = 2 * 1024 * 1024 * 1024;

fn var(name: &str) -> Result<String, String> {
	std::env::var(name).map_err(|_| format!("{name} is not set"))
}

impl CoreConfig {
	pub fn from_env() -> Result<CoreConfig, String> {
		let config: Config = serde_json::from_str(&var("PHEME_CONFIG")?)
			.map_err(|e| format!("PHEME_CONFIG: {e}"))?;
		let token = var("PHEME_API_TOKEN")?;
		if token.len() < 32 {
			return Err("PHEME_API_TOKEN is shorter than 32 characters".into());
		}
		let prefix = var("PHEME_S3_PREFIX")?;
		Ok(CoreConfig {
			project_ref: var("PHEME_PROJECT_REF")?,
			database: Database::parse_url(&var("PHEME_DATABASE_URL")?)?,
			config,
			api_port: var("PHEME_API_PORT")?
				.parse()
				.map_err(|_| "PHEME_API_PORT is not a port")?,
			api_token: token,
			data_dir: PathBuf::from(
				std::env::var("PHEME_DATA_DIR").unwrap_or_else(|_| "/var/lib/pheme".into()),
			),
			local_bytes: std::env::var("PHEME_LOCAL_BYTES")
				.ok()
				.and_then(|v| v.parse().ok())
				.unwrap_or(DEFAULT_LOCAL_BYTES),
			s3_bucket: var("PHEME_S3_BUCKET")?,
			s3_region: var("PHEME_S3_REGION")?,
			s3_prefix: if prefix.ends_with('/') {
				prefix
			} else {
				format!("{prefix}/")
			},
			s3_endpoint: std::env::var("PHEME_S3_ENDPOINT")
				.ok()
				.filter(|v| !v.is_empty()),
			credentials_file: PathBuf::from(
				std::env::var("PHEME_AWS_CREDENTIALS_FILE")
					.unwrap_or_else(|_| "/run/pheme/aws.json".into()),
			),
		})
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_url() {
		let d =
			Database::parse_url("postgres://snout_pheme:p%40ss@127.0.0.1:15432/postgres").unwrap();
		assert_eq!(d.user, "snout_pheme");
		assert_eq!(d.password, "p@ss");
		assert_eq!(d.port, 15432);
		assert_eq!(d.dbname, "postgres");
	}
}
