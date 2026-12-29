//! The one client of the core's API every child uses:
//! 127.0.0.1:`PHEME_API_PORT`, `Authorization: Bearer <the connector's own token>` (handed to the child
//! on STDIN with its spec; `crate::api::connector_token`).
//!
//! The destination side is also the `Core` trait, so the delivery loop can be tested against a fake.

use std::time::Duration;

use reqwest::StatusCode;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::api_types::{Ack, Batch, ChildStatus, SetAside};
use crate::causes::in_full;
use crate::connect::source_link::SourceLink;

/// Why a call to the core did not succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreError {
	/// Unreachable, or it answered 5xx: worth the same call again.
	Away(String),
	/// 409: the batch is not the one the core holds (it restarted, or another call settled it).
	Conflict(String),
	/// Any other answer: the same call would get it again.
	Refused(String),
}

impl std::fmt::Display for CoreError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let (CoreError::Away(s) | CoreError::Conflict(s) | CoreError::Refused(s)) = self;
		f.write_str(s)
	}
}

/// What the delivery loop needs from the core. Only used through generics in this crate.
#[allow(async_fn_in_trait)]
pub trait Core {
	/// The next batch, or `None` when nothing came within `wait_ms`.
	async fn batch(
		&self,
		connector: &str,
		max: u32,
		wait_ms: u64,
	) -> Result<Option<Batch>, CoreError>;
	async fn ack(&self, connector: &str, batch_id: &str) -> Result<(), CoreError>;
	async fn set_aside(&self, connector: &str, set_aside: &SetAside) -> Result<(), CoreError>;
	async fn status(&self, connector: &str, status: &ChildStatus) -> Result<(), CoreError>;
}

#[derive(Clone)]
pub struct CoreClient {
	http: reqwest::Client,
	port: u16,
	base: String,
	token: String,
}

impl CoreClient {
	/// `PHEME_API_PORT` from the environment, with this connector's own token.
	pub fn new(token: String) -> Result<CoreClient, String> {
		let port: u16 = std::env::var("PHEME_API_PORT")
			.map_err(|_| "PHEME_API_PORT is not set".to_string())?
			.parse()
			.map_err(|_| "PHEME_API_PORT is not a port".to_string())?;
		CoreClient::at(port, token)
	}

	pub fn at(port: u16, token: String) -> Result<CoreClient, String> {
		let http = reqwest::Client::builder()
			.connect_timeout(Duration::from_secs(5))
			.build()
			.map_err(|e| e.to_string())?;
		Ok(CoreClient {
			http,
			port,
			base: format!("http://127.0.0.1:{port}"),
			token,
		})
	}

	/// One call. `None` for a 204; any other status that is not 2xx is an error with the core's text.
	async fn call<T: DeserializeOwned>(
		&self,
		request: reqwest::RequestBuilder,
		timeout: Duration,
	) -> Result<Option<T>, CoreError> {
		let away = |e: reqwest::Error| CoreError::Away(format!("the core: {}", in_full(&e)));
		let mut response = request
			.bearer_auth(&self.token)
			.timeout(timeout)
			.send()
			.await
			.map_err(away)?;
		let status = response.status();
		if status == StatusCode::NO_CONTENT {
			return Ok(None);
		}
		// In one buffer of its size: a batch may be one row of many megabytes.
		let size = response.content_length().unwrap_or(0);
		let mut text = Vec::with_capacity(usize::try_from(size).unwrap_or(0).min(1 << 30));
		while let Some(some) = response.chunk().await.map_err(away)? {
			text.extend_from_slice(&some);
		}
		if !status.is_success() {
			let why = format!(
				"the core answered {status}: {}",
				String::from_utf8_lossy(&text)
					.chars()
					.take(300)
					.collect::<String>()
			);
			return Err(match status {
				StatusCode::CONFLICT => CoreError::Conflict(why),
				s if s.is_server_error() => CoreError::Away(why),
				_ => CoreError::Refused(why),
			});
		}
		if text.trim_ascii().is_empty() {
			return Ok(None);
		}
		serde_json::from_slice(&text)
			.map(Some)
			.map_err(|e| CoreError::Refused(format!("the core's answer: {e}")))
	}

	async fn post<B: Serialize>(&self, path: &str, body: &B) -> Result<(), CoreError> {
		let request = self.http.post(format!("{}{path}", self.base)).json(body);
		self.call::<serde_json::Value>(request, Duration::from_secs(30))
			.await
			.map(|_| ())
	}

	/// Whether a batch is still this connector's to write (`lease.rs`).
	pub async fn still(&self, connector: &str, batch_id: &str) -> Result<(), CoreError> {
		let ack = Ack {
			batch_id: batch_id.to_string(),
		};
		self.post(&format!("/v1/connectors/{connector}/still"), &ack)
			.await
	}

	/// When this connector's processes before this one ended.
	pub async fn ended(&self, connector: &str, times: &[i64]) -> Result<(), CoreError> {
		self.post(&format!("/v1/connectors/{connector}/ended"), &times)
			.await
	}

	/// Its work is under way (`steps.rs`).
	pub async fn alive(&self, connector: &str) -> Result<(), CoreError> {
		self.post(&format!("/v1/connectors/{connector}/alive"), &())
			.await
	}

	/// A source's own connection to the core.
	pub async fn link(&self, source: &str) -> Result<SourceLink, String> {
		SourceLink::open(self.port, &self.token, source).await
	}
}

impl Core for CoreClient {
	async fn batch(
		&self,
		connector: &str,
		max: u32,
		wait_ms: u64,
	) -> Result<Option<Batch>, CoreError> {
		let request = self
			.http
			.get(format!("{}/v1/connectors/{connector}/batch", self.base))
			.query(&[("max", max.to_string()), ("wait_ms", wait_ms.to_string())]);
		self.call(
			request,
			Duration::from_millis(wait_ms) + Duration::from_secs(30),
		)
		.await
	}

	async fn ack(&self, connector: &str, batch_id: &str) -> Result<(), CoreError> {
		let ack = Ack {
			batch_id: batch_id.to_string(),
		};
		self.post(&format!("/v1/connectors/{connector}/ack"), &ack)
			.await
	}

	async fn set_aside(&self, connector: &str, set_aside: &SetAside) -> Result<(), CoreError> {
		self.post(&format!("/v1/connectors/{connector}/set-aside"), set_aside)
			.await
	}

	async fn status(&self, connector: &str, status: &ChildStatus) -> Result<(), CoreError> {
		self.post(&format!("/v1/connectors/{connector}/status"), status)
			.await
	}
}
