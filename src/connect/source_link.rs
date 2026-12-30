//! A source's side of the core's API, on ONE connection for as
//! long as the source follows.
//!
//! The core answers a push once the changes are on its local log, and a core that restarts drops what
//! it had not yet put in object storage. A project's node sends that again from its slot; an outside
//! source has none, so it must know. One connection reaches one process: while it lasts, every change
//! answered on it is still held. When it breaks, nothing is sent on a new one before the place the
//! core saved is asked for, and the source reads again from there. That is why this is not the
//! pooled client of `api.rs`, which connects again without saying.

use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::api_types::{SourceEvents, SourcePosition};

const ANSWER_WITHIN: Duration = Duration::from_secs(30);

/// Why a call on the link did not succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkError {
	/// The connection is gone, and with it the certainty that the core holds what it answered for.
	Lost(String),
	/// Another program holds the source's place.
	Held(String),
	/// The core answered, and took nothing: the same call may be made again on this connection.
	Refused(u16, String),
	/// It needs a person: the same call would never succeed.
	Stopped(String),
}

pub struct SourceLink {
	stream: BufReader<TcpStream>,
	token: String,
	source: String,
	broken: bool,
}

impl SourceLink {
	pub async fn open(port: u16, token: &str, source: &str) -> Result<SourceLink, String> {
		let stream = TcpStream::connect(("127.0.0.1", port))
			.await
			.map_err(|e| format!("the core: {e}"))?;
		let _ = stream.set_nodelay(true);
		Ok(SourceLink {
			stream: BufReader::new(stream),
			token: token.to_string(),
			source: source.to_string(),
			broken: false,
		})
	}

	/// The last position that is in object storage. Also how a quiet source learns that the core went.
	pub async fn position(&mut self) -> Result<SourcePosition, LinkError> {
		let text = self.call("GET", "position", b"").await?;
		serde_json::from_str(&text)
			.map_err(|e| LinkError::Refused(200, format!("the core's position: {e}")))
	}

	/// Changes in order; answered once they are on the core's local log.
	pub async fn push(&mut self, events: &SourceEvents) -> Result<(), LinkError> {
		let body =
			crate::event::json_bytes(events).map_err(|e| LinkError::Refused(0, e.to_string()))?;
		self.call("POST", "events", &body).await.map(|_| ())
	}

	async fn call(&mut self, method: &str, path: &str, body: &[u8]) -> Result<String, LinkError> {
		if self.broken {
			return Err(LinkError::Lost("the core's connection broke".to_string()));
		}
		// Until the whole answer is read the connection is of no more use.
		self.broken = true;
		let (status, text, closes) =
			tokio::time::timeout(ANSWER_WITHIN, self.exchange(method, path, body))
				.await
				.map_err(|_| LinkError::Lost("the core did not answer in 30 seconds".to_string()))?
				.map_err(|e| LinkError::Lost(format!("the core: {e}")))?;
		self.broken = closes;
		if (200..300).contains(&status) {
			Ok(text)
		} else {
			Err(LinkError::Refused(
				status,
				format!(
					"the core answered {status}: {}",
					text.chars().take(300).collect::<String>()
				),
			))
		}
	}

	async fn exchange(
		&mut self,
		method: &str,
		path: &str,
		body: &[u8],
	) -> std::io::Result<(u16, String, bool)> {
		let head = format!(
			"{method} /v1/sources/{}/{path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {}\r\n\
			 Content-Type: application/json\r\nContent-Length: {}\r\n\r\n",
			self.source,
			self.token,
			body.len()
		);
		self.stream.write_all(head.as_bytes()).await?;
		self.stream.write_all(body).await?;
		self.stream.flush().await?;
		let bad = |what: &str| std::io::Error::other(what.to_string());
		let line = self.line().await?;
		let status: u16 = line
			.split(' ')
			.nth(1)
			.and_then(|s| s.parse().ok())
			.ok_or_else(|| bad("not an HTTP answer"))?;
		let mut length = 0usize;
		let mut closes = false;
		loop {
			let line = self.line().await?;
			if line.is_empty() {
				break;
			}
			let Some((name, value)) = line.split_once(':') else {
				return Err(bad("not an HTTP header"));
			};
			let value = value.trim();
			match name.to_ascii_lowercase().as_str() {
				"content-length" => {
					length = value.parse().map_err(|_| bad("not a content length"))?;
				}
				"transfer-encoding" => return Err(bad("an answer in chunks")),
				"connection" => closes = value.eq_ignore_ascii_case("close"),
				_ => {}
			}
		}
		let mut text = vec![0; length];
		self.stream.read_exact(&mut text).await?;
		Ok((status, String::from_utf8_lossy(&text).into_owned(), closes))
	}

	async fn line(&mut self) -> std::io::Result<String> {
		let mut line = String::new();
		if self.stream.read_line(&mut line).await? == 0 {
			return Err(std::io::ErrorKind::UnexpectedEof.into());
		}
		Ok(line.trim_end().to_string())
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use tokio::net::TcpListener;

	/// Answers `answers` calls on each connection it takes, then closes it.
	async fn core(answers: usize, reply: &'static str) -> u16 {
		let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
		let port = listener.local_addr().unwrap().port();
		tokio::spawn(async move {
			while let Ok((stream, _)) = listener.accept().await {
				let mut stream = BufReader::new(stream);
				for _ in 0..answers {
					let mut length = 0;
					loop {
						let mut line = String::new();
						if stream.read_line(&mut line).await.unwrap_or(0) == 0 || line == "\r\n" {
							break;
						}
						if let Some(n) = line.strip_prefix("Content-Length: ") {
							length = n.trim().parse().unwrap();
						}
					}
					let mut body = vec![0; length];
					let _ = stream.read_exact(&mut body).await;
					let _ = stream.write_all(reply.as_bytes()).await;
				}
			}
		});
		port
	}

	fn events() -> SourceEvents {
		SourceEvents {
			position: serde_json::json!({"file": "b.000001", "pos": 4}),
			lsn: "0000000100000004".into(),
			events: Vec::new(),
		}
	}

	/// The core restarts between two pushes: the first's changes may be gone, so the second must not
	/// be taken by the new process as if they were there.
	#[tokio::test]
	async fn a_push_never_reaches_another_core_than_the_last_one_did() {
		let port = core(1, "HTTP/1.1 204 No Content\r\n\r\n").await;
		let mut link = SourceLink::open(port, "t", "c_src").await.unwrap();
		assert_eq!(link.push(&events()).await, Ok(()));
		assert!(matches!(
			link.push(&events()).await,
			Err(LinkError::Lost(_))
		));
		assert!(matches!(
			link.push(&events()).await,
			Err(LinkError::Lost(_))
		));
	}

	#[tokio::test]
	async fn a_refusal_leaves_the_link_open() {
		let port = core(
			2,
			"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 4\r\n\r\nfull",
		)
		.await;
		let mut link = SourceLink::open(port, "t", "c_src").await.unwrap();
		for _ in 0..2 {
			assert!(matches!(
				link.push(&events()).await,
				Err(LinkError::Refused(503, _))
			));
		}
	}

	#[tokio::test]
	async fn reads_the_position() {
		let port = core(
			1,
			"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 29\r\n\r\n{\"position\":null,\"lsn\":\"0A\"}\n",
		)
		.await;
		let mut link = SourceLink::open(port, "t", "c_src").await.unwrap();
		let p = link.position().await.unwrap();
		assert_eq!(p.lsn.as_deref(), Some("0A"));
	}
}
