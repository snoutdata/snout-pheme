//! The stored log's object storage: put, get, list and delete under the project's prefix of its
//! bucket, signed with `sigv4.rs`.
//!
//! The credentials are the pod's, scoped to `<bucket>/<ref>/` and rewritten by the host every 20
//! minutes into a file; it is read again when the copy in memory is within 5 minutes of expiring.
//! `PHEME_S3_ENDPOINT` points at another S3 (a local one in tests), addressed by path.

use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Mutex;

use crate::causes::in_full;
use crate::event::now_micros;
use crate::sigv4::{self, Credentials};

const TIMEOUT: Duration = Duration::from_secs(30);
const REFRESH_MARGIN_MICROS: i64 = 5 * 60 * 1_000_000;
/// A file with no `expiresAt` is read again this often.
const REREAD_MICROS: i64 = 5 * 60 * 1_000_000;

#[derive(Debug, thiserror::Error)]
pub enum S3Error {
	#[error("object storage: {0}")]
	Http(String),
	#[error("object storage answered {status}: {body}")]
	Status { status: u16, body: String },
	/// No credentials to sign with yet (the host writes them once the pod runs): a wait, said as one.
	#[error("waiting for credentials: {0}")]
	Credentials(String),
}

pub struct S3 {
	http: reqwest::Client,
	bucket: String,
	region: String,
	/// `https://s3.example:9000` when set: path-style addressing there.
	endpoint: Option<String>,
	credentials_file: PathBuf,
	cached: Mutex<Option<(Credentials, i64)>>,
}

impl S3 {
	pub fn new(
		bucket: String,
		region: String,
		endpoint: Option<String>,
		credentials_file: PathBuf,
	) -> S3 {
		S3::within(bucket, region, endpoint, credentials_file, TIMEOUT)
	}

	/// As `new`, with a time limit of its own for each request.
	pub(crate) fn within(
		bucket: String,
		region: String,
		endpoint: Option<String>,
		credentials_file: PathBuf,
		timeout: Duration,
	) -> S3 {
		S3 {
			http: reqwest::Client::builder()
				.timeout(timeout)
				.build()
				.unwrap_or_default(),
			bucket,
			region,
			endpoint,
			credentials_file,
			cached: Mutex::new(None),
		}
	}

	async fn credentials(&self) -> Result<Credentials, S3Error> {
		let mut cached = self.cached.lock().await;
		let now = now_micros();
		if let Some((c, read_at)) = cached.as_ref() {
			let fresh = match c.expires_micros() {
				Some(expires) => expires - REFRESH_MARGIN_MICROS > now,
				None => now - read_at < REREAD_MICROS,
			};
			if fresh {
				return Ok(c.clone());
			}
		}
		let c = Credentials::read_file(&self.credentials_file)
			.await
			.map_err(S3Error::Credentials)?;
		*cached = Some((c.clone(), now));
		Ok(c)
	}

	/// The host and the path prefix a key goes under.
	fn address(&self) -> (String, String, String) {
		match &self.endpoint {
			Some(endpoint) => {
				let trimmed = endpoint.trim_end_matches('/');
				let host = trimmed
					.split_once("://")
					.map(|(_, h)| h)
					.unwrap_or(trimmed)
					.to_string();
				(trimmed.to_string(), host, format!("/{}", self.bucket))
			}
			None => {
				let host = format!("{}.s3.{}.amazonaws.com", self.bucket, self.region);
				(format!("https://{host}"), host, String::new())
			}
		}
	}

	async fn send(
		&self,
		method: &str,
		key: Option<&str>,
		query: &[(String, String)],
		body: Bytes,
	) -> Result<reqwest::Response, S3Error> {
		let credentials = self.credentials().await?;
		let (base, host, root) = self.address();
		let path = match key {
			Some(k) => format!("{root}/{}", sigv4::uri_encode(k, true)),
			None => format!("{root}/"),
		};
		let payload = sigv4::sha256_hex(&body);
		// An upload says its own checksum: a bucket with Object Lock
		// refuses a PUT without one ("Content-MD5 OR x-amz-checksum- HTTP header is required"),
		// and every bucket checks the bytes it got against it.
		let extra: Vec<(String, String)> = if method == "PUT" {
			vec![("x-amz-checksum-sha256".into(), sigv4::sha256_base64(&body))]
		} else {
			Vec::new()
		};
		let headers = sigv4::sign(
			&sigv4::Request {
				method,
				host: &host,
				path: &path,
				query,
				headers: &extra,
				payload_sha256: &payload,
				region: &self.region,
				service: "s3",
			},
			&credentials,
			now_micros() / 1_000_000,
		);
		let mut url = format!("{base}{path}");
		if !query.is_empty() {
			let q: Vec<String> = query
				.iter()
				.map(|(k, v)| {
					format!(
						"{}={}",
						sigv4::uri_encode(k, false),
						sigv4::uri_encode(v, false)
					)
				})
				.collect();
			url = format!("{url}?{}", q.join("&"));
		}
		let method = reqwest::Method::from_bytes(method.as_bytes())
			.map_err(|e| S3Error::Http(e.to_string()))?;
		let mut request = self.http.request(method, url).body(body);
		for (k, v) in headers {
			if k != "host" {
				request = request.header(k, v);
			}
		}
		request.send().await.map_err(|e| S3Error::Http(in_full(&e)))
	}

	async fn check(response: reqwest::Response) -> Result<reqwest::Response, S3Error> {
		let status = response.status();
		if status.is_success() {
			return Ok(response);
		}
		let body = response.text().await.unwrap_or_default();
		Err(S3Error::Status {
			status: status.as_u16(),
			body: body.chars().take(300).collect(),
		})
	}

	pub async fn put(&self, key: &str, body: Bytes) -> Result<(), S3Error> {
		Self::check(self.send("PUT", Some(key), &[], body).await?).await?;
		Ok(())
	}

	/// `None` when there is no such object.
	pub async fn get(&self, key: &str) -> Result<Option<Bytes>, S3Error> {
		let response = self.send("GET", Some(key), &[], Bytes::new()).await?;
		if response.status().as_u16() == 404 {
			return Ok(None);
		}
		let response = Self::check(response).await?;
		Ok(Some(
			response
				.bytes()
				.await
				.map_err(|e| S3Error::Http(in_full(&e)))?,
		))
	}

	pub async fn delete(&self, key: &str) -> Result<(), S3Error> {
		Self::check(self.send("DELETE", Some(key), &[], Bytes::new()).await?).await?;
		Ok(())
	}

	/// Objects under `prefix` whose keys sort after `start_after`, in key order, at most `max`.
	pub async fn list_after(
		&self,
		prefix: &str,
		start_after: Option<&str>,
		max: usize,
	) -> Result<Vec<Object>, S3Error> {
		let mut objects = Vec::new();
		let mut token: Option<String> = None;
		while objects.len() < max {
			let mut query = vec![
				("list-type".to_string(), "2".to_string()),
				("prefix".to_string(), prefix.to_string()),
				(
					"max-keys".to_string(),
					(max - objects.len()).min(1000).to_string(),
				),
			];
			match (&token, start_after) {
				(Some(t), _) => query.push(("continuation-token".to_string(), t.clone())),
				(None, Some(after)) => query.push(("start-after".to_string(), after.to_string())),
				(None, None) => {}
			}
			let response = Self::check(self.send("GET", None, &query, Bytes::new()).await?).await?;
			let xml = response
				.text()
				.await
				.map_err(|e| S3Error::Http(in_full(&e)))?;
			for contents in tags(&xml, "Contents") {
				let Some(key) = tags(&contents, "Key").into_iter().next() else {
					continue;
				};
				objects.push(Object {
					key: unescape(&key),
					last_modified: tags(&contents, "LastModified")
						.first()
						.and_then(|t| crate::event::parse_rfc3339_micros(t)),
					size: tags(&contents, "Size")
						.first()
						.and_then(|t| t.trim().parse().ok()),
				});
			}
			token = tags(&xml, "NextContinuationToken")
				.into_iter()
				.next()
				.map(|t| unescape(&t));
			let truncated = tags(&xml, "IsTruncated")
				.first()
				.is_some_and(|t| t == "true");
			if !truncated || token.is_none() {
				break;
			}
		}
		Ok(objects)
	}
}

/// One object of a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Object {
	pub key: String,
	/// Microseconds since the Unix epoch.
	pub last_modified: Option<i64>,
	/// Bytes.
	pub size: Option<u64>,
}

/// The text of every `<tag>…</tag>` in a document as flat as a listing.
fn tags(xml: &str, tag: &str) -> Vec<String> {
	let open = format!("<{tag}>");
	let close = format!("</{tag}>");
	let mut out = Vec::new();
	let mut rest = xml;
	while let Some(start) = rest.find(&open) {
		let after = &rest[start + open.len()..];
		let Some(end) = after.find(&close) else {
			break;
		};
		out.push(after[..end].to_string());
		rest = &after[end + close.len()..];
	}
	out
}

fn unescape(s: &str) -> String {
	s.replace("&lt;", "<")
		.replace("&gt;", ">")
		.replace("&quot;", "\"")
		.replace("&apos;", "'")
		.replace("&amp;", "&")
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_listing() {
		let xml = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>a/1&amp;2</Key>\
			<LastModified>2026-12-20T21:04:05.000Z</LastModified></Contents>\
			<Contents><Key>a/3</Key></Contents><NextContinuationToken>tok</NextContinuationToken></ListBucketResult>";
		let keys: Vec<String> = tags(xml, "Key").iter().map(|k| unescape(k)).collect();
		assert_eq!(tags(xml, "Contents").len(), 2);
		assert_eq!(keys, ["a/1&2", "a/3"]);
		assert_eq!(tags(xml, "NextContinuationToken"), ["tok"]);
	}
}
