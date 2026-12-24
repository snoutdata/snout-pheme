//! AWS Signature Version 4, by hand, for the three services Pheme calls: S3 (the stored log), SQS and
//! STS (the SQS connector). Four HMACs over a
//! canonical request, no SDK.

use std::collections::BTreeMap;
use std::path::Path;

use hmac::{Hmac, Mac};
use serde::Deserialize;
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// Temporary credentials (all a pod is given).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Credentials {
	pub access_key_id: String,
	pub secret_access_key: String,
	#[serde(default)]
	pub session_token: Option<String>,
	/// RFC 3339, when there is one.
	#[serde(default)]
	pub expires_at: Option<String>,
}

impl Credentials {
	/// The credentials file (`PHEME_AWS_CREDENTIALS_FILE`): `{accessKeyId, secretAccessKey, sessionToken, expiresAt}`.
	pub async fn read_file(path: &Path) -> Result<Credentials, String> {
		let text = tokio::fs::read_to_string(path)
			.await
			.map_err(|e| format!("reading {}: {e}", path.display()))?;
		serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
	}

	/// Microseconds since the epoch when these stop working, if known.
	pub fn expires_micros(&self) -> Option<i64> {
		self.expires_at
			.as_deref()
			.and_then(crate::event::parse_rfc3339_micros)
	}
}

pub fn sha256_hex(data: &[u8]) -> String {
	hex::encode(Sha256::digest(data))
}

/// The SHA-256 as S3's `x-amz-checksum-sha256` wants it: standard base64 of the digest.
pub fn sha256_base64(data: &[u8]) -> String {
	use base64::Engine as _;
	base64::engine::general_purpose::STANDARD.encode(Sha256::digest(data))
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
	let mut mac = HmacSha256::new_from_slice(key).expect("HMAC takes a key of any length");
	mac.update(data);
	mac.finalize().into_bytes().to_vec()
}

/// RFC 3986 unreserved characters stay; everything else is `%XX`. `/` is kept in a path.
pub fn uri_encode(s: &str, keep_slash: bool) -> String {
	let mut out = String::with_capacity(s.len());
	for b in s.bytes() {
		match b {
			b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
				out.push(b as char)
			}
			b'/' if keep_slash => out.push('/'),
			_ => out.push_str(&format!("%{b:02X}")),
		}
	}
	out
}

/// `20261220T210405Z` and `20261220` for now (or for a given unix second, in tests).
pub fn amz_dates(unix_secs: i64) -> (String, String) {
	let iso = crate::event::rfc3339_micros(unix_secs * 1_000_000);
	// 2026-12-20T21:04:05.000000Z
	let date = format!("{}{}{}", &iso[0..4], &iso[5..7], &iso[8..10]);
	let stamp = format!("{date}T{}{}{}Z", &iso[11..13], &iso[14..16], &iso[17..19]);
	(stamp, date)
}

/// A request to sign: everything that goes into the canonical request.
pub struct Request<'a> {
	pub method: &'a str,
	pub host: &'a str,
	/// Already URI-encoded as it will be sent (S3: each segment encoded, `/` kept).
	pub path: &'a str,
	/// Decoded pairs; they are encoded and sorted here.
	pub query: &'a [(String, String)],
	/// Extra headers to sign, lower-case names (`content-type`, …). `host`, `x-amz-date`,
	/// `x-amz-content-sha256` and `x-amz-security-token` are added here.
	pub headers: &'a [(String, String)],
	pub payload_sha256: &'a str,
	pub region: &'a str,
	pub service: &'a str,
}

/// The headers to send, `authorization` among them.
pub fn sign(
	request: &Request<'_>,
	credentials: &Credentials,
	unix_secs: i64,
) -> Vec<(String, String)> {
	let (stamp, date) = amz_dates(unix_secs);
	let mut headers: BTreeMap<String, String> = BTreeMap::new();
	for (k, v) in request.headers {
		headers.insert(k.to_ascii_lowercase(), v.trim().to_string());
	}
	headers.insert("host".into(), request.host.to_string());
	headers.insert("x-amz-date".into(), stamp.clone());
	headers.insert(
		"x-amz-content-sha256".into(),
		request.payload_sha256.to_string(),
	);
	if let Some(token) = &credentials.session_token {
		headers.insert("x-amz-security-token".into(), token.clone());
	}
	let mut query: Vec<(String, String)> = request
		.query
		.iter()
		.map(|(k, v)| (uri_encode(k, false), uri_encode(v, false)))
		.collect();
	query.sort();
	let canonical_query = query
		.iter()
		.map(|(k, v)| format!("{k}={v}"))
		.collect::<Vec<_>>()
		.join("&");
	let canonical_headers: String = headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
	let signed_headers = headers.keys().cloned().collect::<Vec<_>>().join(";");
	let canonical = format!(
		"{}\n{}\n{}\n{}\n{}\n{}",
		request.method,
		if request.path.is_empty() {
			"/"
		} else {
			request.path
		},
		canonical_query,
		canonical_headers,
		signed_headers,
		request.payload_sha256
	);
	let scope = format!("{date}/{}/{}/aws4_request", request.region, request.service);
	let to_sign = format!(
		"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
		sha256_hex(canonical.as_bytes())
	);
	let k_date = hmac(
		format!("AWS4{}", credentials.secret_access_key).as_bytes(),
		date.as_bytes(),
	);
	let k_region = hmac(&k_date, request.region.as_bytes());
	let k_service = hmac(&k_region, request.service.as_bytes());
	let k_signing = hmac(&k_service, b"aws4_request");
	let signature = hex::encode(hmac(&k_signing, to_sign.as_bytes()));
	headers.insert(
		"authorization".into(),
		format!(
			"AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
			credentials.access_key_id
		),
	);
	headers.into_iter().collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	/// S3's checksum header: base64 of the digest, not its hex (the empty body's, and "abc"'s).
	#[test]
	fn sha256_base64_is_the_checksum_header() {
		assert_eq!(
			sha256_base64(b""),
			"47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="
		);
		assert_eq!(
			sha256_base64(b"abc"),
			"ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0="
		);
	}

	/// AWS's documented example (the S3 "GET Object" example of the SigV4 header-based docs).
	#[test]
	fn aws_get_object_example() {
		let creds = Credentials {
			access_key_id: "AKIAIOSFODNN7EXAMPLE".into(), // gitleaks:allow (AWS documentation's example key)
			secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
			session_token: None,
			expires_at: None,
		};
		let empty = sha256_hex(b"");
		let headers = [("range".to_string(), "bytes=0-9".to_string())];
		// 20130524T000000Z
		let t = 1_369_353_600;
		let signed = sign(
			&Request {
				method: "GET",
				host: "examplebucket.s3.amazonaws.com",
				path: "/test.txt",
				query: &[],
				headers: &headers,
				payload_sha256: &empty,
				region: "us-east-1",
				service: "s3",
			},
			&creds,
			t,
		);
		let auth = signed
			.iter()
			.find(|(k, _)| k == "authorization")
			.map(|(_, v)| v.clone())
			.unwrap_or_default();
		assert!(
			auth.ends_with(
				"Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
			),
			"{auth}"
		);
	}
}
