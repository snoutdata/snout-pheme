//! The SQS destination: STS `AssumeRole(role_arn, ExternalId)`
//! with the pod's base credentials (`PHEME_AWS_CREDENTIALS_FILE`), kept until 5 minutes before they
//! expire, then `SendMessageBatch` (10 a call, 256 KiB) in SQS's JSON protocol. Both signed with
//! `sigv4.rs`; no SDK.
//!
//! FIFO queues: `MessageGroupId` = the table. A queue's consumers take groups at the same time, so a
//! group per row could not hold a truncate or a key change behind the rows before it; with a group
//! per table each table's changes are received in their order. The cost: one consumer at a time
//! works on a table, whatever the consumers' number, and SQS takes at most 300 calls a second for one
//! group (3,000 messages, ten a call). `MessageDeduplicationId` = a hash of the whole event id, so a
//! repeat within SQS's five minutes is dropped by SQS. One call never holds two changes of one row
//! (`order.rs`): SQS may take a later entry of a call and fail an earlier one.
//!
//! A message too large is a refusal: it waits, it is never cut.
//!
//! Without base credentials yet (the variable unset, the file not written, or the one there expired), the
//! connector says `waiting` with why, and tries again on the loop's backoff: the host writes the file
//! right after it makes the container and every 20 minutes after, so this is never a setting to stop on.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::api_types::ConnectorSpec;
use crate::connect::deliver::{Cause, Destination, Progress, Refusal};
use crate::connect::order::{table_name, waves};
use crate::connect::parse;
use crate::connect::steps::Steps;
use crate::event::Event;
use crate::sigv4::{self, Credentials};

/// SQS's limits on one message and on one `SendMessageBatch`.
const CALL_WITHIN: Duration = Duration::from_secs(30);
/// What a call takes beside its time limit.
const SPARE: Duration = Duration::from_secs(5);
const MAX_ENTRIES: usize = 10;
const MAX_BYTES: usize = 256 * 1024;
/// Assumed credentials are renewed this long before they expire.
const RENEW_BEFORE_MICROS: i64 = 5 * 60 * 1_000_000;

#[derive(Debug, Deserialize)]
struct Settings {
	queue_url: String,
	region: String,
	role_arn: String,
	external_id: String,
	#[serde(default)]
	fifo: Option<bool>,
}

pub struct Sqs {
	http: reqwest::Client,
	connector: String,
	settings: Settings,
	fifo: bool,
	/// `PHEME_AWS_CREDENTIALS_FILE`, read again before each AssumeRole (the host rewrites it). None:
	/// the variable is not set, and the connector waits.
	base_file: Option<PathBuf>,
	assumed: Option<Credentials>,
	progress: Progress,
}

/// One entry of `SendMessageBatch`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Entry {
	pub id: String,
	pub message_body: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub message_group_id: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub message_deduplication_id: Option<String>,
	/// The event it carries (not sent).
	#[serde(skip)]
	pub event_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchResult {
	#[serde(default)]
	successful: Vec<Sent>,
	#[serde(default)]
	failed: Vec<Failed>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Sent {
	id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Failed {
	id: String,
	#[serde(default)]
	code: String,
	#[serde(default)]
	message: String,
}

/// A call to AWS that did not succeed: its error code (none when there was no answer) and a sentence.
#[derive(Debug)]
struct AwsError {
	code: String,
	text: String,
}

impl From<reqwest::Error> for AwsError {
	fn from(e: reqwest::Error) -> AwsError {
		AwsError {
			code: String::new(),
			text: e.to_string(),
		}
	}
}

/// Where a signed call goes.
fn endpoint(host: &str) -> String {
	// The local integration test's stand-in for STS and SQS. Debug builds only: the image is a release
	// build, where this line does not exist.
	#[cfg(debug_assertions)]
	if let Ok(url) = std::env::var("PHEME_TEST_AWS_ENDPOINT") {
		return url;
	}
	format!("https://{host}/")
}

/// The `__type` of an AWS JSON error.
fn error_code(text: &str) -> String {
	serde_json::from_str::<serde_json::Value>(text)
		.ok()
		.and_then(|v| v.get("__type")?.as_str().map(str::to_string))
		.unwrap_or_default()
}

impl Sqs {
	pub fn new(spec: &ConnectorSpec) -> Result<Sqs, String> {
		let base_file = std::env::var_os("PHEME_AWS_CREDENTIALS_FILE").map(PathBuf::from);
		Sqs::with_base_file(spec, base_file)
	}

	/// A setting that cannot work is an error (the child stops); credentials not there yet are not.
	fn with_base_file(spec: &ConnectorSpec, base_file: Option<PathBuf>) -> Result<Sqs, String> {
		let settings: Settings = parse("sqs settings", &spec.settings)?;
		check_queue(&settings.queue_url, &settings.region)?;
		let fifo = settings
			.fifo
			.unwrap_or(settings.queue_url.ends_with(".fifo"));
		let http = reqwest::Client::builder()
			.timeout(CALL_WITHIN)
			.build()
			.map_err(|e| e.to_string())?;
		Ok(Sqs {
			http,
			connector: spec.id.clone(),
			settings,
			fifo,
			base_file,
			assumed: None,
			progress: Progress::default(),
		})
	}

	/// The role's credentials, assumed again when they are within 5 minutes of expiring.
	async fn credentials(&mut self) -> Result<Credentials, Refusal> {
		let now = crate::event::now_micros();
		if let Some(c) = &self.assumed
			&& c.expires_micros()
				.is_some_and(|t| t - RENEW_BEFORE_MICROS > now)
		{
			return Ok(c.clone());
		}
		let base = base_credentials(self.base_file.as_deref(), &self.connector, now).await?;
		let host = format!("sts.{}.amazonaws.com", self.settings.region);
		let session = format!("pheme-{}", self.connector);
		let body = form(&[
			("Action", "AssumeRole"),
			("Version", "2011-06-15"),
			("RoleArn", &self.settings.role_arn),
			("RoleSessionName", &session),
			("ExternalId", &self.settings.external_id),
			("DurationSeconds", "3600"),
		]);
		let text = self
			.signed_post(
				&host,
				"sts",
				"application/x-www-form-urlencoded; charset=utf-8",
				None,
				&body,
				&base,
			)
			.await
			.map_err(|e| {
				Refusal::outage(format!("assuming {}: {}", self.settings.role_arn, e.text))
			})?;
		let assumed = parse_assume_role(&text).ok_or_else(|| {
			Refusal::outage(format!(
				"assuming {}: an answer without credentials",
				self.settings.role_arn
			))
		})?;
		self.assumed = Some(assumed.clone());
		Ok(assumed)
	}

	/// A signed POST to `https://<host>/`; the answer's text when it is 2xx.
	async fn signed_post(
		&self,
		host: &str,
		service: &str,
		content_type: &str,
		target: Option<&str>,
		body: &str,
		credentials: &Credentials,
	) -> Result<String, AwsError> {
		let mut headers = vec![("content-type".to_string(), content_type.to_string())];
		if let Some(target) = target {
			headers.push(("x-amz-target".to_string(), target.to_string()));
		}
		let payload_sha256 = sigv4::sha256_hex(body.as_bytes());
		let signed = sigv4::sign(
			&sigv4::Request {
				method: "POST",
				host,
				path: "/",
				query: &[],
				headers: &headers,
				payload_sha256: &payload_sha256,
				region: &self.settings.region,
				service,
			},
			credentials,
			crate::event::now_micros() / 1_000_000,
		);
		let mut request = self.http.post(endpoint(host));
		for (name, value) in signed.iter().filter(|(name, _)| name != "host") {
			request = request.header(name, value);
		}
		let response = request.body(body.to_string()).send().await?;
		let status = response.status();
		let text = response.text().await?;
		if !status.is_success() {
			return Err(AwsError {
				// A 5xx is the service's own state, whatever its body says.
				code: if status.is_client_error() {
					error_code(&text)
				} else {
					String::new()
				},
				text: format!("{status}: {}", text.chars().take(300).collect::<String>()),
			});
		}
		Ok(text)
	}
}

impl Destination for Sqs {
	fn steps(&self) -> Steps {
		self.progress.steps.clone()
	}

	async fn deliver(&mut self, batch_id: &str, events: &[Event]) -> Result<(), Refusal> {
		self.progress.begin(batch_id);
		// A standard queue keeps no order, so its calls are filled as they come.
		let waves = if self.fifo {
			waves(events)
		} else {
			vec![events.iter().collect()]
		};
		for wave in waves {
			let pending: Vec<&Event> = wave
				.into_iter()
				.filter(|e| !self.progress.has(&e.id))
				.collect();
			for some in self.progress.together(pending) {
				for call in calls(entries(&some, self.fifo)?) {
					self.send(&call).await?;
				}
			}
		}
		Ok(())
	}

	fn one_by_one(&mut self, events: &[String]) -> bool {
		self.progress.one_by_one(events)
	}
}

impl Sqs {
	/// One `SendMessageBatch`; the entries that arrived are marked, whatever the others did.
	async fn send(&mut self, call: &[Entry]) -> Result<(), Refusal> {
		let queue = self.settings.queue_url.clone();
		// Its credentials first, by a call of their own.
		self.progress.steps.within(CALL_WITHIN * 2 + SPARE);
		let credentials = self.credentials().await?;
		let host = reqwest::Url::parse(&queue)
			.ok()
			.and_then(|u| u.host_str().map(str::to_string))
			.ok_or_else(|| Refusal::outage(format!("{queue} is not a queue URL")))?;
		let text = self
			.signed_post(
				&host,
				"sqs",
				"application/x-amz-json-1.0",
				Some("AmazonSQS.SendMessageBatch"),
				&send_body(&queue, call),
				&credentials,
			)
			.await
			.map_err(|e| Refusal {
				text: format!("SendMessageBatch to {queue}: {}", e.text),
				cause: cause(&e.code),
				events: call.iter().map(|e| e.event_id.clone()).collect(),
			})?;
		let result: BatchResult = serde_json::from_str(&text)
			.map_err(|e| Refusal::outage(format!("SendMessageBatch's answer: {e}")))?;
		// Arrived is what the answer says arrived: an entry it does not name goes again.
		let mut refused: Option<Refusal> = None;
		for entry in call {
			if result.successful.iter().any(|s| s.id == entry.id) {
				self.progress.mark(&entry.event_id);
				continue;
			}
			let failed = result.failed.iter().find(|f| f.id == entry.id);
			let code = failed.map(|f| f.code.as_str()).unwrap_or("");
			let this = Refusal {
				text: format!(
					"SQS refused event {}: {code} {}",
					entry.event_id,
					failed.map_or("no word of it in the answer", |f| f.message.as_str())
				),
				cause: cause(code),
				events: vec![entry.event_id.clone()],
			};
			// The one about its event is the one that says what to do; every such one is told.
			if this.cause == Cause::Event
				&& let Some(first) = refused.as_mut().filter(|r| r.cause == Cause::Event)
			{
				first.events.extend(this.events);
			} else if refused
				.as_ref()
				.is_none_or(|r| r.cause == Cause::Outage && this.cause == Cause::Event)
			{
				refused = Some(this);
			}
		}
		refused.map_or(Ok(()), Err)
	}
}

/// The base credentials AssumeRole is signed with, read from the file as it is now. Not there yet, or
/// expired: `waiting` (the host writes them). Left out of the session (`leftOut`: its role is one of ours, or
/// the project's roles do not fit one session policy), or none at all for this project's connectors: `waiting`,
/// with the host's why. There and unreadable: an outage.
async fn base_credentials(
	file: Option<&Path>,
	connector: &str,
	now_micros: i64,
) -> Result<Credentials, Refusal> {
	let Some(file) = file else {
		return Err(Refusal::waiting(
			"waiting for credentials: PHEME_AWS_CREDENTIALS_FILE is not set in the connectors' container",
		));
	};
	let text = match tokio::fs::read_to_string(file).await {
		Ok(text) => text,
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
			return Err(Refusal::waiting(format!(
				"waiting for credentials: the host has not written {} yet",
				file.display()
			)));
		}
		Err(e) => return Err(Refusal::outage(format!("reading {}: {e}", file.display()))),
	};
	let value: serde_json::Value = serde_json::from_str(&text)
		.map_err(|e| Refusal::outage(format!("{}: {e}", file.display())))?;
	if let Some(why) = value
		.get("leftOut")
		.and_then(|l| l.get(connector))
		.and_then(|w| w.as_str())
	{
		return Err(Refusal::waiting(format!("waiting for credentials: {why}")));
	}
	if value.get("accessKeyId").is_none() {
		return Err(Refusal::waiting(format!(
			"waiting for credentials: {} holds none for this connector",
			file.display()
		)));
	}
	let base: Credentials = serde_json::from_value(value)
		.map_err(|e| Refusal::outage(format!("{}: {e}", file.display())))?;
	if base.expires_micros().is_some_and(|t| t <= now_micros) {
		return Err(Refusal::waiting(format!(
			"waiting for credentials: the ones in {} expired at {}",
			file.display(),
			base.expires_at.as_deref().unwrap_or_default()
		)));
	}
	Ok(base)
}

/// One entry per event; an event too large for SQS is a refusal.
pub fn entries(events: &[&Event], fifo: bool) -> Result<Vec<Entry>, Refusal> {
	let mut out = Vec::with_capacity(events.len());
	for e in events {
		let body = serde_json::to_string(e).map_err(|err| Refusal::event(err.to_string()))?;
		if body.len() > MAX_BYTES {
			return Err(Refusal::event(format!(
				"event {} is {} bytes, more than the {} SQS takes in one message",
				e.id,
				body.len(),
				MAX_BYTES
			))
			.of(vec![e.id.clone()]));
		}
		out.push(Entry {
			id: String::new(),
			message_body: body,
			message_group_id: fifo.then(|| group_id(e)),
			message_deduplication_id: fifo.then(|| sigv4::sha256_hex(e.id.as_bytes())),
			event_id: e.id.clone(),
		});
	}
	Ok(out)
}

/// The entries in calls of at most 10 and 256 KiB, in order, each entry's `Id` its place in its call.
pub fn calls(entries: Vec<Entry>) -> Vec<Vec<Entry>> {
	let mut out: Vec<Vec<Entry>> = Vec::new();
	let mut bytes = 0;
	for mut entry in entries {
		let size = entry.message_body.len();
		let full = out
			.last()
			.is_none_or(|call| call.len() >= MAX_ENTRIES || bytes + size > MAX_BYTES);
		if full {
			out.push(Vec::new());
			bytes = 0;
		}
		bytes += size;
		if let Some(call) = out.last_mut() {
			entry.id = call.len().to_string();
			call.push(entry);
		}
	}
	out
}

/// The event's table, when SQS takes its name as a group id (at most 128 characters, letters, digits
/// and punctuation); otherwise its SHA-256, still one group per table.
pub fn group_id(e: &Event) -> String {
	let table = table_name(e);
	let allowed = table.len() <= 128
		&& table
			.bytes()
			.all(|b| b.is_ascii_alphanumeric() || b.is_ascii_punctuation());
	if allowed {
		table
	} else {
		sigv4::sha256_hex(table.as_bytes())
	}
}

/// What an SQS error code is about: the few that can only mean the message itself count as refusals of
/// it; a missing queue, a login, throttling and everything unknown are the queue's own state.
fn cause(code: &str) -> Cause {
	match code.rsplit(['.', '#']).next().unwrap_or("") {
		"InvalidMessageContents"
		| "InvalidParameterValue"
		| "InvalidAttributeValue"
		| "MessageTooLong"
		| "BatchRequestTooLong" => Cause::Event,
		_ => Cause::Outage,
	}
}

/// A queue URL is AWS's own address for SQS in the connector's region, nothing else: the signed
/// call goes to its host, so a customer's URL can never send it to another address.
pub fn check_queue(queue_url: &str, region: &str) -> Result<(), String> {
	if region.is_empty()
		|| !region
			.bytes()
			.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
	{
		return Err(format!("{region} is not an AWS region"));
	}
	let url =
		reqwest::Url::parse(queue_url).map_err(|_| "the queue URL is not a URL".to_string())?;
	let host = url.host_str().unwrap_or_default();
	let ok = url.scheme() == "https"
		&& url.username().is_empty()
		&& url.password().is_none()
		&& url.port().is_none()
		&& url.query().is_none()
		&& (host == format!("sqs.{region}.amazonaws.com")
			|| host == format!("{region}.queue.amazonaws.com"));
	if ok {
		Ok(())
	} else {
		Err(format!(
			"the queue URL must be https://sqs.{region}.amazonaws.com/<account>/<queue>"
		))
	}
}

/// The JSON body of `SendMessageBatch`.
pub fn send_body(queue_url: &str, entries: &[Entry]) -> String {
	serde_json::json!({ "QueueUrl": queue_url, "Entries": entries }).to_string()
}

fn form(pairs: &[(&str, &str)]) -> String {
	pairs
		.iter()
		.map(|(k, v)| {
			format!(
				"{}={}",
				sigv4::uri_encode(k, false),
				sigv4::uri_encode(v, false)
			)
		})
		.collect::<Vec<_>>()
		.join("&")
}

/// The text of the first `<tag>…</tag>`.
fn xml_tag<'a>(text: &'a str, tag: &str) -> Option<&'a str> {
	let open = format!("<{tag}>");
	let start = text.find(&open)? + open.len();
	let end = text[start..].find(&format!("</{tag}>"))? + start;
	Some(text[start..end].trim())
}

/// AssumeRole's XML answer.
fn parse_assume_role(text: &str) -> Option<Credentials> {
	let creds = xml_tag(text, "Credentials")?;
	Some(Credentials {
		access_key_id: xml_tag(creds, "AccessKeyId")?.to_string(),
		secret_access_key: xml_tag(creds, "SecretAccessKey")?.to_string(),
		session_token: Some(xml_tag(creds, "SessionToken")?.to_string()),
		expires_at: Some(xml_tag(creds, "Expiration")?.to_string()),
	})
}

#[cfg(test)]
mod tests {
	#[test]
	fn a_queue_url_is_aws_own_in_its_region() {
		assert!(
			super::check_queue(
				"https://sqs.us-west-2.amazonaws.com/123456789012/q.fifo",
				"us-west-2"
			)
			.is_ok()
		);
		assert!(
			super::check_queue(
				"https://us-west-2.queue.amazonaws.com/123456789012/q",
				"us-west-2"
			)
			.is_ok()
		);
		assert!(
			super::check_queue("https://sqs.us-east-1.amazonaws.com/1/q", "us-west-2").is_err()
		);
		assert!(super::check_queue("https://169.254.169.254/latest", "us-west-2").is_err());
		assert!(super::check_queue("http://sqs.us-west-2.amazonaws.com/1/q", "us-west-2").is_err());
		assert!(
			super::check_queue("https://u:p@sqs.us-west-2.amazonaws.com/1/q", "us-west-2").is_err()
		);
		assert!(
			super::check_queue(
				"https://sqs.us-west-2.amazonaws.com.evil.example/1/q",
				"us-west-2"
			)
			.is_err()
		);
	}

	use super::*;
	use crate::event::{Op, Source};

	fn event(seq: u32, size: usize) -> Event {
		let mut key = serde_json::Map::new();
		key.insert("id".into(), 42.into());
		let mut after = serde_json::Map::new();
		after.insert("note".into(), "x".repeat(size).into());
		Event {
			id: format!("home/0000000000000001/{seq}"),
			node: "home".into(),
			lsn: "0/1".into(),
			seq,
			xid: None,
			commit_time: "2026-12-20T00:00:00.000000Z".into(),
			schema: "public".into(),
			table: "orders".into(),
			op: Op::Insert,
			key,
			before: None,
			after: Some(after),
			unchanged: Vec::new(),
			source: Source::Project,
			marker: None,
			more: false,
		}
	}

	#[test]
	fn fifo_ids() {
		let e = event(0, 1);
		let refs = [&e];
		let fifo = entries(&refs, true).unwrap_or_default();
		assert_eq!(fifo[0].message_group_id.as_deref(), Some("public.orders"));
		assert_eq!(
			fifo[0].message_deduplication_id.as_deref(),
			Some(sigv4::sha256_hex(e.id.as_bytes()).as_str())
		);
		let standard = entries(&refs, false).unwrap_or_default();
		assert_eq!(standard[0].message_group_id, None);
		// A table whose name SQS would not take still gets one group of its own.
		let mut odd = event(1, 1);
		odd.table = "with space".into();
		assert_eq!(group_id(&odd).len(), 64);
	}

	/// 17: consumers of a FIFO queue take groups at the same time, so a truncate or a key change can
	/// only be ordered against rows in their own group: the table.
	#[test]
	fn a_fifo_group_is_the_table() {
		use crate::connect::order::tests::{event, update};
		let truncate = event(9, "orders", Op::Truncate, serde_json::json!({}), None, None);
		assert_eq!(group_id(&update(0, 1)), "public.orders");
		assert_eq!(group_id(&update(1, 2)), "public.orders");
		assert_eq!(group_id(&truncate), "public.orders");
		let odd = event(3, "a b", Op::Truncate, serde_json::json!({}), None, None);
		assert_eq!(group_id(&odd).len(), 64);
	}

	/// A table's copy starts in the table's own group, so its rows are received after it.
	#[test]
	fn a_copys_start_is_in_its_tables_group() {
		use crate::connect::order::tests::{event, update};
		let op = Op::CopyStart;
		let mut start = event(0, "orders", op, serde_json::json!({}), None, None);
		start.id = "copy_start/public.orders/1.2.3".into();
		let made = entries(&[&start, &update(1, 1)], true).unwrap_or_default();
		assert_eq!(made[0].message_group_id, made[1].message_group_id);
		assert!(made[0].message_body.contains(r#""op":"copy_start""#));
	}

	#[test]
	fn a_long_id_still_makes_a_deduplication_id() {
		let mut e = event(0, 1);
		e.id = format!("{}/copy/3/00000000016B3748/1", "n".repeat(200));
		let made = entries(&[&e], true).unwrap_or_default();
		let id = made[0].message_deduplication_id.clone().unwrap_or_default();
		assert_eq!(id, sigv4::sha256_hex(e.id.as_bytes()));
		assert!(id.len() <= 128);
	}

	/// 25: what SQS's own error codes are about.
	#[test]
	fn what_an_error_code_is_about() {
		for code in [
			"InvalidMessageContents",
			"AWS.SimpleQueueService.InvalidMessageContents",
			"com.amazonaws.sqs#InvalidMessageContents",
			"InvalidParameterValue",
			"MessageTooLong",
			"AWS.SimpleQueueService.BatchRequestTooLong",
		] {
			assert_eq!(cause(code), Cause::Event, "{code}");
		}
		for code in [
			"",
			"InternalError",
			"ServiceUnavailable",
			"RequestThrottled",
			"ThrottlingException",
			"KmsThrottled",
			"AWS.SimpleQueueService.NonExistentQueue",
			"AccessDenied",
			"OverLimit",
			"ExpiredToken",
			"InvalidClientTokenId",
		] {
			assert_eq!(cause(code), Cause::Outage, "{code}");
		}
	}

	#[test]
	fn calls_of_ten_and_256_kib() {
		let small: Vec<Event> = (0..23).map(|i| event(i, 10)).collect();
		let refs: Vec<&Event> = small.iter().collect();
		let split = calls(entries(&refs, false).unwrap_or_default());
		assert_eq!(
			split.iter().map(Vec::len).collect::<Vec<_>>(),
			vec![10, 10, 3]
		);
		assert_eq!(split[1][0].id, "0");
		assert_eq!(split[1][0].event_id, small[10].id);
		let big: Vec<Event> = (0..3).map(|i| event(i, 100 * 1024)).collect();
		let refs: Vec<&Event> = big.iter().collect();
		let split = calls(entries(&refs, false).unwrap_or_default());
		assert_eq!(split.iter().map(Vec::len).collect::<Vec<_>>(), vec![2, 1]);
		let body: serde_json::Value =
			serde_json::from_str(&send_body("https://q", &split[1])).unwrap_or_default();
		assert_eq!(body["QueueUrl"], "https://q");
		assert_eq!(body["Entries"][0]["Id"], "0");
		assert!(body["Entries"][0].get("EventId").is_none());
	}

	#[test]
	fn too_large_is_a_refusal() {
		let e = event(0, MAX_BYTES);
		assert!(entries(&[&e], false).is_err());
	}

	fn spec() -> ConnectorSpec {
		serde_json::from_value(serde_json::json!({
			"id": "c_q1", "kind": "sqs", "role": "destination", "pipeline": "p_x7k2",
			"settings": {"queue_url": "https://sqs.us-west-2.amazonaws.com/123456789012/q", "region": "us-west-2",
				"role_arn": "arn:aws:iam::123456789012:role/r", "external_id": "p_x7k2"}
		}))
		.unwrap_or_else(|e| panic!("{e}"))
	}

	/// Credentials not there yet (before the host's first write, or a container made without the
	/// variable) are `waiting`, tried again, and never a stop: the connector is made, and says why it waits.
	#[tokio::test]
	async fn without_credentials_it_waits() {
		let made = Sqs::with_base_file(&spec(), None);
		assert!(
			made.is_ok(),
			"an SQS connector without credentials is not stopped"
		);
		let mut sqs = made.unwrap_or_else(|e| panic!("{e}"));
		let unset = sqs.credentials().await.err();
		assert_eq!(unset.as_ref().map(|r| r.cause), Some(Cause::Waiting));
		assert!(unset.is_some_and(|r| r.text.contains("PHEME_AWS_CREDENTIALS_FILE")));

		let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
		let file = dir.path().join("aws.json");
		let missing = base_credentials(Some(&file), "c1", 0).await.err();
		assert_eq!(missing.as_ref().map(|r| r.cause), Some(Cause::Waiting));
		assert!(missing.is_some_and(|r| r.text.contains("aws.json")));

		let expired = r#"{"accessKeyId":"A","secretAccessKey":"S","sessionToken":"T","expiresAt":"2026-12-20T00:00:00Z"}"#;
		std::fs::write(&file, expired).unwrap_or_else(|e| panic!("{e}"));
		let now = crate::event::parse_rfc3339_micros("2026-12-20T00:00:01Z").unwrap_or_default();
		let old = base_credentials(Some(&file), "c1", now).await.err();
		assert_eq!(old.map(|r| r.cause), Some(Cause::Waiting));
		let before = crate::event::parse_rfc3339_micros("2026-12-19T23:00:00Z").unwrap_or_default();
		let fresh = base_credentials(Some(&file), "c1", before).await;
		assert_eq!(fresh.map(|c| c.access_key_id).ok().as_deref(), Some("A"));

		std::fs::write(&file, "not json").unwrap_or_else(|e| panic!("{e}"));
		let broken = base_credentials(Some(&file), "c1", before).await.err();
		assert_eq!(broken.map(|r| r.cause), Some(Cause::Outage));

		// Left out of the session: this connector says the host's why, another one goes on.
		let left = r#"{"accessKeyId":"A","secretAccessKey":"S","expiresAt":"2026-12-20T00:00:00Z","leftOut":{"c1":"this project's SQS roles do not fit one AWS session policy; 3 of 4 fit"}}"#;
		std::fs::write(&file, left).unwrap_or_else(|e| panic!("{e}"));
		let out = base_credentials(Some(&file), "c1", before).await.err();
		assert_eq!(out.as_ref().map(|r| r.cause), Some(Cause::Waiting));
		assert_eq!(
			out.map(|r| r.text).as_deref(),
			Some(
				"waiting for credentials: this project's SQS roles do not fit one AWS session policy; 3 of 4 fit"
			)
		);
		let other = base_credentials(Some(&file), "c2", before).await;
		assert_eq!(other.map(|c| c.access_key_id).ok().as_deref(), Some("A"));
		// No session at all (every one left out): a wait, never an outage.
		std::fs::write(
			&file,
			r#"{"leftOut":{"c1":"the role must be in your own AWS account"}}"#,
		)
		.unwrap_or_else(|e| panic!("{e}"));
		let ours = base_credentials(Some(&file), "c1", before).await.err();
		assert_eq!(
			ours.map(|r| r.text).as_deref(),
			Some("waiting for credentials: the role must be in your own AWS account")
		);
		let none = base_credentials(Some(&file), "c2", before).await.err();
		assert_eq!(none.map(|r| r.cause), Some(Cause::Waiting));
	}

	#[test]
	fn reads_assume_role_answer() {
		let xml = "<AssumeRoleResponse><AssumeRoleResult><Credentials>\
			<AccessKeyId>ASIA1</AccessKeyId><SecretAccessKey>s</SecretAccessKey>\
			<SessionToken>tok</SessionToken><Expiration>2026-12-20T22:00:00Z</Expiration>\
			</Credentials></AssumeRoleResult></AssumeRoleResponse>";
		let c = parse_assume_role(xml);
		assert_eq!(c.as_ref().map(|c| c.access_key_id.as_str()), Some("ASIA1"));
		assert!(c.and_then(|c| c.expires_micros()).is_some());
	}
}
