//! The webhook destination: `POST url` with `{"events": [...]}`, signed.
//!
//! `Pheme-Signature: t=<unix>,v1=<hex hmac-sha256(signing_secret, "<t>.<body>")>`. With `lanes > 1` a
//! batch is split by a hash of the row, so one row's changes stay in one lane and in order; lanes are
//! sent at the same time. A truncate and a row whose key changed are calls of their own, after every
//! lane before them and before any after them; a table whose rows cannot be told apart is one lane
//! (`order.rs`). The batch is delivered when every call is.
//!
//! The URL's host is checked on every new connection (`address.rs`), redirects are not followed (a 3xx
//! is a refusal), and a refusal says the status only, never the destination's answer.

use std::collections::BTreeMap;
use std::time::Duration;

use hmac::{Hmac, Mac};
use serde::Deserialize;
use sha2::Sha256;

use crate::api_types::ConnectorSpec;
use crate::connect::address;
use crate::connect::deliver::{Cause, Destination, Progress, Refusal};
use crate::connect::order::stages;
use crate::connect::parse;
use crate::connect::steps::Steps;
use crate::event::Event;

#[derive(Debug, Deserialize)]
struct Settings {
	url: String,
	#[serde(default = "one")]
	lanes: u32,
	#[serde(default = "ten_seconds")]
	timeout_ms: u64,
	#[serde(default)]
	headers_public: BTreeMap<String, String>,
}

fn one() -> u32 {
	1
}

fn ten_seconds() -> u64 {
	10_000
}

#[derive(Deserialize)]
struct Secret {
	signing_secret: String,
	#[serde(default)]
	headers: BTreeMap<String, String>,
}

/// What a call takes beside its time limit.
const SPARE: Duration = Duration::from_secs(5);

pub struct Webhook {
	http: reqwest::Client,
	timeout: Duration,
	url: String,
	/// The URL as messages show it (`address::shown`).
	shown: String,
	lanes: u32,
	/// The public headers, then the secret ones.
	headers: Vec<(String, String)>,
	signing_secret: String,
	progress: Progress,
}

impl Webhook {
	pub fn new(spec: &ConnectorSpec) -> Result<Webhook, String> {
		let settings: Settings = parse("webhook settings", &spec.settings)?;
		let secret: Secret = parse("webhook secret", &spec.secret)?;
		let url = reqwest::Url::parse(&settings.url).map_err(|e| format!("webhook url: {e}"))?;
		address::check_url(&url)?;
		let timeout = Duration::from_millis(settings.timeout_ms.max(1));
		let http = reqwest::Client::builder()
			.timeout(timeout)
			.redirect(reqwest::redirect::Policy::none())
			.no_proxy()
			.dns_resolver(address::Checked::resolver())
			.build()
			.map_err(|e| e.to_string())?;
		let mut headers: Vec<(String, String)> = settings.headers_public.into_iter().collect();
		headers.extend(secret.headers);
		Ok(Webhook {
			http,
			timeout,
			shown: address::shown(&settings.url),
			url: settings.url,
			lanes: settings.lanes.max(1),
			headers,
			signing_secret: secret.signing_secret,
			progress: Progress::default(),
		})
	}

	/// One lane's events, in order: in one call, but for those that go one by one. The first refusal, of the call it was; the
	/// ones that arrived before it, in calls of their own, are told with it.
	async fn lane<'e>(
		&self,
		batch_id: &str,
		lane: &[&'e Event],
	) -> (Vec<&'e Event>, Result<(), Refusal>) {
		if !lane.iter().any(|e| self.progress.goes_alone(&e.id)) {
			let sent = self.send(batch_id, lane).await;
			return match sent {
				Ok(()) => (lane.to_vec(), Ok(())),
				Err(refusal) => (Vec::new(), Err(refusal)),
			};
		}
		let mut arrived = Vec::new();
		for e in lane {
			if self.progress.has(&e.id) {
				continue;
			}
			if let Err(refusal) = self.send(batch_id, &[*e]).await {
				return (arrived, Err(refusal));
			}
			arrived.push(*e);
		}
		(arrived, Ok(()))
	}

	/// One call with these events.
	async fn send(&self, batch_id: &str, events: &[&Event]) -> Result<(), Refusal> {
		#[derive(serde::Serialize)]
		struct Body<'a> {
			events: &'a [&'a Event],
		}
		// Written straight from the changes: they are not held once more on the way.
		let body = crate::event::json_bytes(&Body { events })
			.map_err(|e| Refusal::event(e.to_string()))?;
		let t = crate::event::now_micros() / 1_000_000;
		self.progress.steps.within(self.timeout + SPARE);
		let mut request = self
			.http
			.post(&self.url)
			.header("Content-Type", "application/json")
			.header(
				"Pheme-Signature",
				signature(self.signing_secret.as_bytes(), t, &body),
			)
			.header("Pheme-Batch", batch_id);
		for (name, value) in &self.headers {
			request = request.header(name, value);
		}
		let response = request
			.body(body)
			.send()
			.await
			.map_err(|e| Refusal::outage(format!("POST {}: {}", self.shown, chain(e))))?;
		let status = response.status();
		if status.is_success() {
			return Ok(());
		}
		if status.is_redirection() {
			return Err(Refusal::outage(format!(
				"POST {} answered {status}; redirects are not followed",
				self.shown
			)));
		}
		Err(Refusal {
			text: format!("POST {} answered {status}", self.shown),
			cause: cause(status.as_u16()),
			events: events.iter().map(|e| e.id.clone()).collect(),
		})
	}
}

impl Destination for Webhook {
	fn steps(&self) -> Steps {
		self.progress.steps.clone()
	}

	async fn deliver(&mut self, batch_id: &str, events: &[Event]) -> Result<(), Refusal> {
		self.progress.begin(batch_id);
		// Judged over the whole batch, so a call that goes again holds what it held before.
		for stage in stages(events, self.lanes) {
			let calls: Vec<Vec<&Event>> = stage
				.into_iter()
				.filter(|lane| lane.iter().any(|e| !self.progress.has(&e.id)))
				.collect();
			let results =
				futures_util::future::join_all(calls.iter().map(|lane| self.lane(batch_id, lane)))
					.await;
			let mut first_refusal = None;
			for (arrived, result) in results {
				for e in arrived {
					self.progress.mark(&e.id);
				}
				if let Err(refusal) = result {
					// The one about its events is the one that says what to do.
					if first_refusal.as_ref().is_none_or(|r: &Refusal| {
						r.cause == Cause::Outage && refusal.cause == Cause::Event
					}) {
						first_refusal = Some(refusal);
					}
				}
			}
			// What comes after waits for every lane of this stage.
			if let Some(refusal) = first_refusal {
				return Err(refusal);
			}
		}
		Ok(())
	}

	fn one_by_one(&mut self, events: &[String]) -> bool {
		self.progress.one_by_one(events)
	}
}

/// A request's error with its causes (where a refused address is said), without the URL reqwest puts in.
fn chain(e: reqwest::Error) -> String {
	let e = e.without_url();
	let mut text = e.to_string();
	let mut source = std::error::Error::source(&e);
	while let Some(cause) = source {
		text.push_str(": ");
		text.push_str(&cause.to_string());
		source = cause.source();
	}
	text
}

/// What a status is about. Only an answer that can only mean these events counts as a refusal of
/// them; a login, a wrong path, a timeout, throttling and every 5xx are the destination's own state.
fn cause(status: u16) -> Cause {
	match status {
		400 | 409 | 413 | 415 | 422 => Cause::Event,
		_ => Cause::Outage,
	}
}

/// `t=<unix>,v1=<hex hmac-sha256(secret, "<t>.<body>")>`.
pub fn signature(secret: &[u8], t: i64, body: &[u8]) -> String {
	let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC takes a key of any length");
	mac.update(t.to_string().as_bytes());
	mac.update(b".");
	mac.update(body);
	format!("t={t},v1={}", hex::encode(mac.finalize().into_bytes()))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::event::{Op, Source};

	fn event(seq: u32, id: i64) -> Event {
		let mut key = serde_json::Map::new();
		key.insert("id".into(), id.into());
		let mut after = key.clone();
		after.insert("n".into(), seq.into());
		Event {
			id: format!("home/0000000000000001/{seq}"),
			node: "home".into(),
			lsn: "0/1".into(),
			seq,
			xid: None,
			commit_time: "2026-12-20T00:00:00.000000Z".into(),
			schema: "public".into(),
			table: "orders".into(),
			op: Op::Update,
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
	fn signature_is_hmac_of_time_dot_body() {
		// printf '1797800000.{"events":[]}' | openssl dgst -sha256 -hmac whsec_test
		assert_eq!(
			signature(b"whsec_test", 1_797_800_000, br#"{"events":[]}"#),
			"t=1797800000,v1=bd5f1b4948d8cf54df0812df78f373cd6c95729a103d3070687f7d5bf5b2a10c"
		);
	}

	/// 25: only an answer about the events counts towards `set_aside_after`.
	#[test]
	fn what_an_answer_is_about() {
		for status in [400, 409, 413, 415, 422] {
			assert_eq!(cause(status), Cause::Event, "{status}");
		}
		for status in [
			301, 401, 403, 404, 405, 407, 408, 410, 421, 423, 425, 429, 500, 502, 503, 504,
		] {
			assert_eq!(cause(status), Cause::Outage, "{status}");
		}
	}

	#[test]
	fn lanes_keep_each_rows_order() {
		let events: Vec<Event> = (0..40).map(|seq| event(seq, i64::from(seq % 7))).collect();
		let made = stages(&events, 4);
		assert_eq!(made.len(), 1);
		let lanes = &made[0];
		assert!(lanes.len() > 1);
		assert_eq!(lanes.iter().map(Vec::len).sum::<usize>(), events.len());
		for row in 0..7 {
			// Every change of one row is in one lane, in the batch's order.
			let holding: Vec<&Vec<&Event>> = lanes
				.iter()
				.filter(|lane| lane.iter().any(|e| e.key["id"] == row))
				.collect();
			assert_eq!(holding.len(), 1);
			let seqs: Vec<u32> = holding[0]
				.iter()
				.filter(|e| e.key["id"] == row)
				.map(|e| e.seq)
				.collect();
			assert!(seqs.windows(2).all(|w| w[0] < w[1]));
		}
		assert_eq!(stages(&events, 1).concat().len(), 1);
	}
}
