//! The core's API to the connectors, on 127.0.0.1 with a bearer token: a connector's routes take only its own token (`connector_token`), `/v1/status`
//! the base one. Every handler is a thin call into `serve.rs` or `source.rs`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::json;
use sha2::Sha256;
use tokio::io::AsyncReadExt;

use crate::api_types::{Ack, ChildStatus, PipelineStatus, SetAside, SourceEvents, Status};
use crate::heard::Heard;
use crate::restarts::{self, Restarts};
use crate::serve::Connector;
use crate::source::{self, SourceSlot};
use crate::status;
use crate::turns::{Given, Kept};

pub struct Api {
	pub token: String,
	pub connectors: HashMap<String, Arc<Connector>>,
	pub sources: HashMap<String, SourceSlot>,
	pub status: Arc<status::Board>,
	pub restarts: Arc<Restarts>,
	pub heard: Heard,
}

type Shared = Arc<Api>;

/// A connector's own bearer token: hex HMAC-SHA256(`PHEME_API_TOKEN`, its id). The supervisor hands each
/// child only its own, so one child cannot read or acknowledge another connector's batches.
pub fn connector_token(api_token: &str, id: &str) -> String {
	let mut mac = Hmac::<Sha256>::new_from_slice(api_token.as_bytes())
		.expect("HMAC takes a key of any length");
	mac.update(id.as_bytes());
	hex::encode(mac.finalize().into_bytes())
}

/// The bearer token is the base token (`id` none: `/v1/status`), or that connector's own (`id`).
fn authorised(api_token: &str, id: Option<&str>, headers: &HeaderMap) -> bool {
	let Some(given) = headers
		.get("authorization")
		.and_then(|v| v.to_str().ok())
		.and_then(|v| v.strip_prefix("Bearer "))
	else {
		return false;
	};
	let expected = id.map_or_else(
		|| api_token.to_string(),
		|id| connector_token(api_token, id),
	);
	// Constant time over the token's length.
	let (a, b) = (given.as_bytes(), expected.as_bytes());
	a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn error(status: StatusCode, message: impl Into<String>) -> Response {
	(status, Json(json!({ "error": message.into() }))).into_response()
}

macro_rules! guard {
	($api:expr, $headers:expr) => {
		if !authorised(&$api.token, None, &$headers) {
			return error(StatusCode::UNAUTHORIZED, "a bearer token is needed");
		}
	};
	($api:expr, $headers:expr, $id:expr) => {
		if !authorised(&$api.token, Some(&$id), &$headers) {
			return error(
				StatusCode::UNAUTHORIZED,
				"this connector's bearer token is needed",
			);
		}
		$api.heard.from(&$id, Instant::now());
	};
}

#[derive(Deserialize)]
struct BatchQuery {
	#[serde(default)]
	max: Option<usize>,
	#[serde(default)]
	wait_ms: Option<u64>,
}

async fn batch(
	State(api): State<Shared>,
	headers: HeaderMap,
	Path(id): Path<String>,
	Query(q): Query<BatchQuery>,
) -> Response {
	guard!(api, headers, id);
	let Some(c) = api.connectors.get(&id) else {
		return error(
			StatusCode::NOT_FOUND,
			format!("no destination connector {id}"),
		);
	};
	if !c.pipeline.is_opened() {
		return error(
			StatusCode::SERVICE_UNAVAILABLE,
			"the core has not opened this stream's logs yet; its status says why",
		);
	}
	let max = q.max.unwrap_or(c.cfg.max_batch as usize);
	let wait = Duration::from_millis(q.wait_ms.unwrap_or(20_000).min(60_000));
	let given = c.batch(max, wait).await;
	// It was there for all of the wait.
	api.heard.from(&id, Instant::now());
	match given {
		Ok(Some(Given::Memory(b))) => Json(&*b).into_response(),
		Ok(Some(Given::Disk(kept))) => match from_disk(kept).await {
			Ok(response) => response,
			Err(e) => error(
				StatusCode::SERVICE_UNAVAILABLE,
				format!("reading the batch back: {e}"),
			),
		},
		Ok(None) => StatusCode::NO_CONTENT.into_response(),
		Err(e) => error(StatusCode::SERVICE_UNAVAILABLE, e),
	}
}

/// A batch as it is on the disk, a little at a time.
async fn from_disk(kept: Arc<Kept>) -> std::io::Result<Response> {
	let file = tokio::fs::File::open(&kept.path).await?;
	let length = kept.bytes;
	let pieces = futures_util::stream::try_unfold((file, kept), |(mut file, kept)| async move {
		let mut some = bytes::BytesMut::with_capacity(64 * 1024);
		let n = file.read_buf(&mut some).await?;
		Ok::<_, std::io::Error>((n > 0).then(|| (some.freeze(), (file, kept))))
	});
	let body = axum::body::Body::from_stream(pieces);
	let headers = [
		(header::CONTENT_TYPE, "application/json".to_string()),
		(header::CONTENT_LENGTH, length.to_string()),
	];
	Ok((headers, body).into_response())
}

/// Whether a batch is still this connector's to write.
async fn still(
	State(api): State<Shared>,
	headers: HeaderMap,
	Path(id): Path<String>,
	Json(body): Json<Ack>,
) -> Response {
	guard!(api, headers, id);
	let Some(c) = api.connectors.get(&id) else {
		return error(
			StatusCode::NOT_FOUND,
			format!("no destination connector {id}"),
		);
	};
	match c.still(&body.batch_id).await {
		Ok(true) => StatusCode::NO_CONTENT.into_response(),
		Ok(false) => error(
			StatusCode::CONFLICT,
			"that batch is not the one outstanding",
		),
		Err(e) => error(StatusCode::SERVICE_UNAVAILABLE, e),
	}
}

async fn ack(
	State(api): State<Shared>,
	headers: HeaderMap,
	Path(id): Path<String>,
	Json(body): Json<Ack>,
) -> Response {
	guard!(api, headers, id);
	let Some(c) = api.connectors.get(&id) else {
		return error(
			StatusCode::NOT_FOUND,
			format!("no destination connector {id}"),
		);
	};
	match c.ack(&body.batch_id).await {
		Ok(true) => StatusCode::NO_CONTENT.into_response(),
		Ok(false) => error(
			StatusCode::CONFLICT,
			"that batch is not the one outstanding",
		),
		Err(e) => error(StatusCode::SERVICE_UNAVAILABLE, e),
	}
}

async fn set_aside(
	State(api): State<Shared>,
	headers: HeaderMap,
	Path(id): Path<String>,
	Json(body): Json<SetAside>,
) -> Response {
	guard!(api, headers, id);
	let Some(c) = api.connectors.get(&id) else {
		return error(
			StatusCode::NOT_FOUND,
			format!("no destination connector {id}"),
		);
	};
	match c
		.set_aside(&body.batch_id, &body.event_ids, &body.error)
		.await
	{
		Ok(true) => StatusCode::NO_CONTENT.into_response(),
		Ok(false) => error(
			StatusCode::CONFLICT,
			"that batch is not the one outstanding",
		),
		Err(e) => error(StatusCode::UNPROCESSABLE_ENTITY, e),
	}
}

async fn child_status(
	State(api): State<Shared>,
	headers: HeaderMap,
	Path(id): Path<String>,
	Json(body): Json<ChildStatus>,
) -> Response {
	guard!(api, headers, id);
	if let Some(c) = api.connectors.get(&id) {
		return match c.child_status(body).await {
			Ok(()) => StatusCode::NO_CONTENT.into_response(),
			Err(e) => error(StatusCode::SERVICE_UNAVAILABLE, e),
		};
	}
	if api.sources.contains_key(&id) {
		api.status.source_child(&id, body).await;
		return StatusCode::NO_CONTENT.into_response();
	}
	error(StatusCode::NOT_FOUND, format!("no connector {id}"))
}

/// Its work is under way and takes a while (`connect/steps.rs`): being heard is all there is to it.
async fn alive(State(api): State<Shared>, headers: HeaderMap, Path(id): Path<String>) -> Response {
	guard!(api, headers, id);
	StatusCode::NO_CONTENT.into_response()
}

/// When the connector's processes before this one ended, in seconds since 1970.
async fn ended(
	State(api): State<Shared>,
	headers: HeaderMap,
	Path(id): Path<String>,
	Json(times): Json<Vec<i64>>,
) -> Response {
	guard!(api, headers, id);
	if !api.connectors.contains_key(&id) && !api.sources.contains_key(&id) {
		return error(StatusCode::NOT_FOUND, format!("no connector {id}"));
	}
	api.restarts.connector(&id, &times, restarts::seconds());
	StatusCode::NO_CONTENT.into_response()
}

async fn source_events(
	State(api): State<Shared>,
	headers: HeaderMap,
	Path(id): Path<String>,
	Json(body): Json<SourceEvents>,
) -> Response {
	guard!(api, headers, id);
	let Some(slot) = api.sources.get(&id) else {
		return error(StatusCode::NOT_FOUND, format!("no source connector {id}"));
	};
	let Some(s) = slot.get() else {
		return error(StatusCode::SERVICE_UNAVAILABLE, source::NOT_OPEN);
	};
	if let Err(why) = s.log.writable().await {
		return error(StatusCode::SERVICE_UNAVAILABLE, why);
	}
	match s.accept(body).await {
		Ok(()) => StatusCode::NO_CONTENT.into_response(),
		Err(crate::source::Refused::Conflict(e)) => error(StatusCode::CONFLICT, e),
		Err(crate::source::Refused::Bad(e)) => error(StatusCode::BAD_REQUEST, e),
	}
}

async fn source_position(
	State(api): State<Shared>,
	headers: HeaderMap,
	Path(id): Path<String>,
) -> Response {
	guard!(api, headers, id);
	let Some(slot) = api.sources.get(&id) else {
		return error(StatusCode::NOT_FOUND, format!("no source connector {id}"));
	};
	let Some(s) = slot.get() else {
		return error(StatusCode::SERVICE_UNAVAILABLE, source::NOT_OPEN);
	};
	match s.position().await {
		Ok(p) => Json(p).into_response(),
		Err(e) => error(StatusCode::SERVICE_UNAVAILABLE, e),
	}
}

async fn status_all(State(api): State<Shared>, headers: HeaderMap) -> Response {
	guard!(api, headers);
	let mut pipelines: Vec<PipelineStatus> = api.status.pipelines().await;
	for p in &mut pipelines {
		for c in api.connectors.values().filter(|c| c.pipeline.id == p.id) {
			p.connectors.push(c.status().await);
		}
	}
	api.heard.tell(&mut pipelines, Instant::now());
	api.restarts.tell(&mut pipelines, restarts::seconds());
	let (used, budget) = api.status.local().await;
	Json(Status {
		pipelines,
		local_bytes_used: used,
		local_bytes_budget: budget,
	})
	.into_response()
}

/// The largest push a source may send: past the largest row the sources read (MySQL's max_allowed_packet
/// tops out at 1 GB), with room for its batch.
pub const SOURCE_PUSH_LIMIT: usize = 1 << 30;

pub fn router(api: Arc<Api>) -> axum::Router {
	axum::Router::new()
		.route("/v1/connectors/{id}/batch", get(batch))
		.route("/v1/connectors/{id}/ack", post(ack))
		.route("/v1/connectors/{id}/set-aside", post(set_aside))
		.route("/v1/connectors/{id}/still", post(still))
		.route("/v1/connectors/{id}/ended", post(ended))
		.route("/v1/connectors/{id}/alive", post(alive))
		.route("/v1/connectors/{id}/status", post(child_status))
		// A push may carry rows far past axum's 2 MB default (a MySQL longblob): one row too big for the
		// default would stop the source for good.
		.route(
			"/v1/sources/{id}/events",
			post(source_events).layer(axum::extract::DefaultBodyLimit::max(SOURCE_PUSH_LIMIT)),
		)
		.route("/v1/sources/{id}/position", get(source_position))
		.route("/v1/status", get(status_all))
		.with_state(api)
}

#[cfg(test)]
mod tests {
	use super::*;

	const BASE: &str = "0123456789abcdef0123456789abcdef";

	fn bearer(token: &str) -> HeaderMap {
		let mut h = HeaderMap::new();
		h.insert("authorization", format!("Bearer {token}").parse().unwrap());
		h
	}

	#[test]
	fn a_connector_token_is_the_hmac_of_its_id() {
		// printf c_a1 | openssl dgst -sha256 -hmac 0123456789abcdef0123456789abcdef
		assert_eq!(
			connector_token(BASE, "c_a1"),
			"8eb380c07f1cc9b7894a396445c23a405c0699a745fe9928d77d775734f49cf3"
		);
		assert_ne!(connector_token(BASE, "c_a1"), connector_token(BASE, "c_b2"));
		assert_ne!(
			connector_token(BASE, "c_a1"),
			connector_token("another base token of 32 chars!!", "c_a1")
		);
	}

	#[test]
	fn a_connector_route_takes_only_that_connector_token() {
		let own = connector_token(BASE, "c_a1");
		assert!(authorised(BASE, Some("c_a1"), &bearer(&own)));
		assert!(
			!authorised(BASE, Some("c_b2"), &bearer(&own)),
			"another connector's token"
		);
		assert!(
			!authorised(BASE, Some("c_a1"), &bearer(BASE)),
			"the base token"
		);
		assert!(
			!authorised(BASE, Some("c_a1"), &HeaderMap::new()),
			"no token"
		);
		assert!(
			!authorised(BASE, Some("c_a1"), &bearer(&own[..63])),
			"a shorter token"
		);
	}

	#[test]
	fn status_takes_only_the_base_token() {
		assert!(authorised(BASE, None, &bearer(BASE)));
		assert!(!authorised(
			BASE,
			None,
			&bearer(&connector_token(BASE, "c_a1"))
		));
	}
}
