//! The core's API to the connectors, as both sides read it,
//! and the configuration both are given.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::event::Event;

/// What a batch holds: a first copy's rows, or changes from the stored log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BatchKind {
	Copy,
	Log,
}

/// `GET /v1/connectors/{id}/batch`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Batch {
	pub batch_id: String,
	pub kind: BatchKind,
	pub events: Vec<Event>,
}

/// `POST /v1/connectors/{id}/ack`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ack {
	pub batch_id: String,
}

/// `POST /v1/connectors/{id}/set-aside`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetAside {
	pub batch_id: String,
	pub event_ids: Vec<String>,
	pub error: String,
}

/// What a connector's child is going through.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChildState {
	Live,
	/// A source's first copy is under way.
	Copying,
	Retrying,
	/// Nothing to call with yet (an SQS connector before the host has written its credentials): it tries
	/// again by itself, and says why it waits.
	Waiting,
	/// Stopped with a message that needs a person (a source's value that does not fit, a setting
	/// refused): the child does not go on by itself.
	Stopped,
}

impl ChildState {
	/// As the status and `pheme.place` say it.
	pub fn word(self) -> &'static str {
		match self {
			ChildState::Live => "live",
			ChildState::Copying => "copying",
			ChildState::Retrying => "retrying",
			ChildState::Waiting => "waiting",
			ChildState::Stopped => "stopped",
		}
	}
}

/// `POST /v1/connectors/{id}/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChildStatus {
	pub state: ChildState,
	#[serde(default)]
	pub detail: Option<String>,
	#[serde(default)]
	pub attempts: u32,
}

/// `POST /v1/sources/{id}/events`: an outside source's changes in order.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceEvents {
	/// The source's own resume point after these events (a MySQL binlog file and offset).
	pub position: Value,
	/// The same point as 16 hex digits, for ordering.
	pub lsn: String,
	pub events: Vec<Event>,
}

/// `GET /v1/sources/{id}/position`: the last position that is in object storage.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SourcePosition {
	#[serde(default)]
	pub position: Option<Value>,
	#[serde(default)]
	pub lsn: Option<String>,
}

/// `PHEME_CONFIG`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
	#[serde(default)]
	pub pipelines: Vec<PipelineConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineConfig {
	pub id: String,
	pub source: SourceConfig,
	#[serde(default = "default_retention_days")]
	pub retention_days: u32,
	#[serde(default)]
	pub connectors: Vec<ConnectorConfig>,
}

fn default_retention_days() -> u32 {
	7
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum SourceConfig {
	/// The project's own nodes, these tables (`schema.table`).
	Project { tables: Vec<String> },
	/// An outside database through this source connector.
	Connector { connector: String },
}

/// A destination connector, as the core sees it (no secret).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorConfig {
	pub id: String,
	pub kind: String,
	#[serde(default)]
	pub keys_only: bool,
	#[serde(default = "one")]
	pub max_batch: u32,
	#[serde(default)]
	pub max_wait_ms: u64,
	#[serde(default)]
	pub set_aside_after: Option<u32>,
	/// Its rule: `schema.table` it takes, or all of the pipeline's.
	#[serde(default)]
	pub tables: Option<Vec<String>>,
	#[serde(default)]
	pub copy: CopyMode,
	/// Raised by the owner's "copy again": positions are forgotten and a new first copy made.
	#[serde(default)]
	pub copy_epoch: u32,
	/// How often each `schema.table` joined this stream's list: a count above the one it was last copied
	/// at is a first copy of that table, for a connector that copies. Missing means 0; it never goes down.
	#[serde(default)]
	pub table_added: std::collections::BTreeMap<String, u32>,
	/// How often each table was found made again (dropped and made, swapped by a rename): a count above the
	/// one copied at is a first copy of that table for every connector, whatever its `copy`.
	#[serde(default)]
	pub table_remade: std::collections::BTreeMap<String, u32>,
}

fn one() -> u32 {
	1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CopyMode {
	/// A first copy before following.
	#[default]
	Initial,
	/// From now.
	None,
}

/// Whether a source or a destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
	Source,
	Destination,
}

/// One entry of `PHEME_CONNECTORS`, as the supervisor receives it, secret included.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorSpec {
	pub id: String,
	pub kind: String,
	pub role: Role,
	pub pipeline: String,
	#[serde(default)]
	pub settings: Map<String, Value>,
	#[serde(default)]
	pub secret: Map<String, Value>,
	/// The core's view of it (batch size, wait, set aside), for a destination.
	#[serde(default)]
	pub delivery: Option<ConnectorConfig>,
}

/// `GET /v1/status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Status {
	pub pipelines: Vec<PipelineStatus>,
	pub local_bytes_used: u64,
	pub local_bytes_budget: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PipelineStatus {
	pub id: String,
	pub nodes: Vec<NodeStatus>,
	pub connectors: Vec<ConnectorStatus>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeStatus {
	pub node: String,
	/// `reading`, `stopped` (the log cannot be written), `waiting` (cannot connect).
	pub state: String,
	#[serde(default)]
	pub detail: Option<String>,
	/// Now minus the commit time of the last change in object storage, while changes are coming.
	pub delay_ms: Option<u64>,
	/// WAL bytes the node holds for the slot.
	pub retained_bytes: Option<u64>,
	pub shipped: Option<String>,
	/// Bytes of this node's log in object storage at the last hourly count; none before one.
	#[serde(default)]
	pub stored_bytes: Option<u64>,
	/// Bytes of it on the local disk, not yet in object storage or kept for reads.
	#[serde(default)]
	pub local_bytes: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConnectorStatus {
	pub id: String,
	/// `copying`, `live`, `retrying`, `waiting`, `gap`, `stopped`.
	pub state: String,
	#[serde(default)]
	pub detail: Option<String>,
	/// Now minus the commit time of the last change it confirmed, when it is behind.
	pub delay_ms: Option<u64>,
	pub set_aside: u64,
	pub attempts: u32,
	/// Rows its first copies have delivered, every node and table (the stuck-copy alert reads it). None: a source, whose
	/// rows its destinations count; 0 would be read as a copy that sends nothing.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub copied_rows: Option<u64>,
	/// How long ago the oldest change it has not delivered was stored, which is what retention counts from (a
	/// change may be far older than its storing: `delay_ms`). 0: nothing stored waits for it. None: not known, or
	/// a first copy is being made, whose changes retention keeps. Past any retention when some are gone already.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub oldest_stored_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_source_gives_no_count_of_rows_copied() {
		let source = ConnectorStatus {
			state: ChildState::Copying.word().to_string(),
			..ConnectorStatus::default()
		};
		let said = serde_json::to_value(&source).unwrap();
		assert_eq!(said["state"], "copying");
		assert!(said.get("copied_rows").is_none(), "{said}");
	}

	// The way through the core's API: a batch with a float8 and a 30-digit JSON number, as the
	// core serves it and a connector reads it, keeps every digit (serde_json arbitrary_precision), and the one
	// tagged enum (`SourceConfig`) still reads with it on.
	#[test]
	fn a_batch_keeps_its_numbers_through_the_api() {
		let float8 = "0.30000000000000004";
		let big = r#"{"n":123456789012345678901234567890,"m":0.1000000000000000055511151231257827,"e":-0.000000000000000000000000000001}"#;
		let mut event: Event = serde_json::from_value(serde_json::json!({
			"id": "home/0000000000003000/0", "node": "home", "lsn": "0/3000", "seq": 0, "xid": 1,
			"commit_time": "2026-12-23T00:00:00.000000Z", "schema": "public", "table": "t", "op": "insert",
			"key": {"id": 1}, "after": {"id": 1}, "source": "project"
		}))
		.expect("an event");
		let after = event.after.as_mut().expect("after");
		after.insert("f".into(), crate::values::json_value(701, float8));
		after.insert("j".into(), crate::values::json_value(3802, big));
		let batch = Batch {
			batch_id: "b".into(),
			kind: BatchKind::Log,
			events: vec![event],
		};
		let wire = serde_json::to_string(&batch).expect("served");
		let read: Batch = serde_json::from_str(&wire).expect("read by a connector");
		let after = read.events[0].after.as_ref().expect("after");
		assert_eq!(serde_json::to_string(&after["f"]).expect("f"), float8);
		assert_eq!(serde_json::to_string(&after["j"]).expect("j"), big);
		let source: SourceConfig =
			serde_json::from_str(r#"{"kind":"project","tables":["public.t"]}"#).expect("a source");
		assert!(matches!(source, SourceConfig::Project { tables } if tables == ["public.t"]));
	}
}
