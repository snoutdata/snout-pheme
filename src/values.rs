//! Postgres text output into JSON, by the column's type, and the
//! pgoutput messages `pgoutput.rs` leaves as `Other`: truncate, origin and logical messages.
//!
//! `pgoutput.rs` and `replication.rs` are byte-for-byte copies of snout-realtime's (the test at the
//! end keeps them so), the way the servers carry `layout.rs` until snout-common has them.

use bytes::{Buf, Bytes};
use serde_json::{Map, Number, Value};

use crate::pgoutput::{self, Relation};

/// The OIDs whose text output becomes a JSON number, boolean or document.
const BOOL: u32 = 16;
const INT8: u32 = 20;
const INT2: u32 = 21;
const INT4: u32 = 23;
const OID: u32 = 26;
const JSON: u32 = 114;
const FLOAT4: u32 = 700;
const FLOAT8: u32 = 701;
const JSONB: u32 = 3802;

/// One value of a type, from its text.
pub fn json_value(type_oid: u32, text: &str) -> Value {
	match type_oid {
		BOOL => Value::Bool(text == "t"),
		INT2 | INT4 | INT8 | OID => text
			.parse::<i64>()
			.map(|n| Value::Number(n.into()))
			.unwrap_or_else(|_| Value::String(text.to_string())),
		// The digits as Postgres wrote them (arbitrary_precision keeps a number's text); NaN and
		// Infinity have no JSON number.
		FLOAT4 | FLOAT8 => serde_json::from_str::<Number>(text)
			.map(Value::Number)
			.unwrap_or_else(|_| Value::String(text.to_string())),
		JSON | JSONB => {
			serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()))
		}
		_ => Value::String(text.to_string()),
	}
}

/// A tuple as a row: the object, and the columns left out because they were TOASTed and unchanged.
pub fn row(relation: &Relation, values: &[pgoutput::Value]) -> (Map<String, Value>, Vec<String>) {
	let mut out = Map::new();
	let mut unchanged = Vec::new();
	for (column, value) in relation.columns.iter().zip(values) {
		match value {
			pgoutput::Value::Null => {
				out.insert(column.name.clone(), Value::Null);
			}
			pgoutput::Value::Unchanged => unchanged.push(column.name.clone()),
			pgoutput::Value::Text(t) => {
				out.insert(column.name.clone(), json_value(column.type_oid, t));
			}
		}
	}
	(out, unchanged)
}

/// The key columns of a row (the replica identity's).
pub fn key(relation: &Relation, row: &Map<String, Value>) -> Map<String, Value> {
	relation
		.columns
		.iter()
		.filter(|c| c.key)
		.filter_map(|c| row.get(&c.name).map(|v| (c.name.clone(), v.clone())))
		.collect()
}

/// What `pgoutput::decode` reports as `Other`, decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Extra {
	/// `O`: the transaction was applied by logical replication (Lepis copying rows).
	Origin { name: String },
	/// `T`: these relations were truncated.
	Truncate { relations: Vec<u32> },
	/// `M`: `pg_logical_emit_message` (sent with `messages 'true'`).
	Message {
		transactional: bool,
		prefix: String,
		content: Bytes,
	},
}

fn cstr(b: &mut Bytes) -> Option<String> {
	let end = b.iter().position(|c| *c == 0)?;
	let s = String::from_utf8(b.split_to(end).to_vec()).ok()?;
	b.advance(1);
	Some(s)
}

/// Decode an `O`, `T` or `M` message (protocol version 1, not streaming); anything else is `None`.
pub fn decode_extra(mut b: Bytes) -> Option<Extra> {
	if b.is_empty() {
		return None;
	}
	match b.get_u8() {
		b'O' => {
			if b.remaining() < 8 {
				return None;
			}
			b.advance(8);
			Some(Extra::Origin {
				name: cstr(&mut b)?,
			})
		}
		b'T' => {
			if b.remaining() < 5 {
				return None;
			}
			let n = b.get_i32().max(0) as usize;
			b.advance(1);
			if b.remaining() < n * 4 {
				return None;
			}
			Some(Extra::Truncate {
				relations: (0..n).map(|_| b.get_u32()).collect(),
			})
		}
		b'M' => {
			if b.remaining() < 9 {
				return None;
			}
			let transactional = b.get_u8() & 1 == 1;
			b.advance(8);
			let prefix = cstr(&mut b)?;
			if b.remaining() < 4 {
				return None;
			}
			let len = b.get_i32().max(0) as usize;
			if b.remaining() < len {
				return None;
			}
			Some(Extra::Message {
				transactional,
				prefix,
				content: b.split_to(len),
			})
		}
		_ => None,
	}
}

/// Microseconds since 2000-01-01 (the protocol's clock) as microseconds since the Unix epoch.
pub fn pg_to_unix_micros(pg: i64) -> i64 {
	pg + 946_684_800_000_000
}

#[cfg(test)]
mod tests {
	use super::*;

	// A value goes through serde_json twice (the stored log, then the connector) and must
	// come out exactly as Postgres wrote it.
	#[test]
	fn float8_and_big_json_numbers_survive_the_way() {
		let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
		let mut changed = 0;
		for _ in 0..10_000 {
			x ^= x << 13;
			x ^= x >> 7;
			x ^= x << 17;
			let f = f64::from_bits(x);
			if !f.is_finite() {
				continue;
			}
			let text = format!("{f:e}");
			let once = serde_json::to_string(&json_value(FLOAT8, &text)).unwrap();
			let twice: Value = serde_json::from_str(&once).unwrap();
			if twice.as_f64() != Some(f) {
				changed += 1;
			}
		}
		assert_eq!(changed, 0, "float8 values that changed on the way");
		let big =
			r#"{"n":123456789012345678901234567890,"m":0.1000000000000000055511151231257827}"#;
		let once = serde_json::to_string(&json_value(JSONB, big)).unwrap();
		let twice: Value = serde_json::from_str(&once).unwrap();
		assert_eq!(serde_json::to_string(&twice).unwrap(), big);
	}

	#[test]
	fn values_by_type() {
		assert_eq!(json_value(BOOL, "t"), Value::Bool(true));
		assert_eq!(json_value(INT8, "-42"), serde_json::json!(-42));
		assert_eq!(json_value(FLOAT8, "NaN"), serde_json::json!("NaN"));
		assert_eq!(json_value(JSONB, "{\"a\": 1}"), serde_json::json!({"a": 1}));
		// numeric stays a string: no precision is lost.
		assert_eq!(json_value(1700, "1.10"), serde_json::json!("1.10"));
	}

	#[test]
	fn a_logical_message() {
		let mut raw = vec![b'M', 1];
		raw.extend_from_slice(&0x10u64.to_be_bytes());
		raw.extend_from_slice(b"lepis.move\0");
		raw.extend_from_slice(&2i32.to_be_bytes());
		raw.extend_from_slice(b"{}");
		assert_eq!(
			decode_extra(Bytes::from(raw)),
			Some(Extra::Message {
				transactional: true,
				prefix: "lepis.move".into(),
				content: Bytes::from_static(b"{}"),
			})
		);
	}

	#[test]
	fn a_truncate() {
		let mut raw = vec![b'T'];
		raw.extend_from_slice(&2i32.to_be_bytes());
		raw.push(0);
		raw.extend_from_slice(&16384u32.to_be_bytes());
		raw.extend_from_slice(&16390u32.to_be_bytes());
		assert_eq!(
			decode_extra(Bytes::from(raw)),
			Some(Extra::Truncate {
				relations: vec![16384, 16390]
			})
		);
	}

	/// `pgoutput.rs` and `replication.rs` are realtime's, byte for byte, while both live in this workspace.
	#[test]
	fn the_copies_are_realtimes() {
		let root = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
		for (ours, theirs) in [
			(include_str!("pgoutput.rs"), "realtime/src/pgoutput.rs"),
			(
				include_str!("replication.rs"),
				"realtime/src/replication.rs",
			),
		] {
			if let Ok(text) = std::fs::read_to_string(format!("{root}/{theirs}")) {
				assert!(text == ours, "pheme's copy of {theirs} differs from it");
			}
		}
	}
}
