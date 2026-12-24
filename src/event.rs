//! One row change, the same in the stored log and to every connector.
//!
//! A position is `(lsn, seq)`: the transaction's commit LSN (or an outside source's own position, as a
//! number) and the change's place in it. It orders one node's changes; nothing orders two nodes'.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// What happened to the row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Op {
	Insert,
	Update,
	Delete,
	Truncate,
	/// A row of a first copy.
	Read,
	/// Not a change: a chunk move's marker in a node's log. Never delivered.
	Marker,
	/// Not a row: a first copy of this table begins (every table copy: the first, one added, one made again,
	/// "copy again"). A barrier: what the receiver holds of the table may be cleared, and the copy's `read`
	/// rows follow. Sent once per copy of a table, before any of its rows; its id
	/// (`copy_start/<schema.table>/<copy count>`) stays the same if it is sent again after a crash.
	#[serde(rename = "copy_start")]
	CopyStart,
}

/// Where the event came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Source {
	/// The project's own nodes.
	Project,
	/// A first copy of the project's nodes.
	Copy,
	/// An outside database, through a source connector.
	Outside,
}

/// A place in one node's log.
#[derive(
	Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct Position {
	pub lsn: u64,
	pub seq: u32,
}

impl Position {
	pub const ZERO: Position = Position { lsn: 0, seq: 0 };

	pub fn new(lsn: u64, seq: u32) -> Position {
		Position { lsn, seq }
	}

	/// `00000000016B3748-00000003`, as segment names use it (sorts as it orders).
	pub fn key(&self) -> String {
		format!("{:016X}-{:08X}", self.lsn, self.seq)
	}

	/// The inverse of `key`.
	pub fn parse_key(s: &str) -> Option<Position> {
		let (lsn, seq) = s.split_once('-')?;
		if lsn.len() != 16 || seq.len() != 8 {
			return None;
		}
		Some(Position {
			lsn: u64::from_str_radix(lsn, 16).ok()?,
			seq: u32::from_str_radix(seq, 16).ok()?,
		})
	}
}

impl fmt::Display for Position {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{}/{}", lsn_text(self.lsn), self.seq)
	}
}

/// `0/16B3748`, as Postgres prints an LSN.
pub fn lsn_text(lsn: u64) -> String {
	format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// The inverse of `lsn_text`.
pub fn parse_lsn(s: &str) -> Option<u64> {
	let (hi, lo) = s.split_once('/')?;
	let hi = u64::from_str_radix(hi, 16).ok()?;
	let lo = u64::from_str_radix(lo, 16).ok()?;
	if hi > 0xFFFF_FFFF || lo > 0xFFFF_FFFF {
		return None;
	}
	Some((hi << 32) | lo)
}

/// A chunk move, as a marker in both nodes' logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveMarker {
	pub chunk: String,
	pub from: String,
	pub to: String,
	pub epoch: i64,
}

/// One row change.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
	/// `<node>/<lsn 16 hex>/<seq>`: how a receiver recognises a repeat.
	pub id: String,
	pub node: String,
	/// `0/16B3748` for a node; an outside source's own position as 16 hex digits.
	pub lsn: String,
	pub seq: u32,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub xid: Option<u32>,
	/// RFC 3339, microseconds, UTC.
	pub commit_time: String,
	pub schema: String,
	pub table: String,
	pub op: Op,
	/// The row's key (the replica identity's columns, or the primary key).
	#[serde(default)]
	pub key: Map<String, Value>,
	#[serde(default)]
	pub before: Option<Map<String, Value>>,
	#[serde(default)]
	pub after: Option<Map<String, Value>>,
	/// Columns of `after` that were TOASTed, did not change and were not sent.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub unchanged: Vec<String>,
	pub source: Source,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub marker: Option<MoveMarker>,
	/// Only in the log: more of its transaction follows, in a later append. A change without it at the log's end is
	/// its transaction's last. No destination is given it.
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub more: bool,
}

impl Event {
	/// Whether both are of one source transaction. Copied rows never are: many share one place.
	pub fn with(&self, other: &Event) -> bool {
		self.lsn == other.lsn
			&& self.node == other.node
			&& self.op != Op::Read
			&& other.op != Op::Read
	}

	/// About how many bytes it takes in memory: what limits how much is held at once.
	pub fn weight(&self) -> usize {
		let of = |m: &Option<Map<String, Value>>| m.as_ref().map_or(0, map_weight);
		300 + map_weight(&self.key) + of(&self.before) + of(&self.after)
	}

	/// The event id for a node and a position.
	pub fn make_id(node: &str, position: Position) -> String {
		format!("{node}/{:016X}/{}", position.lsn, position.seq)
	}

	/// This event's position, read back from `lsn` and `seq`.
	pub fn position(&self) -> Option<Position> {
		let lsn = parse_lsn(&self.lsn).or_else(|| u64::from_str_radix(&self.lsn, 16).ok())?;
		Some(Position::new(lsn, self.seq))
	}

	/// The same event with its rows taken off, for a keys-only connector.
	pub fn keys_only(&self) -> Event {
		Event {
			before: None,
			after: None,
			unchanged: Vec::new(),
			..self.clone()
		}
	}

	/// `schema.table:{"id":42}`: what one row is, for lanes, FIFO groups and ordering.
	pub fn row_identity(&self) -> String {
		format!(
			"{}.{}:{}",
			self.schema,
			self.table,
			Value::Object(self.key.clone())
		)
	}

	pub fn is_marker(&self) -> bool {
		self.op == Op::Marker
	}
}

/// Microseconds since the Unix epoch as RFC 3339 (`2026-12-20T21:04:05.123456Z`), with no date crate.
pub fn rfc3339_micros(unix_micros: i64) -> String {
	let secs = unix_micros.div_euclid(1_000_000);
	let micros = unix_micros.rem_euclid(1_000_000);
	let days = secs.div_euclid(86_400);
	let rem = secs.rem_euclid(86_400);
	let (y, m, d) = civil_from_days(days);
	format!(
		"{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{micros:06}Z",
		rem / 3600,
		(rem % 3600) / 60,
		rem % 60
	)
}

/// The inverse of `rfc3339_micros` for the strings it writes (and any `Z` or `+00:00` time with or
/// without a fraction).
pub fn parse_rfc3339_micros(s: &str) -> Option<i64> {
	let s = s.strip_suffix('Z').or_else(|| s.strip_suffix("+00:00"))?;
	let (date, time) = s.split_once('T')?;
	let mut dp = date.splitn(3, '-');
	let y: i64 = dp.next()?.parse().ok()?;
	let m: u32 = dp.next()?.parse().ok()?;
	let d: u32 = dp.next()?.parse().ok()?;
	let (hms, frac) = match time.split_once('.') {
		Some((a, b)) => (a, b),
		None => (time, ""),
	};
	let mut tp = hms.splitn(3, ':');
	let hh: i64 = tp.next()?.parse().ok()?;
	let mm: i64 = tp.next()?.parse().ok()?;
	let ss: i64 = tp.next()?.parse().ok()?;
	let mut micros: i64 = 0;
	for (i, c) in frac.chars().take(6).enumerate() {
		micros += i64::from(c.to_digit(10)?) * 10i64.pow(5 - i as u32);
	}
	let days = days_from_civil(y, m, d);
	Some(((days * 86_400) + hh * 3600 + mm * 60 + ss) * 1_000_000 + micros)
}

/// Howard Hinnant's algorithm: days since 1970-01-01 to (year, month, day).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
	let z = z + 719_468;
	let era = z.div_euclid(146_097);
	let doe = z.rem_euclid(146_097);
	let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
	let y = yoe + era * 400;
	let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	let mp = (5 * doy + 2) / 153;
	let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
	let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
	(if m <= 2 { y + 1 } else { y }, m, d)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
	let y = if m <= 2 { y - 1 } else { y };
	let era = y.div_euclid(400);
	let yoe = y.rem_euclid(400);
	let m = i64::from(m);
	let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
	let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
	era * 146_097 + doe - 719_468
}

/// Now, in microseconds since the Unix epoch.
pub fn now_micros() -> i64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map(|d| d.as_micros() as i64)
		.unwrap_or(0)
}

/// How long it is as JSON, without writing it anywhere: a row of megabytes is not held once more to be measured.
pub fn json_len<T: Serialize>(what: &T) -> serde_json::Result<usize> {
	struct Count(usize);
	impl std::io::Write for Count {
		fn write(&mut self, some: &[u8]) -> std::io::Result<usize> {
			self.0 += some.len();
			Ok(some.len())
		}
		fn flush(&mut self) -> std::io::Result<()> {
			Ok(())
		}
	}
	let mut count = Count(0);
	serde_json::to_writer(&mut count, what)?;
	Ok(count.0)
}

/// It as JSON, in a buffer of its size: one that grows is up to twice that, and both the old and the new while it does.
pub fn json_bytes<T: Serialize>(what: &T) -> serde_json::Result<Vec<u8>> {
	let mut body = Vec::with_capacity(json_len(what)?);
	serde_json::to_writer(&mut body, what)?;
	Ok(body)
}

fn map_weight(m: &Map<String, Value>) -> usize {
	m.iter().map(|(k, v)| 64 + k.len() + value_weight(v)).sum()
}

fn value_weight(v: &Value) -> usize {
	match v {
		Value::String(s) => s.len(),
		Value::Array(a) => a.iter().map(|v| 32 + value_weight(v)).sum(),
		Value::Object(m) => map_weight(m),
		_ => 16,
	}
}

#[cfg(test)]
mod tests {
	// The first change after a snapshot may commit exactly at the snapshot's LSN, so a
	// copied row and that change must never share an id (a receiver, or an SQS FIFO queue, skips known ids).
	#[test]
	fn a_copied_row_and_a_change_never_share_an_id() {
		for seq in 0..3 {
			let at = super::Position::new(0x3000, seq);
			assert_ne!(
				crate::copy::row_id("home", at),
				super::Event::make_id("home", at)
			);
		}
	}

	use super::*;

	#[test]
	fn a_body_is_as_long_as_measured() {
		let what = serde_json::json!({ "a": "\u{1}\"é\n", "b": [1, null, 2.5], "c": { "d": "x".repeat(5000) } });
		let body = json_bytes(&what).unwrap();
		assert_eq!(body, serde_json::to_vec(&what).unwrap());
		assert_eq!(
			(json_len(&what).unwrap(), body.capacity()),
			(body.len(), body.len())
		);
	}

	#[test]
	fn positions_sort_as_their_keys() {
		let a = Position::new(0x16B3748, 3);
		let b = Position::new(0x16B3748, 12);
		let c = Position::new(0x1_0000_0000, 0);
		assert!(a < b && b < c);
		assert!(a.key() < b.key() && b.key() < c.key());
		assert_eq!(Position::parse_key(&b.key()), Some(b));
	}

	#[test]
	fn lsn_round_trip() {
		assert_eq!(lsn_text(0x16B3748), "0/16B3748");
		assert_eq!(parse_lsn("1/A"), Some(0x1_0000_000A));
		assert_eq!(
			parse_lsn(&lsn_text(0xDEAD_BEEF_0000_0001)),
			Some(0xDEAD_BEEF_0000_0001)
		);
	}

	#[test]
	fn time_round_trip() {
		let t = 1_797_800_000_123_456;
		let s = rfc3339_micros(t);
		assert_eq!(parse_rfc3339_micros(&s), Some(t));
		assert_eq!(rfc3339_micros(0), "1970-01-01T00:00:00.000000Z");
		assert_eq!(
			parse_rfc3339_micros("2000-01-01T00:00:00Z"),
			Some(946_684_800_000_000)
		);
	}
}
