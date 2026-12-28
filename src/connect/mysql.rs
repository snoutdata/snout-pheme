//! The MySQL source: a first copy, then the binlog in row
//! form, as events pushed to the core in order (`POST /v1/sources/{id}/events`).
//!
//! - **Checked first:** `binlog_format = ROW` and `binlog_row_image = FULL`, the database is in the
//!   binlog, every table has a primary key (or a unique key of NOT NULL columns, `Table::unique`), a character set the events can carry and no foreign key
//!   that changes its rows by itself (MySQL does not write those changes; started from a settings file it sees its target, and has it make them, `foreign.rs`). Otherwise the source stops
//!   with a sentence.
//! - **Where it starts:** `GET /v1/sources/{id}/position`. None is a first copy: a second connection
//!   holds the tables' read lock (`FLUSH TABLES … WITH READ LOCK`, or `LOCK TABLES … READ` where that is
//!   refused) while the copy's connection starts its `START TRANSACTION WITH CONSISTENT SNAPSHOT` and
//!   the binlog position is read, then lets go. The core saves that position before any row is sent.
//!   Each table is read in primary key order, 1,000 rows a page, as `read` events.
//! - **A first copy that was interrupted** is made again, from a new snapshot, and the binlog is still
//!   followed from the FIRST copy's position: a row deleted between the two gets its delete. Each try's
//!   rows are at a place of their own (`copy_lsn`), above the last try's and below every change after
//!   the first position, so the core takes none of them for a repeat.
//! - **The binlog:** from that position, one transaction at a time. Every event of a transaction
//!   has its commit's position as `lsn` (binlog file number << 32 | offset, 16 hex digits) and its
//!   place in it as `seq`; node `src:<id>`. The position holds the tables' columns as they were there,
//!   the server's uuid and the binlog file's time, so a source that stopped reads its backlog with the
//!   columns it was written with, and another server's binlog is never read as this one's.
//! - **A transaction too large to hold** (`HOLD_BYTES`, `HOLD_PART_BYTES`) goes on as it is read: to the core in parts, all at the place of
//!   its first rows (`Part`), and a restart goes on after the last part stored; from a settings file into one open
//!   transaction in the project (`Door::begin_large`).
//! - **One connection to the core** (`source_link.rs`): when it breaks, everything after the place the
//!   core saved is read and sent again; the core drops what it has.
//!
//! A value that does not fit Postgres stops the stream (status `stopped`) and is never altered, and so
//! does a change the binlog does not carry as rows (`mysql_statement.rs`). The host is resolved and
//! checked at each connection (`address.rs`), which goes to the address checked, the certificate still
//! verified against the host's name.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use mysql_async::binlog::events::{EventData, OptionalMetaExtractor, RowsEventData, TableMapEvent};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use mysql_async::{BinlogStreamRequest, Conn, OptsBuilder, Row, Value};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};

use crate::api_types::{ChildState, ConnectorSpec, SourceEvents};
use crate::connect::address;
use crate::connect::authority;
use crate::connect::charset;
use crate::connect::deliver::Backoff;
use crate::connect::fit;
use crate::connect::foreign::{self, Foreign, ForeignKey, Rule, same_keys};
use crate::connect::home::{Home, Link};
use crate::connect::mysql_statement::{self, Change, Statement, Step, Where};
use crate::connect::mysql_value::{Column, Misfit, binlog_to_json, to_json};
use crate::connect::parse;
use crate::connect::place::{PLACE_COPY_AGAIN, Target, dies_at};
use crate::connect::settings::Private;
use crate::connect::source_link::LinkError;
use crate::connect::steps::Steps;
use crate::event::{Event, Op, Position, Source, now_micros, rfc3339_micros};
use crate::limit;

const PAGE: usize = 1000;
/// A quiet stretch of the binlog (no change to our tables) still moves the resume point this often,
/// so a restart never asks for a file MySQL has purged since.
const POSITION_EVERY: Duration = Duration::from_secs(30);
/// A core that restarted is noticed within this, changes or none: what it had not stored goes again.
const ASK_CORE_EVERY: Duration = Duration::from_secs(5);
/// MySQL sends a heartbeat this often on an idle binlog; three missed is a dead connection.
const HEARTBEAT_NANOS: u64 = 30_000_000_000;
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(90);
/// One push's events at most (the core takes a body of 2 MB); a transaction may be several.
const PUSH_BYTES: usize = 1024 * 1024;
/// Small transactions that follow each other closely go to the project as one: up to this many changes, this long, or
/// until the binlog is this quiet. Each stays whole and in order.
const GATHER_EVENTS: usize = 1000;
/// What is held in memory at most, of the stream and of the first copy, before it is sent on (`Event::weight`): one
/// change larger than this goes alone. A transaction above it is written as it is read (`Door::begin_large`).
const HOLD_BYTES: usize = 8 * 1024 * 1024;
/// The same of one transaction on its way to the core, which takes it in calls of `PUSH_BYTES`: less, since the
/// connectors share a container of 128 MB, and the next rows are already in memory when a part is sent.
const HOLD_PART_BYTES: usize = 2 * 1024 * 1024;
/// How long MySQL waits for the first copy to read on, while the project takes a page or is away.
const COPY_WAITS_SECS: u64 = 900;
const GATHER_FOR: Duration = Duration::from_millis(500);
const GATHER_QUIET: Duration = Duration::from_millis(15);
/// The tries of one first copy. Each has a byte of the binlog's own numbering (`copy_lsn`), and the
/// smallest transaction MySQL writes is longer than this.
const COPY_TRIES: u32 = 100;
/// The first copy's snapshot is held this long for a project that went away.
const HOLD_COPY: Duration = Duration::from_secs(600);
/// A run this long starts the backoff over.
const STEADY: Duration = Duration::from_secs(60);
/// The longest a query of a first copy is taken to be at work: one page, or a look at all of a table's keys.
const STEP_WITHIN: Duration = Duration::from_secs(600);

#[derive(Debug, Deserialize)]
struct Settings {
	host: String,
	#[serde(default = "default_port")]
	port: u16,
	database: String,
	/// One at least: `new` says so in words. `null` is what a source saved before they were asked for has.
	#[serde(default, deserialize_with = "none_as_empty")]
	tables: Vec<String>,
	server_id: u32,
	/// `require` (the default) or `disable`.
	#[serde(default)]
	tls: Option<String>,
	#[serde(default)]
	zero_dates: ZeroDates,
	/// By table, the columns that are never read: not in a copy, and passed over in the binlog's rows.
	#[serde(default)]
	skip_columns: BTreeMap<String, Vec<String>>,
	/// The authority that signed the server's certificate, as PEM, trusted in place of those trusted without it
	/// (`authority.rs`).
	#[serde(default)]
	ca_certificate: Option<String>,
}

fn none_as_empty<'de, D: serde::Deserializer<'de>>(from: D) -> Result<Vec<String>, D::Error> {
	Ok(Option::deserialize(from)?.unwrap_or_default())
}

/// What a zero date (`0000-00-00`) does to the stream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ZeroDates {
	#[default]
	Stop,
	/// Read as NULL, and counted (`BinlogPosition::nulled`).
	Null,
}

/// Values read as NULL, by `table.column`.
type Counts = BTreeMap<String, u64>;

fn default_port() -> u16 {
	3306
}

#[derive(Deserialize)]
struct Secret {
	username: String,
	password: String,
}

/// A place in the binlog: the source's own position, as the core keeps it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BinlogPosition {
	pub file: String,
	pub pos: u64,
	/// Set while a first copy is under way: a restart copies again, and follows from this place.
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub copying: bool,
	/// The first copy's tries so far.
	#[serde(default, skip_serializing_if = "is_zero")]
	pub copy_try: u32,
	/// The server whose binlog this is (`@@server_uuid`).
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub server: Option<String>,
	/// When the server began this file: another of the same name (RESET MASTER) has another time.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub file_time: Option<u32>,
	/// The tables read, with their columns at this place.
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub tables: BTreeMap<String, Table>,
	/// The zero dates read as NULL up to this place, in the rows as they were written: moved with the
	/// place, so a restart counts none twice. An interrupted first copy counts from nothing again.
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub nulled: Counts,
	/// How far an unfinished first copy is, where the place is kept with the rows.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub copied: Option<Copied>,
	/// From a settings file: from which database into which schema. Another one is another source.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub route: Option<Route>,
	/// From a settings file: the tables' foreign keys that change rows by themselves, as the target makes them too.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub keys: Vec<ForeignKey>,
	/// The tables the target's foreign keys tie to each other (`foreign.rs`): empty before the first copy.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub tied: Vec<String>,
	/// The snapshot the tied tables were copied from. What the binlog says of them up to here is in it already.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tied_from: Option<u64>,
	/// How often the large transaction after this place was begun (`Door::begin_large` counts it).
	#[serde(default, skip_serializing_if = "is_zero")]
	pub begun: u32,
	/// How much of the transaction after this place the stored log has already.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub part: Option<Part>,
}

/// A transaction too large to hold goes to the core as it is read, its end not known yet: its changes are at the place
/// of its first rows, after everything before it and before its own end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Part {
	/// The place its changes have.
	lsn: u64,
	/// The next change's number in it.
	seq: u32,
	/// Its rows events read, of every table: how a restart, which reads it from its beginning, knows what to pass over.
	rows_events: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Route {
	database: String,
	schema: String,
}

fn is_zero(n: &u32) -> bool {
	*n == 0
}

impl BinlogPosition {
	/// File number << 32 | offset (`mysql-bin.000123` at 4567 is `0000007B000011D7`).
	pub fn lsn(&self) -> Option<u64> {
		let number: u32 = self.file.rsplit('.').next()?.parse().ok()?;
		let pos = u32::try_from(self.pos).ok()?;
		Some((u64::from(number) << 32) | u64::from(pos))
	}

	/// Where the rows of this first copy's current try are: a few bytes past the position, before the
	/// end of any transaction that can follow it.
	fn copy_lsn(&self) -> Option<u64> {
		Some(self.lsn()? + u64::from(self.copy_try))
	}

	/// Whether a table's rows are as they were at `place`, or later, already.
	fn has(&self, table: &str, place: u64) -> bool {
		self.tied_from.is_some_and(|from| place <= from) && self.tied.iter().any(|t| t == table)
	}

	fn numbered(&self) -> Result<u64, Stop> {
		self.lsn().ok_or_else(|| {
			Stop::Stopped(format!(
				"{} at {} is not a binlog place Pheme can number (a file name ending in a number, an offset within 4 GiB)",
				self.file, self.pos
			))
		})
	}
}

/// Why a run ended: worth another try, or waiting for a person.
#[derive(Debug, PartialEq, Eq)]
enum Stop {
	Retry(String),
	Stopped(String),
}

impl From<mysql_async::Error> for Stop {
	fn from(e: mysql_async::Error) -> Stop {
		if let mysql_async::Error::Server(server) = &e
			&& server.code == 1236
			&& binlog_gone(&server.message)
		{
			return Stop::Stopped(format!(
				"MySQL no longer has the binlog this source had reached ({}). {COPY_AGAIN}",
				server.message
			));
		}
		Stop::Retry(format!("MySQL: {e}"))
	}
}

/// Whether error 1236 says the place asked for is not in the binlog any more, or not one of its places: another try gets the
/// same answer. Its other causes (two readers with one server_id, say) may pass.
fn binlog_gone(message: &str) -> bool {
	[
		"Could not find first log file",
		"purged",
		"position > file size",
		"bogus data in log event",
	]
	.iter()
	.any(|said| message.contains(said))
}

impl From<Misfit> for Stop {
	fn from(m: Misfit) -> Stop {
		Stop::Stopped(m.text)
	}
}

impl From<LinkError> for Stop {
	fn from(e: LinkError) -> Stop {
		match e {
			LinkError::Lost(why) | LinkError::Refused(_, why) => Stop::Retry(why),
			LinkError::Stopped(why) => Stop::Stopped(why),
		}
	}
}

/// What a person has to do when a table's history can no longer be followed.
const COPY_AGAIN: &str = "Its changes can no longer be followed from here; remove this source and add it again for a new first copy.";

/// A sentence as a copy started from a settings file says it: there is no source to remove, and it is made again another way.
fn for_settings_file(why: &str) -> String {
	why.replace(
		"remove this source and add it again for a new first copy",
		PLACE_COPY_AGAIN,
	)
	.replace(
		"Remove this source and add it again for a new one",
		&format!("To begin it again, {PLACE_COPY_AGAIN}"),
	)
}

/// A source table: its columns in order and its key's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Table {
	columns: Vec<Column>,
	key: Vec<usize>,
	/// The unique key `key` is, on a table read with no primary key. Kept while it lasts: a row is told by
	/// the same columns in every event, whatever keys the table gains.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	unique: Option<String>,
	/// Set while the binlog is read behind the table: what was taken from the table as it is now.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	ahead: Option<Ahead>,
}

/// MySQL says only what a table is now, and the binlog tells of an ALTER when more may have followed. What an
/// ALTER says is certain; what was read from the table with it is not, until the binlog is past that moment.
/// Kept in the place, so a restart does not forget that rows were read so.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Ahead {
	/// The binlog's end when the table was read.
	until: u64,
	/// The columns whose types come from that reading.
	columns: Vec<String>,
	/// Rows were read with them, when `until` was this.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	read: Option<u64>,
}

/// Two columns of one name: MySQL compares them without case.
fn same_name(a: &str, b: &str) -> bool {
	a.to_lowercase() == b.to_lowercase()
}

impl Table {
	fn key_names(&self) -> Vec<&str> {
		self.key
			.iter()
			.map(|&i| self.columns[i].name.as_str())
			.collect()
	}

	/// Whether `change`, at `place`, says that rows were read with columns they were not written with: they were
	/// read with what the table became later, and this is what made it so.
	fn misread(&self, change: &Change, place: u64) -> bool {
		let Some(ahead) = &self.ahead else {
			return false;
		};
		if ahead.read.is_none_or(|until| place > until) {
			return false;
		}
		let taken = |name: &str| ahead.columns.iter().any(|c| same_name(c, name));
		match change {
			Change::Keys => false,
			Change::Columns(steps) => steps.iter().any(|step| match step {
				Step::Add(name, _) | Step::Drop(name) => taken(name),
				Step::Rename(from, to) => taken(from) || taken(to),
			}),
			Change::Unknown => true,
		}
	}

	/// The table after `change` at `place`. `now` is what MySQL says it is, read when the binlog's end was
	/// `until`: later changes may be in it, so only what `change` does not say is taken from it.
	fn altered(&self, change: &Change, mut now: Table, place: u64, until: u64) -> Table {
		let known = match change {
			Change::Keys => Some((self.columns.clone(), Vec::new())),
			Change::Columns(steps) => stepped(&self.columns, steps, &now.columns),
			Change::Unknown => None,
		};
		let names = self.key_names();
		if now.key_names() == names
			&& let Some((columns, added)) = known
			&& let Some(key) = names
				.iter()
				.map(|k| columns.iter().position(|c| c.name == *k))
				.collect::<Option<Vec<usize>>>()
		{
			let was = self.ahead.as_ref();
			let mut taken: Vec<String> = was
				.map(|a| a.columns.as_slice())
				.unwrap_or_default()
				.iter()
				.filter_map(|name| match change {
					Change::Columns(steps) => renamed(name, steps),
					_ => Some(name.clone()),
				})
				.collect();
			taken.extend(added);
			return Table {
				columns,
				key,
				unique: now.unique,
				ahead: (until > place && !taken.is_empty()).then(|| Ahead {
					until,
					columns: taken,
					read: was.and_then(|a| a.read),
				}),
			};
		}
		now.ahead = (until > place).then(|| Ahead {
			until,
			columns: now.columns.iter().map(|c| c.name.clone()).collect(),
			read: None,
		});
		now
	}
}

/// A column's name after these steps; None when it is dropped.
fn renamed(name: &str, steps: &[Step]) -> Option<String> {
	for step in steps {
		match step {
			Step::Drop(gone) if same_name(gone, name) => return None,
			Step::Rename(from, to) if same_name(from, name) => return Some(to.clone()),
			_ => {}
		}
	}
	Some(name.to_string())
}

/// The columns after an ALTER of these steps, and the names of those it adds: their types are `now`'s, the
/// statement's own text is not read for them. None when a step does not fit.
fn stepped(was: &[Column], steps: &[Step], now: &[Column]) -> Option<(Vec<Column>, Vec<String>)> {
	let at = |columns: &[Column], name: &str| columns.iter().position(|c| same_name(&c.name, name));
	let renames = steps.iter().any(|s| matches!(s, Step::Rename(..)));
	for step in steps {
		match step {
			Step::Drop(name) | Step::Rename(name, _) => {
				at(was, name)?;
			}
			// Which of the two names it means is MySQL's to know.
			Step::Add(_, Where::After(_)) if renames => return None,
			Step::Add(..) => {}
		}
	}
	// As MySQL does: what the table had first, all at once, then the new ones in their order.
	let mut columns: Vec<Column> = was
		.iter()
		.filter_map(|c| {
			Some(Column {
				name: renamed(&c.name, steps)?,
				..c.clone()
			})
		})
		.collect();
	let mut added = Vec::new();
	for step in steps {
		let Step::Add(name, place) = step else {
			continue;
		};
		if at(&columns, name).is_some() {
			return None;
		}
		let new = now[at(now, name)?].clone();
		added.push(new.name.clone());
		let i = match place {
			Where::Last => columns.len(),
			Where::First => 0,
			Where::After(other) => at(&columns, other)? + 1,
		};
		columns.insert(i, new);
	}
	Some((columns, added))
}

/// One part of a unique index, from `information_schema.statistics`, in the index's order.
#[derive(Debug, Clone)]
struct IndexPart {
	index: String,
	/// None: an expression.
	column: Option<String>,
	/// Only this much of the column.
	prefix: Option<u64>,
	nullable: bool,
}

/// `index_name`, `column_name`, `sub_part`, `nullable`.
type IndexRow = (String, Option<String>, Option<u64>, Option<String>);

/// The columns that tell a row, and the unique key's name when it is not the primary key.
type Key = (Vec<usize>, Option<String>);

/// A table's key: its primary key, or else its smallest unique key (then the first by name) whose columns
/// are all NOT NULL and whole. `before`, the key the table was read with until now, stays while a unique
/// key; what became of it otherwise is the error.
fn key_of(
	name: &str,
	columns: &[Column],
	parts: &[IndexPart],
	before: Option<&Table>,
) -> Result<Key, String> {
	let mut indexes: BTreeMap<&str, Vec<&IndexPart>> = BTreeMap::new();
	for part in parts {
		indexes.entry(&part.index).or_default().push(part);
	}
	let place = |c: &str| columns.iter().position(|column| column.name == c);
	if let Some(primary) = indexes.get("PRIMARY")
		&& before.is_none_or(|b| b.unique.is_none())
	{
		let key: Option<Vec<usize>> = primary
			.iter()
			.map(|p| p.column.as_deref().and_then(place))
			.collect();
		return key
			.map(|key| (key, None))
			.ok_or_else(|| format!("{name}'s primary key names a column it does not list"));
	}
	let usable: Vec<(&str, Vec<usize>)> = indexes
		.iter()
		.filter_map(|(index, parts)| {
			let key: Option<Vec<usize>> = parts
				.iter()
				.map(|p| {
					p.column
						.as_deref()
						.filter(|_| p.prefix.is_none() && !p.nullable)
						.and_then(place)
				})
				.collect();
			Some((*index, key?))
		})
		.collect();
	let Some(before) = before else {
		return usable
			.into_iter()
			.min_by_key(|(index, key)| (key.len(), *index))
			.map(|(index, key)| (key, Some(index.to_string())))
			.ok_or_else(|| {
				format!(
					"{name} has no primary key, and no unique key whose columns are all NOT NULL and whole (not a prefix or an expression); Pheme needs one to say which row changed"
				)
			});
	};
	let Some(was) = &before.unique else {
		return Err(format!(
			"{name} no longer has the primary key its rows were told apart by. {COPY_AGAIN}"
		));
	};
	// By its columns: renamed, or made again beside itself, it tells the same rows apart.
	let names = before.key_names();
	let same: Option<Vec<usize>> = names.iter().map(|c| place(c)).collect();
	let mut wanted = same.clone().unwrap_or_default();
	wanted.sort_unstable();
	let kept = usable.iter().find(|(_, key)| {
		let mut key = key.clone();
		key.sort_unstable();
		!key.is_empty() && key == wanted
	});
	match (same, kept) {
		(Some(key), Some((index, _))) => Ok((key, Some(index.to_string()))),
		_ => Err(format!(
			"{name} no longer has the unique key {was} on ({}), all NOT NULL, that its rows were told apart by. {COPY_AGAIN}",
			names.join(", ")
		)),
	}
}

/// How the first copy asks for the rows after a key: each key column as it is compared and selected, and
/// the mark for its value. In the key's own order: MySQL orders an enum and a set by their number but
/// compares them with a text by label, and compares bits with a text as a number the text does not hold,
/// so rows were passed over. A decimal's value goes as a text, and is made a decimal again.
fn page_key(table: &Table) -> (Vec<String>, Vec<String>) {
	table
		.key
		.iter()
		.map(|&i| {
			let c = &table.columns[i];
			let name = quote(&c.name);
			match c.data_type.as_str() {
				"enum" | "set" | "bit" => (format!("cast({name} as unsigned)"), "?".to_string()),
				"decimal" | "numeric" => {
					let size = c
						.column_type
						.split_once('(')
						.and_then(|(_, rest)| rest.split_once(')'))
						.map_or("65,30", |(size, _)| size);
					(name, format!("cast(? as decimal({size}))"))
				}
				_ => (name, "?".to_string()),
			}
		})
		.unzip()
}

/// Which rows come after a key, in the form MySQL finds by the index: `a > ? or (a = ? and b > ?)`. A row
/// comparison, `(a, b) > (?, ?)`, and an enum compared as a number read the index from its start for every page. The
/// key's values are as `page_key` selects them.
fn after_key(table: &Table, last: &[Value]) -> (String, Vec<Value>) {
	let (keys, marks) = page_key(table);
	let mut values = Vec::new();
	let mut ways = Vec::new();
	for end in 0..last.len() {
		let mut all = Vec::new();
		for i in 0..=end {
			let column = &table.columns[table.key[i]];
			let name = quote(&column.name);
			let number = match last[i] {
				Value::UInt(n) => n as usize,
				Value::Int(n) => n as usize,
				_ => 0,
			};
			let labels = match column.data_type.as_str() {
				"enum" => column.labels(),
				_ => Vec::new(),
			};
			let label = |l: &String| Value::Bytes(l.clone().into_bytes());
			// An enum by its labels, all that come later; its empty error value (0) has none.
			let by_label = number > 0 && number <= labels.len();
			all.push(match (i == end, column.data_type.as_str()) {
				(false, _) if by_label => {
					values.push(label(&labels[number - 1]));
					format!("{name} = ?")
				}
				(true, _) if by_label => {
					let later = &labels[number..];
					values.extend(later.iter().map(label));
					match later.len() {
						0 => "0 = 1".to_string(),
						n => format!("{name} in ({})", vec!["?"; n].join(", ")),
					}
				}
				(last_one, kind) => {
					values.push(last[i].clone());
					let compared = if kind == "bit" { &name } else { &keys[i] };
					let sign = if last_one { ">" } else { "=" };
					format!("{compared} {sign} {}", marks[i])
				}
			});
		}
		ways.push(format!("({})", all.join(" and ")));
	}
	(ways.join(" or "), values)
}

/// How far an unfinished first copy is, where the place is kept with the rows (`place.rs`): the next try goes on
/// after this row, from a new snapshot. The binlog is still followed from the copy's first position, so what changed
/// in the rows already here, or between the snapshots, comes after.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Copied {
	table: String,
	key: Vec<KeyPart>,
	rows: u64,
}

/// One value of a key as the place keeps it: whole, a float by its bits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum KeyPart {
	Int(i64),
	UInt(u64),
	Bytes(String),
	Float(u32),
	Double(u64),
	Date(u16, u8, u8, u8, u8, u8, u32),
	Time(bool, u32, u8, u8, u8, u32),
}

impl KeyPart {
	fn of(value: &Value) -> Option<KeyPart> {
		Some(match value {
			Value::NULL => return None,
			Value::Int(n) => KeyPart::Int(*n),
			Value::UInt(n) => KeyPart::UInt(*n),
			Value::Bytes(b) => KeyPart::Bytes(hex::encode(b)),
			Value::Float(f) => KeyPart::Float(f.to_bits()),
			Value::Double(d) => KeyPart::Double(d.to_bits()),
			Value::Date(y, mo, d, h, mi, s, us) => KeyPart::Date(*y, *mo, *d, *h, *mi, *s, *us),
			Value::Time(neg, d, h, mi, s, us) => KeyPart::Time(*neg, *d, *h, *mi, *s, *us),
		})
	}

	fn value(&self) -> Option<Value> {
		Some(match self {
			KeyPart::Int(n) => Value::Int(*n),
			KeyPart::UInt(n) => Value::UInt(*n),
			KeyPart::Bytes(text) => Value::Bytes(hex::decode(text).ok()?),
			KeyPart::Float(bits) => Value::Float(f32::from_bits(*bits)),
			KeyPart::Double(bits) => Value::Double(f64::from_bits(*bits)),
			KeyPart::Date(y, mo, d, h, mi, s, us) => Value::Date(*y, *mo, *d, *h, *mi, *s, *us),
			KeyPart::Time(neg, d, h, mi, s, us) => Value::Time(*neg, *d, *h, *mi, *s, *us),
		})
	}
}

/// The rows sent of a table against the rows its snapshot has.
fn check_count(name: &str, sent: u64, there: u64) -> Result<(), Stop> {
	if sent == there {
		return Ok(());
	}
	Err(Stop::Stopped(format!(
		"the first copy read {sent} rows of {name}, and the table had {there} at that moment. This is a fault of Pheme's, so the copy is not \
		 called done. Tell SnoutData, and do not use the copied table until it is made again"
	)))
}

/// A page made to lose a row, for the test of the count above: a debug build's alone.
#[cfg(debug_assertions)]
fn passed_over(name: &str, row: u64) -> bool {
	row == 1500 && std::env::var("PHEME_TEST_SKIP_ROW").is_ok_and(|table| table == name)
}

#[cfg(not(debug_assertions))]
fn passed_over(_name: &str, _row: u64) -> bool {
	false
}

/// Committed transactions on their way to the project, in order, and the place after the last of them.
struct Waiting {
	events: Vec<Event>,
	bytes: usize,
	to: Option<(BinlogPosition, u64)>,
	since: Instant,
}

impl Default for Waiting {
	fn default() -> Waiting {
		Waiting {
			events: Vec::new(),
			bytes: 0,
			to: None,
			since: Instant::now(),
		}
	}
}

/// A compressed transaction that is too large to unpack, and where it begins.
struct TooLarge {
	file: String,
	pos: u64,
	unpacked: u64,
}

/// What a compressed transaction may take unpacked: a quarter of this program's memory, or 1 GB where it has no limit.
fn unpacks_most() -> u64 {
	const MOST: u64 = 1 << 30;
	std::fs::read_to_string("/sys/fs/cgroup/memory.max")
		.ok()
		.and_then(|s| s.trim().parse::<u64>().ok())
		.map_or(MOST, |limit| (limit / 4).min(MOST))
}

/// What one row may take in the binlog: a sixth of the memory, since it is held as it came, as read and as sent on, and by
/// the destinations beside this source. A larger one would end this program each time it is read.
fn row_most(unpacks: u64) -> u64 {
	if unpacks >= 1 << 30 {
		u64::MAX
	} else {
		unpacks * 2 / 3
	}
}

/// The first such transaction soon after `start`. Looked for as each reading begins: one met further on ends this program
/// when its memory does, and is found here by the next start. MySQL that does not answer this is read as before.
async fn compressed_ahead(conn: &mut Conn, start: &BinlogPosition, most: u64) -> Option<TooLarge> {
	let sql = format!(
		"show binlog events in '{}' from {} limit 5000",
		start.file.replace('\'', "''"),
		start.pos
	);
	let rows: Vec<Row> = conn.query(sql).await.ok()?;
	rows.iter().find_map(|row| {
		let (pos, kind, info): (u64, String, String) = (
			row.get_opt(1)?.ok()?,
			row.get_opt(2)?.ok()?,
			row.get_opt(5)?.ok()?,
		);
		if kind != "Transaction_payload" {
			return None;
		}
		let unpacked = unpacked_size(&info)?;
		(unpacked > most).then(|| TooLarge {
			file: start.file.clone(),
			pos,
			unpacked,
		})
	})
}

/// `compression='ZSTD', decompressed_size=3185 bytes`
fn unpacked_size(info: &str) -> Option<u64> {
	let (_, size) = info.split_once("decompressed_size=")?;
	size.split(|c: char| !c.is_ascii_digit())
		.next()?
		.parse()
		.ok()
}

/// A page of the first copy, held until the next one is read.
struct Page {
	events: Vec<Event>,
	copied: Option<Copied>,
	nulled: Counts,
}

/// What `look_at` read of a table.
#[derive(Debug, Default)]
struct Seen {
	/// Empty when the table is not there.
	columns: Vec<Column>,
	nullable: BTreeSet<String>,
	key: Option<Key>,
	problems: Vec<String>,
}

pub struct MySqlSource {
	id: String,
	node: String,
	settings: Settings,
	secret: Secret,
	home: Home,
	/// Only a source from a settings file has one: where its MySQL may be, a private address too.
	private: Option<Private>,
	/// The authority that signed MySQL's certificate, as PEM; without it, those of `authority.rs`.
	ca: Option<Vec<u8>>,
	/// `@@server_uuid`, once connected.
	server: Option<String>,
	/// The server compares table names without case (`lower_case_table_names`).
	fold: bool,
	/// What the status says beside `live`: the zero dates read as NULL.
	note: Option<String>,
	/// Told while it is not following: then it asks the core every few seconds.
	pub steps: Steps,
}

impl MySqlSource {
	pub fn new(spec: &ConnectorSpec, home: Home) -> Result<MySqlSource, String> {
		let mut settings: Settings = parse("mysql settings", &spec.settings)?;
		let secret: Secret = parse("mysql secret", &spec.secret)?;
		// Its end as `COPY_AGAIN` has it: the owner's mail (527) then does not say that changes are kept.
		if settings.tables.is_empty() {
			return Err(
				"it names no tables, so nothing was copied. Name its tables, or remove this source and add it again for a new first copy"
					.to_string(),
			);
		}
		let ca = match &settings.ca_certificate {
			Some(pem) => Some(authority::given(pem)?),
			None => None,
		};
		// `db.t` or `t`, always within `database`.
		let prefix = format!("{}.", settings.database);
		for t in &mut settings.tables {
			if let Some(name) = t.strip_prefix(&prefix) {
				*t = name.to_string();
			}
		}
		settings.skip_columns = std::mem::take(&mut settings.skip_columns)
			.into_iter()
			.map(|(t, columns)| {
				(
					t.strip_prefix(&prefix).map(str::to_string).unwrap_or(t),
					columns,
				)
			})
			.collect();
		if let Some(t) = settings
			.skip_columns
			.keys()
			.find(|t| !settings.tables.contains(t))
		{
			return Err(format!(
				"skip_columns names the table {t}, which is not in tables"
			));
		}
		Ok(MySqlSource {
			node: format!("src:{}", spec.id),
			id: spec.id.clone(),
			settings,
			secret,
			home,
			private: None,
			ca,
			server: None,
			fold: false,
			note: None,
			steps: Steps::default(),
		})
	}

	/// From a settings file (`settings.rs`): its one private address, and its place kept in the project.
	pub fn from_file(
		spec: &ConnectorSpec,
		target: Target,
		private: Private,
		ca: Option<Vec<u8>>,
	) -> Result<MySqlSource, String> {
		let source = MySqlSource::new(spec, Home::Place(Box::new(target)))?;
		if source.settings.tls.as_deref() == Some("disable") {
			return Err("a settings file's MySQL is spoken to over TLS only".to_string());
		}
		Ok(MySqlSource {
			private: Some(private),
			ca,
			..source
		})
	}

	/// For good: a failure is retried with backoff; a stop waits for a person.
	pub async fn run(mut self) {
		let mut attempts = 0;
		loop {
			let started = Instant::now();
			let reason = match self.run_once().await {
				Ok(()) => Stop::Retry("the binlog stream ended".to_string()),
				Err(stop) => stop,
			};
			if started.elapsed() > STEADY {
				attempts = 0;
			}
			match reason {
				Stop::Retry(e) => {
					attempts += 1;
					tracing::warn!(connector = %self.id, attempts, error = %e, "the MySQL source failed");
					self.home
						.report(&self.id, ChildState::Retrying, Some(e), attempts)
						.await;
					tokio::time::sleep(Backoff::STANDARD.after(attempts)).await;
				}
				Stop::Stopped(e) => {
					let e = match self.home {
						Home::Place(_) => for_settings_file(&e),
						Home::Core(_) => e,
					};
					tracing::error!(connector = %self.id, error = %e, "the MySQL source stopped");
					// Said again now and then: a core that restarts has forgotten it.
					loop {
						let why = Some(e.clone());
						self.home
							.report(&self.id, ChildState::Stopped, why, 0)
							.await;
						tokio::time::sleep(STEADY).await;
					}
				}
			}
		}
	}

	/// The connection's options, to the host's address once it is checked.
	async fn opts(&self) -> Result<OptsBuilder, Stop> {
		let host = &self.settings.host;
		let port = self.settings.port;
		let addr = match &self.private {
			Some(private) => private.resolve(host, port).await,
			None => address::resolve(host, port).await,
		}
		.map_err(Stop::Retry)?;
		Ok(self.opts_to(addr))
	}

	/// To this address, the certificate checked for the host's name.
	pub(crate) fn opts_to(&self, addr: std::net::SocketAddr) -> OptsBuilder {
		let opts = OptsBuilder::default()
			.ip_or_hostname(addr.ip().to_string())
			.tcp_port(addr.port())
			.user(Some(self.secret.username.clone()))
			.pass(Some(self.secret.password.clone()))
			.db_name(Some(self.settings.database.clone()))
			.prefer_socket(false);
		if self.settings.tls.as_deref() == Some("disable") {
			return opts;
		}
		opts.ssl_opts(authority::tls(
			&self.settings.host,
			self.ca.as_deref(),
			authority::AMAZON_RDS,
		))
	}

	/// A connection to the server this run began with: a name may lead to another one by now.
	async fn connect(&mut self) -> Result<Conn, Stop> {
		let mut conn = Conn::new(self.opts().await?).await?;
		let row: Option<(String, String)> = conn
			.query_first("show global variables like 'server_uuid'")
			.await?;
		// MariaDB has no uuid.
		let server = match row {
			Some((_, uuid)) => uuid,
			None => {
				let id: Option<u64> = conn.query_first("select @@global.server_id").await?;
				format!("server_id {}", id.unwrap_or(0))
			}
		};
		match &self.server {
			Some(s) if *s != server => {
				return Err(Stop::Retry(format!(
					"{} now leads to another MySQL server",
					self.settings.host
				)));
			}
			_ => self.server = Some(server),
		}
		Ok(conn)
	}

	/// Whether the settings leave this column out.
	fn skips(&self, table: &str, column: &str) -> bool {
		self.settings
			.skip_columns
			.get(table)
			.is_some_and(|columns| columns.iter().any(|c| same_name(c, column)))
	}

	/// The listed table a binlog name means.
	fn listed(&self, schema: &str, table: &str) -> Option<String> {
		let same = |a: &str, b: &str| a == b || (self.fold && a.to_lowercase() == b.to_lowercase());
		same(schema, &self.settings.database)
			.then(|| {
				self.settings
					.tables
					.iter()
					.find(|t| same(t, table))
					.cloned()
			})
			.flatten()
	}

	async fn run_once(&mut self) -> Result<(), Stop> {
		self.server = None;
		self.steps.within(STEP_WITHIN);
		let mut link = self.home.link(&self.id).await?;
		let mut conn = self.connect().await?;
		check_binlog(&mut conn, &self.settings.database).await?;
		self.fold = folds(&mut conn).await?;
		let now = self.load_tables(&mut conn, &BTreeMap::new()).await?;
		let place = link.position().await?;
		// A finished copy's place was saved with its rows' lsn, a little past the position's own: what follows is
		// after both, or it would be a step back.
		let saved_lsn = place
			.lsn
			.as_deref()
			.and_then(|lsn| u64::from_str_radix(lsn, 16).ok())
			.unwrap_or(0);
		let saved = place.position.filter(|p| !p.is_null());
		let saved: Option<BinlogPosition> =
			saved.map(serde_json::from_value).transpose().map_err(|e| {
				Stop::Stopped(format!(
					"the saved binlog position does not read ({e}). {COPY_AGAIN}"
				))
			})?;
		if let Some(p) = &saved {
			self.same_server(p)?;
		}
		let route = self.route(&link);
		if let Some(p) = &saved
			&& p.route != route
			&& let (Some(then), Some(now)) = (&p.route, &route)
		{
			return Err(Stop::Stopped(format!(
				"this source began as a copy of the MySQL database {} into the schema {}, and its settings now say {} into {}. Put them back, or give the new copy another name",
				then.database, then.schema, now.database, now.schema
			)));
		}
		let out = saved
			.as_ref()
			.map_or(Vec::new(), |p| newly_left_out(&p.tables, &now));
		if !out.is_empty() {
			tracing::warn!(connector = %self.id, "skip_columns leaves out {} from now on. The values copied before stay where they are until you clear them there", out.join(", "));
		}
		let copying = saved.as_ref().is_none_or(|p| p.copying);
		self.fed(&link, &now, copying).await?;
		self.steps.within(STEP_WITHIN);
		let foreign = self.foreign(&mut link, &mut conn, &now, copying).await?;
		let start = match saved {
			Some(p) if !p.copying => {
				if !same_keys(&p.keys, &foreign.keys) {
					return Err(Stop::Stopped(keys_changed()));
				}
				resume(p, now)?
			}
			unfinished => {
				self.first_copy(&mut link, conn, unfinished, foreign)
					.await?
			}
		};
		self.steps.done();
		self.note = nulled_said(&start.nulled);
		self.live().await;
		self.follow(&mut link, start, saved_lsn).await
	}

	fn skip_of(&self, table: &str) -> &[String] {
		self.settings
			.skip_columns
			.get(table)
			.map_or(&[], Vec::as_slice)
	}

	/// Whether every column the project has gets its values, where this source sees the project. A first copy that would
	/// leave one empty unasked does not begin; one that runs says it, since the project may have got a column of its own.
	async fn fed(
		&self,
		link: &Link,
		tables: &BTreeMap<String, Table>,
		copying: bool,
	) -> Result<(), Stop> {
		let Link::Place(door) = link else {
			return Ok(());
		};
		let theirs = door
			.columns(&self.settings.database, &self.settings.tables)
			.await
			.map_err(LinkError::from)?;
		for (name, table) in tables {
			let (skip, there) = (
				self.skip_of(name),
				theirs.get(name).map_or(&[][..], Vec::as_slice),
			);
			if let Some(first) = fit::strange_skips(name, &table.columns, skip, there)
				.into_iter()
				.next()
			{
				return Err(Stop::Stopped(first));
			}
			for unfed in fit::unfed(name, &table.columns, skip, there) {
				if copying {
					return Err(Stop::Stopped(unfed));
				}
				tracing::warn!(connector = %self.id, "{unfed}");
			}
		}
		Ok(())
	}

	async fn live(&self) {
		self.home
			.report(&self.id, ChildState::Live, self.note.clone(), 0)
			.await;
	}

	fn route(&self, link: &Link) -> Option<Route> {
		let Link::Place(door) = link else {
			return None;
		};
		let database = self.settings.database.clone();
		Some(Route {
			schema: door.schema(&database),
			database,
		})
	}

	/// The foreign keys on both sides, where this source sees its target.
	async fn foreign(
		&self,
		link: &mut Link,
		conn: &mut Conn,
		tables: &BTreeMap<String, Table>,
		copying: bool,
	) -> Result<Foreign, Stop> {
		let Link::Place(door) = link else {
			return Ok(Foreign::default());
		};
		let source = self.acting_keys(conn, tables).await?;
		let Settings {
			database, tables, ..
		} = &self.settings;
		Ok(door
			.tie(database, tables, &source, copying)
			.await
			.map_err(LinkError::from)?)
	}

	/// The tables' foreign keys that change rows by themselves.
	async fn acting_keys(
		&self,
		conn: &mut Conn,
		tables: &BTreeMap<String, Table>,
	) -> Result<Vec<ForeignKey>, Stop> {
		let keys = self.every_acting_key(conn, tables).await?;
		match self.keys_left_out(&keys).into_iter().next() {
			Some(first) => Err(Stop::Stopped(first)),
			None => Ok(keys),
		}
	}

	/// Those of them that need a column the settings leave out.
	fn keys_left_out(&self, keys: &[ForeignKey]) -> Vec<String> {
		let mut out = Vec::new();
		for k in keys {
			for (from, to) in &k.columns {
				if self.skips(&k.child, from) || self.skips(&k.parent, to) {
					out.push(format!(
						"skip_columns leaves out a column of the foreign key {} ({}.{from} to {}.{to}), which changes rows by itself, so the project needs both. Take it out of skip_columns",
						k.name, k.child, k.parent
					));
				}
			}
		}
		out
	}

	async fn every_acting_key(
		&self,
		conn: &mut Conn,
		tables: &BTreeMap<String, Table>,
	) -> Result<Vec<ForeignKey>, Stop> {
		type KeyRow = (
			String,
			String,
			String,
			String,
			String,
			String,
			String,
			String,
		);
		let database = &self.settings.database;
		let rows: Vec<KeyRow> = conn
			.exec(
				"select k.constraint_name, k.table_name, k.column_name, k.referenced_table_schema, k.referenced_table_name, \
				 k.referenced_column_name, r.delete_rule, r.update_rule from information_schema.key_column_usage k \
				 join information_schema.referential_constraints r on r.constraint_schema = k.constraint_schema \
				 and r.constraint_name = k.constraint_name and r.table_name = k.table_name \
				 where k.constraint_schema = ? and k.referenced_table_name is not null order by k.constraint_name, k.ordinal_position",
				(database,),
			)
			.await?;
		// As the columns' own table spells them.
		let column = |table: &str, name: String| {
			let columns = tables.get(table).map_or(&[][..], |t| &t.columns[..]);
			let own = columns.iter().find(|c| c.name.eq_ignore_ascii_case(&name));
			own.map_or(name, |c| c.name.clone())
		};
		let mut keys: BTreeMap<(String, String), ForeignKey> = BTreeMap::new();
		for (name, child, from, schema, parent, to, on_delete, on_update) in rows {
			let Some(child) = self.listed(database, &child) else {
				continue;
			};
			let parent = self.listed(&schema, &parent).unwrap_or_else(|| {
				if schema == *database {
					parent
				} else {
					format!("{schema}.{parent}")
				}
			});
			let pair = (column(&child, from), column(&parent, to));
			keys.entry((child.clone(), name.clone()))
				.or_insert_with(|| ForeignKey {
					name,
					child,
					parent,
					columns: Default::default(),
					on_delete: Rule::of(&on_delete),
					on_update: Rule::of(&on_update),
				})
				.columns
				.insert(pair);
		}
		Ok(keys.into_values().filter(ForeignKey::acts).collect())
	}

	fn same_server(&self, p: &BinlogPosition) -> Result<(), Stop> {
		match (&p.server, &self.server) {
			(Some(before), Some(now)) if before != now => Err(Stop::Stopped(format!(
				"{} is another MySQL server than the one this source was reading ({now}, before {before}): its binlog has other places. {COPY_AGAIN}",
				self.settings.host
			))),
			_ => Ok(()),
		}
	}

	/// Each table's columns and key as they are now, checked. `known`: those read before, whose keys stay.
	async fn load_tables(
		&self,
		conn: &mut Conn,
		known: &BTreeMap<String, Table>,
	) -> Result<BTreeMap<String, Table>, Stop> {
		let mut out = BTreeMap::new();
		for name in &self.settings.tables {
			let table = self.load_table(conn, name, known.get(name)).await?;
			out.insert(name.clone(), table);
		}
		Ok(out)
	}

	/// `before`: the table as it was read until now, after an ALTER.
	async fn load_table(
		&self,
		conn: &mut Conn,
		name: &str,
		before: Option<&Table>,
	) -> Result<Table, Stop> {
		let seen = self.look_at(conn, name, before).await?;
		if let Some(first) = seen.problems.into_iter().next() {
			return Err(Stop::Stopped(first));
		}
		let (key, unique) = seen
			.key
			.ok_or_else(|| Stop::Retry(format!("the key of {name} was not read")))?;
		Ok(Table {
			columns: seen.columns,
			key,
			unique,
			ahead: None,
		})
	}

	/// The table as MySQL has it now, and everything about it that Pheme cannot follow.
	async fn look_at(
		&self,
		conn: &mut Conn,
		name: &str,
		before: Option<&Table>,
	) -> Result<Seen, Stop> {
		let mut seen = Seen::default();
		let database = &self.settings.database;
		let rows: Vec<(String, String, String, Option<String>, String)> = conn
			.exec(
				"select column_name, data_type, column_type, character_set_name, is_nullable from information_schema.columns \
				 where table_schema = ? and table_name = ? order by ordinal_position",
				(database, name),
			)
			.await?;
		if rows.is_empty() {
			seen.problems.push(format!(
				"{database}.{name} is not a table this login can read"
			));
			return Ok(seen);
		}
		if !rights::may_read(conn, database, name).await? {
			seen.problems.push(format!(
				"{name}: the login {0} may not read all of it, and MySQL does not show it the columns it may not read. Run there: grant select on {1}.{2} to '{0}'@'%'",
				self.secret.username, quote(database), quote(name)
			));
		}
		let mut columns: Vec<Column> = Vec::with_capacity(rows.len());
		for (column, data_type, column_type, charset, nullable) in rows {
			if nullable.eq_ignore_ascii_case("YES") {
				seen.nullable.insert(column.clone());
			}
			let data_type = data_type.to_lowercase();
			let skipped = self.skips(name, &column);
			// An enum and a set are numbers of their labels, which MySQL gives in UTF-8.
			let charset =
				charset.filter(|_| !skipped && !matches!(data_type.as_str(), "enum" | "set"));
			if let Some(cs) = charset.as_deref().filter(|cs| !charset::is_read(cs)) {
				seen.problems.push(format!(
					"{database}.{name}.{column} is in the character set {cs}; Pheme reads utf8mb4, utf8mb3, ascii and latin1. Convert the column to utf8mb4, or leave it out with skip_columns"
				));
			}
			columns.push(Column {
				latin1: charset.as_deref() == Some("latin1"),
				skipped,
				name: column,
				// An enum's and a set's labels are values: their case stays.
				column_type: if matches!(data_type.as_str(), "enum" | "set") {
					column_type
				} else {
					column_type.to_lowercase()
				},
				data_type,
			});
		}
		// One the table had until now: renamed, it would be copied under its new name. Of the others the project is asked
		// first, where this source sees it (`fed`): a column of its own may be named too.
		for missing in self
			.skip_of(name)
			.iter()
			.filter(|s| !columns.iter().any(|c| same_name(&c.name, s)))
		{
			let had = before.is_some_and(|b| b.columns.iter().any(|c| same_name(&c.name, missing)));
			if had || !matches!(self.home, Home::Place(_)) {
				seen.problems.push(fit::no_such_skip(name, missing));
			}
		}
		if let Some(c) = columns.iter().find(|c| c.latin1) {
			// Each change then says what its text was written in; without it a text could be read wrong.
			let said: Option<(String, String)> = conn
				.query_first("show global variables like 'binlog_row_metadata'")
				.await?;
			if said.is_none_or(|(_, how)| how.eq_ignore_ascii_case("NO_LOG")) {
				seen.problems.push(format!(
					"{database}.{name}.{} is latin1, and this server does not write in its binlog which character set a text is in (binlog_row_metadata, from MySQL 8.0). Convert the column to utf8mb4, or leave it out with skip_columns",
					c.name
				));
			}
		}
		// Without `expression`, which MySQL before 8.0 and MariaDB do not have: such a part has no column.
		let parts: Vec<IndexRow> = conn
			.exec(
				"select index_name, column_name, sub_part, nullable from information_schema.statistics \
				 where table_schema = ? and table_name = ? and non_unique = 0 order by index_name, seq_in_index",
				(database, name),
			)
			.await?;
		let parts: Vec<IndexPart> = parts
			.into_iter()
			.map(|(index, column, prefix, nullable)| IndexPart {
				index,
				column,
				prefix,
				nullable: nullable.as_deref() == Some("YES"),
			})
			.collect();
		match key_of(&format!("{database}.{name}"), &columns, &parts, before) {
			Ok(key) => seen.key = Some(key),
			Err(why) => seen.problems.push(why),
		}
		let key = seen.key.iter().flat_map(|(key, _)| key);
		if let Some(&i) = key.into_iter().find(|&&i| columns[i].skipped) {
			seen.problems.push(format!(
				"skip_columns leaves out {name}.{}, which is in the key that says which row changed. Take it out of skip_columns",
				columns[i].name
			));
		}
		// Started from a settings file it sees the target, and has it make the same changes (`foreign.rs`).
		if matches!(self.home, Home::Place(_)) {
			seen.columns = columns;
			return Ok(seen);
		}
		let cascades: Vec<(String, String, String, String)> = conn
			.exec(
				"select constraint_name, referenced_table_name, delete_rule, update_rule from information_schema.referential_constraints \
				 where constraint_schema = ? and table_name = ? \
				 and (delete_rule in ('CASCADE', 'SET NULL', 'SET DEFAULT') or update_rule in ('CASCADE', 'SET NULL', 'SET DEFAULT'))",
				(database, name),
			)
			.await?;
		for (constraint, parent, on_delete, on_update) in cascades {
			seen.problems.push(format!(
				"{database}.{name} has the foreign key {constraint} to {parent} (ON DELETE {on_delete}, ON UPDATE {on_update}): \
				 MySQL changes its rows with their parent's and does not write that to the binlog, so Pheme would miss it. \
				 Make the key RESTRICT, or take {name} out of this source"
			));
		}
		seen.columns = columns;
		Ok(seen)
	}

	/// The first copy; the binlog position to follow from. `unfinished` is an interrupted one's.
	async fn first_copy(
		&mut self,
		link: &mut Link,
		mut copy: Conn,
		unfinished: Option<BinlogPosition>,
		foreign: Foreign,
	) -> Result<BinlogPosition, Stop> {
		let db = quote(&self.settings.database);
		let names: Vec<String> = self
			.settings
			.tables
			.iter()
			.map(|t| format!("{db}.{}", quote(t)))
			.collect();
		self.steps.within(STEP_WITHIN);
		let mut lock = self.connect().await?;
		if let Err(e) = lock
			.query_drop(format!("flush tables {} with read lock", names.join(", ")))
			.await
		{
			tracing::info!(connector = %self.id, error = %e, "FLUSH TABLES WITH READ LOCK refused; LOCK TABLES instead");
			let reads: Vec<String> = names.iter().map(|n| format!("{n} read")).collect();
			lock.query_drop(format!("lock tables {}", reads.join(", ")))
				.await?;
		}
		copy.query_drop(format!(
			"set session time_zone = '+00:00', session sql_mode = '', session net_write_timeout = {COPY_WAITS_SECS}"
		))
		.await?;
		// Under the lock no table changes: these are the snapshot's columns and the position's.
		let known = unfinished.as_ref().map(|p| p.tables.clone());
		let tables = self
			.load_tables(&mut copy, &known.unwrap_or_default())
			.await?;
		let keeps = !link.in_pieces();
		if keeps && !same_keys(&self.acting_keys(&mut copy, &tables).await?, &foreign.keys) {
			return Err(Stop::Retry(
				"the tables' foreign keys changed as the copy began".to_string(),
			));
		}
		copy.query_drop("set session transaction isolation level repeatable read")
			.await?;
		copy.query_drop("start transaction with consistent snapshot, read only")
			.await?;
		let (file, pos) = binlog_end(&mut lock).await?;
		lock.query_drop("unlock tables").await?;
		drop(lock);

		// The tied tables are copied whole from this snapshot, or were by an earlier try: with rows of two moments, a change
		// read again would have a parent take its children along, or point to one that is gone.
		let was_tied: Vec<String> = unfinished.as_ref().map_or(Vec::new(), |p| p.tied.clone());
		let new: Vec<String> = foreign
			.tied
			.iter()
			.filter(|t| !was_tied.contains(t))
			.cloned()
			.collect();
		let snapshot = BinlogPosition {
			file: file.clone(),
			pos,
			..BinlogPosition::default()
		}
		.numbered()?;
		let tied_from = (!foreign.tied.is_empty()).then_some(snapshot);

		// An interrupted copy keeps its first position and that place's columns.
		let mut at = match unfinished {
			// Kept with the rows, and the tables are as they were: this try goes on where the last one was.
			Some(p)
				if keeps
					&& p.tables == tables
					&& p.tied == foreign.tied
					&& same_keys(&p.keys, &foreign.keys)
					&& p.copied
						.as_ref()
						.is_some_and(|c| !p.tied.contains(&c.table)) =>
			{
				BinlogPosition {
					server: self.server.clone(),
					..p
				}
			}
			Some(p) => {
				let mut then = resume(
					BinlogPosition {
						copying: true,
						..p.clone()
					},
					tables.clone(),
				)?
				.tables;
				// The tied ones are followed from this snapshot, so with its columns.
				for name in &foreign.tied {
					then.insert(name.clone(), tables[name].clone());
				}
				BinlogPosition {
					copy_try: p.copy_try + u32::from(!keeps),
					route: self.route(link),
					keys: foreign.keys.clone(),
					tied: foreign.tied.clone(),
					tied_from,
					server: self.server.clone(),
					nulled: Counts::new(),
					copied: None,
					tables: then,
					..p
				}
			}
			None => BinlogPosition {
				file,
				pos,
				copying: true,
				copy_try: 1,
				server: self.server.clone(),
				file_time: None,
				tables: tables.clone(),
				nulled: Counts::new(),
				copied: None,
				route: self.route(link),
				keys: foreign.keys.clone(),
				tied: foreign.tied.clone(),
				tied_from,
				begun: 0,
				part: None,
			},
		};
		if at.copy_try > COPY_TRIES {
			return Err(Stop::Stopped(format!(
				"the first copy was interrupted {COPY_TRIES} times. Remove this source and add it again for a new one"
			)));
		}
		let base = at.numbered()?;
		let lsn = at.copy_lsn().unwrap_or(base);
		tracing::info!(connector = %self.id, file = %at.file, pos = at.pos, copy_try = at.copy_try, after_rows = at.copied.as_ref().map_or(0, |c| c.rows), "first copy");
		// Before any row: whatever happens to this copy, the next one starts where the binlog is
		// followed from now, and at a place of its own.
		// Below its rows, so the core takes none of them for a repeat; kept with the rows there is one place.
		let before = if keeps { lsn } else { lsn - 1 };
		// Those of the last try that are still copied: every row in them is that try's, since they were empty before it.
		let again: Vec<String> = was_tied
			.into_iter()
			.filter(|t| tables.contains_key(t))
			.collect();
		match &mut *link {
			Link::Place(door) if at.copied.is_none() && !(new.is_empty() && again.is_empty()) => {
				if !foreign.tied.is_empty() {
					tracing::info!(connector = %self.id, tables = foreign.tied.join(", "),
						"write nothing into these tables of the project until this program says the first copy is done. Foreign keys tie them to each other, so they are copied first and as one: if this program stops before all of them are copied, they are emptied and copied again. The other tables go on where they were");
				}
				if !again.is_empty() {
					tracing::warn!(connector = %self.id, tables = again.join(", "), "the copy of these tables did not end, so they start over");
				}
				let body = SourceEvents {
					position: serde_json::to_value(&at).map_err(|e| Stop::Retry(e.to_string()))?,
					lsn: format!("{before:016X}"),
					events: Vec::new(),
				};
				door.claim(&self.settings.database, &body, &new, &again)
					.await
					.map_err(LinkError::from)?;
			}
			_ => self.save(link, &at, before).await?,
		}
		let commit_time = rfc3339_micros(now_micros());
		let mut seq: u32 = 0;
		// A page is sent once the next one is read, so the last page carries the finished position.
		let mut held: Option<Page> = None;
		let mut nulled = at.nulled.clone();
		let from_row = at.copied.clone();
		let mut rows_done = from_row.as_ref().map_or(0, |c| c.rows);
		// The tied ones first, parents before their children; then the others by name.
		let order: Vec<&String> = foreign
			.tied
			.iter()
			.chain(tables.keys().filter(|t| !foreign.tied.contains(t)))
			.collect();
		let begun = from_row
			.as_ref()
			.and_then(|c| order.iter().position(|t| **t == c.table));
		for (nth, name) in order.into_iter().enumerate() {
			let table = &tables[name];
			let resumed = match &from_row {
				Some(_) if begun.is_some_and(|b| nth < b) => continue,
				Some(c) if *name == c.table => Some(
					c.key
						.iter()
						.map(KeyPart::value)
						.collect::<Option<Vec<Value>>>()
						.ok_or_else(|| {
							Stop::Stopped(format!(
								"the place of the first copy in {name} does not read. {COPY_AGAIN}"
							))
						})?,
				),
				_ => None,
			};
			// The key once more behind the columns, as the next page is asked for by it.
			let list: Vec<String> = table
				.columns
				.iter()
				.filter(|c| !c.skipped)
				.map(|c| quote(&c.name))
				.chain(page_key(table).0)
				.collect();
			let read = list.len() - table.key.len();
			let ordered: Vec<String> = table.key_names().into_iter().map(quote).collect();
			let whole = format!("{db}.{}", quote(name));
			let from = format!("select {} from {whole}", list.join(", "));
			let order = format!("order by {} limit {PAGE}", ordered.join(", "));
			let mut last = resumed.clone();
			let mut sent: u64 = 0;
			let mut skipped = false;
			loop {
				self.steps.within(STEP_WITHIN);
				// Read row by row, and sent on whenever enough is held: rows may be of any size.
				let mut rows = match &last {
					None => copy.exec_iter(format!("{from} {order}"), ()).await?,
					Some(key) => {
						let (after, values) = after_key(table, key);
						copy.exec_iter(format!("{from} where {after} {order}"), values)
							.await?
					}
				};
				let mut count = 0;
				loop {
					let mut page = Vec::new();
					let mut bytes = 0;
					let mut ended = false;
					while bytes < HOLD_BYTES {
						let Some(row) = rows.next().await? else {
							ended = true;
							break;
						};
						count += 1;
						let mut values = row.unwrap();
						last = Some(values.split_off(read));
						if !skipped && passed_over(name, sent) {
							skipped = true;
							continue;
						}
						let full = self.table_row(name, table, values, &mut nulled)?;
						let mut e = self.event(name, Op::Read, table, None, Some(full));
						stamp(&mut e, &self.node, Position::new(lsn, seq), &commit_time);
						seq = seq.checked_add(1).ok_or_else(|| {
							Stop::Stopped("the tables have more than 4 billion rows".to_string())
						})?;
						sent += 1;
						bytes += e.weight();
						page.push(e);
					}
					if !page.is_empty() {
						rows_done += page.len() as u64;
						let copied = last
							.as_ref()
							.filter(|_| keeps)
							.and_then(|key| key.iter().map(KeyPart::of).collect::<Option<Vec<_>>>())
							.map(|key| Copied {
								table: name.clone(),
								key,
								rows: rows_done,
							});
						let next = Page {
							events: page,
							copied,
							nulled: nulled.clone(),
						};
						if let Some(page) = held.replace(next) {
							if keeps {
								at.copied = page.copied;
								at.nulled = page.nulled;
							}
							self.push_copied(link, (&at, lsn), (&at, lsn), page.events)
								.await?;
							dies_at("page");
							if at
								.copied
								.as_ref()
								.is_some_and(|c| !foreign.tied.contains(&c.table))
							{
								dies_at(if from_row.is_some() {
									"resumed"
								} else {
									"free page"
								});
							}
						}
					}
					if ended {
						break;
					}
				}
				drop(rows);
				if count < PAGE {
					break;
				}
			}
			// The same snapshot's own count: a page that passed over a row must never be called a copy.
			let (after, values) = match &resumed {
				None => (String::new(), Vec::new()),
				Some(key) => {
					let (after, values) = after_key(table, key);
					(format!(" where {after}"), values)
				}
			};
			let there: Option<u64> = copy
				.exec_first(format!("select count(*) from {whole}{after}"), values)
				.await?;
			check_count(name, sent, there.unwrap_or(0))?;
		}
		dies_at("last page");
		let copying = at.clone();
		at.copying = false;
		at.copy_try = 0;
		at.copied = None;
		at.nulled = nulled;
		match held {
			None => self.save(link, &at, before).await?,
			Some(page) => {
				self.push_copied(link, (&copying, lsn), (&at, lsn), page.events)
					.await?;
			}
		}
		dies_at("done");
		copy.query_drop("commit").await?;
		tracing::info!(connector = %self.id, rows = rows_done, "first copy done");
		// Followed from the position itself; every change after it is past the copied rows.
		Ok(BinlogPosition {
			copy_try: copying.copy_try,
			..at
		})
	}

	/// A page of the first copy. Where the place is kept with the rows, a project that went away is waited for with the
	/// snapshot still open: the same rows go again, and no table starts over.
	async fn push_copied(
		&self,
		link: &mut Link,
		from: (&BinlogPosition, u64),
		to: (&BinlogPosition, u64),
		events: Vec<Event>,
	) -> Result<(), Stop> {
		if link.in_pieces() {
			return self.push(link, from, to, events).await;
		}
		let began = Instant::now();
		let mut attempts = 0;
		// The place before this page, as last answered: the connection may be gone already.
		let before = match &*link {
			Link::Place(door) => door.last(),
			Link::Core(_) => None,
		};
		let after = serde_json::to_value(to.0).map_err(|e| Stop::Retry(e.to_string()))?;
		let body = SourceEvents {
			position: after.clone(),
			lsn: format!("{:016X}", to.1),
			events,
		};
		let mut why = match self.told(link, &body).await {
			Err(Stop::Retry(why)) if before.is_some() => why,
			ended => return ended,
		};
		loop {
			attempts += 1;
			if began.elapsed() > HOLD_COPY {
				return Err(Stop::Retry(why));
			}
			tracing::warn!(connector = %self.id, attempts, error = %why, "the project did not take a page of the first copy; it goes again");
			let said = Some(why.clone());
			self.home
				.report(&self.id, ChildState::Retrying, said, attempts)
				.await;
			tokio::time::sleep(Backoff::STANDARD.after(attempts)).await;
			let opened = match self.home.link(&self.id).await {
				Ok(mut next) => next.position().await.map(|p| (next, p.position)),
				Err(e) => Err(e),
			};
			let (mut next, place) = match opened.map_err(Stop::from) {
				Ok(opened) => opened,
				Err(Stop::Retry(e)) => {
					why = e;
					continue;
				}
				Err(stop) => return Err(stop),
			};
			// Another program had it in between: from the start, by what it left.
			if place != before && place.as_ref() != Some(&after) {
				return Err(Stop::Retry(why));
			}
			if let (Link::Place(broken), Link::Place(next)) = (&*link, &mut next) {
				next.follows(broken);
			}
			*link = next;
			match self.told(link, &body).await {
				Err(Stop::Retry(e)) => why = e,
				ended => {
					self.live().await;
					return ended;
				}
			}
		}
	}

	/// The binlog from `start`, for as long as it lasts. What is committed and not sent yet goes before a stop:
	/// nobody reads it again after one.
	/// `saved_lsn`: the one the place was saved with when this run began.
	async fn follow(
		&mut self,
		link: &mut Link,
		start: BinlogPosition,
		saved_lsn: u64,
	) -> Result<(), Stop> {
		let mut waiting = Waiting::default();
		let ended = self.follow_on(link, start, saved_lsn, &mut waiting).await;
		if let Err(Stop::Stopped(_)) = &ended
			&& let Some((to, lsn)) = waiting.to.take()
		{
			self.push(link, (&to, lsn), (&to, lsn), waiting.events)
				.await?;
		}
		ended
	}

	async fn follow_on(
		&mut self,
		link: &mut Link,
		start: BinlogPosition,
		saved_lsn: u64,
		waiting: &mut Waiting,
	) -> Result<(), Stop> {
		let mut conn = self.connect().await?;
		conn.query_drop(format!("set @master_heartbeat_period = {HEARTBEAT_NANOS}"))
			.await?;
		// MariaDB sends its own events only to a reader that says it knows them.
		let request = BinlogStreamRequest::new(self.settings.server_id)
			.with_filename(start.file.as_bytes())
			.with_pos(start.pos);
		// The library unpacks a compressed transaction whole before it is seen here.
		let unpacks = unpacks_most();
		// On our servers the core and the other connectors hold it too: their limit is this one's.
		let row_most = if link.in_pieces() {
			row_most(unpacks).min(limit::connectors_row_most() as u64)
		} else {
			row_most(unpacks)
		};
		let mut too_large = compressed_ahead(&mut conn, &start, unpacks).await;
		let mut stream = conn.get_binlog_stream(request).await?;
		// The highest place sent (a copy's rows are a little past its position).
		let mut above = begins_at(&start, saved_lsn);
		let mut sent = BinlogPosition {
			copy_try: 0,
			copying: false,
			server: self.server.clone(),
			begun: 0,
			..start
		};
		let mut sent_lsn = above;
		let mut here = sent.clone();
		let mut first_file = true;
		// Where the next event begins.
		let mut read_to = 0;
		let mut sent_at = Instant::now();
		let mut asked_at = Instant::now();
		let mut heard_at = Instant::now();
		let mut noted_at = Instant::now();
		let mut pending: Vec<Event> = Vec::new();
		let mut pending_bytes = 0;
		// Of the transaction whose first changes are in the project already, uncommitted: what it changed first.
		let mut large: Option<String> = None;
		// The zero dates read as NULL in `pending`; the place counts them when it moves past them.
		let mut nulled = Counts::new();
		// Of the transaction being read: its rows events so far, the place of the first, when it was committed as far as is
		// known before its end, and whether it is the one `here.part` is of.
		let mut rows_events: u64 = 0;
		let mut first_rows: Option<u64> = None;
		let mut committed_at: Option<i64> = None;
		let mut in_part = false;
		// Inside a transaction, no statement ends at a place to go on from.
		let mut open = false;
		let mut xa = false;
		// The end of the compressed transaction being read: the events in it have no place of their own.
		let mut payload_end: Option<u32> = None;
		loop {
			if asked_at.elapsed() >= ASK_CORE_EVERY {
				// The core that took the last changes is still there, or they are sent again.
				link.position().await?;
				asked_at = Instant::now();
			}
			if noted_at.elapsed() >= ASK_CORE_EVERY {
				let note = nulled_said(&sent.nulled);
				if note != self.note {
					self.note = note;
					self.live().await;
				}
				noted_at = Instant::now();
			}
			// Transactions already here go together, where the place is kept with the rows: the first quiet moment sends them.
			if too_large
				.as_ref()
				.is_some_and(|l| l.file == here.file && l.pos <= read_to)
				&& let Some(l) = too_large.take()
			{
				return Err(Stop::Stopped(format!(
					"the next transaction in the binlog is compressed and takes {} MB unpacked, all at once, and this program may use {} MB for that. Give it more memory and start it again. Set binlog_transaction_compression to OFF in MySQL, so that the next large one is written in parts",
					l.unpacked >> 20,
					unpacks >> 20
				)));
			}
			let quiet = if waiting.to.is_some() {
				GATHER_QUIET
			} else {
				ASK_CORE_EVERY
			};
			let next = tokio::time::timeout(quiet, stream.next()).await;
			if waiting.to.is_some()
				&& (next.is_err()
					|| waiting.events.len() >= GATHER_EVENTS
					|| waiting.bytes >= HOLD_BYTES
					|| waiting.since.elapsed() >= GATHER_FOR)
			{
				self.send_waiting(link, waiting, &mut sent, &mut sent_lsn)
					.await?;
				sent_at = Instant::now();
				asked_at = Instant::now();
			}
			let Ok(next) = next else {
				if heard_at.elapsed() > HEARTBEAT_TIMEOUT {
					return Err(Stop::Retry(
						"no word from MySQL's binlog for 90 seconds".to_string(),
					));
				}
				continue;
			};
			heard_at = Instant::now();
			let Some(event) = next else {
				return Ok(());
			};
			let event = event?;
			let header = event.header();
			if header.log_pos() > 0 {
				read_to = u64::from(header.log_pos());
			}
			if let Err(unknown) = header.event_type() {
				check_unknown(unknown.0, header.flags_raw())?;
				// MariaDB begins a transaction with its GTID alone.
				if unknown.0 == 162 {
					open = true;
					rows_events = 0;
					first_rows = None;
					committed_at = None;
				}
				continue;
			}
			let data = event
				.read_data()
				.map_err(|e| Stop::Retry(format!("reading a binlog event: {e}")))?;
			let mut commit = false;
			match data {
				Some(EventData::RotateEvent(rotate)) => {
					let name = rotate.name().into_owned();
					if name != here.file {
						read_to = 0;
						here.pos = rotate.position();
						here.file = name;
						here.file_time = None;
					}
					continue;
				}
				Some(EventData::FormatDescriptionEvent(_)) => {
					let time = header.timestamp();
					if first_file
						&& here.file == sent.file
						&& sent.file_time.is_some_and(|before| before != time)
					{
						return Err(Stop::Stopped(format!(
							"{} is not the binlog file this source was reading: the server began its binlog again. {COPY_AGAIN}",
							here.file
						)));
					}
					here.file_time = Some(time);
					if std::mem::take(&mut first_file)
						&& here.file == sent.file
						&& sent.file_time.is_none()
					{
						// A first copy's place has no time yet: given it now, not at the next change, or a
						// binlog begun again meanwhile would be read on from there.
						sent.file_time = Some(time);
						dies_at("following");
						self.save(link, &sent, sent_lsn).await?;
						dies_at("followed");
					}
					continue;
				}
				Some(EventData::TransactionPayloadEvent(payload)) => {
					// The stream reads the transaction out of it next, and takes one it cannot unpack
					// for an empty one: unpacked here first, so that is a stop.
					let whole = payload
						.decompressed()
						.and_then(|mut r| std::io::copy(&mut r, &mut std::io::sink()));
					if !whole.is_ok_and(|n| n > 0 && n == payload.uncompressed_size()) {
						return Err(Stop::Retry(
							"a compressed transaction in the binlog does not unpack".to_string(),
						));
					}
					payload_end = Some(header.log_pos());
				}
				Some(EventData::IncidentEvent(incident)) => {
					return Err(Stop::Stopped(format!(
						"MySQL says its binlog lost changes ({}). {COPY_AGAIN}",
						incident.message()
					)));
				}
				Some(
					EventData::BeginLoadQueryEvent(_)
					| EventData::ExecuteLoadQueryEvent(_)
					| EventData::LoadEvent(_)
					| EventData::NewLoadEvent(_)
					| EventData::PreGaWriteRowsEvent(_)
					| EventData::PreGaUpdateRowsEvent(_)
					| EventData::PreGaDeleteRowsEvent(_),
				) => {
					return Err(Stop::Stopped(format!(
						"the binlog holds a change that is not written as rows (a LOAD DATA in statement form). {COPY_AGAIN}"
					)));
				}
				Some(EventData::XaPrepareLogEvent(_)) => {
					xa = false;
					open = false;
				}
				Some(EventData::GtidEvent(gtid)) => {
					committed_at = i64::try_from(gtid.immediate_commit_timestamp())
						.ok()
						.filter(|t| *t > 0);
				}
				Some(EventData::AnonymousGtidEvent(gtid)) => {
					committed_at = i64::try_from(gtid.0.immediate_commit_timestamp())
						.ok()
						.filter(|t| *t > 0);
				}
				Some(EventData::XidEvent(_)) => commit = true,
				Some(EventData::QueryEvent(query)) => {
					let statement = mysql_statement::read(
						&query.query(),
						&query.schema(),
						&self.settings.database,
						&|schema, table| self.listed(schema, table),
					);
					match statement {
						Statement::Begin => {
							if large.is_some() {
								return Err(Stop::Retry(
									"a transaction in the binlog has no end".to_string(),
								));
							}
							pending.clear();
							pending_bytes = 0;
							nulled.clear();
							rows_events = 0;
							first_rows = None;
							open = true;
							xa = false;
						}
						Statement::Commit => commit = true,
						Statement::Rollback => {
							if let Some(table) =
								large.as_ref().or(pending.first().map(|e| &e.table))
							{
								return Err(Stop::Stopped(format!(
									"a transaction with changes to {} was rolled back in the binlog (it mixes InnoDB with a table that cannot roll back). {COPY_AGAIN}",
									table
								)));
							}
						}
						Statement::XaStart => {
							rows_events = 0;
							first_rows = None;
							open = true;
							xa = true;
						}
						Statement::Other => commit = !open,
						Statement::Truncate(table)
							if here.has(&table, place_of(&here, header.log_pos())?) =>
						{
							commit = true;
						}
						Statement::Truncate(table) => {
							let t = here_table(&here, &table)?;
							pending.push(self.event(&table, Op::Truncate, t, None, None));
							commit = true;
						}
						Statement::Breaks(why) => {
							return Err(Stop::Stopped(format!("{why}. {COPY_AGAIN}")));
						}
						Statement::Alters(tables, change) => {
							let mut conn = self.connect().await?;
							let place = place_of(&here, header.log_pos())?;
							for table in tables {
								if here.has(&table, place) {
									continue;
								}
								if here
									.tables
									.get(&table)
									.is_some_and(|t| t.misread(&change, place))
								{
									return Err(Stop::Stopped(format!(
										"{table} was altered more than once while this source was behind, so the columns of the changes between are not known. {COPY_AGAIN}"
									)));
								}
								let new = self
									.load_table(&mut conn, &table, here.tables.get(&table))
									.await?;
								let (file, pos) = binlog_end(&mut conn).await?;
								let until = BinlogPosition {
									file,
									pos,
									..BinlogPosition::default()
								}
								.numbered()?;
								let new = match here.tables.get(&table) {
									Some(was) => was.altered(&change, new, place, until),
									None => new,
								};
								here.tables.insert(table, new);
							}
							if !link.in_pieces()
								&& !same_keys(
									&self.acting_keys(&mut conn, &here.tables).await?,
									&here.keys,
								) {
								return Err(Stop::Stopped(keys_changed()));
							}
							commit = true;
						}
					}
				}
				Some(EventData::RowsEvent(rows)) => {
					let at = match first_rows {
						Some(at) => at,
						None => {
							let at = place_of(&here, payload_end.unwrap_or(header.log_pos()))?;
							in_part = here.part.as_ref().is_some_and(|p| p.lsn == at);
							*first_rows.insert(at)
						}
					};
					if in_part
						&& here
							.part
							.as_ref()
							.is_some_and(|p| rows_events < p.rows_events)
					{
						rows_events += 1;
						continue;
					}
					rows_events += 1;
					let Some(tme) = stream.get_tme(rows.table_id()) else {
						// The dummy that only ends a statement has no rows.
						if rows.rows_data().is_empty() {
							continue;
						}
						return Err(Stop::Retry(
							"rows in the binlog without the table they are of".to_string(),
						));
					};
					let Some(name) = self.listed(&tme.database_name(), &tme.table_name()) else {
						continue;
					};
					if here.has(
						&name,
						place_of(&here, payload_end.unwrap_or(header.log_pos()))?,
					) {
						continue;
					}
					if xa {
						return Err(Stop::Stopped(format!(
							"{name} was changed in an XA transaction: MySQL writes its rows to the binlog before it is committed, so Pheme cannot tell whether they happened. {COPY_AGAIN}"
						)));
					}
					let size = u64::from(header.event_size());
					if size > row_most {
						return Err(Stop::Stopped(limit::row_too_large(
							&name,
							limit::Size {
								owners: size,
								held: size,
							},
							row_most,
							link.in_pieces(),
						)));
					}
					if pending_bytes >= HOLD_PART_BYTES && link.in_pieces() {
						// Before the rows that follow them, which are of a listed table, so that the transaction's last part always
						// has changes: the place after it is saved with those, and its end is told by them.
						let mut events = std::mem::take(&mut pending);
						if let Some(last) = events.last_mut() {
							last.more = true;
						}
						pending_bytes = 0;
						let time = rfc3339_micros(
							committed_at
								.unwrap_or_else(|| i64::from(header.timestamp()) * 1_000_000),
						);
						let next = number(&mut events, &self.node, at, here.part.as_ref(), &time);
						for (column, n) in std::mem::take(&mut nulled) {
							*here.nulled.entry(column).or_default() += n;
						}
						if large.is_none() {
							tracing::info!(connector = %self.id, "a transaction too large to hold: stored as it is read");
							large = events.first().map(|e| e.table.clone());
						}
						here.part = Some(Part {
							lsn: at,
							seq: next,
							// Without this one.
							rows_events: rows_events - 1,
						});
						in_part = true;
						self.push(link, (&sent, sent_lsn), (&here, above), events)
							.await?;
						dies_at("large part");
						sent = here.clone();
						sent_lsn = above;
						sent_at = Instant::now();
						asked_at = Instant::now();
					}
					let table = here_table(&here, &name)?;
					check_table_map(&name, table, tme).map_err(Stop::Stopped)?;
					check_whole(&name, &rows)?;
					let op =
						match rows {
							RowsEventData::WriteRowsEvent(_)
							| RowsEventData::WriteRowsEventV1(_) => Op::Insert,
							RowsEventData::DeleteRowsEvent(_)
							| RowsEventData::DeleteRowsEventV1(_) => Op::Delete,
							_ => Op::Update,
						};
					let unchecked = keys_unchecked(&rows);
					for row in rows.rows(tme) {
						let (before, after) =
							row.map_err(|e| Stop::Retry(format!("reading a row of {name}: {e}")))?;
						// What the row was is not counted: it was when it was written.
						let before = before
							.map(|r| self.binlog_row(&name, table, r, &mut Counts::new()))
							.transpose()?;
						let after = after
							.map(|r| self.binlog_row(&name, table, r, &mut nulled))
							.transpose()?;
						if unchecked {
							left_behind(&here.keys, &name, before.as_ref(), after.as_ref())?;
						}
						let event = self.event(&name, op, table, before, after);
						pending_bytes += event.weight();
						pending.push(event);
					}
					let place = place_of(&here, payload_end.unwrap_or(header.log_pos()))?;
					if let Some(ahead) = here
						.tables
						.get_mut(&name)
						.and_then(|t| t.ahead.as_mut())
						.filter(|a| place <= a.until)
					{
						ahead.read = Some(ahead.until);
					}
					if pending_bytes >= HOLD_BYTES && !link.in_pieces() {
						if large.is_none() && waiting.to.is_some() {
							// What was committed before it goes before it.
							self.send_waiting(link, waiting, &mut sent, &mut sent_lsn)
								.await?;
						}
						if let Link::Place(door) = &mut *link {
							if large.is_none() {
								let begun = door.begin_large().await.map_err(LinkError::from)?;
								tracing::info!(connector = %self.id, begun, "a transaction too large to hold: written as it is read");
								large = Some(name.clone());
							}
							door.more(&pending).await.map_err(LinkError::from)?;
							dies_at("large part");
						}
						pending.clear();
						pending_bytes = 0;
					}
				}
				_ => {}
			}
			if commit {
				open = false;
				here.pos = u64::from(payload_end.take().unwrap_or(header.log_pos()));
				let lsn = here.numbered()?;
				if lsn <= above {
					return Err(Stop::Stopped(went_back(&here, lsn, above)));
				}
				// The rest of a transaction stored in parts is at the place its parts have.
				let part = here.part.take();
				if part.is_some() && !std::mem::take(&mut in_part) {
					return Err(Stop::Stopped(format!(
						"the transaction this source had stored a part of is not in the binlog any more. {COPY_AGAIN}"
					)));
				}
				let at = part.as_ref().map_or(lsn, |p| p.lsn);
				let began_at = committed_at.take().filter(|_| part.is_some());
				rows_events = 0;
				first_rows = None;
				let mut events = std::mem::take(&mut pending);
				let bytes = std::mem::take(&mut pending_bytes);
				for (column, n) in std::mem::take(&mut nulled) {
					*here.nulled.entry(column).or_default() += n;
				}
				let time = began_at.unwrap_or_else(|| i64::from(header.timestamp()) * 1_000_000);
				number(
					&mut events,
					&self.node,
					at,
					part.as_ref(),
					&rfc3339_micros(time),
				);
				if large.take().is_some()
					&& let Link::Place(door) = &mut *link
				{
					let body = SourceEvents {
						position: serde_json::to_value(&here)
							.map_err(|e| Stop::Retry(e.to_string()))?,
						lsn: format!("{lsn:016X}"),
						events,
					};
					door.end(&body).await.map_err(LinkError::from)?;
					self.live().await;
					sent = here.clone();
					sent_lsn = lsn;
					sent_at = Instant::now();
					asked_at = Instant::now();
				} else if !link.in_pieces() && !events.is_empty() {
					if waiting.to.is_none() {
						waiting.since = Instant::now();
					}
					waiting.events.append(&mut events);
					waiting.bytes += bytes;
					waiting.to = Some((here.clone(), lsn));
				} else if waiting.to.is_none()
					&& (!events.is_empty() || sent_at.elapsed() >= POSITION_EVERY)
				{
					self.push(link, (&sent, sent_lsn), (&here, lsn), events)
						.await?;
					sent = here.clone();
					sent_lsn = lsn;
					sent_at = Instant::now();
					asked_at = Instant::now();
				}
				above = lsn;
			}
		}
	}

	/// The committed transactions held back, to the project, and the place after them.
	async fn send_waiting(
		&self,
		link: &mut Link,
		waiting: &mut Waiting,
		sent: &mut BinlogPosition,
		sent_lsn: &mut u64,
	) -> Result<(), Stop> {
		let Some((to, lsn)) = waiting.to.take() else {
			return Ok(());
		};
		waiting.bytes = 0;
		let events = std::mem::take(&mut waiting.events);
		dies_at("change");
		self.push(link, (&*sent, *sent_lsn), (&to, lsn), events)
			.await?;
		dies_at("changed");
		*sent = to;
		*sent_lsn = lsn;
		Ok(())
	}

	/// An event without its place (`stamp` gives it one).
	fn event(
		&self,
		name: &str,
		op: Op,
		table: &Table,
		before: Option<Map<String, Json>>,
		after: Option<Map<String, Json>>,
	) -> Event {
		let row = after.as_ref().or(before.as_ref());
		let key: Map<String, Json> = table
			.key
			.iter()
			.map(|&i| {
				let column = &table.columns[i].name;
				(
					column.clone(),
					row.and_then(|r| r.get(column))
						.cloned()
						.unwrap_or(Json::Null),
				)
			})
			.collect();
		// The target is written by key: of what the row was, only the key it had is asked for (`statements_of`).
		let before = before.map(|mut row| {
			if matches!(self.home, Home::Place(_)) {
				row.retain(|column, _| key.contains_key(column));
			}
			row
		});
		Event {
			id: String::new(),
			node: self.node.clone(),
			lsn: String::new(),
			seq: 0,
			xid: None,
			commit_time: String::new(),
			schema: self.settings.database.clone(),
			table: name.to_string(),
			op,
			key: if op == Op::Truncate { Map::new() } else { key },
			before,
			after,
			unchanged: Vec::new(),
			source: Source::Outside,
			marker: None,
			more: false,
		}
	}

	/// To the core, in order; answered once on its local log. More than one call's worth goes in
	/// several, and only the last moves the place from `from` to `to`: cut short, the transaction is
	/// read and sent again whole.
	async fn push(
		&self,
		link: &mut Link,
		from: (&BinlogPosition, u64),
		to: (&BinlogPosition, u64),
		events: Vec<Event>,
	) -> Result<(), Stop> {
		let in_pieces = link.in_pieces();
		let mut pieces: Vec<Vec<Event>> = vec![Vec::new()];
		let mut bytes = 0;
		for e in events {
			let size = crate::event::json_len(&e).unwrap_or(0);
			if in_pieces && bytes > 0 && bytes + size > PUSH_BYTES {
				if let Some(last) = pieces.last_mut().and_then(|p| p.last_mut())
					&& last.with(&e)
				{
					last.more = true;
				}
				pieces.push(Vec::new());
				bytes = 0;
			}
			bytes += size;
			if let Some(piece) = pieces.last_mut() {
				piece.push(e);
			}
		}
		let last = pieces.len() - 1;
		for (i, piece) in pieces.into_iter().enumerate() {
			let (position, lsn) = if i == last { to } else { from };
			let body = SourceEvents {
				position: serde_json::to_value(position).map_err(|e| Stop::Retry(e.to_string()))?,
				lsn: format!("{lsn:016X}"),
				events: piece,
			};
			self.told(link, &body).await?;
		}
		Ok(())
	}

	/// One push, again while the core refuses it (its log full, object storage away): it took nothing,
	/// and the connection still reaches the process that has everything before.
	async fn told(&self, link: &mut Link, body: &SourceEvents) -> Result<(), Stop> {
		let mut attempts = 0;
		loop {
			let (status, why) = match link.push(body).await {
				Ok(()) => {
					if attempts > 0 {
						self.live().await;
					}
					return Ok(());
				}
				Err(LinkError::Refused(status, why)) => (status, why),
				Err(lost) => return Err(lost.into()),
			};
			if status == 413 {
				let first = body.events.first().map(|e| e.table.as_str()).unwrap_or("");
				return Err(Stop::Stopped(format!(
					"a row of {first} is larger than the core takes: {why}"
				)));
			}
			if status < 500 && status != 400 {
				return Err(Stop::Retry(why));
			}
			attempts += 1;
			tracing::warn!(connector = %self.id, attempts, error = %why, "the core did not take the changes");
			self.home
				.report(&self.id, ChildState::Retrying, Some(why), attempts)
				.await;
			tokio::time::sleep(Backoff::STANDARD.after(attempts)).await;
		}
	}

	/// Save a place with no change of its own, and read it back. The core saves one at once only when
	/// nothing waits for object storage, so it is asked until it has.
	async fn save(&self, link: &mut Link, position: &BinlogPosition, lsn: u64) -> Result<(), Stop> {
		let body = SourceEvents {
			position: serde_json::to_value(position).map_err(|e| Stop::Retry(e.to_string()))?,
			lsn: format!("{lsn:016X}"),
			events: Vec::new(),
		};
		for _ in 0..120 {
			self.told(link, &body).await?;
			let saved: Option<BinlogPosition> = link
				.position()
				.await?
				.position
				.and_then(|p| serde_json::from_value(p).ok());
			if saved.as_ref() == Some(position) {
				return Ok(());
			}
			tokio::time::sleep(Duration::from_millis(500)).await;
		}
		Err(Stop::Retry(
			"the core has not saved the first copy's place in a minute".to_string(),
		))
	}
}

/// What is sent is after this: the position, the rows of a copy made by this run, and the lsn the place was saved with.
fn begins_at(start: &BinlogPosition, saved_lsn: u64) -> u64 {
	start.copy_lsn().unwrap_or(0).max(saved_lsn)
}

/// A place in the file being read.
fn place_of(here: &BinlogPosition, pos: u32) -> Result<u64, Stop> {
	BinlogPosition {
		file: here.file.clone(),
		pos: u64::from(pos),
		..BinlogPosition::default()
	}
	.numbered()
}

fn keys_changed() -> String {
	"the MySQL tables' foreign keys that change rows by themselves (ON DELETE or ON UPDATE CASCADE, SET NULL) are not the ones this copy began with, \
	 and the binlog does not say which rows they changed. The copy has to be made again: empty the tables in the project, delete this source's row in \
	 pheme.place, and start this program again"
		.to_string()
}

/// Whether the session had `foreign_key_checks = 0`: MySQL then changes no children.
fn keys_unchecked(rows: &RowsEventData<'_>) -> bool {
	const NO_FOREIGN_KEY_CHECKS: u16 = 2;
	let flags = match rows {
		RowsEventData::WriteRowsEventV1(e) => e.flags_raw(),
		RowsEventData::UpdateRowsEventV1(e) => e.flags_raw(),
		RowsEventData::DeleteRowsEventV1(e) => e.flags_raw(),
		RowsEventData::WriteRowsEvent(e) => e.flags_raw(),
		RowsEventData::UpdateRowsEvent(e) => e.flags_raw(),
		RowsEventData::DeleteRowsEvent(e) => e.flags_raw(),
		RowsEventData::PartialUpdateRowsEvent(e) => e.flags_raw(),
	};
	flags & NO_FOREIGN_KEY_CHECKS != 0
}

/// A parent changed with the checks off kept its children as they were, and the target's would change.
fn left_behind(
	keys: &[ForeignKey],
	table: &str,
	before: Option<&Map<String, Json>>,
	after: Option<&Map<String, Json>>,
) -> Result<(), Stop> {
	let Some(before) = before else {
		return Ok(());
	};
	let changed = |k: &ForeignKey| {
		let same = |c: &String| after.is_some_and(|a| a.get(c) == before.get(c));
		k.parent == table && !k.columns.iter().all(|(_, to)| same(to))
	};
	match keys.iter().find(|k| changed(k)) {
		None => Ok(()),
		Some(k) => Err(Stop::Stopped(format!(
			"a row of {table} was changed or deleted with foreign_key_checks = 0, so MySQL left the rows of {} that point to it as they were. \
			 The project's foreign key cannot do the same. The copy has to be made again: empty the tables in the project, delete this source's row in \
			 pheme.place, and start this program again",
			k.child
		))),
	}
}

/// A saved place with this source's tables: each with the columns it had there.
fn resume(p: BinlogPosition, now: BTreeMap<String, Table>) -> Result<BinlogPosition, Stop> {
	// Saved by a version that kept no columns: today's, as it did.
	if p.tables.is_empty() {
		return Ok(BinlogPosition { tables: now, ..p });
	}
	let mut tables = BTreeMap::new();
	for (name, today) in now {
		let table = match p.tables.get(&name) {
			Some(then) => left_out(&name, then, &today, p.copying)?,
			// An unfinished copy reads every table again, a new one with them.
			None if p.copying => today,
			None => {
				return Err(Stop::Stopped(format!(
					"{name} was added to this source after its first copy, so the rows it has were never copied. \
					 Take it out again, or remove this source and add it again for a new first copy with {name} in it"
				)));
			}
		};
		tables.insert(name, table);
	}
	Ok(BinlogPosition { tables, ..p })
}

/// The columns that are left out now and were carried until here.
fn newly_left_out(then: &BTreeMap<String, Table>, now: &BTreeMap<String, Table>) -> Vec<String> {
	let mut out = Vec::new();
	for (name, today) in now {
		let was = then.get(name).map_or(&[][..], |t| &t.columns);
		let carried = |n: &str| was.iter().any(|c| !c.skipped && same_name(&c.name, n));
		let left = today
			.columns
			.iter()
			.filter(|c| c.skipped && carried(&c.name));
		out.extend(left.map(|c| format!("{name}.{}", c.name)));
	}
	out
}

/// The columns a table had, with what the settings leave out now. A column that was left out has no values in the
/// project, so carrying it needs the rows copied again; `copying` is a copy that reads them again anyway.
fn left_out(name: &str, then: &Table, today: &Table, copying: bool) -> Result<Table, Stop> {
	let mut table = then.clone();
	for c in &mut table.columns {
		let Some(now) = today.columns.iter().find(|t| same_name(&t.name, &c.name)) else {
			continue;
		};
		if c.skipped && !now.skipped && !copying {
			return Err(Stop::Stopped(format!(
				"{name}.{} was left out by skip_columns when the rows were copied, so the project does not have its values. Put it back in skip_columns, or make a new first copy",
				c.name
			)));
		}
		c.skipped = now.skipped;
	}
	Ok(table)
}

fn here_table<'a>(here: &'a BinlogPosition, name: &str) -> Result<&'a Table, Stop> {
	here.tables
		.get(name)
		.ok_or_else(|| Stop::Retry(format!("{name} not loaded")))
}

fn went_back(here: &BinlogPosition, lsn: u64, above: u64) -> String {
	format!(
		"MySQL's binlog went back: a commit at {} {} ({lsn:016X}), not after the last one sent ({above:016X}). {COPY_AGAIN}",
		here.file, here.pos
	)
}

/// An event type this build does not know: MariaDB's own that carry no change, and those the server
/// marks as safe to ignore, are; anything else may be a change (MariaDB's compressed rows).
fn check_unknown(raw: u8, flags: u16) -> Result<(), Stop> {
	const IGNORABLE: u16 = 0x80;
	if (160..=164).contains(&raw) || flags & IGNORABLE != 0 {
		return Ok(());
	}
	let why = if (165..=171).contains(&raw) {
		"MariaDB's binlog is compressed; set log_bin_compress = OFF".to_string()
	} else {
		format!("the binlog holds an event Pheme does not know (type {raw})")
	};
	Err(Stop::Stopped(format!("{why}. {COPY_AGAIN}")))
}

/// Every column of the row in the event, or the session that wrote it had its own `binlog_row_image`.
fn check_whole(name: &str, rows: &RowsEventData<'_>) -> Result<(), Stop> {
	let columns = rows.num_columns() as usize;
	let whole = [rows.columns_before_image(), rows.columns_after_image()]
		.into_iter()
		.flatten()
		.all(|image| image.count_ones() >= columns);
	if whole {
		Ok(())
	} else {
		Err(Stop::Stopped(format!(
			"a change to {name} was written without all its columns (a session with its own binlog_row_image). {COPY_AGAIN}"
		)))
	}
}

/// The binlog's own word for a row's columns against the ones Pheme reads it with: how many, their
/// types, and their names when the server writes them (`binlog_row_metadata = FULL`).
fn check_table_map(name: &str, table: &Table, map: &TableMapEvent<'_>) -> Result<(), String> {
	let types: Vec<Option<ColumnType>> = (0..map.columns_count() as usize)
		.map(|i| map.get_column_type(i).ok().flatten())
		.collect();
	let names: Vec<String> = OptionalMetaExtractor::new(map.iter_optional_meta())
		.map(|m| {
			m.iter_column_name()
				.filter_map(|n| n.ok().map(|n| n.name().into_owned()))
				.collect()
		})
		.unwrap_or_default();
	check_columns(name, table, &types, &names)
}

fn check_columns(
	name: &str,
	table: &Table,
	types: &[Option<ColumnType>],
	names: &[String],
) -> Result<(), String> {
	let differ = |what: String| {
		Err(format!(
			"a change to {name} was written when the table had other columns than Pheme knows ({what}). {COPY_AGAIN}"
		))
	};
	if types.len() != table.columns.len() {
		return differ(format!(
			"{} then, {} known",
			types.len(),
			table.columns.len()
		));
	}
	for (i, column) in table.columns.iter().enumerate() {
		if !types[i].is_some_and(|t| written_as(&column.data_type, t)) {
			return differ(format!(
				"{} is {}, written as {:?}",
				column.name, column.data_type, types[i]
			));
		}
		if names.get(i).is_some_and(|n| *n != column.name) {
			return differ(format!("{} then, {} known", names[i], column.name));
		}
	}
	Ok(())
}

/// Whether the binlog writes a column of this `data_type` as `t`.
fn written_as(data_type: &str, t: ColumnType) -> bool {
	use ColumnType::*;
	match data_type {
		"tinyint" => t == MYSQL_TYPE_TINY,
		"smallint" => t == MYSQL_TYPE_SHORT,
		"mediumint" => t == MYSQL_TYPE_INT24,
		"int" | "integer" => t == MYSQL_TYPE_LONG,
		"bigint" => t == MYSQL_TYPE_LONGLONG,
		"float" => t == MYSQL_TYPE_FLOAT,
		"double" | "real" => t == MYSQL_TYPE_DOUBLE,
		"decimal" | "numeric" => t == MYSQL_TYPE_NEWDECIMAL,
		"year" => t == MYSQL_TYPE_YEAR,
		"date" => matches!(t, MYSQL_TYPE_DATE | MYSQL_TYPE_NEWDATE),
		"datetime" => matches!(t, MYSQL_TYPE_DATETIME | MYSQL_TYPE_DATETIME2),
		"timestamp" => matches!(t, MYSQL_TYPE_TIMESTAMP | MYSQL_TYPE_TIMESTAMP2),
		"time" => matches!(t, MYSQL_TYPE_TIME | MYSQL_TYPE_TIME2),
		"bit" => t == MYSQL_TYPE_BIT,
		"json" => t == MYSQL_TYPE_JSON,
		"enum" => t == MYSQL_TYPE_ENUM,
		"set" => t == MYSQL_TYPE_SET,
		"char" | "binary" => t == MYSQL_TYPE_STRING,
		"varchar" | "varbinary" => matches!(t, MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING),
		"tinytext" | "text" | "mediumtext" | "longtext" | "tinyblob" | "blob" | "mediumblob"
		| "longblob" => matches!(
			t,
			MYSQL_TYPE_BLOB | MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_MEDIUM_BLOB | MYSQL_TYPE_LONG_BLOB
		),
		"vector" => t == MYSQL_TYPE_VECTOR,
		"geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
		| "multipolygon" | "geometrycollection" | "geomcollection" => t == MYSQL_TYPE_GEOMETRY,
		_ => false,
	}
}

async fn binlog_status(conn: &mut Conn) -> Result<Row, Stop> {
	let status: Option<Row> = match conn.query_first("show binary log status").await {
		Ok(row) => row,
		Err(_) => conn.query_first("show master status").await?,
	};
	status.ok_or_else(|| {
		Stop::Stopped(
			"MySQL shows no binary log position: is the binary log on (log_bin)?".to_string(),
		)
	})
}

/// The binlog's end now: its file and offset.
async fn binlog_end(conn: &mut Conn) -> Result<(String, u64), Stop> {
	let status = binlog_status(conn).await?;
	let file: String = status
		.get("File")
		.ok_or_else(|| Stop::Retry("SHOW BINARY LOG STATUS without File".to_string()))?;
	let pos: u64 = status
		.get("Position")
		.ok_or_else(|| Stop::Retry("SHOW BINARY LOG STATUS without Position".to_string()))?;
	Ok((file, pos))
}

/// `binlog_format = ROW`, `binlog_row_image = FULL` and the database not filtered out, or a sentence.
async fn check_binlog(conn: &mut Conn, database: &str) -> Result<(), Stop> {
	match binlog_problems(conn, database).await?.into_iter().next() {
		Some(first) => Err(Stop::Stopped(first)),
		None => Ok(()),
	}
}

/// Whether the server compares table names without case.
async fn folds(conn: &mut Conn) -> Result<bool, Stop> {
	let how: Option<u8> = conn
		.query_first("select @@global.lower_case_table_names")
		.await?;
	Ok(how.unwrap_or(0) != 0)
}

/// Everything in the way of reading this database's changes.
async fn binlog_problems(conn: &mut Conn, database: &str) -> Result<Vec<String>, Stop> {
	let mut problems = Vec::new();
	let (format, image): (String, String) = conn
		.query_first("select @@global.binlog_format, @@global.binlog_row_image")
		.await?
		.ok_or_else(|| Stop::Retry("MySQL did not answer for binlog_format".to_string()))?;
	if !format.eq_ignore_ascii_case("ROW") {
		problems.push(format!(
			"MySQL's binlog_format is {format}; Pheme reads row changes, so set binlog_format = ROW"
		));
	}
	if !image.eq_ignore_ascii_case("FULL") {
		problems.push(format!(
			"MySQL's binlog_row_image is {image}; Pheme needs whole rows, so set binlog_row_image = FULL"
		));
	}
	let status = binlog_status(conn).await?;
	let filter = |column: &str| -> Vec<String> {
		status
			.get::<Option<String>, _>(column)
			.flatten()
			.unwrap_or_default()
			.split(',')
			.map(|s| s.trim().to_string())
			.filter(|s| !s.is_empty())
			.collect()
	};
	let (only, never) = (filter("Binlog_Do_DB"), filter("Binlog_Ignore_DB"));
	let is = |list: &[String]| list.iter().any(|d| d.eq_ignore_ascii_case(database));
	if (!only.is_empty() && !is(&only)) || is(&never) {
		problems.push(format!(
			"MySQL leaves the database {database} out of its binlog (binlog_do_db or binlog_ignore_db)"
		));
	}
	Ok(problems)
}

/// `` `name` ``, as MySQL quotes an identifier.
fn quote(name: &str) -> String {
	format!("`{}`", name.replace('`', "``"))
}

/// Give an event its place: `lsn` as 16 hex digits, `seq`, its id, its commit time.
fn stamp(e: &mut Event, node: &str, position: Position, commit_time: &str) {
	e.lsn = format!("{:016X}", position.lsn);
	e.seq = position.seq;
	e.id = Event::make_id(node, position);
	e.commit_time = commit_time.to_string();
}

/// Give a transaction's next changes their places, after those of it that are stored; the number of the one after them.
fn number(
	events: &mut [Event],
	node: &str,
	lsn: u64,
	stored: Option<&Part>,
	commit_time: &str,
) -> u32 {
	let mut seq = stored.map_or(0, |p| p.seq);
	for e in events {
		stamp(e, node, Position::new(lsn, seq), commit_time);
		seq += 1;
	}
	seq
}

/// What the status says of the zero dates read as NULL, the columns with the most first; none, nothing.
fn nulled_said(nulled: &Counts) -> Option<String> {
	const SHOWN: usize = 5;
	let total: u64 = nulled.values().sum();
	if total == 0 {
		return None;
	}
	let mut columns: Vec<(&String, &u64)> = nulled.iter().collect();
	columns.sort_by_key(|(_, n)| std::cmp::Reverse(**n));
	let mut list: Vec<String> = columns
		.iter()
		.take(SHOWN)
		.map(|(column, n)| format!("{column} {n}"))
		.collect();
	if columns.len() > SHOWN {
		list.push(format!("{} more columns", columns.len() - SHOWN));
	}
	Some(format!(
		"{total} zero dates read as NULL: {}",
		list.join(", ")
	))
}

/// One value of a row, or NULL for a zero date where the source's setting says so, counted.
fn value_or_null(
	value: Result<Json, Misfit>,
	zero_dates: ZeroDates,
	name: &str,
	table: &Table,
	column: usize,
	nulled: &mut Counts,
) -> Result<Json, Misfit> {
	match value {
		Err(m) if m.zero && zero_dates == ZeroDates::Null => {
			let column_name = &table.columns[column].name;
			if table.key.contains(&column) {
				return Err(Misfit {
					text: format!(
						"{name}.{column_name}: a zero date in a column of the table's key, which says which row changed and cannot be NULL. The stream stops until the row is changed at the source."
					),
					zero: false,
				});
			}
			*nulled.entry(format!("{name}.{column_name}")).or_default() += 1;
			Ok(Json::Null)
		}
		other => other,
	}
}

impl MySqlSource {
	/// A first copy's row as the event's JSON.
	fn table_row(
		&self,
		name: &str,
		table: &Table,
		values: Vec<Value>,
		nulled: &mut Counts,
	) -> Result<Map<String, Json>, Misfit> {
		let mut out = Map::new();
		let read = table.columns.iter().enumerate().filter(|(_, c)| !c.skipped);
		for ((i, column), value) in read.zip(values) {
			let value = to_json(name, column, value);
			let value = value_or_null(value, self.settings.zero_dates, name, table, i, nulled)?;
			out.insert(column.name.clone(), value);
		}
		Ok(out)
	}

	/// A binlog row (a whole image: `check_whole`, `check_columns`) as the event's JSON.
	fn binlog_row(
		&self,
		name: &str,
		table: &Table,
		mut row: BinlogRow,
		nulled: &mut Counts,
	) -> Result<Map<String, Json>, Misfit> {
		let mut out = Map::new();
		let written = row.columns();
		for (i, column) in table.columns.iter().enumerate() {
			if column.skipped {
				continue;
			}
			let value = row.take(i).ok_or_else(|| Misfit {
				text: format!("{name}.{}: not in the binlog's row", column.name),
				zero: false,
			})?;
			let collation = written.get(i).map_or(0, |c| c.character_set());
			let value = binlog_to_json(name, column, value, collation);
			let value = value_or_null(value, self.settings.zero_dates, name, table, i, nulled)?;
			out.insert(column.name.clone(), value);
		}
		Ok(out)
	}
}

pub mod check;
mod rights;

#[cfg(test)]
mod skip_tests;

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_compressed_transactions_size_is_read() {
		let info = "compression='ZSTD', decompressed_size=3185 bytes";
		assert_eq!(super::unpacked_size(info), Some(3185));
		assert_eq!(super::unpacked_size("COMMIT"), None);
	}

	#[test]
	fn position_as_lsn() {
		let p = BinlogPosition {
			file: "mysql-bin.000123".into(),
			pos: 4567,
			..BinlogPosition::default()
		};
		assert_eq!(p.lsn(), Some((123u64 << 32) | 4567));
		assert_eq!(format!("{:016X}", p.lsn().unwrap_or(0)), "0000007B000011D7");
		// A later file is always after, whatever the offset.
		let next = BinlogPosition {
			file: "mysql-bin.000124".into(),
			pos: 4,
			..BinlogPosition::default()
		};
		assert!(next.lsn() > p.lsn());
		assert_eq!(
			serde_json::to_string(&p).unwrap_or_default(),
			r#"{"file":"mysql-bin.000123","pos":4567}"#
		);
		let copying: BinlogPosition =
			serde_json::from_str(r#"{"file":"b.000001","pos":4,"copying":true}"#)
				.unwrap_or(p.clone());
		assert!(copying.copying);
		assert_eq!(
			BinlogPosition {
				file: "nonumber".into(),
				pos: 4,
				..BinlogPosition::default()
			}
			.lsn(),
			None
		);
	}

	#[test]
	fn event_ids_from_the_position() {
		let table = Table {
			columns: vec![Column {
				name: "id".into(),
				data_type: "int".into(),
				column_type: "int".into(),
				..Column::default()
			}],
			key: vec![0],
			unique: None,
			ahead: None,
		};
		let row = source("stop")
			.table_row("orders", &table, vec![Value::Int(42)], &mut Counts::new())
			.unwrap_or_default();
		let mut e = Event {
			id: String::new(),
			node: "src:c_src1".into(),
			lsn: String::new(),
			seq: 0,
			xid: None,
			commit_time: String::new(),
			schema: "shop".into(),
			table: "orders".into(),
			op: Op::Insert,
			key: row.clone(),
			before: None,
			after: Some(row),
			unchanged: Vec::new(),
			source: Source::Outside,
			marker: None,
			more: false,
		};
		stamp(
			&mut e,
			"src:c_src1",
			Position::new((123u64 << 32) | 4567, 2),
			"2026-12-20T00:00:00.000000Z",
		);
		assert_eq!(e.id, "src:c_src1/0000007B000011D7/2");
		assert_eq!(e.position(), Some(Position::new((123u64 << 32) | 4567, 2)));
	}

	pub(super) fn source(zero_dates: &str) -> MySqlSource {
		MySqlSource {
			id: "c_src1".into(),
			node: "src:c_src1".into(),
			settings: serde_json::from_value(serde_json::json!({
				"host": "h", "database": "shop", "tables": ["t"], "server_id": 1, "zero_dates": zero_dates,
			}))
			.expect("the settings"),
			secret: Secret {
				username: String::new(),
				password: String::new(),
			},
			home: Home::Core(
				crate::connect::api::CoreClient::at(0, String::new()).expect("a client"),
			),
			private: None,
			ca: None,
			server: None,
			fold: false,
			note: None,
			steps: Steps::default(),
		}
	}

	#[test]
	fn quotes_a_name() {
		assert_eq!(quote("we`ird"), "`we``ird`");
	}

	fn column(name: &str, data_type: &str) -> Column {
		Column {
			name: name.into(),
			data_type: data_type.into(),
			column_type: data_type.into(),
			..Column::default()
		}
	}

	pub(super) fn table(columns: &[(&str, &str)]) -> Table {
		Table {
			columns: columns.iter().map(|(n, t)| column(n, t)).collect(),
			key: vec![0],
			unique: None,
			ahead: None,
		}
	}

	/// The control plane sends `null` for a source saved without tables, and a certificate as its owner gave it.
	#[test]
	fn settings_that_cannot_work_are_told_in_words() {
		let made = |change: serde_json::Value| {
			let mut settings = serde_json::json!({ "host": "h", "database": "shop", "tables": ["shop.t", "u"], "server_id": 1 });
			for (name, value) in change.as_object().expect("an object") {
				settings[name] = value.clone();
			}
			let spec: ConnectorSpec = serde_json::from_value(serde_json::json!({
				"id": "s", "kind": "mysql", "role": "source", "pipeline": "p", "settings": settings,
				"secret": { "username": "u", "password": "p" },
			}))
			.expect("a spec");
			let core = crate::connect::api::CoreClient::at(0, String::new()).expect("a client");
			MySqlSource::new(&spec, Home::Core(core))
		};
		let source = made(serde_json::json!({})).expect("a source");
		assert_eq!(source.settings.tables, ["t", "u"]);
		assert!(source.ca.is_none());
		for none in [serde_json::json!(null), serde_json::json!([])] {
			let why = made(serde_json::json!({ "tables": none }))
				.err()
				.unwrap_or_default();
			assert!(why.contains("it names no tables"), "{why}");
		}
		let why = made(serde_json::json!({ "ca_certificate": "hello" }))
			.err()
			.unwrap_or_default();
		assert!(why.contains("-----BEGIN CERTIFICATE-----"), "{why}");
	}

	/// As a pod starts it, from the environment: a private MySQL is refused, whatever its settings say.
	#[tokio::test]
	async fn no_private_address_from_the_environment() {
		if std::env::var_os("PHEME_TEST_PRIVATE_DESTINATIONS").is_some() {
			return;
		}
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let spec: ConnectorSpec = serde_json::from_value(serde_json::json!({
			"id": "s", "kind": "mysql", "role": "source", "pipeline": "p",
			"settings": { "host": "127.0.0.1", "port": listener.local_addr().unwrap().port(), "database": "shop",
				"tables": ["t"], "server_id": 1 },
			"secret": { "username": "u", "password": "p" },
		}))
		.unwrap();
		let core = crate::connect::api::CoreClient::at(0, String::new()).expect("a client");
		let source = MySqlSource::new(&spec, Home::Core(core)).unwrap();
		let Err(Stop::Retry(why)) = source.opts().await else {
			panic!("a private address was let through");
		};
		assert!(why.contains("127.0.0.1"), "{why}");
	}

	#[test]
	fn a_settings_file_never_says_to_add_the_source_again() {
		let said = for_settings_file(&format!("a. {COPY_AGAIN}"));
		assert_eq!(
			said,
			format!("a. Its changes can no longer be followed from here; {PLACE_COPY_AGAIN}.")
		);
		for step in [
			"stop this program",
			"empty its tables",
			"pheme.place",
			"start it again",
		] {
			assert!(said.contains(step), "{step}");
		}
		// Every sentence there is, as it is written in the code: one worded another way would pass through.
		let all = [
			include_str!("mysql.rs"),
			include_str!("mysql_statement.rs"),
			include_str!("mysql_value.rs"),
			include_str!("place.rs"),
			include_str!("foreign.rs"),
			include_str!("settings.rs"),
			include_str!("home.rs"),
		];
		let mut found = 0;
		for source in all {
			let code = source.split("\nmod tests {").next().unwrap_or_default();
			for line in code.lines() {
				let was = line.to_lowercase();
				if was.contains("add it again") {
					found += 1;
				}
				let line = for_settings_file(line).to_lowercase();
				assert!(
					!line.contains("add it again") && !line.contains("remove this source"),
					"{line}"
				);
			}
		}
		assert!(
			found >= 3,
			"the sentences are not where this looks: {found}"
		);
	}

	#[test]
	fn an_alter_behind_the_table_is_read_from_the_statement() {
		let steps = |s: &[Step]| Change::Columns(s.to_vec());
		let add = |n: &str, w: Where| Step::Add(n.into(), w);
		let names = |t: &Table| {
			t.columns
				.iter()
				.map(|c| format!("{} {}", c.name, c.data_type))
				.collect::<Vec<_>>()
				.join(", ")
		};
		let was = table(&[("id", "int"), ("a", "int"), ("b", "text")]);
		// At 10: the table already is what the ALTERs at 20 and 30 make of it.
		let now = table(&[("id", "int"), ("x", "date"), ("bb", "text"), ("y", "int")]);
		let one = was.altered(
			&steps(&[add("x", Where::After("id".into()))]),
			now.clone(),
			10,
			40,
		);
		assert_eq!(names(&one), "id int, x date, a int, b text");
		let taken = one.ahead.clone().expect("x's type is the table's");
		assert_eq!((taken.until, taken.columns), (40, vec!["x".to_string()]));
		// Rows are read, and an index made: the same columns, whatever the table is by now.
		let mut read = one.clone();
		if let Some(a) = &mut read.ahead {
			a.read = Some(a.until);
		}
		assert!(!read.misread(&Change::Keys, 20));
		assert_eq!(
			read.altered(&Change::Keys, now.clone(), 20, 45).columns,
			one.columns
		);
		// One that leaves x alone goes on, and is not taken for more than it says.
		let two = steps(&[
			Step::Drop("a".into()),
			Step::Rename("B".into(), "bb".into()),
		]);
		assert!(!read.misread(&two, 30));
		let read = read.altered(&two, now.clone(), 30, 45);
		assert_eq!(names(&read), "id int, x date, bb text");
		// x itself, or what is not known: its rows were read with a type that may be a later one.
		let known: Table =
			serde_json::from_value(serde_json::json!(read)).expect("the place keeps it");
		for change in [
			steps(&[Step::Drop("X".into())]),
			steps(&[Step::Rename("x".into(), "z".into())]),
			Change::Unknown,
		] {
			assert!(known.misread(&change, 35), "{change:?}");
			assert!(
				!known.misread(&change, 41),
				"{change:?} came after the reading"
			);
			assert!(!one.misread(&change, 35), "{change:?}: no row was read");
		}
		// Past the table's reading nothing is in doubt, and a place looks as it always did.
		let last = known.altered(&steps(&[add("y", Where::Last)]), now.clone(), 50, 50);
		assert_eq!(last.columns, now.columns);
		assert_eq!(last.ahead, None);
		assert!(!serde_json::json!(last).to_string().contains("ahead"));
		// A step that does not fit, a new column that is gone by now, a change of the key: the table's word.
		for change in [
			steps(&[Step::Drop("nope".into())]),
			steps(&[add("gone", Where::Last)]),
			steps(&[Step::Rename("id".into(), "id2".into())]),
			Change::Unknown,
		] {
			let t = was.altered(&change, now.clone(), 10, 40);
			assert_eq!(t.columns, now.columns, "{change:?}");
			assert_eq!(t.ahead.map(|a| a.columns.len()), Some(4), "{change:?}");
		}
	}

	#[test]
	fn a_zero_date_is_null_and_counted_only_when_asked() {
		let t = table(&[("id", "int"), ("d", "date"), ("ts", "timestamp")]);
		let row = || {
			vec![
				Value::Int(1),
				Value::Date(0, 0, 0, 0, 0, 0, 0),
				Value::Int(0),
			]
		};
		let mut nulled = Counts::new();
		assert!(
			source("stop")
				.table_row("t", &t, row(), &mut nulled)
				.is_err()
		);
		assert!(nulled.is_empty());
		let made = source("null").table_row("t", &t, row(), &mut nulled);
		assert_eq!(
			made.map(Json::Object),
			Ok(serde_json::json!({ "id": 1, "d": null, "ts": null }))
		);
		assert_eq!(
			nulled_said(&nulled).as_deref(),
			Some("2 zero dates read as NULL: t.d 1, t.ts 1")
		);
		// One in the key says which row it is: a stop, whatever the setting.
		let keyed = Table {
			key: vec![1, 0],
			..t.clone()
		};
		assert!(
			source("null")
				.table_row("t", &keyed, row(), &mut nulled)
				.is_err_and(|m| m.text.contains("key"))
		);
		let partly = vec![
			Value::Int(1),
			Value::Date(2024, 0, 15, 0, 0, 0, 0),
			Value::NULL,
		];
		assert!(
			source("null")
				.table_row("t", &t, partly, &mut nulled)
				.is_err_and(|m| m.text.contains("2024-00-15"))
		);
	}

	#[test]
	fn the_count_is_short_and_most_first() {
		assert_eq!(nulled_said(&Counts::new()), None);
		let many: Counts = (1..=8u64).map(|n| (format!("t.c{n}"), n)).collect();
		assert_eq!(
			nulled_said(&many).as_deref(),
			Some(
				"36 zero dates read as NULL: t.c8 8, t.c7 7, t.c6 6, t.c5 5, t.c4 4, 3 more columns"
			)
		);
	}

	fn part(index: &str, column: &str) -> IndexPart {
		IndexPart {
			index: index.into(),
			column: Some(column.into()),
			prefix: None,
			nullable: false,
		}
	}

	#[test]
	fn a_unique_key_stands_in_for_a_primary_one() {
		let c = table(&[("a", "int"), ("b", "int"), ("c", "int")]).columns;
		let key = |parts: &[IndexPart]| key_of("shop.t", &c, parts, None);
		let some = |i: &[usize], name: &str| Ok((i.to_vec(), Some(name.to_string())));
		// The primary key whatever else there is, then the fewest columns, then the name.
		let all = [
			part("PRIMARY", "b"),
			part("PRIMARY", "a"),
			part("aa", "c"),
			part("ab", "c"),
			part("ab", "a"),
		];
		assert_eq!(key(&all), Ok((vec![1, 0], None)));
		assert_eq!(key(&all[2..]), some(&[2], "aa"));
		assert_eq!(key(&[part("z", "a"), part("y", "b")]), some(&[1], "y"));
		// A prefix, an expression or a column that can be NULL leaves the whole index out.
		for bad in [
			IndexPart {
				prefix: Some(10),
				..part("k", "a")
			},
			IndexPart {
				column: None,
				..part("k", "a")
			},
			IndexPart {
				nullable: true,
				..part("k", "a")
			},
		] {
			assert!(
				key(&[part("k", "b"), bad.clone()])
					.is_err_and(|e| e.contains("shop.t has no primary key"))
			);
			assert_eq!(
				key(&[part("k", "b"), bad, part("long", "a"), part("long", "b")]),
				some(&[0, 1], "long")
			);
		}
	}

	#[test]
	fn the_unique_key_in_use_stays_or_the_source_stops() {
		let c = table(&[("a", "int"), ("b", "int"), ("c", "int")]).columns;
		let before = Table {
			columns: c.clone(),
			key: vec![0, 1],
			unique: Some("k".into()),
			ahead: None,
		};
		let key = |c: &[Column], parts: &[IndexPart]| key_of("shop.t", c, parts, Some(&before));
		let k = [part("k", "a"), part("k", "b")];
		// A primary key added, or a smaller unique one, changes nothing; nor does a new name.
		let mut more = vec![part("PRIMARY", "c"), part("j", "c")];
		more.extend(k.clone());
		assert_eq!(key(&c, &more), Ok((vec![0, 1], Some("k".into()))));
		assert_eq!(
			key(&c, &[part("n", "b"), part("n", "a")]),
			Ok((vec![0, 1], Some("n".into())))
		);
		// The columns moved: the same names, at their new places.
		let moved: Vec<Column> = [&c[2], &c[1], &c[0]].map(Clone::clone).to_vec();
		assert_eq!(key(&moved, &k), Ok((vec![2, 1], Some("k".into()))));
		let nullable = IndexPart {
			nullable: true,
			..k[1].clone()
		};
		for gone in [
			vec![part("PRIMARY", "c")],
			vec![k[0].clone()],
			vec![k[0].clone(), nullable],
		] {
			assert!(
				key(&c, &gone)
					.is_err_and(|e| e.contains("no longer has the unique key k on (a, b)"))
			);
		}
		assert!(key(&c[..1], &k).is_err());
		// The primary key went, and a unique one is there: other rows may have been told apart by it.
		let primary = Table {
			unique: None,
			..before.clone()
		};
		assert!(key_of("shop.t", &c, &k, Some(&primary)).is_err_and(|e| e.contains("primary key")));
	}

	/// A place saved by an earlier build reads, and one with neither says no more than it did.
	#[test]
	fn an_earlier_builds_place_reads() {
		let saved = r#"{"file":"b.000001","pos":4,"tables":{"t":{"columns":[{"name":"id","data_type":"int","column_type":"int"}],"key":[0]}}}"#;
		let p: BinlogPosition = serde_json::from_str(saved).expect("the saved place");
		assert_eq!(p.tables["t"].unique, None);
		assert!(p.nulled.is_empty());
		assert_eq!(serde_json::to_string(&p).unwrap_or_default(), saved);
	}

	/// Asked for by the number MySQL orders by, and by all of a decimal's digits.
	#[test]
	fn a_page_starts_where_the_last_one_ended() {
		let mut t = table(&[
			("e", "enum"),
			("b", "bit"),
			("d", "decimal"),
			("t", "varchar"),
		]);
		t.key = vec![0, 1, 2, 3];
		t.columns[2].column_type = "decimal(30,2) unsigned".into();
		let (keys, marks) = page_key(&t);
		assert_eq!(
			keys,
			[
				"cast(`e` as unsigned)",
				"cast(`b` as unsigned)",
				"`d`",
				"`t`"
			]
		);
		assert_eq!(marks, ["?", "?", "cast(? as decimal(30,2))", "?"]);
	}

	/// By the index: no row comparison, no cast of an enum or a bit, and an enum's later labels by name.
	#[test]
	fn what_comes_after_a_key() {
		let mut t = table(&[("a", "int"), ("e", "enum"), ("b", "bit"), ("s", "set")]);
		t.key = vec![0, 1, 2];
		t.columns[1].column_type = "enum('p','q','r')".into();
		let (sql, values) = after_key(&t, &[Value::Int(5), Value::UInt(2), Value::UInt(9)]);
		assert_eq!(
			sql,
			"(`a` > ?) or (`a` = ? and `e` in (?)) or (`a` = ? and `e` = ? and `b` > ?)"
		);
		let text = |s: &str| Value::Bytes(s.into());
		assert_eq!(
			values,
			[
				Value::Int(5),
				Value::Int(5),
				text("r"),
				Value::Int(5),
				text("q"),
				Value::UInt(9)
			]
		);
		// The last label: nothing later; the empty error value, by its number.
		t.key = vec![1];
		assert_eq!(after_key(&t, &[Value::UInt(3)]).0, "(0 = 1)");
		assert_eq!(
			after_key(&t, &[Value::UInt(0)]).0,
			"(cast(`e` as unsigned) > ?)"
		);
		t.key = vec![3];
		assert_eq!(
			after_key(&t, &[Value::UInt(3)]).0,
			"(cast(`s` as unsigned) > ?)"
		);
	}

	#[test]
	fn a_copy_that_lost_a_row_is_not_done() {
		assert_eq!(check_count("t", 5, 5), Ok(()));
		assert!(
			matches!(check_count("t", 4, 5), Err(Stop::Stopped(why)) if why.contains("read 4 rows of t"))
		);
	}

	#[test]
	fn a_keys_place_keeps_every_value_whole() {
		for v in [
			Value::Int(-5),
			Value::UInt(u64::MAX),
			Value::Bytes(vec![0, 255, 39]),
			Value::Float(0.1),
			Value::Double(0.1),
			Value::Date(2026, 12, 23, 1, 2, 3, 4),
			Value::Time(true, 3, 1, 2, 3, 4),
		] {
			let text = serde_json::to_string(&KeyPart::of(&v)).unwrap_or_default();
			let back: Option<KeyPart> = serde_json::from_str(&text).unwrap_or_default();
			assert_eq!(back.and_then(|k| k.value()), Some(v));
		}
	}

	/// 21: rows written with other columns than the ones known.
	#[test]
	fn other_columns_than_the_binlogs_stop() {
		use ColumnType::*;
		let t = table(&[("id", "bigint"), ("name", "varchar"), ("n", "int")]);
		let then = [MYSQL_TYPE_LONGLONG, MYSQL_TYPE_VARCHAR, MYSQL_TYPE_LONG].map(Some);
		assert_eq!(check_columns("t", &t, &then, &[]), Ok(()));
		// A column more, then: `name` was read as whatever stood second.
		let more = [
			MYSQL_TYPE_LONGLONG,
			MYSQL_TYPE_BLOB,
			MYSQL_TYPE_VARCHAR,
			MYSQL_TYPE_LONG,
		]
		.map(Some);
		assert!(check_columns("t", &t, &more, &[]).is_err_and(|e| e.contains("4 then, 3 known")));
		let other = [MYSQL_TYPE_LONGLONG, MYSQL_TYPE_VARCHAR, MYSQL_TYPE_DATE].map(Some);
		assert!(check_columns("t", &t, &other, &[]).is_err());
		let names = ["id", "title", "n"].map(String::from);
		assert!(check_columns("t", &t, &then, &names).is_err());
	}

	/// 21, 22: a place keeps its columns; 7: a table with no columns there was never copied.
	#[test]
	fn a_saved_place_keeps_its_columns() {
		let then = table(&[("id", "int"), ("a", "int")]);
		let now = table(&[("id", "int"), ("b", "int")]);
		let p = BinlogPosition {
			file: "b.000001".into(),
			pos: 4,
			tables: BTreeMap::from([("t".to_string(), then.clone())]),
			..BinlogPosition::default()
		};
		let same = BTreeMap::from([("t".to_string(), now.clone())]);
		assert_eq!(
			resume(p.clone(), same.clone()).map(|p| p.tables["t"].clone()),
			Ok(then)
		);
		let mut more = same;
		more.insert("added".into(), now.clone());
		assert!(matches!(
			resume(p.clone(), more.clone()),
			Err(Stop::Stopped(_))
		));
		let copying = BinlogPosition { copying: true, ..p };
		assert_eq!(
			resume(copying, more).map(|p| p.tables["added"].clone()),
			Ok(now)
		);
	}

	/// A transaction in parts: each part's changes follow the last one's, at the one place, and that place survives the
	/// saved form.
	#[test]
	fn the_parts_of_a_transaction_are_numbered_on() {
		let one = || {
			let mut e: Event = serde_json::from_value(serde_json::json!({
				"id": "", "node": "src:c", "lsn": "", "seq": 0, "commit_time": "", "schema": "app", "table": "t",
				"op": "insert", "key": {"id": 1}, "source": "outside"
			}))
			.unwrap();
			e.after = Some(e.key.clone());
			e
		};
		let time = "2026-12-24T00:00:00.000000Z";
		let mut first = vec![one(), one()];
		let next = number(&mut first, "src:c", 500, None, time);
		let here = BinlogPosition {
			file: "b.000001".into(),
			pos: 400,
			part: Some(Part {
				lsn: 500,
				seq: next,
				rows_events: 7,
			}),
			..BinlogPosition::default()
		};
		let saved: BinlogPosition =
			serde_json::from_value(serde_json::to_value(&here).unwrap()).unwrap();
		assert_eq!(saved, here);
		let mut rest = vec![one()];
		assert_eq!(
			number(&mut rest, "src:c", 500, saved.part.as_ref(), time),
			3
		);
		let places: Vec<Position> = first
			.iter()
			.chain(&rest)
			.filter_map(Event::position)
			.collect();
		assert_eq!(
			places,
			[
				Position::new(500, 0),
				Position::new(500, 1),
				Position::new(500, 2)
			]
		);
	}

	/// 22: each try's rows are above the last try's and below the changes that follow.
	#[test]
	fn every_try_of_a_copy_has_its_own_place() {
		let at = |copy_try| BinlogPosition {
			file: "b.000001".into(),
			pos: 1000,
			copying: true,
			copy_try,
			..BinlogPosition::default()
		};
		assert!(at(2).copy_lsn() > at(1).copy_lsn());
		assert!(at(1).copy_lsn() > at(1).lsn());
		assert!(at(COPY_TRIES).copy_lsn() < at(0).lsn().map(|l| l + 150));
		// A finished copy's place says try 0, and was saved with the rows' lsn: another run begins there, not before it.
		let rows = at(1).copy_lsn().unwrap_or(0);
		assert_eq!(begins_at(&at(0), rows), rows);
		assert_eq!(begins_at(&at(1), 0), rows);
	}

	#[test]
	fn a_binlog_that_is_gone_is_not_retried() {
		assert!(binlog_gone(
			"Could not find first log file name in binary log index file"
		));
		assert!(binlog_gone(
			"Client requested master to start replication from position > file size"
		));
		// The place is in the middle of an event: another binlog than the one it was taken in.
		assert!(binlog_gone(
			"bogus data in log event; the first event 'binlog.000001' at 692"
		));
		assert!(!binlog_gone(
			"A slave with the same server_uuid/server_id as this slave has connected to the master"
		));
	}

	/// 6: what is read from the core and written to a destination has the digits it came with. Needs
	/// serde_json's `float_roundtrip` and `arbitrary_precision` (Cargo.toml).
	#[test]
	fn numbers_pass_whole() {
		for number in [
			"5.3858971739056494e-20",
			"0.6353951055190775",
			"9007199254740993",
			"123456789012345678901234567890.123456789",
			"18446744073709551616",
		] {
			let text = format!(r#"{{"n":{number}}}"#);
			let read: Json = serde_json::from_str(&text).unwrap_or_default();
			assert_eq!(read.to_string(), text);
		}
	}

	/// 30: MariaDB's compressed rows are changes; an event marked ignorable is not.
	#[test]
	fn an_unknown_event_is_not_passed_over() {
		assert!(check_unknown(162, 0).is_ok());
		assert!(check_unknown(200, 0x80).is_ok());
		assert!(check_unknown(166, 0).is_err());
		assert!(check_unknown(200, 0).is_err());
	}
}
