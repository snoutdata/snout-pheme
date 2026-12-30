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
use crate::connect::place::{PLACE_COPY_AGAIN, Target, dies_at, is_copying};
use crate::connect::settings::Private;
use crate::connect::source_link::LinkError;
use crate::connect::steps::Steps;
use crate::event::{Event, Op, Position, Source, now_micros, rfc3339_micros};
use crate::limit;
use added::{Added, Joins};
use page::{
	Copied, IndexPart, IndexRow, Key, KeyPart, after_key, check_count, key_of, page_key,
	passed_over,
};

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

#[derive(Debug, Clone, Deserialize)]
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
	/// The id of the second reader, which copies added tables (`added.rs`). Without it, one is made.
	#[serde(default)]
	added_server_id: Option<u32>,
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

#[derive(Clone, Deserialize)]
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
	/// Of tables that were added to a copy that runs: the source they are to join (`added.rs`).
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub joins: Option<String>,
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
			LinkError::Lost(why) | LinkError::Held(why) | LinkError::Refused(_, why) => {
				Stop::Retry(why)
			}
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
	/// The tables of the settings. `settings.tables` are those this run reads: the others were added since, and are copied
	/// beside it.
	named: Vec<String>,
	added: Added,
	/// Only a source of added tables has it.
	joins: Option<Joins>,
}

/// How a run that did not fail ended.
enum Ended {
	Stream,
	/// Its place and that of the added tables are one now.
	Joined,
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
			named: settings.tables.clone(),
			added: Added::default(),
			joins: None,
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

	/// The project that keeps its place, when that is where it is kept.
	pub fn target(&self) -> Option<Target> {
		match &self.home {
			Home::Place(target) => Some((**target).clone()),
			Home::Core(_) => None,
		}
	}

	/// For good: a failure is retried with backoff; a stop waits for a person.
	pub async fn run(mut self) {
		let mut attempts = 0;
		let mut joined = false;
		loop {
			let started = Instant::now();
			let ended = self.run_once(std::mem::take(&mut joined)).await;
			self.meets_nobody();
			let reason = match ended {
				Ok(Ended::Joined) if self.joins.is_some() => return,
				Ok(Ended::Joined) => {
					joined = true;
					attempts = 0;
					continue;
				}
				Ok(Ended::Stream) => Stop::Retry("the binlog stream ended".to_string()),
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
						Home::Place(_) => match &self.joins {
							Some(_) => self.for_added(&e),
							None => for_settings_file(&e),
						},
						Home::Core(_) => e,
					};
					if let Some(joins) = &self.joins {
						joins.meet.stop();
					}
					// They have nothing to join now, and may be another program's.
					self.added.clear();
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
		self.among(&self.settings.tables, schema, table)
	}

	fn among(&self, tables: &[String], schema: &str, table: &str) -> Option<String> {
		let same = |a: &str, b: &str| a == b || (self.fold && a.to_lowercase() == b.to_lowercase());
		same(schema, &self.settings.database)
			.then(|| tables.iter().find(|t| same(t, table)).cloned())
			.flatten()
	}

	/// `joined`: the run before this one ended so.
	async fn run_once(&mut self, joined: bool) -> Result<Ended, Stop> {
		self.server = None;
		self.steps.within(STEP_WITHIN);
		let mut link = match self.home.link(&self.id).await {
			Err(e) => {
				if matches!(e, LinkError::Held(_)) {
					// It copies the added tables too, once this program lets go of them.
					self.added.clear();
				}
				return Err(e.into());
			}
			Ok(link) => link,
		};
		let mut conn = self.connect().await?;
		if let Err(stop) = check_binlog(&mut conn, &self.settings.database).await {
			return Err(match stop {
				// It was followed before, so its binlog was on: a server on its way up or down, not a setting to change.
				Stop::Stopped(why)
					if why == NO_BINLOG
						&& link
							.position()
							.await?
							.position
							.is_some_and(|p| !p.is_null()) =>
				{
					Stop::Retry(why)
				}
				stop => stop,
			});
		}
		self.fold = folds(&mut conn).await?;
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
		self.split(&mut link, &mut conn, saved.as_ref()).await?;
		if joined && let Some(p) = self.goes_on(&mut link, saved.as_ref()).await? {
			return self.follow(&mut link, p, saved_lsn).await;
		}
		let now = self.load_tables(&mut conn, &BTreeMap::new()).await?;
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
		self.apart(&link, &mut conn).await?;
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
		self.well(false).await;
	}

	/// Nothing is the matter: it copies, or follows. Said again after each failure, or the failure stays the last word for as long
	/// as a first copy takes.
	async fn well(&self, copying: bool) {
		let state = if copying {
			ChildState::Copying
		} else {
			ChildState::Live
		};
		self.home
			.report(&self.id, state, self.note.clone(), 0)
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
		self.acting_keys_of(conn, tables, &self.settings.tables)
			.await
	}

	async fn acting_keys_of(
		&self,
		conn: &mut Conn,
		tables: &BTreeMap<String, Table>,
		names: &[String],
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
			let Some(child) = self.among(names, database, &child) else {
				continue;
			};
			let parent = self.among(names, &schema, &parent).unwrap_or_else(|| {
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
						self.well(is_copying(&body.position)).await;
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

const NO_BINLOG: &str = "MySQL shows no binary log position: is the binary log on (log_bin)?";
const READER: &str = "the MySQL server at this address is read-only and has no binary log, as the reader of a cluster. Pheme follows the writer: after a failover the address leads to it again by itself; if it does not, use the writer's address";

async fn binlog_status(conn: &mut Conn) -> Result<Row, Stop> {
	let status: Option<Row> = match conn.query_first("show binary log status").await {
		Ok(row) => row,
		Err(_) => conn.query_first("show master status").await?,
	};
	if let Some(row) = status {
		return Ok(row);
	}
	// While a cluster changes its writer, its address leads to the old one for a moment, which is a reader by then.
	let reader: Result<Option<Option<u8>>, _> = conn
		.query_first("select @@global.innodb_read_only or @@global.read_only")
		.await;
	match reader {
		Ok(Some(Some(1..))) => Err(Stop::Retry(READER.to_string())),
		Ok(_) | Err(mysql_async::Error::Server(_)) => Err(Stop::Stopped(NO_BINLOG.to_string())),
		Err(e) => Err(e.into()),
	}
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

mod added;
pub mod check;
mod copy;
mod follow;
mod meet;
mod page;
mod rights;

#[cfg(test)]
mod skip_tests;

#[cfg(test)]
mod tests;
