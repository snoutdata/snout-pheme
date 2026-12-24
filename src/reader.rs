//! One node's reader: its slot to its stored log.
//!
//! The rules it keeps:
//!  - the slot is confirmed only up to the end of the last transaction wholly in object storage;
//!  - a slot that is missing while the log already holds changes is a lost bookmark: the reader
//!    stops with a message and never makes a new one by itself (a gap would follow);
//!  - when the log cannot be written it stops reading, and the node keeps its WAL from the slot;
//!  - on a Lepis cluster, Lepis's own copying (a transaction with an origin) and the deletes of rows
//!    a node no longer owns are not changes; a node other than the home streams its sharded tables
//!    only; a chunk move's `lepis.move` message becomes a marker in the log;
//!  - a large transaction goes to the log in pieces, never held whole.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use serde_json::{Map, Value};
use tokio::sync::watch;

use crate::cluster::{self, Shape};
use crate::config::Database;
use crate::event::{Event, MoveMarker, Op, Position, Source, lsn_text, rfc3339_micros};
use crate::limit::{self, Size};
use crate::log::{NodeLog, READ_BYTES};
use crate::pgoutput::{self, Message, Relation};
use crate::positions;
use crate::replication::{self, Connection};
use crate::values::{self, Extra};

/// The publication, kept by whoever sets the database up.
pub const PUBLICATION: &str = "snout_pheme";
/// A transaction's changes go to the log in pieces of this many.
const PIECE: usize = 1000;
/// Or of about this many bytes (`Event::weight`).
const PIECE_BYTES: usize = 2 * 1024 * 1024;
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(60);

/// The slot of a pipeline on every node.
pub fn slot_name(pipeline: &str) -> String {
	let clean: String = pipeline
		.chars()
		.map(|c| {
			if c.is_ascii_alphanumeric() || c == '_' {
				c.to_ascii_lowercase()
			} else {
				'_'
			}
		})
		.collect();
	format!("cdc_pheme_{clean}")
}

/// What the status shows of a reader.
#[derive(Debug, Clone, Default)]
pub struct Health {
	/// `reading`, `stopped`, `waiting`.
	pub state: String,
	pub detail: Option<String>,
	pub retained_bytes: Option<u64>,
}

pub type SharedHealth = Arc<StdMutex<Health>>;

fn set_health(health: &SharedHealth, state: &str, detail: Option<String>) {
	if let Ok(mut h) = health.lock() {
		h.state = state.to_string();
		h.detail = detail;
	}
}

/// Whether `child` is Lepis's name for a chunk of `parent`: `<parent>_c` and digits.
pub fn is_chunk_of(child: &str, parent: &str) -> bool {
	child
		.strip_prefix(parent)
		.and_then(|rest| rest.strip_prefix("_c"))
		.is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// The listed table a relation is a Lepis chunk of, by the name the WAL gives it alone:
/// `<listed table>_cNNN`, not itself listed. Never today's catalog: a chunk read after it moved, split, was
/// renamed or dropped, or before the core saw its table distributed, is still its table's.
pub fn chunk_of_listed(schema: &str, name: &str, tables: &[String]) -> Option<String> {
	if tables.iter().any(|t| *t == format!("{schema}.{name}")) {
		return None;
	}
	tables
		.iter()
		.filter_map(|t| t.split_once('.'))
		.filter(|(s, parent)| *s == schema && is_chunk_of(name, parent))
		.map(|(_, parent)| parent.to_string())
		.max_by_key(|parent| parent.len())
}

/// The parent table of a Lepis chunk, by the relation's id on this node; none for any other table
/// (a customer's own inheritance child keeps its own name). For a pipeline of every table, where the WAL's
/// name alone cannot say.
async fn chunk_parent(
	db: &tokio_postgres::Client,
	relid: u32,
	name: &str,
) -> Result<Option<(String, String)>, Stop> {
	let row = db
		.query_opt(
			"select pn.nspname::text, p.relname::text from pg_catalog.pg_inherits i
			join pg_catalog.pg_class p on p.oid = i.inhparent
			join pg_catalog.pg_namespace pn on pn.oid = p.relnamespace
			where i.inhrelid = $1::oid",
			&[&relid],
		)
		.await?;
	Ok(row
		.map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
		.filter(|(_, parent)| is_chunk_of(name, parent)))
}

/// One node of a project pipeline.
pub struct NodeReader {
	pub pipeline: String,
	pub node: String,
	pub home: bool,
	pub database: Database,
	pub log: Arc<NodeLog>,
	pub shape: watch::Receiver<Shape>,
	pub health: SharedHealth,
	/// `schema.table`: the pipeline's tables (the publication should hold just these).
	pub tables: Vec<String>,
	/// The home database, where `positions` records that this node was read (`node_read`).
	pub home_db: Arc<tokio::sync::Mutex<tokio_postgres::Client>>,
	/// The pipeline's connectors: a place one has in this node's log says it was read too.
	pub connectors: Vec<String>,
	/// Asks the catalog loop to read the catalog soon: a data node that cannot be reached may have been
	/// moved to its standby (`node.readdress`), and its new address is in the catalog.
	pub catalog_now: Arc<tokio::sync::Notify>,
	/// The most one row may be (`limit`).
	pub row_most: usize,
	/// Whether the node's catalog row says its replica took its place (`labels.failed_over_from`, Lepis
	/// `node.failover`), read at each connection: a stop it causes says so.
	pub failed_over: std::sync::atomic::AtomicBool,
	/// The relation ids of this connection that are Lepis chunks, named as their parent table.
	pub chunks: std::sync::Mutex<std::collections::HashSet<u32>>,
	/// Each relation's primary key columns, for a table whose replica identity is FULL: its events are keyed
	/// by them, as its first copy's rows are, not by the whole row.
	pub primary_keys: std::sync::Mutex<HashMap<u32, Vec<String>>>,
	/// Relations named like a chunk of a listed table that are a user's own (`own_table`): the listed table
	/// they looked like, and the catalog epoch that answer is good for.
	pub own_tables: std::sync::Mutex<HashMap<u32, (String, i64)>>,
}

/// Whether a relation named `<listed>_cNNN` is a user's own table and not a Lepis chunk. Only positive
/// evidence says so: it exists now under this oid and name, inherits from nothing, and the node's Lepis catalog
/// knows this node, places no chunk of that number of the table on it (a range of this node over the chunk's
/// hashes), and runs no job. Anything else (gone, renamed, unreadable, a job
/// running) is a chunk by its name: a chunk retired or moved while the core was behind keeps its changes.
async fn own_table(
	db: &tokio_postgres::Client,
	node: &str,
	relid: u32,
	schema: &str,
	name: &str,
	parent: &str,
) -> bool {
	let Some(number) = name
		.strip_prefix(parent)
		.and_then(|rest| rest.strip_prefix("_c"))
		.and_then(|n| n.parse::<i32>().ok())
	else {
		return false;
	};
	let here = db
		.query_one(
			"select exists (select 1 from pg_catalog.pg_class c join pg_catalog.pg_namespace n on n.oid = c.relnamespace
					where c.oid = $1::oid and c.relname = $3 and n.nspname = $2)
				and not exists (select 1 from pg_catalog.pg_inherits i where i.inhrelid = $1::oid)
				and pg_catalog.to_regclass('lepis.relation') is not null
				and pg_catalog.to_regclass('lepis.chunk') is not null
				and pg_catalog.to_regclass('lepis.range') is not null
				and pg_catalog.to_regclass('lepis.node') is not null
				and pg_catalog.to_regclass('lepis.job') is not null",
			&[&relid, &schema, &name],
		)
		.await
		.map(|r| r.get::<_, bool>(0))
		.unwrap_or(false);
	if !here {
		return false;
	}
	db.query_one(
		// The home's log is named HOME; Lepis knows it by a name of its own, as its node of kind 'home'.
		"select exists (select 1 from lepis.node where name = $4 or ($5 and kind = 'home'))
			and not exists (select 1 from lepis.relation r
				join lepis.chunk k on k.keyspace = r.keyspace
				join lepis.range g on g.keyspace = k.keyspace and g.lo <= k.hi and k.lo <= g.hi
				join lepis.node o on o.id = g.node_id and (o.name = $4 or ($5 and o.kind = 'home'))
				where r.schema_name = $1 and r.table_name = $2 and k.number = $3)
			and not exists (select 1 from lepis.job j where j.state in ('pending', 'running', 'cancelling'))",
		&[&schema, &parent, &number, &node, &(node == crate::run::HOME)],
	)
	.await
	.map(|r| r.get::<_, bool>(0))
	.unwrap_or(false)
}

/// A relation's primary key columns in key order, or its Lepis parent's for a chunk that has none of its own.
async fn primary_key(db: &tokio_postgres::Client, relid: u32) -> Result<Vec<String>, Stop> {
	let rows = db
		.query(
			"with r as (
				select $1::oid as oid
				union all
				select i.inhparent from pg_catalog.pg_inherits i where i.inhrelid = $1::oid
			), k as (
				select x.indrelid, a.attname::text as name, array_position(x.indkey::int2[], a.attnum) as place
				from pg_catalog.pg_index x
				join pg_catalog.pg_attribute a on a.attrelid = x.indrelid and a.attnum = any(x.indkey)
				where x.indisprimary and x.indrelid in (select oid from r)
			)
			select name from k
			where indrelid = coalesce((select indrelid from k where indrelid = $1::oid limit 1), (select min(indrelid) from k))
			order by place",
			&[&relid],
		)
		.await?;
	Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// The key an event is told by: the replica identity's columns, or, where the identity is the whole row
/// (FULL) and the table has a primary key, that key (review d: a FULL table's rows told apart, as its copy's).
pub fn event_key(
	relation: &Relation,
	row: &Map<String, Value>,
	primary: Option<&Vec<String>>,
) -> Map<String, Value> {
	let full = !relation.columns.is_empty() && relation.columns.iter().all(|c| c.key);
	match primary {
		Some(pk) if full && !pk.is_empty() && pk.iter().all(|c| row.contains_key(c)) => pk
			.iter()
			.filter_map(|c| row.get(c).map(|v| (c.clone(), v.clone())))
			.collect(),
		_ => values::key(relation, row),
	}
}

/// Where the catalog says a data node is reached: (host, port, dbname), None when it does not name it.
fn member_at(shape: &Shape, node: &str) -> Option<(String, u16, String)> {
	shape
		.members
		.iter()
		.find(|m| !m.home && m.name == node)
		.map(|m| (m.host.clone(), m.port, m.dbname.clone()))
}

/// Returns once the catalog says `node` is reached somewhere other than `at`; never while it does not.
async fn address_moved(
	mut shape: watch::Receiver<Shape>,
	node: &str,
	at: Option<(String, u16, String)>,
) {
	loop {
		if member_at(&shape.borrow_and_update(), node) != at {
			return;
		}
		if shape.changed().await.is_err() {
			return std::future::pending().await;
		}
	}
}

#[derive(Debug)]
enum Stop {
	/// Try again after a pause.
	Again(String),
	/// A person must act (a lost bookmark).
	Halt(String),
	/// Lepis removed the node: its streams confirmed its last change before its slot went (S-D), so
	/// nothing is left to read and nothing is wrong.
	Retired(String),
}

impl From<replication::ReplicationError> for Stop {
	fn from(e: replication::ReplicationError) -> Stop {
		Stop::Again(e.to_string())
	}
}

impl From<tokio_postgres::Error> for Stop {
	fn from(e: tokio_postgres::Error) -> Stop {
		Stop::Again(pg_error(&e))
	}
}

/// What went wrong, with Postgres's own message and code: the error's Display alone is "db error".
pub fn pg_error(e: &tokio_postgres::Error) -> String {
	match e.as_db_error() {
		Some(db) => format!("{} ({})", db.message(), db.code().code()),
		None => match std::error::Error::source(e) {
			Some(source) => format!("{e}: {source}"),
			None => e.to_string(),
		},
	}
}

/// Why a node waits rather than read a slot it was given by another server.
fn foreign_slot(slot: &str, synced: bool, read_before: bool) -> Option<String> {
	(synced && !read_before).then(|| {
		format!(
			"the slot {slot} here was synced from another server and this node was never read; waiting for Lepis to give it a slot of its own"
		)
	})
}

/// Why a node is stopped as another under a name it reuses: the name's record holds another Lepis id.
fn reused_name(node: &str, recorded: Option<i32>, now: Option<i32>) -> Option<String> {
	match (recorded, now) {
		(Some(was), Some(is)) if was != is => Some(format!(
			"the node name {node} was Lepis node {was}'s and is node {is}'s now: its stored changes are not this node's, so this node is stopped until its tables are copied again"
		)),
		_ => None,
	}
}

/// A node Lepis removed: its catalog row says `removed` (a name is never given to a second node).
fn retired(node: &str, state: Option<&str>) -> Option<String> {
	(state == Some("removed")).then(|| {
		format!("the node {node} was removed from the cluster after its change stream confirmed its last change; nothing is left to read")
	})
}

/// A node whose Lepis id this pipeline read under another name: it took that node's place (node.failover
/// gives the replica the failed node's id under the replica's name).
fn replaced_by_failover(node: &str, before: Option<&str>) -> Option<String> {
	before.map(|was| {
		format!(
			"the node {node} replaced the node {was} in a failover: its change stream is stopped until its tables are copied again"
		)
	})
}

/// The transactions whose changes are all in object storage now, taken off `pending`: the furthest end
/// that may be confirmed.
fn drain(pending: &mut VecDeque<(Position, u64)>, shipped: Position, confirmed: u64) -> u64 {
	let mut confirmed = confirmed;
	while let Some((need, end)) = pending.front().copied() {
		if need > shipped {
			break;
		}
		confirmed = confirmed.max(end);
		pending.pop_front();
	}
	confirmed
}

/// The stops a failover causes, when the node's row says its replica took its place under its name (Lepis
/// `node.failover` keeping the name): the replica had no copy of the slot (slot sync had not copied it),
/// or lacks changes the stored log already holds (it was behind when it was promoted). The stream goes
/// on from its bookmark when neither is so; otherwise it stops as a failover's, never as a lost slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailoverLoss {
	NoSlot,
	Behind { head: u64, stored: u64 },
	NeverHad(u64),
}

fn failover_halt(node: &str, slot: &str, loss: FailoverLoss) -> String {
	let what = match loss {
		FailoverLoss::NoSlot => format!(
			"which has no copy of the slot {slot} (slot sync had not copied it), and a new slot would leave a gap"
		),
		FailoverLoss::Behind { head, stored } => format!(
			"whose write position {} is behind the stored log ({}): it lost changes that were already stored",
			lsn_text(head),
			lsn_text(stored)
		),
		FailoverLoss::NeverHad(at) => format!(
			"which never had the transaction committed at {} that the stored log holds",
			lsn_text(at)
		),
	};
	format!(
		"the node {node} was replaced in a failover by its replica, {what}; its change stream is stopped until its tables are copied again"
	)
}

/// A missing slot on a node: why it is the lost-slot halt, or None when the node is new to the pipeline.
fn lost_slot(slot: &str, holds: Option<Position>, read: bool) -> Option<String> {
	if let Some(upto) = holds {
		return Some(format!(
			"the slot {slot} is gone while the stored log holds changes up to {upto}; a new slot would leave a gap, so this node is stopped until its tables are copied again"
		));
	}
	read.then(|| {
		format!(
			"the slot {slot} is gone and this node was read before (its stored changes may since have been deleted); a new slot would leave a gap, so this node is stopped until its tables are copied again"
		)
	})
}

/// What the slot is told it may forget: `confirmed`. The integration test's stored-tail check needs a slot
/// that restarts before the stored end, so with PHEME_TEST_HOLD_CONFIRM nothing is confirmed (0 moves
/// nothing; the reply still keeps the connection). Debug builds only: the image is a release build,
/// where this line does not exist.
fn ack_lsn(confirmed: u64) -> u64 {
	#[cfg(debug_assertions)]
	if std::env::var_os("PHEME_TEST_HOLD_CONFIRM").is_some() {
		return 0;
	}
	confirmed
}

/// The slot's confirmed position, if it exists.
pub async fn slot_confirmed(
	db: &tokio_postgres::Client,
	slot: &str,
) -> Result<Option<u64>, tokio_postgres::Error> {
	Ok(db
		.query_opt(
			"select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
			&[&slot],
		)
		.await?
		.and_then(|r| r.get::<_, Option<String>>(0))
		.and_then(|t| crate::event::parse_lsn(&t)))
}

pub async fn connect(
	database: &Database,
	name: &str,
) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
	let (client, connection) = database
		.pg_config(name)
		.connect(tokio_postgres::NoTls)
		.await?;
	tokio::spawn(async move {
		if let Err(e) = connection.await {
			tracing::debug!(error = %e, "a database connection ended");
		}
	});
	Ok(client)
}

impl NodeReader {
	/// This node's id in the Lepis catalog now, None off a cluster or while the catalog does not name it.
	fn lepis_id(&self) -> Option<i32> {
		let shape = self.shape.borrow();
		shape
			.members
			.iter()
			.find(|m| {
				if self.home {
					m.home
				} else {
					m.name == self.node
				}
			})
			.map(|m| m.id)
	}

	/// Read until stopped; reconnect after a failure, halt on a lost bookmark.
	pub async fn run(self, mut stop: watch::Receiver<bool>) {
		let mut wait = RETRY_FIRST;
		loop {
			// The address this connection is made to: a readdress after it ends the pause below at once.
			let at = member_at(&self.shape.borrow(), &self.node);
			let began = std::time::Instant::now();
			let result = tokio::select! {
				r = self.read_once() => r,
				_ = stop.wait_for(|s| *s) => return,
			};
			match result {
				Ok(()) => wait = RETRY_FIRST,
				Err(Stop::Halt(why)) => {
					tracing::error!(pipeline = %self.pipeline, node = %self.node, "{why}");
					set_health(&self.health, "stopped", Some(why));
					let _ = stop.wait_for(|s| *s).await;
					return;
				}
				Err(Stop::Again(why)) => {
					// It had worked for longer than the last pause: this is a new failure, not the same one going on.
					if began.elapsed() > wait {
						wait = RETRY_FIRST;
					}
					tracing::warn!(pipeline = %self.pipeline, node = %self.node, error = %why, "reading the node");
					set_health(&self.health, "waiting", Some(why));
					if !self.home {
						self.catalog_now.notify_one();
					}
				}
				Err(Stop::Retired(why)) => {
					tracing::info!(pipeline = %self.pipeline, node = %self.node, "{why}");
					set_health(&self.health, "removed", Some(why));
					let _ = stop.wait_for(|s| *s).await;
					return;
				}
			}
			// The pause grows while the node stays where it was; a node moved to its standby is tried at its new
			// address as soon as the catalog names it.
			let moved = async {
				if self.home {
					std::future::pending::<()>().await
				}
				address_moved(self.shape.clone(), &self.node, at).await
			};
			tokio::select! {
				_ = tokio::time::sleep(wait) => wait = (wait * 2).min(RETRY_MAX),
				_ = moved => wait = RETRY_FIRST,
				_ = stop.wait_for(|s| *s) => return,
			}
		}
	}

	fn was_failed_over(&self) -> bool {
		!self.home && self.failed_over.load(std::sync::atomic::Ordering::Relaxed)
	}

	/// Where the node is reached now: a data node's catalog row moves when its standby takes over
	/// (a node moved to another address), so each connection reads it.
	fn address(&self) -> Database {
		if self.home {
			return self.database.clone();
		}
		match self
			.shape
			.borrow()
			.members
			.iter()
			.find(|m| m.name == self.node)
		{
			Some(m) => self.database.at(&m.host, m.port, &m.dbname),
			None => self.database.clone(),
		}
	}

	/// One connection's worth of reading.
	async fn read_once(&self) -> Result<(), Stop> {
		self.log.writable().await.map_err(Stop::Again)?;
		// A node Lepis removed (its readers confirmed its retire before its slot was dropped): ended, never
		// read again, never the lost-slot halt its dropped slot would look like.
		if !self.home {
			let state: Option<String> = {
				let home = self.home_db.lock().await;
				home.query_opt(
					"select state::text, coalesce(labels ? 'failed_over_from', false) from lepis.node where name = $1 order by (state::text = 'removed') limit 1",
					&[&self.node],
				)
				.await?
				.map(|r| {
					self.failed_over
						.store(r.get::<_, bool>(1), std::sync::atomic::Ordering::Relaxed);
					r.get(0)
				})
			};
			if let Some(why) = retired(&self.node, state.as_deref()) {
				return Err(Stop::Retired(why));
			}
		}
		let slot = slot_name(&self.pipeline);
		// Where this read is made: once the catalog names the node elsewhere (its standby promoted and
		// readdressed), the read ends, also mid-stream. A fenced old primary keeps a connection open and
		// sends nothing (its slot waits for its lost standby's), which no error would ever end (seen when
		// a node's standby was promoted).
		let at = (!self.home).then(|| member_at(&self.shape.borrow(), &self.node));
		let moved = async {
			match at.clone() {
				Some(at) => address_moved(self.shape.clone(), &self.node, at).await,
				None => std::future::pending().await,
			}
		};
		tokio::pin!(moved);
		let database = self.address();
		let db = connect(&database, "snout-pheme").await?;
		let mut stream = Connection::connect(&database.replication_target("snout-pheme")).await?;
		// A node behind what the stored log already holds is a copy that lost changes (promoted
		// while its standby was behind): stop with a message, never continue with a gap.
		let head: String = db
			.query_one("select pg_catalog.pg_current_wal_lsn()::text", &[])
			.await?
			.get(0);
		if let Some(h) = crate::event::parse_lsn(&head).filter(|h| *h < self.log.shipped().lsn) {
			if self.was_failed_over() {
				return Err(Stop::Halt(failover_halt(
					&self.node,
					&slot,
					FailoverLoss::Behind {
						head: h,
						stored: self.log.shipped().lsn,
					},
				)));
			}
			return Err(Stop::Halt(format!(
				"this node's write position {head} is behind the stored log ({}); it lost changes that were already stored, so this node is stopped until its tables are copied again",
				self.log.shipped()
			)));
		}
		let lost: Option<bool> = db
			.query_opt(
				"select wal_status = 'lost' or invalidation_reason is not null from pg_catalog.pg_replication_slots where slot_name = $1",
				&[&slot],
			)
			.await?
			.and_then(|r| r.get(0));
		if lost == Some(true) {
			return Err(Stop::Halt(format!(
				"the slot {slot} was invalidated (it kept more WAL than the project allows); the changes it lost cannot be read, so this node is stopped until its tables are copied again"
			)));
		}
		// A server in recovery is read only once it is promoted: a slot made or synced on it before then
		// would stream, as this node's, the history it replayed from its source (a physical move's target;
		// Lepis gives it a fresh slot after its promotion, before the move's markers).
		let recovering: bool = db
			.query_one("select pg_catalog.pg_is_in_recovery()", &[])
			.await?
			.get(0);
		if recovering {
			return Err(Stop::Again(
				"the node is a standby; its changes are read once it is promoted".into(),
			));
		}
		// A name another node had (an old catalog reuses names): its stored log and records are not this
		// node's, so nothing is merged into them.
		let node_id = self.lepis_id();
		let recorded = {
			let home = self.home_db.lock().await;
			positions::node_read_id(&home, &self.pipeline, &self.node).await?
		};
		if let Some(why) = reused_name(&self.node, recorded, node_id) {
			return Err(Stop::Halt(why));
		}
		// A node that took another's place by Lepis's node.failover keeps that node's id under a new name (the
		// replica's): its slot was synced from the node it replaced, whose stored log is under the old name.
		// Read under the new name it would send that log's unconfirmed tail again, or start a new slot with a
		// gap; it is stopped instead, until its tables are copied again.
		if recorded.is_none() {
			let before = match node_id {
				Some(id) => {
					let home = self.home_db.lock().await;
					positions::node_named_before(&home, &self.pipeline, &self.node, id).await?
				}
				None => None,
			};
			if let Some(why) = replaced_by_failover(&self.node, before.as_deref()) {
				return Err(Stop::Halt(why));
			}
		}
		// Read before? Its stored changes may all be gone (retention after a quiet week, an emptied prefix),
		// but its record is not.
		// What the records say (never the slot's own position, which a synced slot carries from another
		// server), and what this log holds past where the slot restarted.
		let (read, ours) = {
			let home = self.home_db.lock().await;
			positions::node_seen(&home, &self.pipeline, &self.node, &self.connectors).await?
		};
		let holds = self.log.holds_changes().await;
		match slot_confirmed(&db, &slot).await? {
			Some(_) => {
				// A slot synced from another server on a node never read is that server's (a physical move's
				// target, between its promotion and Lepis replacing it): reading it would stream the source's
				// history as this node's. A promoted copy of a node of ours keeps its own.
				let synced: bool = db
					.query_one(
						"select coalesce((select (pg_catalog.to_jsonb(s) ->> 'synced')::boolean from pg_catalog.pg_replication_slots s where slot_name = $1), false)",
						&[&slot],
					)
					.await?
					.get(0);
				if let Some(why) = foreign_slot(&slot, synced, ours || holds.is_some()) {
					return Err(Stop::Again(why));
				}
			}
			None => {
				// A new slot would start at now and leave a gap.
				if let Some(why) = lost_slot(&slot, holds, read) {
					if self.was_failed_over() {
						return Err(Stop::Halt(failover_halt(
							&self.node,
							&slot,
							FailoverLoss::NoSlot,
						)));
					}
					return Err(Stop::Halt(why));
				}
				// A new node or a new pipeline: the first slot, kept through a failover, recorded
				// as being made first so a crash between the two never leaves an unclaimed slot.
				{
					let home = self.home_db.lock().await;
					positions::mark_node_making(&home, &self.pipeline, &self.node, node_id).await?;
				}
				stream
					.simple_query(&format!(
						"CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput (SNAPSHOT 'nothing', FAILOVER true)"
					))
					.await?;
			}
		}
		// Recorded before the first change is read, whatever stays of the stored log later.
		{
			let home = self.home_db.lock().await;
			positions::mark_node_read(&home, &self.pipeline, &self.node, node_id).await?;
		}
		// The stored tail's check, at every connection (a reconnect in this process too).
		let restart = slot_confirmed(&db, &slot).await?.unwrap_or(0);
		self.log
			.arm(if restart == 0 {
				Position::ZERO
			} else {
				Position::new(restart - 1, u32::MAX)
			})
			.await;
		stream
			.start(&format!(
				"START_REPLICATION SLOT {slot} LOGICAL 0/0 (proto_version '1', publication_names '{PUBLICATION}', messages 'true')"
			))
			.await?;
		stream.at_most(self.row_most);
		// A split project's node on a Lepis that does not write lepis.marker (with the writing transaction)
		// and lepis.origin: its move markers cannot be checked, so they are ignored, and a finished move's
		// origins cannot be told from a customer's.
		let old_lepis = self.shape.borrow().cluster
			&& !db.query_one(LEPIS_TABLES_SQL, &[]).await?.get::<_, bool>(0);
		set_health(
			&self.health,
			"reading",
			old_lepis.then(|| "this node's Lepis is older than change streams need (no lepis.marker with its xid, or no lepis.origin): its move markers are ignored; update it".to_string()),
		);
		let mut shipped = self.log.subscribe_shipped();
		let mut txn: Option<Txn> = None;
		let mut relations: HashMap<u32, Relation> = HashMap::new();
		// Relation ids are this connection's.
		self.chunks.lock().expect("the chunk ids").clear();
		self.primary_keys.lock().expect("the primary keys").clear();
		self.own_tables.lock().expect("the own tables").clear();
		// Origin names seen on this connection: whether each is Lepis's own.
		let mut origins: HashMap<String, bool> = HashMap::new();
		// (the last position a transaction needs shipped, its end LSN), oldest first.
		let mut pending: VecDeque<(Position, u64)> = VecDeque::new();
		let mut confirmed: u64 = 0;
		let mut measure = tokio::time::interval(Duration::from_secs(10));
		loop {
			tokio::select! {
				event = stream.next() => {
					match event? {
						replication::Event::Keepalive { end_lsn, reply } => {
							confirmed = drain(&mut pending, self.log.shipped(), confirmed);
							// Nothing open and everything appended in object storage: the keepalive's
							// LSN is safe to confirm (no change of ours lies before it unshipped).
							if txn.is_none() && pending.is_empty() && self.log.last_appended() <= self.log.shipped() {
								confirmed = confirmed.max(end_lsn);
							}
							if reply {
								stream.ack(ack_lsn(confirmed)).await?;
							}
						}
						replication::Event::Large { row } => {
							self.large(&db, &row, &mut txn, &relations).await?;
						}
						replication::Event::Data { data, end_lsn, .. } => {
							self.data(&db, data, end_lsn, &mut txn, &mut relations, &mut origins, &mut pending).await?;
							// A transaction that appended nothing (filtered out, a message ignored, Lepis's
							// retire on a node that owns nothing) needs nothing shipped: no ship would come to
							// confirm it, and a quiet node's slot would hold its WAL.
							let before = confirmed;
							confirmed = drain(&mut pending, self.log.shipped(), confirmed);
							if confirmed > before {
								stream.ack(ack_lsn(confirmed)).await?;
							}
						}
					}
				}
				changed = shipped.changed() => {
					if changed.is_err() {
						return Err(Stop::Again("the log was closed".into()));
					}
					let upto = *shipped.borrow();
					let before = confirmed;
					confirmed = drain(&mut pending, upto, confirmed);
					if confirmed > before {
						stream.ack(ack_lsn(confirmed)).await?;
					}
				}
				_ = &mut moved => {
					let was = at.clone().flatten().map(|(h, p, _)| format!("{h}:{p}")).unwrap_or_else(|| "nowhere".into());
					return Err(Stop::Again(format!("the catalog moved this node from {was}: read where it is now")));
				}
				_ = measure.tick() => {
					self.log.writable().await.map_err(Stop::Again)?;
					let retained: Option<i64> = db
						.query_opt(
							"select (pg_current_wal_lsn() - restart_lsn)::bigint from pg_replication_slots where slot_name = $1",
							&[&slot],
						)
						.await?
						.and_then(|r| r.get(0));
					if let Ok(mut h) = self.health.lock() {
						h.retained_bytes = retained.map(|b| b.max(0) as u64);
					}
				}
			}
		}
	}

	/// One message of the stream.
	#[allow(clippy::too_many_arguments)]
	async fn data(
		&self,
		db: &tokio_postgres::Client,
		data: bytes::Bytes,
		end_lsn: u64,
		txn: &mut Option<Txn>,
		relations: &mut HashMap<u32, Relation>,
		origins: &mut HashMap<String, bool>,
		pending: &mut VecDeque<(Position, u64)>,
	) -> Result<(), Stop> {
		let message = pgoutput::decode(data.clone()).map_err(|e| Stop::Again(e.to_string()))?;
		match message {
			Message::Begin {
				final_lsn,
				commit_time,
				xid,
			} => {
				// Before any filter of ours: pgoutput sends each transaction whole at its commit (protocol 1,
				// no streaming), the same on every reading of the same WAL.
				self.log.begin(final_lsn, xid).await.map_err(|e| match e {
					crate::log::LogError::Diverged(at) if self.was_failed_over() => {
						Stop::Halt(failover_halt(
							&self.node,
							&slot_name(&self.pipeline),
							FailoverLoss::NeverHad(at),
						))
					}
					e => Stop::Halt(e.to_string()),
				})?;
				*txn = Some(Txn {
					lsn: final_lsn,
					commit_time: rfc3339_micros(values::pg_to_unix_micros(commit_time)),
					xid,
					seq: 0,
					origin: false,
					events: Vec::new(),
					bytes: 0,
					owned: 0,
					logged: 0,
				});
			}
			Message::Relation(mut r) => {
				// A Lepis chunk table (`<table>_cNNN`, an inheritance child) is published as itself:
				// its changes are its parent's, under the parent's name.
				let mut chunk = false;
				let shape = self.shape.borrow().clone();
				let named = chunk_of_listed(&r.schema, &r.name, &self.tables);
				if let Some(parent) = named.filter(|_| shape.cluster) {
					// A user's own table that only looks like a chunk stays unsent (not listed): only on
					// positive evidence, asked again when the catalog's epoch moves.
					if own_table(db, &self.node, r.id, &r.schema, &r.name, &parent).await {
						self.own_tables
							.lock()
							.expect("the own tables")
							.insert(r.id, (parent, shape.epoch));
					} else {
						self.own_tables
							.lock()
							.expect("the own tables")
							.remove(&r.id);
						r.name = parent;
						chunk = true;
					}
				} else if self.tables.is_empty()
					&& let Some((schema, name)) = chunk_parent(db, r.id, &r.name).await?
				{
					r.schema = schema;
					r.name = name;
					chunk = true;
				}
				let full = !r.columns.is_empty() && r.columns.iter().all(|c| c.key);
				let pk = if full {
					primary_key(db, r.id).await?
				} else {
					Vec::new()
				};
				let mut chunks = self.chunks.lock().expect("the chunk ids");
				if chunk {
					chunks.insert(r.id);
				} else {
					chunks.remove(&r.id);
				}
				drop(chunks);
				let mut keys = self.primary_keys.lock().expect("the primary keys");
				if pk.is_empty() {
					keys.remove(&r.id);
				} else {
					keys.insert(r.id, pk);
				}
				drop(keys);
				relations.insert(r.id, r);
			}
			Message::Commit {
				end_lsn: commit_end,
				..
			} => {
				if let Some(t) = txn.take() {
					self.flush(db, t).await?;
					// Everything appended so far, this transaction's changes among them (or none
					// of them, filtered out), must be in object storage before its end is confirmed.
					pending.push_back((self.log.last_appended(), commit_end.max(end_lsn)));
				}
			}
			Message::Insert { relation, new } => {
				self.row(db, txn, relations, relation, Op::Insert, None, Some(new))
					.await?
			}
			Message::Update { relation, old, new } => {
				self.row(
					db,
					txn,
					relations,
					relation,
					Op::Update,
					old.map(|o| o.row),
					Some(new),
				)
				.await?
			}
			Message::Delete { relation, old } => {
				self.row(
					db,
					txn,
					relations,
					relation,
					Op::Delete,
					Some(old.row),
					None,
				)
				.await?
			}
			Message::Other(_) => match values::decode_extra(data) {
				Some(Extra::Origin { name }) => {
					if let Some(t) = txn.as_mut() {
						t.origin = lepis_origin(db, origins, &name).await?;
					}
				}
				Some(Extra::Truncate { relations: ids }) => {
					for id in ids {
						self.row(db, txn, relations, id, Op::Truncate, None, None)
							.await?;
					}
				}
				Some(Extra::Message {
					prefix, content, ..
				}) if prefix == "lepis.move" => {
					if let (Some(t), Ok(mut marker)) =
						(txn.as_mut(), serde_json::from_slice::<MoveMarker>(&content))
					{
						// Numbered before it is judged, as a row is: what `lepis_wrote` reads now must not
						// renumber the changes after it when the transaction is read again.
						let position = Position::new(t.lsn, t.seq);
						t.seq += 1;
						// Anyone may emit a message with this prefix; Lepis writes its row in
						// `lepis.marker` in the same transaction, which only Lepis can (`lepis_wrote`).
						if !lepis_wrote(db, &marker, t.xid).await? {
							tracing::warn!(pipeline = %self.pipeline, node = %self.node, chunk = %marker.chunk, epoch = marker.epoch,
								"a lepis.move message Lepis did not write is ignored");
							return Ok(());
						}
						let shape = self.shape.borrow().clone();
						marker.from = shape.log_name(&marker.from);
						marker.to = shape.log_name(&marker.to);
						t.events.push(Event {
							id: Event::make_id(&self.node, position),
							node: self.node.clone(),
							lsn: lsn_text(t.lsn),
							seq: position.seq,
							xid: Some(t.xid),
							commit_time: t.commit_time.clone(),
							schema: String::new(),
							table: String::new(),
							op: Op::Marker,
							key: Map::new(),
							before: None,
							after: None,
							unchanged: Vec::new(),
							source: Source::Project,
							marker: Some(marker),
							more: false,
						});
					}
				}
				_ => {}
			},
		}
		Ok(())
	}

	/// The relation of a change, by the name it goes out under, when it is one this stream takes; none when it is not.
	async fn taken(
		&self,
		db: &tokio_postgres::Client,
		t: &Txn,
		relations: &HashMap<u32, Relation>,
		relation: u32,
	) -> Option<Relation> {
		let r = relations.get(&relation)?;
		let shape = self.shape.borrow().clone();
		// A user's own table that looked like a chunk: its answer holds for one catalog epoch only.
		let own = self
			.own_tables
			.lock()
			.expect("the own tables")
			.get(&relation)
			.cloned();
		let renamed;
		let r = match own {
			Some((parent, epoch)) if epoch != shape.epoch => {
				if own_table(db, &self.node, relation, &r.schema, &r.name, &parent).await {
					self.own_tables
						.lock()
						.expect("the own tables")
						.insert(relation, (parent, shape.epoch));
					r
				} else {
					self.own_tables
						.lock()
						.expect("the own tables")
						.remove(&relation);
					self.chunks.lock().expect("the chunk ids").insert(relation);
					renamed = Relation {
						name: parent,
						..r.clone()
					};
					&renamed
				}
			}
			_ => r,
		};
		let r = r.clone();
		if t.origin && shape.cluster {
			return None;
		}
		// A data node's chunk is its table's by definition; any other table there (a global table's copy, a
		// table not distributed) is not the stream's, by today's catalog.
		let chunk = self
			.chunks
			.lock()
			.expect("the chunk ids")
			.contains(&relation);
		if !self.home && !chunk && !shape.is_sharded(&r.schema, &r.name) {
			return None;
		}
		if !self.tables.is_empty()
			&& !self
				.tables
				.iter()
				.any(|x| *x == format!("{}.{}", r.schema, r.name))
		{
			return None;
		}
		Some(r)
	}

	/// A row of more than `row_most` bytes, which was not held: it stops the stream, unless this stream does not take it.
	/// One of a table that was taken out may still come: the publication counts as it was when the row was written.
	async fn large(
		&self,
		db: &tokio_postgres::Client,
		row: &replication::Large,
		txn: &mut Option<Txn>,
		relations: &HashMap<u32, Relation>,
	) -> Result<(), Stop> {
		let Some(t) = txn.as_mut().filter(|_| row.kind != 0) else {
			return Ok(());
		};
		t.seq += 1;
		match self.taken(db, t, relations, row.relation).await {
			Some(r) => {
				// Of the row as it was and as it is, the larger.
				let sizes = row.tuples.iter().map(|tuple| {
					let mut size = Size::default();
					for (c, length) in r.columns.iter().zip(tuple) {
						size.add(c.type_oid, u64::from(length.unwrap_or(0)));
					}
					size
				});
				let size = Size {
					held: row.bytes,
					..sizes.max_by_key(|s| s.owners).unwrap_or_default()
				};
				Err(self.too_large(&r, size))
			}
			None => {
				tracing::info!(pipeline = %self.pipeline, node = %self.node, bytes = row.bytes, "a large row of a table that is not streamed is read past");
				Ok(())
			}
		}
	}

	fn too_large(&self, r: &Relation, size: Size) -> Stop {
		let table = format!("{}.{}", r.schema, r.name);
		Stop::Halt(limit::row_too_large(
			&table,
			size,
			self.row_most as u64,
			true,
		))
	}

	#[allow(clippy::too_many_arguments)]
	async fn row(
		&self,
		db: &tokio_postgres::Client,
		txn: &mut Option<Txn>,
		relations: &HashMap<u32, Relation>,
		relation: u32,
		op: Op,
		old: Option<Vec<pgoutput::Value>>,
		new: Option<Vec<pgoutput::Value>>,
	) -> Result<(), Stop> {
		let Some(t) = txn.as_mut() else {
			return Ok(());
		};
		// Every row message of the transaction is numbered, kept or filtered, so a restart inside a
		// partly shipped transaction numbers its changes the same, whatever the filters are then.
		let position = Position::new(t.lsn, t.seq);
		t.seq += 1;
		let Some(r) = self.taken(db, t, relations, relation).await else {
			return Ok(());
		};
		let r = &r;
		// A document of many values takes many times its text once it is read.
		let mut size = Size::default();
		for (c, v) in [&old, &new]
			.into_iter()
			.flatten()
			.flat_map(|row| r.columns.iter().zip(row))
		{
			if let pgoutput::Value::Text(text) = v {
				size.add(c.type_oid, text.len() as u64);
				size.add_values(c.type_oid, text);
			}
		}
		if size.held > self.row_most as u64 {
			return Err(self.too_large(r, size));
		}
		let (after, unchanged) = match &new {
			Some(n) => {
				let (row, unchanged) = values::row(r, n);
				(Some(row), unchanged)
			}
			None => (None, Vec::new()),
		};
		let before = old.as_ref().map(|o| values::row(r, o).0);
		let primary = self
			.primary_keys
			.lock()
			.expect("the primary keys")
			.get(&relation)
			.cloned();
		let key = after
			.as_ref()
			.or(before.as_ref())
			.map(|row| event_key(r, row, primary.as_ref()))
			.unwrap_or_default();
		let event = Event {
			id: Event::make_id(&self.node, position),
			node: self.node.clone(),
			lsn: lsn_text(t.lsn),
			seq: position.seq,
			xid: Some(t.xid),
			commit_time: t.commit_time.clone(),
			schema: r.schema.clone(),
			table: r.name.clone(),
			op,
			key,
			before,
			after,
			unchanged,
			source: Source::Project,
			marker: None,
			more: false,
		};
		t.bytes += event.weight();
		t.events.push(event);
		if t.events.len() >= PIECE || t.bytes >= PIECE_BYTES {
			// One that a batch can still hold whole is marked as going on, and its last change is kept for the next piece:
			// what is known when the transaction ends may be that nothing of the rest is to be logged.
			t.logged += t.bytes;
			let goes_on = t.logged <= READ_BYTES;
			let mut piece = Txn {
				events: std::mem::take(&mut t.events),
				owned: t.owned,
				..t.clone_header()
			};
			self.drop_disowned(db, &mut piece).await?;
			t.bytes = 0;
			t.owned = 0;
			if goes_on && let Some(last) = piece.events.pop() {
				t.bytes = last.weight();
				t.logged -= t.bytes;
				t.events.push(last);
				t.owned = 1;
				if let Some(before) = piece.events.last_mut() {
					before.more = true;
				}
			}
			self.log_piece(piece).await?;
		}
		Ok(())
	}

	/// A transaction's changes (or a piece of them) to the log, the disowned deletes taken out.
	async fn flush(&self, db: &tokio_postgres::Client, mut t: Txn) -> Result<(), Stop> {
		self.drop_disowned(db, &mut t).await?;
		self.log_piece(t).await
	}

	/// The deletes of rows this node does not own go, but for the first `owned` changes, which were looked at.
	async fn drop_disowned(&self, db: &tokio_postgres::Client, t: &mut Txn) -> Result<(), Stop> {
		if t.events.is_empty() {
			return Ok(());
		}
		let shape = self.shape.borrow().clone();
		if shape.cluster {
			let mut drop_ids = std::collections::HashSet::new();
			let mut by_table: HashMap<(String, String), Vec<(usize, Value)>> = HashMap::new();
			for (i, e) in t.events.iter().enumerate().skip(t.owned) {
				if e.op == Op::Delete {
					let old = e.before.clone().unwrap_or_else(|| e.key.clone());
					by_table
						.entry((e.schema.clone(), e.table.clone()))
						.or_default()
						.push((i, Value::Object(old)));
				}
			}
			for ((schema, table), rows) in by_table {
				let olds: Vec<Value> = rows.iter().map(|(_, v)| v.clone()).collect();
				for k in cluster::disowned(db, &schema, &table, &olds).await? {
					if let Some((i, _)) = rows.get(k) {
						drop_ids.insert(*i);
					}
				}
			}
			if !drop_ids.is_empty() {
				t.events = std::mem::take(&mut t.events)
					.into_iter()
					.enumerate()
					.filter(|(i, _)| !drop_ids.contains(i))
					.map(|(_, e)| e)
					.collect();
			}
		}
		Ok(())
	}

	async fn log_piece(&self, t: Txn) -> Result<(), Stop> {
		if t.events.is_empty() {
			return Ok(());
		}
		// A full local log stops this connection before the slot is confirmed past these changes:
		// the node keeps them, and they are read again once the log has room.
		self.log
			.append(t.events)
			.await
			.map_err(|e| Stop::Again(e.to_string()))
	}
}

/// Whether a transaction with this origin is Lepis's own copying, which the stream leaves out (its
/// rows are already in the log from the node they came from). Lepis writes as origin `lepis`
/// (`lepis_<n>` on Postgres 17 and 18); each move's subscription applies as `pg_<oid>`, which Lepis
/// lists in the node's `lepis.origin` before the subscription applies anything and keeps after it
/// is dropped. Every other origin is a customer's own replication and is streamed. A node whose
/// Lepis predates `lepis.origin` is asked for the subscription's name (`lepis_j…`); one already
/// dropped there cannot be told apart and counts as Lepis's (the reader's health says the node
/// needs the newer Lepis).
async fn lepis_origin(
	db: &tokio_postgres::Client,
	seen: &mut HashMap<String, bool>,
	name: &str,
) -> Result<bool, Stop> {
	if let Some(known) = seen.get(name) {
		return Ok(*known);
	}
	// A subscription's apply worker writes as `pg_<oid>`, its initial table sync as `pg_<oid>_<relid>`:
	// both are the subscription's.
	let subscription = subscription_origin(name);
	let lepis = if is_lepis_origin_name(name) {
		true
	} else if subscription.is_none() {
		false
	} else if db
		.query_one("select to_regclass('lepis.origin') is not null", &[])
		.await?
		.get::<_, bool>(0)
	{
		let base = format!("pg_{}", subscription.unwrap_or_default());
		db.query_one(
			"select exists (select from lepis.origin where name = $1)",
			&[&base],
		)
		.await?
		.get(0)
	} else {
		match subscription {
			Some(oid) => db
				.query_opt(
					"select subname::text from pg_catalog.pg_subscription where oid = $1",
					&[&oid],
				)
				.await?
				.map(|r| r.get::<_, String>(0).starts_with("lepis_j"))
				.unwrap_or(true),
			None => false,
		}
	};
	// Lepis writes an origin's row before its subscription applies anything, so the answer for an
	// origin seen applying never changes.
	seen.insert(name.to_string(), lepis);
	Ok(lepis)
}

/// The subscription's oid of an origin `pg_<oid>` or `pg_<oid>_<relid>`.
fn subscription_origin(name: &str) -> Option<u32> {
	let rest = name.strip_prefix("pg_")?;
	let (oid, relid) = rest
		.split_once('_')
		.map_or((rest, None), |(o, r)| (o, Some(r)));
	if relid.is_some_and(|r| r.is_empty() || !r.bytes().all(|b| b.is_ascii_digit())) {
		return None;
	}
	oid.parse().ok()
}

fn is_lepis_origin_name(name: &str) -> bool {
	name == "lepis"
		|| name
			.strip_prefix("lepis_")
			.is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Whether Lepis wrote this move marker: its row in `lepis.marker` (written in the same transaction).
/// A node without the table (a Lepis before it) is taken at its word.
const LEPIS_TABLES_SQL: &str =
	"select to_regclass('lepis.origin') is not null and exists (select from pg_attribute
	where attrelid = to_regclass('lepis.marker') and attname = 'xid' and not attisdropped)";

async fn lepis_wrote(db: &tokio_postgres::Client, m: &MoveMarker, xid: u32) -> Result<bool, Stop> {
	// Lepis makes lepis.marker on every node (catalog setup, node.add) and writes the row in the
	// message's own transaction, which `xid` (the default, `pg_current_xact_id()`) records: a row
	// that exists but was written by another transaction (a forgery before the move, a replay after
	// it) does not count, and neither does a node without the table or the column.
	let known: bool = db
		.query_one(
			"select exists (select from pg_attribute where attrelid = to_regclass('lepis.marker') and attname = 'xid' and not attisdropped)",
			&[],
		)
		.await?
		.get(0);
	if !known {
		return Ok(false);
	}
	let row = db
		.query_one(
			"select exists (select from lepis.marker
				where prefix = 'lepis.move' and chunk = $1 and epoch = $2 and from_node = $3 and to_node = $4
				and (xid::text::bigint & 4294967295) = $5)",
			&[&m.chunk, &m.epoch, &m.from, &m.to, &i64::from(xid)],
		)
		.await?;
	Ok(row.get(0))
}

/// The transaction being read.
struct Txn {
	lsn: u64,
	commit_time: String,
	xid: u32,
	seq: u32,
	origin: bool,
	events: Vec<Event>,
	bytes: usize,
	/// How many of `events`, from the first, are known to be this node's.
	owned: usize,
	/// The bytes of it in the log already.
	logged: usize,
}

impl Txn {
	fn clone_header(&self) -> Txn {
		Txn {
			lsn: self.lsn,
			commit_time: self.commit_time.clone(),
			xid: self.xid,
			seq: self.seq,
			origin: self.origin,
			events: Vec::new(),
			bytes: 0,
			owned: 0,
			logged: 0,
		}
	}
}

#[cfg(test)]
mod tests {
	// Review d: a FULL table with a primary key is told by that key, as its copy's rows are; without one, or
	// with the default identity, by the identity's columns.
	#[test]
	fn a_full_table_is_keyed_by_its_primary_key() {
		use crate::pgoutput::{Column, Relation};
		let column = |name: &str, key: bool| Column {
			name: name.into(),
			type_oid: 23,
			type_modifier: -1,
			key,
		};
		let full = Relation {
			id: 1,
			schema: "public".into(),
			name: "t".into(),
			columns: vec![column("id", true), column("v", true)],
		};
		let row: serde_json::Map<String, serde_json::Value> =
			serde_json::from_value(serde_json::json!({ "id": 7, "v": "x" })).unwrap();
		let pk = vec!["id".to_string()];
		let key = super::event_key(&full, &row, Some(&pk));
		assert_eq!(
			serde_json::Value::Object(key),
			serde_json::json!({ "id": 7 })
		);
		let whole = super::event_key(&full, &row, None);
		assert_eq!(
			serde_json::Value::Object(whole),
			serde_json::json!({ "id": 7, "v": "x" }),
			"no primary key"
		);
		let default = Relation {
			columns: vec![column("id", true), column("v", false)],
			..full.clone()
		};
		let key = super::event_key(&default, &row, Some(&vec!["v".to_string()]));
		assert_eq!(
			serde_json::Value::Object(key),
			serde_json::json!({ "id": 7 }),
			"the identity, not FULL"
		);
	}

	// A chunk is its listed table's by its WAL name, whatever the catalog says now.
	#[test]
	fn a_chunk_is_its_listed_tables_by_name() {
		let tables = vec![
			"public.orders".to_string(),
			"public.orders_items".to_string(),
		];
		assert_eq!(
			super::chunk_of_listed("public", "orders_c007", &tables),
			Some("orders".into())
		);
		assert_eq!(
			super::chunk_of_listed("public", "orders_items_c1", &tables),
			Some("orders_items".into())
		);
		assert_eq!(
			super::chunk_of_listed("public", "orders_items", &tables),
			None,
			"a listed table is itself"
		);
		assert_eq!(
			super::chunk_of_listed("other", "orders_c007", &tables),
			None,
			"another schema"
		);
		assert_eq!(
			super::chunk_of_listed("public", "orders_cx", &tables),
			None,
			"not a chunk's number"
		);
		assert_eq!(super::chunk_of_listed("public", "orders_c", &tables), None);
		let listed = vec!["public.orders".to_string(), "public.orders_c1".to_string()];
		assert_eq!(
			super::chunk_of_listed("public", "orders_c1", &listed),
			None,
			"a customer's own table so named"
		);
	}

	#[test]
	fn a_failover_that_kept_the_name_stops_as_a_failover_never_as_a_lost_slot() {
		use super::{FailoverLoss, failover_halt};
		let none = failover_halt("n2", "cdc_pheme_p1", FailoverLoss::NoSlot);
		assert!(
			none.starts_with("the node n2 was replaced in a failover by its replica"),
			"{none}"
		);
		assert!(none.contains("no copy of the slot cdc_pheme_p1"), "{none}");
		assert!(!none.contains("is gone"), "{none}");
		let behind = failover_halt(
			"n2",
			"cdc_pheme_p1",
			FailoverLoss::Behind {
				head: 0x10,
				stored: 0x20,
			},
		);
		assert!(
			behind.contains("0/10 is behind the stored log (0/20)"),
			"{behind}"
		);
		let never = failover_halt("n2", "cdc_pheme_p1", FailoverLoss::NeverHad(0x30));
		assert!(
			never.contains("never had the transaction committed at 0/30"),
			"{never}"
		);
		for why in [none, behind, never] {
			assert!(
				why.ends_with("its change stream is stopped until its tables are copied again"),
				"{why}"
			);
		}
	}

	#[tokio::test]
	async fn a_readdressed_node_ends_its_readers_pause_at_once() {
		use crate::cluster::Member;
		use std::time::Duration;
		fn shape(host: &str) -> super::Shape {
			super::Shape {
				epoch: 1,
				members: vec![Member {
					id: 2,
					name: "n2".into(),
					host: host.into(),
					port: 5432,
					dbname: "db".into(),
					home: false,
				}],
				..Default::default()
			}
		}
		let (tx, rx) = tokio::sync::watch::channel(shape("10.0.0.1"));
		let at = super::member_at(&rx.borrow(), "n2");
		// Another node moving, or the catalog read again unchanged, does not end it.
		let waiting = tokio::spawn(super::address_moved(rx.clone(), "n2", at.clone()));
		tx.send_replace(shape("10.0.0.1"));
		tokio::time::sleep(Duration::from_millis(50)).await;
		assert!(!waiting.is_finished(), "ended with the node where it was");
		// node.readdress: the standby's address.
		tx.send_replace(shape("10.0.0.2"));
		tokio::time::timeout(Duration::from_secs(1), waiting)
			.await
			.expect("the pause did not end")
			.unwrap();
		// Moved before the pause began (during the failed connection): ends at once.
		tokio::time::timeout(
			Duration::from_millis(100),
			super::address_moved(rx.clone(), "n2", at),
		)
		.await
		.expect("a move made during the connection was missed");
	}

	#[test]
	fn lepis_own_origins_are_named_lepis() {
		assert!(super::is_lepis_origin_name("lepis"));
		assert!(super::is_lepis_origin_name("lepis_4"));
		assert!(!super::is_lepis_origin_name("lepis_"));
		assert!(!super::is_lepis_origin_name("lepis_x"));
		assert!(!super::is_lepis_origin_name("pg_16401"));
		assert!(!super::is_lepis_origin_name("my_sub"));
		assert_eq!(super::subscription_origin("pg_16401"), Some(16401));
		assert_eq!(super::subscription_origin("pg_16401_16390"), Some(16401));
		assert_eq!(super::subscription_origin("pg_16401_x"), None);
		assert_eq!(super::subscription_origin("pg_x"), None);
		assert_eq!(super::subscription_origin("lepis"), None);
	}

	#[test]
	fn a_chunk_is_its_parent_and_digits() {
		assert!(super::is_chunk_of("orders_c007", "orders"));
		assert!(!super::is_chunk_of("orders_c", "orders"));
		assert!(!super::is_chunk_of("orders_cx1", "orders"));
		assert!(!super::is_chunk_of("orders_2024", "orders"));
		assert!(!super::is_chunk_of("order_c1", "orders"));
	}

	use super::*;

	#[test]
	fn a_removed_node_ends_quietly_never_the_lost_slot_halt() {
		assert!(
			retired("n4", Some("removed"))
				.expect("removed")
				.contains("n4 was removed")
		);
		assert_eq!(retired("n4", Some("active")), None);
		assert_eq!(retired("n4", Some("draining")), None);
		assert_eq!(retired("n4", None), None);
	}

	#[test]
	fn a_node_that_replaced_another_by_failover_is_stopped_and_says_so() {
		let why = replaced_by_failover("n9", Some("n3")).expect("replaced");
		assert!(
			why.contains("n9 replaced the node n3 in a failover"),
			"{why}"
		);
		assert!(why.contains("copied again"), "{why}");
		assert_eq!(replaced_by_failover("n9", None), None);
	}

	#[test]
	fn a_transaction_that_needs_nothing_shipped_is_confirmed_at_once() {
		let shipped = Position::new(100, 3);
		let mut pending =
			VecDeque::from([(Position::new(100, 3), 210), (Position::new(150, 0), 300)]);
		// The first appended nothing new (its need is what was already shipped): confirmed with no ship.
		assert_eq!(drain(&mut pending, shipped, 0), 210);
		assert_eq!(pending.len(), 1);
		// The second waits for its changes to ship.
		assert_eq!(drain(&mut pending, Position::new(150, 0), 210), 300);
		assert!(pending.is_empty());
	}

	#[test]
	fn a_synced_slot_is_read_only_by_a_node_read_before() {
		assert!(foreign_slot("cdc_pheme_p1", true, false).is_some());
		// A promoted home or node pair: its own slot, synced while it was the standby.
		assert_eq!(foreign_slot("cdc_pheme_p1", true, true), None);
		assert_eq!(foreign_slot("cdc_pheme_p1", false, false), None);
	}

	#[test]
	fn a_name_another_node_had_is_stopped_never_merged() {
		assert!(
			reused_name("n3", Some(3), Some(5))
				.expect("reused")
				.contains("was Lepis node 3's and is node 5's")
		);
		assert_eq!(reused_name("n3", Some(3), Some(3)), None);
		// Off a cluster, or recorded before ids were: nothing to compare.
		assert_eq!(reused_name("home", None, Some(1)), None);
		assert_eq!(reused_name("n3", Some(3), None), None);
	}

	#[test]
	fn a_missing_slot_is_new_only_on_a_node_never_read() {
		assert_eq!(lost_slot("cdc_pheme_p1", None, false), None);
		let stored =
			lost_slot("cdc_pheme_p1", Some(Position::new(5, 0)), false).expect("stored changes");
		assert!(stored.contains("holds changes up to"));
		let known = lost_slot("cdc_pheme_p1", None, true).expect("read before");
		assert!(known.contains("was read before"));
	}

	#[test]
	fn slot_names_are_cdc_names() {
		assert_eq!(slot_name("p_x7k2"), "cdc_pheme_p_x7k2");
		assert_eq!(slot_name("P-1"), "cdc_pheme_p_1");
	}
}
