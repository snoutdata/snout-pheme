//! What the core keeps in the project's home database, schema `snout_pheme`: each connector's place in each node's log, the first copies' progress, the
//! connectors' states, what was set aside, the outside sources' resume points and the logs' floors.
//!
//! The home's replica has all of it. The schema is made before the core starts (owned by `snout_pheme`); the tables
//! are made here, at start, so the core and its tables change together. A node's own bookmark is its
//! slot and is not written here.

use serde_json::Value;
use tokio_postgres::Client;

use crate::event::{Event, Position, lsn_text, parse_lsn};

const SCHEMA_SQL: &str = "
create table if not exists snout_pheme.connector_position (
	connector text not null, node text not null, lsn pg_lsn not null, seq int not null,
	updated_at timestamptz not null default now(), primary key (connector, node));
create table if not exists snout_pheme.first_copy (
	connector text not null, node text not null, schema_name text not null, table_name text not null,
	snapshot_lsn pg_lsn not null, state text not null check (state in ('pending', 'copying', 'done')),
	last_key jsonb, rows bigint not null default 0,
	primary key (connector, node, schema_name, table_name));
alter table snout_pheme.first_copy add column if not exists restarts int not null default 0;
create table if not exists snout_pheme.connector_state (
	connector text primary key, state text not null, detail text, since timestamptz not null default now());
create table if not exists snout_pheme.set_aside (
	connector text not null, event_id text not null, event jsonb not null, error text,
	at timestamptz not null default now(), primary key (connector, event_id));
create table if not exists snout_pheme.source_position (
	connector text primary key, position jsonb, lsn text not null, updated_at timestamptz not null default now());
create table if not exists snout_pheme.node_read (
	pipeline text not null, node text not null, at timestamptz not null default now(),
	node_id int, state text not null default 'read' check (state in ('making', 'read')),
	primary key (pipeline, node));
create table if not exists snout_pheme.log_floor (
	pipeline text not null, node text not null, lsn pg_lsn not null, seq int not null,
	primary key (pipeline, node));
create table if not exists snout_pheme.core (
	one boolean primary key default true check (one), id text not null, since timestamptz not null default now());
create table if not exists snout_pheme.copy_count (
	connector text not null, table_name text not null, added int not null default 0, remade int not null default 0,
	primary key (connector, table_name));
";

pub type DbResult<T> = Result<T, tokio_postgres::Error>;

/// The core that ran last, by the name it keeps on its own disk.
pub async fn last_core(db: &Client) -> DbResult<Option<String>> {
	let row = db.query_opt("select id from snout_pheme.core", &[]).await?;
	Ok(row.map(|r| r.get(0)))
}

pub async fn this_core(db: &Client, id: &str) -> DbResult<()> {
	db.execute(
		"insert into snout_pheme.core (id) values ($1) on conflict (one) do update set id = excluded.id, since = now()",
		&[&id],
	)
	.await
	.map(|_| ())
}

/// Make the tables.
pub async fn migrate(db: &Client) -> DbResult<()> {
	db.batch_execute(SCHEMA_SQL).await
}

fn position(lsn: &str, seq: i32) -> Position {
	Position::new(parse_lsn(lsn).unwrap_or(0), seq.max(0) as u32)
}

/// A connector's place in each node's log.
pub async fn connector_positions(
	db: &Client,
	connector: &str,
) -> DbResult<Vec<(String, Position)>> {
	let rows = db
		.query(
			"select node, lsn::text, seq from snout_pheme.connector_position where connector = $1",
			&[&connector],
		)
		.await?;
	Ok(rows
		.iter()
		.map(|r| (r.get::<_, String>(0), position(r.get(1), r.get(2))))
		.collect())
}

/// Save a connector's places, in one transaction.
pub async fn save_connector_positions(
	db: &mut Client,
	connector: &str,
	positions: &[(String, Position)],
) -> DbResult<()> {
	let tx = db.transaction().await?;
	for (node, p) in positions {
		let lsn = lsn_text(p.lsn);
		tx.execute(
			"insert into snout_pheme.connector_position (connector, node, lsn, seq) values ($1, $2, $3::text::pg_lsn, $4)
			 on conflict (connector, node) do update set lsn = excluded.lsn, seq = excluded.seq, updated_at = now()",
			&[&connector, node, &lsn, &(p.seq as i32)],
		)
		.await?;
	}
	tx.commit().await
}

pub async fn set_state(
	db: &Client,
	connector: &str,
	state: &str,
	detail: Option<&str>,
) -> DbResult<()> {
	db.execute(
		"insert into snout_pheme.connector_state (connector, state, detail) values ($1, $2, $3)
		 on conflict (connector) do update set state = excluded.state, detail = excluded.detail,
		 since = case when snout_pheme.connector_state.state = excluded.state then snout_pheme.connector_state.since else now() end",
		&[&connector, &state, &detail],
	)
	.await
	.map(|_| ())
}

pub async fn state(db: &Client, connector: &str) -> DbResult<Option<(String, Option<String>)>> {
	Ok(db
		.query_opt(
			"select state, detail from snout_pheme.connector_state where connector = $1",
			&[&connector],
		)
		.await?
		.map(|r| (r.get(0), r.get(1))))
}

pub async fn set_aside(
	db: &mut Client,
	connector: &str,
	events: &[Event],
	error: &str,
) -> DbResult<()> {
	let tx = db.transaction().await?;
	for e in events {
		let body = serde_json::to_value(e).unwrap_or(Value::Null);
		tx.execute(
			"insert into snout_pheme.set_aside (connector, event_id, event, error) values ($1, $2, $3, $4)
			 on conflict do nothing",
			&[&connector, &e.id, &body, &error],
		)
		.await?;
	}
	tx.commit().await
}

pub async fn set_aside_count(db: &Client, connector: &str) -> DbResult<u64> {
	let n: i64 = db
		.query_one(
			"select count(*) from snout_pheme.set_aside where connector = $1",
			&[&connector],
		)
		.await?
		.get(0);
	Ok(n.max(0) as u64)
}

/// One table of a first copy.
#[derive(Debug, Clone)]
pub struct CopyTable {
	pub node: String,
	pub schema: String,
	pub table: String,
	pub snapshot_lsn: u64,
	pub state: String,
	pub last_key: Option<Value>,
	pub rows: i64,
	/// Times this table's copy started over from nothing (its key changed under it): a new copy_start.
	pub restarts: i32,
}

pub async fn copy_tables(db: &Client, connector: &str) -> DbResult<Vec<CopyTable>> {
	let rows = db
		.query(
			"select node, schema_name, table_name, snapshot_lsn::text, state, last_key, rows, restarts
			 from snout_pheme.first_copy where connector = $1 order by node, schema_name, table_name",
			&[&connector],
		)
		.await?;
	Ok(rows
		.iter()
		.map(|r| CopyTable {
			node: r.get(0),
			schema: r.get(1),
			table: r.get(2),
			snapshot_lsn: parse_lsn(r.get(3)).unwrap_or(0),
			state: r.get(4),
			last_key: r.get(5),
			rows: r.get(6),
			restarts: r.get(7),
		})
		.collect())
}

/// Record a first copy's tables for a node at its snapshot (kept if already there: a restart keeps
/// the first snapshot's LSN).
pub async fn plan_copy(
	db: &Client,
	connector: &str,
	node: &str,
	tables: &[(String, String)],
	snapshot_lsn: u64,
) -> DbResult<()> {
	let lsn = lsn_text(snapshot_lsn);
	for (schema, table) in tables {
		db.execute(
			"insert into snout_pheme.first_copy (connector, node, schema_name, table_name, snapshot_lsn, state)
			 values ($1, $2, $3, $4, $5::text::pg_lsn, 'pending') on conflict do nothing",
			&[&connector, &node, schema, table, &lsn],
		)
		.await?;
	}
	Ok(())
}

pub async fn copy_progress(
	db: &Client,
	connector: &str,
	t: &CopyTable,
	state: &str,
	last_key: Option<&Value>,
	added_rows: i64,
) -> DbResult<()> {
	db.execute(
		"update snout_pheme.first_copy set state = $5, last_key = coalesce($6, last_key), rows = rows + $7
		 where connector = $1 and node = $2 and schema_name = $3 and table_name = $4",
		&[&connector, &t.node, &t.schema, &t.table, &state, &last_key, &added_rows],
	)
	.await
	.map(|_| ())
}

/// Rows a connector's first copies have delivered.
pub async fn copied_rows(db: &Client, connector: &str) -> DbResult<u64> {
	let row = db
		.query_one(
			"select coalesce(sum(rows), 0)::bigint from snout_pheme.first_copy where connector = $1",
			&[&connector],
		)
		.await?;
	Ok(row.get::<_, i64>(0).max(0) as u64)
}

/// For each node, the oldest first snapshot of a first copy still running (a table not done) of these
/// connectors: the log from there on is what it will read.
pub async fn copies_read_from(
	db: &Client,
	connectors: &[String],
) -> DbResult<std::collections::BTreeMap<String, Position>> {
	Ok(db
		.query(
			"select node, min(snapshot_lsn)::text from snout_pheme.first_copy
			 where connector = any($1) and connector in (select connector from snout_pheme.first_copy where state <> 'done')
			 group by node",
			&[&connectors],
		)
		.await?
		.into_iter()
		.filter_map(|r| {
			let lsn = parse_lsn(r.get::<_, &str>(1))?;
			Some((r.get(0), Position::new(lsn.saturating_sub(1), 0)))
		})
		.collect())
}

/// A table's copy on a node starts over from its first row at a new snapshot (it was rewritten under the copy:
/// what was sent may have changed too). Its first snapshot is kept, so its log is still read from there.
/// A table's copy starts over from nothing on every node (its key changed under it): no row of it counts as
/// sent, and the next copy_start has a new id, so a destination drops what it holds of the table. Its first
/// snapshot is forgotten (`0/0`) and taken from the node's next one (`copy_snapshot_set`): everything is copied
/// again there, so the log before it, keyed by the old columns, is not sent.
pub async fn copy_restart(db: &Client, connector: &str, schema: &str, table: &str) -> DbResult<()> {
	db.execute(
		"update snout_pheme.first_copy
		 set state = 'pending', last_key = null, rows = 0, restarts = restarts + 1, snapshot_lsn = '0/0'
		 where connector = $1 and schema_name = $2 and table_name = $3",
		&[&connector, &schema, &table],
	)
	.await
	.map(|_| ())
}

/// The tables of a node's copy started over (snapshot `0/0`) take this snapshot as their first.
pub async fn copy_snapshot_set(
	db: &Client,
	connector: &str,
	node: &str,
	snapshot_lsn: u64,
) -> DbResult<()> {
	db.execute(
		"update snout_pheme.first_copy set snapshot_lsn = $3::text::pg_lsn
		 where connector = $1 and node = $2 and snapshot_lsn = '0/0'",
		&[&connector, &node, &lsn_text(snapshot_lsn)],
	)
	.await
	.map(|_| ())
}

pub async fn copy_from_first_row(db: &Client, connector: &str, t: &CopyTable) -> DbResult<()> {
	db.execute(
		"update snout_pheme.first_copy set state = 'pending', last_key = null
		 where connector = $1 and node = $2 and schema_name = $3 and table_name = $4",
		&[&connector, &t.node, &t.schema, &t.table],
	)
	.await
	.map(|_| ())
}

/// Forget a connector's first copy (a new one is asked for after a gap).
/// The counts a connector last copied each table at (`table_added`, `table_remade`), by `schema.table`; a table
/// with no row counts 0.
pub async fn copy_counts(
	db: &Client,
	connector: &str,
) -> DbResult<std::collections::BTreeMap<String, (u32, u32)>> {
	Ok(db
		.query(
			"select table_name, added, remade from snout_pheme.copy_count where connector = $1",
			&[&connector],
		)
		.await?
		.into_iter()
		.map(|r| {
			let (a, m): (i32, i32) = (r.get(1), r.get(2));
			(r.get(0), (a.max(0) as u32, m.max(0) as u32))
		})
		.collect())
}

/// Save the counts as copied (a new connector, a new copy epoch, or a count that asks for no copy).
pub async fn save_copy_counts(
	db: &mut Client,
	connector: &str,
	counts: &[(String, u32, u32)],
) -> DbResult<()> {
	let tx = db.transaction().await?;
	for (table, added, remade) in counts {
		tx.execute(
			"insert into snout_pheme.copy_count (connector, table_name, added, remade) values ($1, $2, $3, $4)
			 on conflict (connector, table_name) do update set added = excluded.added, remade = excluded.remade",
			&[&connector, table, &(*added as i32), &(*remade as i32)],
		)
		.await?;
	}
	tx.commit().await
}

/// A new first copy of ONE table on every node, its counts saved in the same transaction: its plan rows go,
/// so it is planned again at new snapshots; no other table's rows, no place and no copy epoch change.
pub async fn copy_table_again(
	db: &mut Client,
	connector: &str,
	table: &str,
	added: u32,
	remade: u32,
) -> DbResult<()> {
	let Some((schema, name)) = table.split_once('.') else {
		return Ok(());
	};
	let tx = db.transaction().await?;
	tx.execute(
		"delete from snout_pheme.first_copy where connector = $1 and schema_name = $2 and table_name = $3",
		&[&connector, &schema, &name],
	)
	.await?;
	tx.execute(
		"insert into snout_pheme.copy_count (connector, table_name, added, remade) values ($1, $2, $3, $4)
		 on conflict (connector, table_name) do update set added = excluded.added, remade = excluded.remade",
		&[&connector, &table, &(added as i32), &(remade as i32)],
	)
	.await?;
	tx.commit().await
}

pub async fn reset_connector(db: &Client, connector: &str) -> DbResult<()> {
	db.batch_execute(&format!(
		"delete from snout_pheme.first_copy where connector = {c};
		 delete from snout_pheme.connector_position where connector = {c};
		 delete from snout_pheme.copy_count where connector = {c};",
		c = quote_literal(connector)
	))
	.await
}

pub async fn source_position(
	db: &Client,
	connector: &str,
) -> DbResult<Option<(Option<Value>, String)>> {
	Ok(db
		.query_opt(
			"select position, lsn from snout_pheme.source_position where connector = $1",
			&[&connector],
		)
		.await?
		.map(|r| (r.get(0), r.get(1))))
}

pub async fn save_source_position(
	db: &Client,
	connector: &str,
	position: &str,
	lsn: &str,
) -> DbResult<()> {
	db.execute(
		"insert into snout_pheme.source_position (connector, position, lsn) values ($1, $2::text::jsonb, $3)
		 on conflict (connector) do update set position = excluded.position, lsn = excluded.lsn, updated_at = now()",
		&[&connector, &position, &lsn],
	)
	.await
	.map(|_| ())
}

pub async fn floor(db: &Client, pipeline: &str, node: &str) -> DbResult<Position> {
	Ok(db
		.query_opt(
			"select lsn::text, seq from snout_pheme.log_floor where pipeline = $1 and node = $2",
			&[&pipeline, &node],
		)
		.await?
		.map(|r| position(r.get(0), r.get(1)))
		.unwrap_or(Position::ZERO))
}

pub async fn save_floor(db: &Client, pipeline: &str, node: &str, p: Position) -> DbResult<()> {
	let lsn = lsn_text(p.lsn);
	db.execute(
		"insert into snout_pheme.log_floor (pipeline, node, lsn, seq) values ($1, $2, $3::text::pg_lsn, $4)
		 on conflict (pipeline, node) do update set lsn = excluded.lsn, seq = excluded.seq",
		&[&pipeline, &node, &lsn, &(p.seq as i32)],
	)
	.await
	.map(|_| ())
}

/// That a node's slot was read for this pipeline: kept until change streams go off (the schema goes then),
/// whatever retention deletes, so a slot gone later is the lost-slot halt even with no change stored.
/// `node_id` is its Lepis catalog id (None off a cluster), kept from the first reading that knew it.
pub async fn mark_node_read(
	db: &Client,
	pipeline: &str,
	node: &str,
	node_id: Option<i32>,
) -> DbResult<()> {
	db.execute(
		"insert into snout_pheme.node_read (pipeline, node, node_id, state) values ($1, $2, $3, 'read')
		 on conflict (pipeline, node) do update set state = 'read',
			node_id = coalesce(snout_pheme.node_read.node_id, excluded.node_id)",
		&[&pipeline, &node, &node_id],
	)
	.await
	.map(|_| ())
}

/// Before the first slot is made: a slot that exists later with this record is this pipeline's (made just
/// before a crash, then synced to a standby that was promoted), never another server's. Nothing read yet.
pub async fn mark_node_making(
	db: &Client,
	pipeline: &str,
	node: &str,
	node_id: Option<i32>,
) -> DbResult<()> {
	db.execute(
		"insert into snout_pheme.node_read (pipeline, node, node_id, state) values ($1, $2, $3, 'making')
		 on conflict (pipeline, node) do nothing",
		&[&pipeline, &node, &node_id],
	)
	.await
	.map(|_| ())
}

/// The Lepis id the node of this name had when it was first read, if one was recorded.
pub async fn node_read_id(db: &Client, pipeline: &str, node: &str) -> DbResult<Option<i32>> {
	Ok(db
		.query_opt(
			"select node_id from snout_pheme.node_read where pipeline = $1 and node = $2",
			&[&pipeline, &node],
		)
		.await?
		.and_then(|r| r.get(0)))
}

/// The name this pipeline read Lepis node `id` under, if it was another than `node` (a failover's replica
/// keeps the failed node's id under its own name).
pub async fn node_named_before(
	db: &Client,
	pipeline: &str,
	node: &str,
	id: i32,
) -> DbResult<Option<String>> {
	Ok(db
		.query_opt(
			"select node from snout_pheme.node_read where pipeline = $1 and node_id = $2 and node <> $3 order by at limit 1",
			&[&pipeline, &id, &node],
		)
		.await?
		.map(|r| r.get(0)))
}

/// What this pipeline's records say of a node: (`read`: it was read, so a slot gone is a gap; `ours`: a
/// slot of this pipeline's name on it was made by this pipeline, read or not yet). A retention floor or a
/// connector's place past the log's start counts as read too. A place at the start (0/0) does not: a
/// destination made from now saves one for every node before any change of it is read, also before the
/// reader's first look, and a place past it needs a change read, which `mark_node_read`
/// precedes. No stream had a place before that record existed.
pub async fn node_seen(
	db: &Client,
	pipeline: &str,
	node: &str,
	connectors: &[String],
) -> DbResult<(bool, bool)> {
	let r = db
		.query_one(
			"select exists (select 1 from snout_pheme.node_read where pipeline = $1 and node = $2 and state = 'read')
			or exists (select 1 from snout_pheme.log_floor where pipeline = $1 and node = $2)
			or exists (select 1 from snout_pheme.connector_position where node = $2 and connector = any($3)
				and (lsn, seq) > ('0/0'::pg_lsn, 0)),
			exists (select 1 from snout_pheme.node_read where pipeline = $1 and node = $2)",
			&[&pipeline, &node, &connectors],
		)
		.await?;
	let read: bool = r.get(0);
	let making: bool = r.get(1);
	Ok((read, read || making))
}

pub fn quote_literal(s: &str) -> String {
	format!("'{}'", s.replace('\'', "''"))
}

pub fn quote_ident(s: &str) -> String {
	format!("\"{}\"", s.replace('"', "\"\""))
}

/// Nodes a pipeline has stored changes of: those a connector has a place in, or retention a floor
/// for. A node Lepis removed is among them while a connector may still need its stored changes.
pub async fn logged_nodes(
	db: &Client,
	pipeline: &str,
	connectors: &[String],
) -> DbResult<Vec<String>> {
	let rows = db
		.query(
			"select node from snout_pheme.connector_position where connector = any($2)
			union select node from snout_pheme.log_floor where pipeline = $1",
			&[&pipeline, &connectors],
		)
		.await?;
	Ok(rows
		.iter()
		.map(|r| r.get(0))
		.filter(|n: &String| !n.starts_with('~'))
		.collect())
}
