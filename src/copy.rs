//! A first copy of a project's nodes for one connector.
//!
//! Per node: a temporary slot exports a snapshot at its consistent point, a transaction imports it,
//! and each table is read in key order, a page at a time, as `read` events for that connector only.
//! Values go through the same text-to-JSON conversion as the stream (`values.rs`), so a copied row
//! and a streamed one look alike. A table without a primary key is read by `ctid`, which holds only
//! within one snapshot: after a restart such a table starts again from its first row (repeats).

use serde_json::{Map, Value};

use crate::config::Database;
use crate::event::{Event, Op, Position, Source, lsn_text, now_micros, rfc3339_micros};
use crate::limit::{self, Size};
use crate::positions::{CopyTable, quote_ident, quote_literal};
use crate::reader::connect;
use crate::replication::Connection;
use crate::turns::SMALL;

pub const PAGE: usize = 500;
/// A page's rows together, by the size their values have in the table: the rows that fit, and always one.
const PAGE_BYTES: usize = 2 * 1024 * 1024;

/// A copied row's event id: `<node>/copy/<snapshot lsn>/<seq>`, never a change's `<node>/<lsn>/<seq>`, though the
/// first change after the snapshot may commit at its very LSN. The same page of one snapshot
/// sent again keeps its ids; another snapshot (a restart, Copy again) has another LSN, so other ids.
pub fn row_id(node: &str, position: Position) -> String {
	format!("{node}/copy/{:016X}/{}", position.lsn, position.seq)
}

/// A column of a copied table.
#[derive(Debug, Clone)]
struct Column {
	name: String,
	type_oid: u32,
	type_name: String,
	key: bool,
}

/// One node's copy, holding its snapshot open.
pub struct NodeCopy {
	pub node: String,
	database: Database,
	db: tokio_postgres::Client,
	pub snapshot_lsn: u64,
	/// Seq numbers of the `read` events, counting up across the node's copy.
	seq: u32,
	/// When its snapshot was taken.
	pub taken: std::time::Instant,
	/// The most one row may be (`limit`).
	row_most: usize,
}

/// SQL for about how many bytes a row's values are, without reading the large ones: text and bytea by their
/// stored length, anything else by what it takes in the table (more when it is compressed there).
fn sizes(columns: &[Column]) -> String {
	const BYTEA: u32 = 17;
	const TEXT: u32 = 25;
	const BPCHAR: u32 = 1042;
	const VARCHAR: u32 = 1043;
	let each: Vec<String> = columns
		.iter()
		.map(|c| {
			let name = format!("t.{}", quote_ident(&c.name));
			match c.type_oid {
				TEXT | BPCHAR | VARCHAR => format!("coalesce(octet_length({name}), 0)::bigint"),
				BYTEA => format!("2 * coalesce(octet_length({name}), 0)::bigint"),
				_ => format!("4 * coalesce(pg_column_size({name}), 0)::bigint"),
			}
		})
		.collect();
	each.join(" + ")
}

/// The temporary slot's name for a connector.
fn copy_slot(connector: &str) -> String {
	format!(
		"cdc_pheme_copy_{}",
		connector
			.chars()
			.map(|c| if c.is_ascii_alphanumeric() {
				c.to_ascii_lowercase()
			} else {
				'_'
			})
			.collect::<String>()
	)
}

/// A connection inside a transaction that reads an exported snapshot.
async fn within(database: &Database, snapshot: &str) -> Result<tokio_postgres::Client, String> {
	let db = connect(database, "snout-pheme-copy")
		.await
		.map_err(|e| e.to_string())?;
	db.batch_execute(&format!(
		"begin isolation level repeatable read read only; set transaction snapshot {}",
		quote_literal(snapshot)
	))
	.await
	.map_err(|e| e.to_string())?;
	Ok(db)
}

impl NodeCopy {
	/// Export a snapshot of a node and import it into a transaction of its own.
	pub async fn begin(
		database: &Database,
		node: &str,
		connector: &str,
	) -> Result<NodeCopy, String> {
		let mut repl = Connection::connect(&database.replication_target("snout-pheme-copy"))
			.await
			.map_err(|e| e.to_string())?;
		let rows = repl
			.simple_query(&format!(
				"CREATE_REPLICATION_SLOT {} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')",
				copy_slot(connector)
			))
			.await
			.map_err(|e| e.to_string())?;
		// slot_name, consistent_point, snapshot_name, output_plugin
		let row = rows
			.first()
			.ok_or("CREATE_REPLICATION_SLOT answered nothing")?;
		let point = row
			.get(1)
			.cloned()
			.flatten()
			.and_then(|t| crate::event::parse_lsn(&t))
			.ok_or("no consistent point")?;
		let snapshot = row
			.get(2)
			.cloned()
			.flatten()
			.ok_or("no snapshot was exported")?;
		let db = within(database, &snapshot).await?;
		// The transaction holds the snapshot now; the slot (and its connection) may go.
		drop(repl);
		Ok(NodeCopy {
			node: node.to_string(),
			database: database.clone(),
			db,
			snapshot_lsn: point,
			seq: 0,
			taken: std::time::Instant::now(),
			row_most: limit::core_row_most(),
		})
	}

	async fn columns(&self, schema: &str, table: &str) -> Result<Vec<Column>, String> {
		let rows = self
			.db
			.query(
				"select a.attname::text, a.atttypid::oid, format_type(a.atttypid, a.atttypmod),
					coalesce(a.attnum = any(i.indkey), false)
				 from pg_attribute a
				 join pg_class c on c.oid = a.attrelid join pg_namespace n on n.oid = c.relnamespace
				 -- The key the stream tells rows by: the replica identity's index (USING INDEX), else the
				 -- primary key (the default identity's, and FULL's, as the stream keys a FULL table by it).
				 left join pg_index i on i.indrelid = c.oid
					and case when c.relreplident = 'i' then i.indisreplident else i.indisprimary end
				 where n.nspname = $1 and c.relname = $2 and a.attnum > 0 and not a.attisdropped
					-- The stream's columns, no more: a virtual generated column is never streamed, and a stored
					-- one only from Postgres 18 (the publication's publish_generated_columns = stored).
					and (a.attgenerated = ''
						or (a.attgenerated = 's' and current_setting('server_version_num')::int >= 180000))
				 order by a.attnum",
				&[&schema, &table],
			)
			.await
			.map_err(|e| e.to_string())?;
		Ok(rows
			.iter()
			.map(|r| Column {
				name: r.get(0),
				type_oid: r.get(1),
				type_name: r.get(2),
				key: r.get(3),
			})
			.collect())
	}

	/// Whether the table's saved last key is of other columns than its key now (its identity changed).
	pub async fn key_changed(&mut self, t: &CopyTable) -> Result<bool, String> {
		let Some(Value::Object(last)) = &t.last_key else {
			return Ok(false);
		};
		let columns = self.columns(&t.schema, &t.table).await?;
		let keys: Vec<&Column> = columns.iter().filter(|c| c.key).collect();
		Ok(!same_key(last, &keys))
	}

	/// The next page of a table after `last_key`: its events, and the new `last_key` (none when the
	/// table is done).
	pub async fn page(&mut self, t: &CopyTable) -> Result<(Vec<Event>, Option<Value>), String> {
		let columns = self.columns(&t.schema, &t.table).await?;
		let keys: Vec<&Column> = columns.iter().filter(|c| c.key).collect();
		let table = format!("{}.{}", quote_ident(&t.schema), quote_ident(&t.table));
		let list: Vec<String> = columns
			.iter()
			// The type's own text output, as the stream's pgoutput sends it (the simple query protocol
			// returns text): a `::text` cast is another text, `true` for `t`, `char(n)` unpadded, an
			// inet with its `/32`.
			.map(|c| format!("t.{}", quote_ident(&c.name)))
			.collect();
		let (order, after) = if keys.is_empty() {
			let after = t
				.last_key
				.as_ref()
				.and_then(|k| k.get("ctid"))
				.and_then(Value::as_str)
				.map(|c| format!("where t.ctid > {}::tid", quote_literal(c)))
				.unwrap_or_default();
			("t.ctid".to_string(), after)
		} else {
			// `t.` names the table's own columns, never an output column of the same name.
			let names: Vec<String> = keys
				.iter()
				.map(|c| format!("t.{}", quote_ident(&c.name)))
				.collect();
			let after = match &t.last_key {
				// Only a last key of exactly these columns goes on after it: one of other columns (the
				// identity changed under the copy) starts the table over from its first row, never a
				// comparison on part of a key that would skip rows.
				Some(Value::Object(k)) if same_key(k, &keys) => {
					let values: Option<Vec<String>> = keys
						.iter()
						.map(|c| {
							k.get(&c.name).map(|v| {
								let text = match v {
									Value::String(s) => s.clone(),
									other => other.to_string(),
								};
								format!("{}::{}", quote_literal(&text), c.type_name)
							})
						})
						.collect();
					values
						.map(|v| format!("where ({}) > ({})", names.join(", "), v.join(", ")))
						.unwrap_or_default()
				}
				_ => String::new(),
			};
			(names.join(", "), after)
		};
		let sql = format!(
			"select t.ctid::text, {} from {table} t {after} order by {order} limit (select greatest(1, count(*)) from \
			 (select sum(w) over (rows unbounded preceding) as s from (select {} as w from {table} t {after} order by {order} limit {PAGE}) a) b \
			 where s <= {PAGE_BYTES})",
			list.join(", "),
			sizes(&columns)
		);
		self.room_for(t, &table, &columns, &after, &order).await?;
		let messages = self
			.db
			.simple_query(&sql)
			.await
			.map_err(|e| e.to_string())?;
		let commit_time = rfc3339_micros(now_micros());
		let mut events = Vec::new();
		let mut last = None;
		for m in messages {
			let tokio_postgres::SimpleQueryMessage::Row(row) = m else {
				continue;
			};
			let mut after = Map::new();
			let mut size = Size::default();
			for (i, c) in columns.iter().enumerate() {
				let text = row.get(i + 1).unwrap_or_default();
				size.add(c.type_oid, text.len() as u64);
				size.add_values(c.type_oid, text);
			}
			if size.held > self.row_most as u64 {
				let name = format!("{}.{}", t.schema, t.table);
				return Err(limit::row_too_large(
					&name,
					size,
					self.row_most as u64,
					true,
				));
			}
			for (i, c) in columns.iter().enumerate() {
				let v = match row.get(i + 1) {
					Some(text) => crate::values::json_value(c.type_oid, text),
					None => Value::Null,
				};
				after.insert(c.name.clone(), v);
			}
			let key: Map<String, Value> = if keys.is_empty() {
				let mut m = Map::new();
				m.insert(
					"ctid".into(),
					Value::String(row.get(0).unwrap_or_default().to_string()),
				);
				m
			} else {
				keys.iter()
					.filter_map(|c| after.get(&c.name).map(|v| (c.name.clone(), v.clone())))
					.collect()
			};
			last = Some(Value::Object(key.clone()));
			let position = Position::new(self.snapshot_lsn, self.seq);
			self.seq = self.seq.wrapping_add(1);
			events.push(Event {
				id: row_id(&self.node, position),
				node: self.node.clone(),
				lsn: lsn_text(self.snapshot_lsn),
				seq: position.seq,
				xid: None,
				commit_time: commit_time.clone(),
				schema: t.schema.clone(),
				table: t.table.clone(),
				op: Op::Read,
				// A table without a key is told by its whole row; its ctid is ours alone.
				key: if keys.is_empty() { Map::new() } else { key },
				before: None,
				after: Some(after),
				unchanged: Vec::new(),
				source: Source::Copy,
				marker: None,
				more: false,
			});
		}
		if events.iter().any(|e| e.weight() > SMALL)
			&& let Err(e) = self.renew().await
		{
			tracing::warn!(node = %self.node, "a first copy goes on over its old connection: {e}");
		}
		// How many rows a page has says nothing of the end: the next one is empty.
		Ok((events, last))
	}

	/// The same snapshot over a new connection. One keeps a buffer as large as the largest row it has read for as long as it
	/// is open, and every connector that copies has one.
	async fn renew(&mut self) -> Result<(), String> {
		let messages = self
			.db
			.simple_query("select pg_export_snapshot()")
			.await
			.map_err(|e| e.to_string())?;
		let snapshot = messages
			.iter()
			.find_map(|m| match m {
				tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
				_ => None,
			})
			.ok_or("no snapshot was exported")?;
		// The old transaction holds the snapshot until the new one has it.
		self.db = within(&self.database, snapshot).await?;
		Ok(())
	}

	/// A page is one row when that row is large: it is measured before it is read, and one of more than `row_most` stops the
	/// copy with its sentence, until it is smaller, gone, or its table is taken out.
	async fn room_for(
		&self,
		t: &CopyTable,
		table: &str,
		columns: &[Column],
		after: &str,
		order: &str,
	) -> Result<(), String> {
		let about = format!(
			"select {} from {table} t {after} order by {order} limit 1",
			sizes(columns)
		);
		if self
			.number(&about)
			.await?
			.is_none_or(|n| n <= self.row_most as u64)
		{
			return Ok(());
		}
		// The guess counts what is neither text nor bytea at four times what is stored. What it is as text:
		let mut size = Size::default();
		for c in columns {
			let sql = format!(
				"select octet_length(t.{}::text) from {table} t {after} order by {order} limit 1",
				quote_ident(&c.name)
			);
			size.add(c.type_oid, self.number(&sql).await?.unwrap_or(0));
		}
		if size.held > self.row_most as u64 {
			let name = format!("{}.{}", t.schema, t.table);
			return Err(limit::row_too_large(
				&name,
				size,
				self.row_most as u64,
				true,
			));
		}
		Ok(())
	}

	async fn number(&self, sql: &str) -> Result<Option<u64>, String> {
		let messages = self.db.simple_query(sql).await.map_err(|e| e.to_string())?;
		Ok(messages.iter().find_map(|m| match m {
			tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0)?.parse().ok(),
			_ => None,
		}))
	}

	/// End the snapshot's transaction.
	/// The listed tables as of this snapshot: those to copy, those not on the node (skipped: nothing to copy, and
	/// no `done` row is written for them), and those on it but not in the stream's publication, whose changes
	/// after the snapshot would not be read (the copy must wait for them to be added).
	/// Asked inside the snapshot, so it is the publication as of the snapshot itself.
	pub async fn sort_tables(
		&self,
		list: &[(String, String)],
	) -> Result<(Vec<(String, String)>, Vec<String>, Vec<String>), String> {
		let (mut copy, mut absent, mut unpublished) = (Vec::new(), Vec::new(), Vec::new());
		for (schema, table) in list {
			let name = format!("{}.{}", quote_ident(schema), quote_ident(table));
			let row = self
				.db
				.query_one(
					"select pg_catalog.to_regclass($1) is not null,
						exists (select 1 from pg_catalog.pg_publication p where p.pubname = $2 and p.puballtables)
						or exists (select 1 from pg_catalog.pg_publication_rel r
							join pg_catalog.pg_publication p on p.oid = r.prpubid
							where p.pubname = $2 and r.prrelid = pg_catalog.to_regclass($1))",
					&[&name, &crate::reader::PUBLICATION],
				)
				.await
				.map_err(|e| e.to_string())?;
			let (exists, published): (bool, bool) = (row.get(0), row.get(1));
			match (exists, published) {
				(false, _) => absent.push(format!("{schema}.{table}")),
				(true, false) => unpublished.push(format!("{schema}.{table}")),
				(true, true) => copy.push((schema.clone(), table.clone())),
			}
		}
		Ok((copy, absent, unpublished))
	}

	/// Whether the table (or one of its chunks) was rewritten since this copy's snapshot (an ALTER that
	/// rewrites, a VACUUM FULL, a CLUSTER): its catalog row as of the snapshot names another file than it
	/// has now, and an old snapshot sees a rewritten table empty. Asked after each page.
	pub async fn rewritten(&self, t: &CopyTable) -> Result<bool, String> {
		let table = format!("{}.{}", quote_ident(&t.schema), quote_ident(&t.table));
		let row = self
			.db
			.query_one(
				"select coalesce(bool_or(c.relfilenode <> pg_catalog.pg_relation_filenode(c.oid)), false)
				from pg_catalog.pg_class c
				where c.relfilenode <> 0 and pg_catalog.pg_relation_filenode(c.oid) is not null
					and (c.oid = pg_catalog.to_regclass($1)
						or c.oid in (select i.inhrelid from pg_catalog.pg_inherits i
							where i.inhparent = pg_catalog.to_regclass($1)))",
				&[&table],
			)
			.await
			.map_err(|e| e.to_string())?;
		Ok(row.get(0))
	}

	pub async fn finish(self) {
		let _ = self.db.batch_execute("commit").await;
	}
}

/// Whether a saved last key is of exactly these key columns (review: the identity changed under a copy).
fn same_key(last: &Map<String, Value>, keys: &[&Column]) -> bool {
	if keys.is_empty() {
		return last.len() == 1 && last.contains_key("ctid");
	}
	last.len() == keys.len() && keys.iter().all(|c| last.contains_key(&c.name))
}

/// A table is copied again from its first row after a restart when it has no key.
pub async fn resume_note(
	db: &tokio_postgres::Client,
	connector: &str,
	tables: &[CopyTable],
) -> Result<(), tokio_postgres::Error> {
	for t in tables {
		if t.state != "done" && t.last_key.as_ref().is_some_and(|k| k.get("ctid").is_some()) {
			db.execute(
				"update snout_pheme.first_copy set last_key = null where connector = $1 and node = $2
				 and schema_name = $3 and table_name = $4",
				&[&connector, &t.node, &t.schema, &t.table],
			)
			.await?;
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	#[test]
	fn a_last_key_of_other_columns_starts_the_table_over() {
		let col = |name: &str| super::Column {
			name: name.into(),
			type_oid: 23,
			type_name: "int4".into(),
			key: true,
		};
		let (id, x) = (col("id"), col("x"));
		let last: serde_json::Map<String, serde_json::Value> =
			serde_json::from_value(serde_json::json!({ "id": 7, "x": 1 })).unwrap();
		assert!(super::same_key(&last, &[&id, &x]));
		assert!(
			!super::same_key(&last, &[&id]),
			"part of the old key would skip rows"
		);
		let ctid: serde_json::Map<String, serde_json::Value> =
			serde_json::from_value(serde_json::json!({ "ctid": "(0,1)" })).unwrap();
		assert!(!super::same_key(&ctid, &[&id]), "no key before, one now");
		assert!(super::same_key(&ctid, &[]), "no key before or now");
		assert!(!super::same_key(&last, &[]), "a key before, none now");
	}
}
