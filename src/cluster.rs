//! A split project's nodes, from the `lepis` catalog on the home node: the same reading as
//! snout-realtime's `cluster.rs` (which says why each part is so). A project without a `lepis`
//! schema is one node, the home.

use std::collections::HashSet;

use serde::Deserialize;
use serde_json::Value;
use tokio_postgres::Client;

/// One node, as Pheme reaches it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Member {
	pub id: i32,
	pub name: String,
	pub host: String,
	pub port: u16,
	pub dbname: String,
	pub home: bool,
}

/// The nodes and the sharded tables, at one epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shape {
	pub epoch: i64,
	pub members: Vec<Member>,
	pub sharded: HashSet<(String, String)>,
	/// Whether the project is a Lepis cluster at all (its own copying then has an origin).
	pub cluster: bool,
}

impl Shape {
	pub fn is_sharded(&self, schema: &str, table: &str) -> bool {
		self.sharded
			.contains(&(schema.to_string(), table.to_string()))
	}

	/// Whether there are nodes other than the home.
	pub fn is_split(&self) -> bool {
		self.members.iter().any(|m| !m.home)
	}

	/// A node's name in Pheme's logs: Lepis's name for it, except the home, which is always `home`
	/// (`run::HOME`). Lepis's chunk-move markers name nodes as Lepis does.
	pub fn log_name(&self, lepis_name: &str) -> String {
		match self.members.iter().find(|m| m.name == lepis_name) {
			Some(m) if m.home => crate::run::HOME.to_string(),
			_ => lepis_name.to_string(),
		}
	}
}

/// A node on another server is reached at its `peer_host` and `peer_port`, as Lepis's own
/// `ops::spec::reach` does.
const SHAPE_SQL: &str = "select (select epoch from lepis.cluster where id = 1),
	(select coalesce(json_agg(json_build_object('id', id, 'name', name,
		'host', coalesce(labels ->> 'peer_host', host),
		'port', case when labels ? 'peer_host' then coalesce((labels ->> 'peer_port')::int, port) else port end,
		'dbname', dbname,
		'home', kind = 'home') order by id), '[]') from lepis.node where state <> 'removed'),
	(select coalesce(json_agg(json_build_array(schema_name, table_name)), '[]')
		from lepis.relation where kind = 'sharded')";

/// The shape now. No `lepis` schema: no members (the caller reads the home alone).
pub async fn read(db: &Client) -> Result<Shape, String> {
	let cluster: bool = db
		.query_one(
			"select exists (select from pg_namespace where nspname = 'lepis')",
			&[],
		)
		.await
		.map_err(|e| e.to_string())?
		.get(0);
	if !cluster {
		return Ok(Shape::default());
	}
	let row = db
		.query_one(SHAPE_SQL, &[])
		.await
		.map_err(|e| match e.as_db_error() {
			Some(d) => format!(
				"reading the lepis catalog: {}: {}",
				d.code().code(),
				d.message()
			),
			None => e.to_string(),
		})?;
	let epoch: Option<i64> = row.get(0);
	let members: Vec<Member> =
		serde_json::from_value(row.get::<_, Value>(1)).map_err(|e| e.to_string())?;
	let pairs: Vec<(String, String)> =
		serde_json::from_value(row.get::<_, Value>(2)).map_err(|e| e.to_string())?;
	Ok(Shape {
		epoch: epoch.unwrap_or(0),
		members,
		sharded: pairs.into_iter().collect(),
		cluster: true,
	})
}

/// Of a batch of deletes' old keys (by index), those this node deleted because it no longer owns
/// them: the key fails the table's `lepis_owns` fence as it is now (the cleanup after a move).
pub async fn disowned(
	db: &Client,
	schema: &str,
	table: &str,
	old: &[Value],
) -> Result<HashSet<usize>, tokio_postgres::Error> {
	let fence: Option<String> = db
		.query_opt(
			"select pg_get_expr(c.conbin, c.conrelid) from pg_constraint c
			 join pg_class r on r.oid = c.conrelid join pg_namespace n on n.oid = r.relnamespace
			 where n.nspname = $1 and r.relname = $2 and c.conname = 'lepis_owns' and c.contype = 'c'",
			&[&schema, &table],
		)
		.await?
		.and_then(|row| row.get(0));
	let Some(fence) = fence else {
		return Ok(HashSet::new());
	};
	let sql = format!(
		"select coalesce(array_agg(lepis_o::int), '{{}}') from unnest($1::jsonb[]) with ordinality as lepis_u(lepis_j, lepis_o)
		 where exists (select from jsonb_populate_record(null::{}.{}, lepis_j) where ({fence}) is false)",
		crate::positions::quote_ident(schema),
		crate::positions::quote_ident(table)
	);
	let positions: Vec<i32> = db.query_one(&sql, &[&old]).await?.get(0);
	Ok(positions
		.into_iter()
		.map(|p| (p - 1).max(0) as usize)
		.collect())
}

/// How long a hold row lasts unless renewed: a Pheme that stopped lets Lepis move chunks again.
pub const HOLD_FOR_SECS: u32 = 120;

/// The hold a connector's first copy keeps on a split project (`lepis.hold`).
pub fn holder(pipeline: &str, connector: &str) -> String {
	format!("pheme:{pipeline}:{connector}")
}

/// Keep (or renew) a hold: Lepis starts no chunk move while it lasts. Returns whether no move is
/// running now, so a first copy may take its snapshots. A Lepis without holds holds nothing: false.
pub async fn hold(db: &Client, holder: &str) -> Result<bool, String> {
	let sql = format!(
		"with kept as (insert into lepis.hold (holder, reason, expires_at)
			values ($1, 'a change stream''s first copy is running', now() + interval '{HOLD_FOR_SECS} seconds')
			on conflict (holder) do update set expires_at = excluded.expires_at returning 1)
		select not lepis.moving() from kept"
	);
	if !has_holds(db).await? {
		return Ok(false);
	}
	let row = db
		.query_one(&sql, &[&holder])
		.await
		.map_err(|e| e.to_string())?;
	Ok(row.get(0))
}

/// Let it go: the copy ended, or the connector is not copying.
pub async fn release(db: &Client, holder: &str) -> Result<(), String> {
	if has_holds(db).await? {
		db.execute("delete from lepis.hold where holder = $1", &[&holder])
			.await
			.map_err(|e| e.to_string())?;
	}
	Ok(())
}

pub async fn has_holds(db: &Client) -> Result<bool, String> {
	let row = db
		.query_one(
			"select to_regclass('lepis.hold') is not null and to_regprocedure('lepis.moving()') is not null",
			&[],
		)
		.await
		.map_err(|e| e.to_string())?;
	Ok(row.get(0))
}

#[cfg(test)]
mod tests {
	use super::*;

	fn member(name: &str, home: bool) -> Member {
		Member {
			id: 0,
			name: name.into(),
			host: "h".into(),
			port: 5432,
			dbname: "d".into(),
			home,
		}
	}

	#[test]
	fn the_home_is_home_in_every_log() {
		let shape = Shape {
			members: vec![member("n0", true), member("n1", false)],
			..Shape::default()
		};
		assert_eq!(shape.log_name("n0"), "home");
		assert_eq!(shape.log_name("n1"), "n1");
		assert_eq!(shape.log_name("gone"), "gone");
	}

	#[test]
	fn a_hold_names_its_pipeline_and_connector() {
		assert_eq!(holder("p_1", "c_2"), "pheme:p_1:c_2");
	}
}
