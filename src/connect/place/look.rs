//! The project as it is, for a check before the copy (`mysql/check.rs`). One read-only transaction that is
//! rolled back: no place is taken, no table made, no row written.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;
use tokio_postgres::Client;

use super::{ANSWER_WITHIN, Door, PlaceError, Target, join, keys_in, lost, setup_sql};
use crate::connect::fit::{Sample, TheirColumn, Theirs};
use crate::connect::foreign::ForeignKey;
use crate::connect::quote_ident;

const COLUMNS_SQL: &str = "select c.relname::text, a.attname::text, format_type(a.atttypid, a.atttypmod), a.attnotnull, \
	a.atthasdef or a.attidentity <> '', a.attidentity = 'a' or a.attgenerated <> '' \
	from pg_catalog.pg_class c join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
	join pg_catalog.pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped \
	where n.nspname = $1 and c.relname = any($2) and c.relkind in ('r', 'p') order by c.relname, a.attnum";

const RIGHTS_SQL: &str = "select c.relname::text, has_schema_privilege(n.oid, 'usage') and has_table_privilege(c.oid, 'select') \
	and has_table_privilege(c.oid, 'insert') and has_table_privilege(c.oid, 'update') and has_table_privilege(c.oid, 'delete'), \
	has_table_privilege(c.oid, 'truncate') \
	from pg_catalog.pg_class c join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
	where n.nspname = $1 and c.relname = any($2) and c.relkind in ('r', 'p')";

/// Those an `on conflict (…)` finds: no `where`, no expression, checked at once.
const UNIQUES_SQL: &str = "select c.relname::text, array(select a.attname::text from unnest(i.indkey::int2[]) with ordinality k(n, at) \
	join pg_catalog.pg_attribute a on a.attrelid = c.oid and a.attnum = k.n where k.at <= i.indnkeyatts) \
	from pg_catalog.pg_index i join pg_catalog.pg_class c on c.oid = i.indrelid join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
	where n.nspname = $1 and c.relname = any($2) and i.indisunique and i.indisvalid and i.indimmediate and i.indpred is null and i.indexprs is null";

/// Whether the login can keep its place: the table is there and it may write it, or it may make it.
const PLACE_SQL: &str = "select c.oid is not null, case \
	when c.oid is not null then has_schema_privilege(n.oid, 'usage') and has_table_privilege(c.oid, 'select') \
		and has_table_privilege(c.oid, 'insert') and has_table_privilege(c.oid, 'update') \
	when n.oid is not null then has_schema_privilege(n.oid, 'usage') and has_schema_privilege(n.oid, 'create') \
	else has_database_privilege(current_database(), 'create') end \
	from (select 1) one left join pg_catalog.pg_namespace n on n.nspname = 'pheme' \
	left join pg_catalog.pg_class c on c.relnamespace = n.oid and c.relname = 'place'";

pub struct Look {
	client: Client,
	pub login: String,
}

/// How far this source is already.
pub struct Begun {
	/// Its first copy is not done, or not begun.
	pub copying: bool,
	/// It has a place there.
	pub known: bool,
	/// The tables of that place.
	pub tables: Vec<String>,
	/// Those of the places beside it: added to it, and not one with it yet.
	pub beside: Vec<String>,
	pub problem: Option<String>,
}

/// The columns of these tables of the project.
async fn columns_in(
	client: &Client,
	schema: &str,
	names: &[String],
) -> Result<BTreeMap<String, Vec<TheirColumn>>, PlaceError> {
	let mut out: BTreeMap<String, Vec<TheirColumn>> = BTreeMap::new();
	for row in client
		.query(COLUMNS_SQL, &[&schema, &names])
		.await
		.map_err(|e| lost(&e))?
	{
		out.entry(row.get(0)).or_default().push(TheirColumn {
			name: row.get(1),
			kind: row.get(2),
			not_null: row.get(3),
			has_default: row.get(4),
			always: row.get(5),
		});
	}
	Ok(out)
}

impl Door {
	/// The columns the project has for these tables of the source.
	pub async fn columns(
		&self,
		database: &str,
		names: &[String],
	) -> Result<BTreeMap<String, Vec<TheirColumn>>, PlaceError> {
		columns_in(&self.client, &self.schema(database), names).await
	}
}

impl Target {
	pub async fn look(&self) -> Result<Look, PlaceError> {
		let client = self.beside().await?;
		client
			.batch_execute("start transaction read only")
			.await
			.map_err(|e| lost(&e))?;
		let login = client
			.query_one("select current_user::text", &[])
			.await
			.map_err(|e| lost(&e))?
			.get(0);
		Ok(Look { client, login })
	}

	pub async fn begun(&self, look: &Look) -> Result<Begun, PlaceError> {
		let row = look
			.client
			.query_one(PLACE_SQL, &[])
			.await
			.map_err(|e| lost(&e))?;
		let (there, may): (bool, bool) = (row.get(0), row.get(1));
		let problem = (!may).then(|| {
			format!(
				"the login {} may not keep the copy's place in the project. Run this once as the owner, and grant it to the login: {}",
				look.login,
				setup_sql()
			)
		});
		let saved = match there && may {
			true => look
				.client
				.query_opt(
					"select position from pheme.place where source = $1",
					&[&self.source],
				)
				.await
				.map_err(|e| lost(&e))?,
			false => None,
		};
		let position: Option<Value> = saved.and_then(|row| row.get(0));
		let tables = |p: &Value| -> Vec<String> {
			let of = p.get("tables").and_then(Value::as_object);
			of.map_or(Vec::new(), |t| t.keys().cloned().collect())
		};
		let mut beside = Vec::new();
		if position.is_some() {
			let rows = look
				.client
				.query(join::BESIDE_SQL, &[&self.source])
				.await
				.map_err(|e| lost(&e))?;
			beside.extend(
				rows.iter()
					.filter_map(|r| r.get::<_, Option<Value>>(1))
					.flat_map(|p| tables(&p)),
			);
		}
		Ok(Begun {
			tables: position.as_ref().map(tables).unwrap_or_default(),
			beside,
			copying: position
				.as_ref()
				.is_none_or(|p| p.get("copying") == Some(&Value::Bool(true))),
			known: position.is_some(),
			problem,
		})
	}

	/// The project's schema for this database of the source.
	pub fn schema_of(&self, database: &str) -> String {
		self.schema_map
			.get(database)
			.cloned()
			.unwrap_or_else(|| database.to_string())
	}
}

impl Look {
	pub async fn tables(
		&self,
		schema: &str,
		names: &[String],
	) -> Result<BTreeMap<String, Theirs>, PlaceError> {
		let mut out: BTreeMap<String, Theirs> = BTreeMap::new();
		for row in self
			.client
			.query(RIGHTS_SQL, &[&schema, &names])
			.await
			.map_err(|e| lost(&e))?
		{
			let t = out.entry(row.get(0)).or_default();
			(t.writes, t.truncates) = (row.get(1), row.get(2));
		}
		for (name, columns) in columns_in(&self.client, schema, names).await? {
			out.entry(name).or_default().columns = columns;
		}
		for row in self
			.client
			.query(UNIQUES_SQL, &[&schema, &names])
			.await
			.map_err(|e| lost(&e))?
		{
			let columns: Vec<String> = row.get(1);
			out.entry(row.get(0))
				.or_default()
				.uniques
				.push(BTreeSet::from_iter(columns));
		}
		Ok(out)
	}

	pub async fn keys(&self, schema: &str) -> Result<Vec<ForeignKey>, PlaceError> {
		keys_in(&self.client, schema).await
	}

	pub async fn definition(&self, schema: &str, key: &ForeignKey) -> Result<String, PlaceError> {
		join::definition_in(&self.client, schema, key).await
	}

	/// Which of the samples their type refuses, by Postgres's own reading of a text as that type.
	pub async fn refused<'s>(&self, samples: &'s [Sample]) -> Result<Vec<&'s Sample>, PlaceError> {
		let mut out = Vec::new();
		for some in samples.chunks(200) {
			let values: Vec<&str> = some.iter().map(|s| s.value.as_str()).collect();
			let kinds: Vec<&str> = some.iter().map(|s| s.kind.as_str()).collect();
			let sql = "select pg_input_is_valid(v, k) from unnest($1::text[], $2::text[]) with ordinality u(v, k, at) order by at";
			let rows = self
				.client
				.query(sql, &[&values, &kinds])
				.await
				.map_err(|e| lost(&e))?;
			out.extend(
				some.iter()
					.zip(&rows)
					.filter(|(_, row)| !row.get::<_, bool>(0))
					.map(|(s, _)| s),
			);
		}
		Ok(out)
	}

	/// Which of these tables have rows.
	pub async fn filled(&self, schema: &str, names: &[String]) -> Result<Vec<String>, PlaceError> {
		let mut out = Vec::new();
		for name in names {
			let sql = format!(
				"select exists (select from {}.{})",
				quote_ident(schema),
				quote_ident(name)
			);
			if self
				.client
				.query_one(&sql, &[])
				.await
				.map_err(|e| lost(&e))?
				.get(0)
			{
				out.push(name.clone());
			}
		}
		Ok(out)
	}

	pub async fn done(self) {
		let _ = tokio::time::timeout(ANSWER_WITHIN, self.client.batch_execute("rollback")).await;
	}
}
