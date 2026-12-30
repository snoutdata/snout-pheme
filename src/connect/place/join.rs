//! The rows in `pheme.place` of tables that were added to a copy that runs, and the transaction that makes such a row's
//! place and the main source's one (`mysql/added.rs`).

use super::*;

/// The rows beside the source $1: they say so in their place, or in their name before they have one.
pub(super) const BESIDE_SQL: &str = "select source, position from pheme.place where source <> $1 and \
	(position ->> 'joins' = $1 or (position is null and starts_with(source, $1 || ' + '))) order by source";

impl Door {
	/// The number of this opening: whoever has a later one has taken the place over.
	pub fn epoch(&self) -> i64 {
		self.epoch
	}

	/// The rows of the tables added to this source, with their places.
	pub async fn beside(&self) -> Result<Vec<(String, Option<Value>)>, PlaceError> {
		let rows = self
			.client
			.query(BESIDE_SQL, &[&self.source])
			.await
			.map_err(|e| lost(&e))?;
		Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
	}

	/// Remove these rows. Those another program holds stay: their names.
	pub async fn forget(&self, names: &[String]) -> Result<Vec<String>, PlaceError> {
		if names.is_empty() {
			return Ok(Vec::new());
		}
		self.client
			.execute(
				"delete from pheme.place where source = any($1) and source <> $2 and (holder = $3 or held_until < clock_timestamp())",
				&[&names, &self.source, &self.target.holder],
			)
			.await
			.map_err(|e| lost(&e))?;
		let left = self
			.client
			.query(
				"select source from pheme.place where source = any($1)",
				&[&names],
			)
			.await
			.map_err(|e| lost(&e))?;
		Ok(left.iter().map(|r| r.get(0)).collect())
	}

	/// The foreign keys of the project's schema.
	pub async fn keys(&self, schema: &str) -> Result<Vec<ForeignKey>, PlaceError> {
		keys_in(&self.client, schema).await
	}

	/// A key as Postgres writes it down, every table with its schema.
	pub async fn definition(&self, schema: &str, key: &ForeignKey) -> Result<String, PlaceError> {
		definition_in(&self.client, schema, key).await
	}

	/// This source's place and that of the added tables, made one: `one` says of the two what it is, or why it cannot be.
	/// Both rows are locked first, always in the same order, and both have to be of the openings that saved them, so neither
	/// moves until this ends and nobody else's place is taken. Then the added tables' row is gone.
	///
	/// Both sources stand still for it, so it ends within a time of its own. What became of it then, the next opening reads.
	pub async fn join(
		&mut self,
		added: &str,
		epoch: i64,
		one: impl FnOnce(Value, Value) -> Result<Value, String>,
	) -> Result<Result<(), String>, PlaceError> {
		tokio::time::timeout(ANSWER_WITHIN, self.join_now(added, epoch, one))
			.await
			.unwrap_or_else(|_| {
				Err(PlaceError::Lost(
					"the target did not answer in 30 seconds".to_string(),
				))
			})
	}

	async fn join_now(
		&mut self,
		added: &str,
		epoch: i64,
		one: impl FnOnce(Value, Value) -> Result<Value, String>,
	) -> Result<Result<(), String>, PlaceError> {
		self.usable()?;
		self.client
			.batch_execute(BEGIN_SQL)
			.await
			.map_err(|e| lost(&e))?;
		let rows = self
			.client
			.query(
				"select source, epoch, position, lsn from pheme.place where source in ($1, $2) order by source for update",
				&[&self.source, &added],
			)
			.await
			.map_err(|e| lost(&e))?;
		let of = |name: &str, epoch: i64| {
			let row = rows
				.iter()
				.find(|r| r.get::<_, &str>(0) == name && r.get::<_, i64>(1) == epoch)?;
			Some((
				row.get::<_, Option<Value>>(2)?,
				row.get::<_, Option<String>>(3),
			))
		};
		let Some((main, lsn)) = of(&self.source, self.epoch) else {
			return Err(displaced(&self.source));
		};
		let place = match of(added, epoch) {
			Some((place, _)) => one(main, place),
			None => Err(format!("another program has the place of {added}")),
		};
		let place = match place {
			Ok(place) => place,
			Err(why) => {
				self.client
					.batch_execute("ROLLBACK")
					.await
					.map_err(|e| lost(&e))?;
				self.broken = false;
				return Ok(Err(why));
			}
		};
		let moved = self
			.client
			.execute(
				MOVE_SQL,
				&[&self.source, &self.epoch, &place, &lsn, &LEASE_SECS],
			)
			.await
			.map_err(|e| lost(&e))?;
		let gone = self
			.client
			.execute(
				"delete from pheme.place where source = $1 and epoch = $2",
				&[&added, &epoch],
			)
			.await
			.map_err(|e| lost(&e))?;
		if (moved, gone) != (1, 1) {
			return Err(displaced(&self.source));
		}
		dies_at("joining");
		self.client
			.batch_execute("COMMIT")
			.await
			.map_err(|e| lost(&e))?;
		dies_at("joined");
		self.at = SourcePosition {
			position: Some(place),
			lsn,
		};
		self.broken = false;
		Ok(Ok(()))
	}
}

pub(super) async fn definition_in(
	client: &Client,
	schema: &str,
	key: &ForeignKey,
) -> Result<String, PlaceError> {
	// The names are written whole when nothing is on the path, and only for this statement's transaction.
	let row = client
			.query_opt(
				"with bare as materialized (select pg_catalog.set_config('search_path', '', true)) \
				 select pg_catalog.pg_get_constraintdef(c.oid) from bare, pg_catalog.pg_constraint c \
				 join pg_catalog.pg_class t on t.oid = c.conrelid join pg_catalog.pg_namespace n on n.oid = t.relnamespace \
				 where c.contype = 'f' and n.nspname = $1 and t.relname = $2 and c.conname = $3",
				&[&schema, &key.child, &key.name],
			)
			.await
			.map_err(|e| lost(&e))?;
	Ok(row.map_or_else(String::new, |r| r.get(0)))
}
