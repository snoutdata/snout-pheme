//! Tables added to the settings of a copy that runs (from a settings file, `Home::Place`).
//!
//! The running tables go on. The added ones are copied beside them, in the same program, by a source of their own: an
//! ordinary one, with a row of its own in `pheme.place`. Once it has caught up, the two stop at the same commit (`meet.rs`),
//! and one transaction in the project makes the two places one (`Door::join`). The main source then starts again from
//! that place, which is an ordinary place: nothing of this is left in it.
//!
//! Each table has its turn, together with those that foreign keys tie it to. One that cannot be copied says why in its
//! own row, and the next has its turn.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use serde_json::Value as Json;
use sha2::{Digest, Sha256};

use super::meet::{Meet, STANDS, Spot};
use super::{ASK_CORE_EVERY, BinlogPosition, MySqlSource, Settings, Stop};
use crate::connect::foreign;
use crate::connect::home::{Home, Link};
use crate::connect::place::PLACE_COPY_AGAIN;
use crate::connect::source_link::LinkError;
use crate::connect::steps::Steps;

/// What a source of added tables knows of the one it joins.
pub(super) struct Joins {
	pub main: String,
	/// Every table of the settings that is not its own.
	pub others: Vec<String>,
	pub meet: Arc<Meet>,
}

/// Added tables that are copied together, and the name of their row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Round {
	pub name: String,
	pub tables: Vec<String>,
}

/// A source of added tables at work beside the main one, until this is dropped.
pub(super) struct Beside {
	round: Round,
	meet: Arc<Meet>,
	task: tokio::task::JoinHandle<()>,
}

impl Drop for Beside {
	fn drop(&mut self) {
		self.task.abort();
	}
}

/// The added tables of the main source: those at work or stopped, and those whose turn is to come.
#[derive(Default)]
pub(super) struct Added {
	beside: Vec<Beside>,
	waiting: Vec<Round>,
	/// Rows of no more use that another program still held.
	gone: Vec<String>,
}

impl Added {
	/// The one the main source is to meet.
	pub fn meet(&self) -> Option<Arc<Meet>> {
		self.at_work().map(|b| b.meet.clone())
	}

	/// The rounds as they are now: whatever is at work on one of them goes on.
	fn set(&mut self, rounds: Vec<Round>) {
		self.beside
			.retain(|b| rounds.contains(&b.round) && !b.task.is_finished());
		self.waiting = rounds
			.into_iter()
			.filter(|r| !self.beside.iter().any(|b| b.round == *r))
			.collect();
	}

	pub fn clear(&mut self) {
		*self = Added::default();
	}

	/// The next one could have its turn.
	pub fn is_idle(&self) -> bool {
		!self.waiting.is_empty() && self.at_work().is_none()
	}

	fn at_work(&self) -> Option<&Beside> {
		self.beside.iter().find(|b| !b.meet.is_stopped())
	}
}

/// A row beside the main source's: its name, and what it says of its place.
pub(super) type Row = (String, Option<BinlogPosition>);

/// What is copied together, in the order of the settings, and the rows that are of no more use.
/// `ties`: the pairs of tables that foreign keys tie to each other.
pub(super) fn rounds(
	main: &str,
	added: &[String],
	rows: &[Row],
	ties: &[(String, String)],
) -> (Vec<Round>, Vec<String>) {
	let mut out: Vec<Round> = Vec::new();
	let mut left: Vec<String> = added.to_vec();
	let of = |p: &BinlogPosition| -> Vec<String> {
		let own = |t: &&String| p.tables.contains_key(*t);
		added.iter().filter(own).cloned().collect()
	};
	// One that follows already takes no other table in: that would have no rows.
	for (name, place) in rows {
		let Some(p) = place.as_ref().filter(|p| !p.copying) else {
			continue;
		};
		let mut tables = of(p);
		tables.retain(|t| left.contains(t));
		if !tables.is_empty() {
			left.retain(|t| !tables.contains(t));
			out.push(Round {
				name: name.clone(),
				tables,
			});
		}
	}
	while let Some(first) = left.first().cloned() {
		let mut group = BTreeSet::from([first]);
		loop {
			let more: Vec<String> = ties
				.iter()
				.flat_map(|(a, b)| [(a, b), (b, a)])
				.filter(|(a, b)| group.contains(*a) && !group.contains(*b) && left.contains(b))
				.map(|(_, b)| b.clone())
				.collect();
			if more.is_empty() {
				break;
			}
			group.extend(more);
		}
		let tables: Vec<String> = left
			.iter()
			.filter(|t| group.contains(*t))
			.cloned()
			.collect();
		left.retain(|t| !group.contains(t));
		let begun = rows.iter().find(|(name, place)| {
			let its = place.as_ref().map(of).unwrap_or_default();
			its.iter().any(|t| tables.contains(t)) && !out.iter().any(|r| r.name == *name)
		});
		out.push(Round {
			name: begun.map_or_else(|| row_name(main, &tables[0]), |(name, _)| name.clone()),
			tables,
		});
	}
	out.sort_by_key(|r| added.iter().position(|t| *t == r.tables[0]));
	let gone = rows
		.iter()
		.map(|(name, _)| name)
		.filter(|name| !out.iter().any(|r| r.name == **name))
		.cloned()
		.collect();
	(out, gone)
}

/// The name of an added table's row, which is what its owner reads.
pub(super) fn row_name(main: &str, table: &str) -> String {
	format!("{main} + {table}")
}

/// The one place of two that are the same place, or why they are not to be made one. Everything a place says of its
/// tables goes along; nothing says any more that there were two.
pub(super) fn joined(
	main: &BinlogPosition,
	added: &BinlogPosition,
) -> Result<BinlogPosition, String> {
	let spot = |p: &BinlogPosition| (p.file.clone(), p.pos, p.server.clone(), p.file_time);
	let (a, b) = (spot(main), spot(added));
	// A binlog begun again (RESET MASTER) has its old names, on the same server.
	if a != b || a.2.is_none() || a.3.is_none() {
		return Err(format!("they are at two places, {a:?} and {b:?}"));
	}
	if main.route != added.route {
		return Err("they are copies of two databases, or into two schemas".to_string());
	}
	for p in [main, added] {
		if p.copying || p.copied.is_some() || p.part.is_some() {
			return Err("one of them is not between two transactions".to_string());
		}
		if p.tied_from
			.is_some_and(|from| p.lsn().is_none_or(|at| at <= from))
		{
			return Err("one of them has rows that are ahead of its place".to_string());
		}
	}
	if let Some(t) = added.tables.keys().find(|t| main.tables.contains_key(*t)) {
		return Err(format!("both have the table {t}"));
	}
	let mut one = main.clone();
	one.tables.extend(added.tables.clone());
	// What the main source may have counted of the same table once, before it was taken out, was of other rows.
	let of_added = |column: &String| {
		let table = column.rsplit_once('.').map_or("", |(t, _)| t);
		added.tables.contains_key(table)
	};
	one.nulled.retain(|column, _| !of_added(column));
	one.nulled.extend(added.nulled.clone());
	one.keys.extend(added.keys.iter().cloned());
	let more = added.tied.iter().filter(|t| !main.tied.contains(t));
	one.tied.extend(more.cloned());
	one.tied_from = None;
	one.joins = None;
	Ok(one)
}

/// A server id for the second reader: MySQL throws the older of two with one id out. The main source's own is of nobody
/// else, by the settings, so what is made of it and the server's name is this program's. In the upper half, where nobody counts.
pub(super) fn second_id(server: &str, main: u32, taken: &[u32]) -> u32 {
	let digest = Sha256::digest(format!("{server} {main}"));
	let mut id = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]) | 1 << 31;
	while taken.contains(&id) || id == main {
		id = id.wrapping_add(1) | 1 << 31;
	}
	id
}

/// The ids of the readers MySQL knows of. One that is down is not among them.
async fn readers(conn: &mut Conn) -> Vec<u32> {
	for sql in ["show replicas", "show slave hosts"] {
		if let Ok(rows) = conn.query::<mysql_async::Row, _>(sql).await {
			return rows
				.iter()
				.filter_map(|r| r.get_opt::<u32, _>(0)?.ok())
				.collect();
		}
	}
	Vec::new()
}

impl MySqlSource {
	/// Which tables this run reads: those the saved place has. The others were added since, and are copied beside it.
	pub(super) async fn split(
		&mut self,
		link: &mut Link,
		conn: &mut Conn,
		saved: Option<&BinlogPosition>,
	) -> Result<(), Stop> {
		if let Some(joins) = &self.joins {
			return match saved {
				Some(p) if p.joins.as_ref() != Some(&joins.main) => Err(Stop::Stopped(format!(
					"the row {} in pheme.place is another copy's, so these tables cannot use it. Give one of the two copies another name",
					self.id
				))),
				_ => Ok(()),
			};
		}
		self.settings.tables = self.named.clone();
		let Link::Place(door) = link else {
			return Ok(());
		};
		if let Some(main) = saved.and_then(|p| p.joins.as_ref()) {
			return Err(Stop::Stopped(format!(
				"the row {} in pheme.place is of tables that were added to the copy {main}. Give this copy another name",
				self.id
			)));
		}
		let mut rows: Vec<Row> = Vec::new();
		for (name, place) in door.beside().await.map_err(LinkError::from)? {
			match place.map(serde_json::from_value).transpose() {
				Ok(place) => rows.push((name, place)),
				// Left as it is. If an added table has it, that one stops there and says so.
				Err(e) => {
					tracing::warn!(connector = %self.id, row = %name, error = %e, "a place beside this one does not read")
				}
			}
		}
		// A first copy that is not done copies them all.
		let running = saved.filter(|p| !p.copying).map(|p| &p.tables);
		let has = |t: &String| running.is_none_or(|r| r.is_empty() || r.contains_key(t));
		let (reads, added): (Vec<String>, Vec<String>) = self.named.iter().cloned().partition(has);
		if reads.is_empty() {
			// None is left of those it has: `resume` says so.
			return Ok(());
		}
		// Somebody went back to a version that knows no added tables, and copied everything anew: such a row is behind the
		// rows it is of.
		let (stale, rows): (Vec<Row>, Vec<Row>) = rows.into_iter().partition(|(_, place)| {
			place.as_ref().is_some_and(|p| {
				p.tables
					.keys()
					.any(|t| running.is_none_or(|r| r.contains_key(t)))
			})
		});
		let mut ties = Vec::new();
		if !added.is_empty() {
			let schema = door.schema(&self.settings.database);
			let theirs = door.keys(&schema).await.map_err(LinkError::from)?;
			let source = self.every_acting_key(conn, &BTreeMap::new()).await?;
			ties.extend(
				theirs
					.into_iter()
					.chain(source)
					.map(|k| (k.child, k.parent)),
			);
		}
		let (rounds, gone) = rounds(&self.id, &added, &rows, &ties);
		let stale: Vec<String> = stale.into_iter().map(|(name, _)| name).collect();
		let taken = door.forget(&stale).await.map_err(LinkError::from)?;
		if let Some(name) = taken.first() {
			return Err(Stop::Retry(format!(
				"another program is copying {name} into this database. This one goes on once that has been silent for a minute"
			)));
		}
		// Of tables that are not in the settings any more.
		let held = door.forget(&gone).await.map_err(LinkError::from)?;
		for round in &rounds {
			tracing::info!(connector = %self.id, tables = round.tables.join(", "), row = %round.name,
				"added to a copy that runs: copied beside the others, which go on");
		}
		self.settings.tables = reads;
		self.added.set(rounds);
		self.added.gone = held;
		self.next_added(conn).await
	}

	/// Right after a join, the place to follow from. This run of the program has looked at every table of it already, each
	/// by its own source, and both followed their ALTERs up to there: asked again, a server far away would keep all of them
	/// waiting, some questions a table.
	pub(super) async fn goes_on(
		&mut self,
		link: &mut Link,
		saved: Option<&BinlogPosition>,
	) -> Result<Option<BinlogPosition>, Stop> {
		let (Some(p), Link::Place(door)) = (saved, link) else {
			return Ok(None);
		};
		let reads = &self.settings.tables;
		if p.copying
			|| p.tables.len() != reads.len()
			|| !reads.iter().all(|t| p.tables.contains_key(t))
		{
			return Ok(None);
		}
		door.tie(&self.settings.database, reads, &p.keys, false)
			.await
			.map_err(LinkError::from)?;
		self.note = super::nulled_said(&p.nulled);
		self.live().await;
		Ok(Some(p.clone()))
	}

	/// The rows of no more use, once whoever held them is silent.
	pub(super) async fn tidy(&mut self, link: &mut Link) -> Result<(), Stop> {
		if let Link::Place(door) = link
			&& !self.added.gone.is_empty()
		{
			self.added.gone = door
				.forget(&self.added.gone)
				.await
				.map_err(LinkError::from)?;
		}
		Ok(())
	}

	/// Where this source meets the other one, if there is another.
	pub(super) fn meets(&self) -> Option<Arc<Meet>> {
		match &self.joins {
			Some(joins) => Some(joins.meet.clone()),
			None => self.added.meet(),
		}
	}

	/// This source does not follow any more.
	pub(super) fn meets_nobody(&self) {
		match (&self.joins, self.added.meet()) {
			(Some(joins), _) => joins.meet.added_left(),
			(None, Some(meet)) => meet.main_left(),
			(None, None) => {}
		}
	}

	/// This source stands at `spot`, its place saved. Whether the two places are one now; if not, it reads on.
	pub(super) async fn stand(
		&self,
		link: &mut Link,
		meet: &Meet,
		spot: &Spot,
	) -> Result<bool, Stop> {
		if self.joins.is_some() {
			let Link::Place(door) = link else {
				return Ok(false);
			};
			// Its hold is not renewed meanwhile: it lasts longer than this, and the main source has the row locked.
			return Ok(meet.added_stands(spot, door.epoch()) && meet.added_waits().await);
		}
		if let Some(epoch) = meet.main_stands(spot) {
			return Ok(match self.join(link, epoch).await? {
				Ok(()) => {
					meet.joined();
					tracing::info!(connector = %self.id, file = %spot.file, pos = spot.pos, "the added tables have joined");
					true
				}
				Err(why) => {
					tracing::warn!(connector = %self.id, why, "the added tables could not join yet; tried again in a minute");
					meet.part();
					false
				}
			});
		}
		let began = std::time::Instant::now();
		while meet.main_is_waiting() {
			if began.elapsed() >= STANDS {
				tracing::warn!(connector = %self.id, "the added tables did not get here in time; tried again in a minute");
				meet.part();
				break;
			}
			meet.main_waits(ASK_CORE_EVERY).await;
			link.position().await?;
		}
		Ok(false)
	}

	/// A stop's sentence as it is for added tables: what begins again is their copy alone.
	pub(super) fn for_added(&self, why: &str) -> String {
		let again = format!(
			"stop this program, empty {} in the project, delete the row {} in pheme.place and start it again for a new first copy of {0} alone",
			self.settings.tables.join(", "),
			self.id
		);
		super::for_settings_file(why).replace(PLACE_COPY_AGAIN, &again)
	}

	/// The next of the added tables has its turn, when none is at work.
	pub(super) async fn next_added(&mut self, conn: &mut Conn) -> Result<(), Stop> {
		if self.added.waiting.is_empty() || self.added.meet().is_some() {
			return Ok(());
		}
		let Home::Place(target) = &self.home else {
			return Ok(());
		};
		let round = self.added.waiting.remove(0);
		let server_id = match self.settings.added_server_id {
			Some(id) => id,
			None => second_id(
				self.server.as_deref().unwrap_or(""),
				self.settings.server_id,
				&readers(conn).await,
			),
		};
		let meet = Arc::new(Meet::default());
		let others = self.named.iter().filter(|t| !round.tables.contains(t));
		let source = MySqlSource {
			id: round.name.clone(),
			node: format!("src:{}", round.name),
			settings: Settings {
				tables: round.tables.clone(),
				server_id,
				..self.settings.clone()
			},
			secret: self.secret.clone(),
			home: Home::Place(Box::new(target.named(&round.name))),
			private: self.private.clone(),
			ca: self.ca.clone(),
			server: None,
			fold: false,
			note: None,
			steps: Steps::default(),
			named: round.tables.clone(),
			added: Added::default(),
			joins: Some(Joins {
				main: self.id.clone(),
				others: others.cloned().collect(),
				meet: meet.clone(),
			}),
		};
		self.added.beside.push(Beside {
			round,
			meet,
			task: tokio::spawn(source.runs()),
		});
		Ok(())
	}

	/// `run`, by a type of its own: a source that starts another one has no other end to its type.
	fn runs(self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
		Box::pin(self.run())
	}

	/// Why these tables cannot be copied beside the running ones, if they cannot: until the two are one, they are at two
	/// moments, so nothing in either database may tie them.
	pub(super) async fn apart(&self, link: &Link, conn: &mut Conn) -> Result<(), Stop> {
		let (Some(joins), Link::Place(door)) = (&self.joins, link) else {
			return Ok(());
		};
		let all = [&self.settings.tables[..], &joins.others[..]].concat();
		let source = self.acting_keys_of(conn, &BTreeMap::new(), &all).await?;
		let acts = foreign::acts_across(&joins.main, &self.settings.tables, &joins.others, &source);
		if let Some(why) = acts.into_iter().next() {
			return Err(Stop::Stopped(why));
		}
		let schema = door.schema(&self.settings.database);
		let there = door.keys(&schema).await.map_err(LinkError::from)?;
		let across = foreign::across(&self.settings.tables, &joins.others, &there);
		let Some(key) = across.first() else {
			return Ok(());
		};
		let whole = door
			.definition(&schema, key)
			.await
			.map_err(LinkError::from)?;
		Err(Stop::Stopped(foreign::tied_across(key, &schema, &whole)))
	}

	/// The two places are one from here on, or it says why they are not.
	pub(super) async fn join(
		&self,
		link: &mut Link,
		epoch: i64,
	) -> Result<Result<(), String>, Stop> {
		let Link::Place(door) = link else {
			return Ok(Err("its place is not kept in the project".to_string()));
		};
		let Some(added) = self.added.at_work() else {
			return Ok(Err("nothing is copied beside it".to_string()));
		};
		let one = |main: Json, added: Json| -> Result<Json, String> {
			let read = |p| serde_json::from_value::<BinlogPosition>(p).map_err(|e| e.to_string());
			serde_json::to_value(joined(&read(main)?, &read(added)?)?).map_err(|e| e.to_string())
		};
		Ok(door
			.join(&added.round.name, epoch, one)
			.await
			.map_err(LinkError::from)?)
	}
}

#[cfg(test)]
#[path = "added_tests.rs"]
mod tests;
