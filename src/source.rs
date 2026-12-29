//! An outside source's side of the core: its connector pushes changes in order, the core writes them
//! to the pipeline's log (node `src:<id>`) and remembers, for each position, the source's own resume
//! point. Once a position is in object storage its resume point is saved; a restarted source resumes
//! there.

use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::api_types::{SourceEvents, SourcePosition};
use crate::event::{Event, Position, Source};
use crate::log::{LogError, NodeLog};
use crate::positions;

/// Why a source's push was not taken.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
	/// The request itself is wrong: the same push gets this again.
	Bad(String),
	/// It would drop a change the log does not hold (behind what was taken, or out of order): nothing was
	/// taken, and the source must not go on as if it had been.
	Conflict(String),
}

impl std::fmt::Display for Refused {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let (Refused::Bad(s) | Refused::Conflict(s)) = self;
		f.write_str(s)
	}
}

/// The position just before `p`: what `read_after` starts from to give `p` first.
fn just_before(p: Position) -> Position {
	if p.seq > 0 {
		Position::new(p.lsn, p.seq - 1)
	} else {
		Position::new(p.lsn.saturating_sub(1), u32::MAX)
	}
}

/// The same change: what a repeat must match of the one the log holds.
fn same_change(a: &Event, b: &Event) -> bool {
	a.position() == b.position()
		&& a.schema == b.schema
		&& a.table == b.table
		&& a.op == b.op
		&& a.key == b.key
		&& a.after == b.after
}

/// A push may hold repeats of what the log has (a source sending again after a restart), each the very
/// change the log holds at its place; anything else at or before the log's end, or out of order in the push,
/// would be dropped by the log, so the push is refused whole.
async fn check_push(log: &NodeLog, events: &[Event]) -> Result<(), Refused> {
	let held = log.last_appended();
	let mut previous: Option<Position> = None;
	for e in events {
		let Some(p) = e.position() else {
			continue;
		};
		if previous.is_some_and(|q| p <= q) {
			return Err(Refused::Conflict(format!(
				"event {} is not after the one before it in the push",
				e.id
			)));
		}
		previous = Some(p);
		if p <= held {
			let there = log
				.read_after(just_before(p), 1)
				.await
				.ok()
				.and_then(|v| v.into_iter().next());
			if !there.is_some_and(|h| same_change(&h, e)) {
				return Err(Refused::Conflict(format!(
					"event {} is at or before {held}, where this source's log is, and is not the change it holds there; nothing was taken",
					e.id
				)));
			}
		}
	}
	Ok(())
}

pub fn node_name(connector: &str) -> String {
	format!("src:{connector}")
}

/// A source connector's place in the API: empty until the core has opened its log (it waits for its
/// credentials, or its storage, without exiting), its feed after.
pub type SourceSlot = Arc<tokio::sync::OnceCell<Arc<SourceFeed>>>;

/// What a source is told while its log is not open yet: come back (a 503, which a source retries).
pub const NOT_OPEN: &str = "the core has not opened this source's log yet; its status says why";

/// Where the source goes on from, in its own words (JSON, as text: a `Value` takes ten times the room, and it names every column of
/// every table), and as 16 hex digits.
type Place = (String, String);

/// Resume points that wait until the changes before them are in object storage, each by the last of those changes. One a segment of
/// the log: only whole segments are stored, and while storage does not answer a source may send thousands of pushes a second.
#[derive(Default)]
struct Places(BTreeMap<Position, Place>);

impl Places {
	/// The source's place moved with nothing changed (a quiet binlog). Given back when it is to be saved now, so that a restart
	/// does not reach back to a purged binlog; else it waits for the last change taken, and for no later one: none may come.
	fn quiet(&mut self, place: Place, appended: Position, shipped: Position) -> Option<Place> {
		if appended <= shipped {
			// What waits is older, and is not saved over this one.
			self.0.clear();
			return Some(place);
		}
		self.0.split_off(&appended);
		self.0.insert(appended, place);
		None
	}

	/// Append a push whose last change is `last`, and note where the source goes on from after it.
	async fn append(
		&mut self,
		log: &NodeLog,
		events: Vec<Event>,
		last: Position,
		place: Place,
	) -> Result<(), LogError> {
		let before = self.0.insert(last, place);
		if let Err(e) = log.append(events).await {
			match before {
				Some(was) => {
					self.0.insert(last, was);
				}
				None => {
					self.0.remove(&last);
				}
			}
			return Err(e);
		}
		// It takes over from the places before it in the same segment, whether this push is new or a repeat.
		let segment = log.closed_before(last).await;
		self.0.retain(|p, _| *p <= segment || *p >= last);
		Ok(())
	}

	/// The newest place whose changes are all stored, once `shipped` is.
	fn shipped(&mut self, shipped: Position) -> Option<Place> {
		let later = self
			.0
			.split_off(&Position::new(shipped.lsn, shipped.seq.saturating_add(1)));
		let done = std::mem::replace(&mut self.0, later);
		done.into_iter().next_back().map(|(_, place)| place)
	}
}

pub struct SourceFeed {
	pub connector: String,
	pub log: Arc<NodeLog>,
	db: Arc<Mutex<tokio_postgres::Client>>,
	pending: Mutex<Places>,
}

impl SourceFeed {
	pub fn new(
		connector: &str,
		log: Arc<NodeLog>,
		db: Arc<Mutex<tokio_postgres::Client>>,
	) -> Arc<SourceFeed> {
		Arc::new(SourceFeed {
			connector: connector.to_string(),
			log,
			db,
			pending: Mutex::new(Places::default()),
		})
	}

	/// Accept a source's changes. Each event is made to name this source's node. A change at or before
	/// what the log holds is taken only as a repeat of the one it holds there (a source sending again after
	/// a restart); any other is refused with nothing taken, never dropped with a success.
	pub async fn accept(&self, body: SourceEvents) -> Result<(), Refused> {
		let node = node_name(&self.connector);
		let lsn = u64::from_str_radix(&body.lsn, 16)
			.map_err(|_| Refused::Bad("lsn is not 16 hex digits".into()))?;
		let mut events = Vec::with_capacity(body.events.len());
		for mut e in body.events {
			let position = e
				.position()
				.ok_or_else(|| Refused::Bad("an event has no position".into()))?;
			e.node = node.clone();
			e.id = Event::make_id(&node, position);
			e.source = Source::Outside;
			events.push(e);
		}
		check_push(&self.log, &events).await?;
		if events.is_empty() {
			// Held until it is saved: a shipment that ends meanwhile saves its place before or after this one, not over it.
			let mut pending = self.pending.lock().await;
			let place = (body.position.to_string(), body.lsn);
			let (appended, shipped) = (self.log.last_appended(), self.log.shipped());
			if let Some((position, lsn)) = pending.quiet(place, appended, shipped) {
				let db = self.db.lock().await;
				positions::save_source_position(&db, &self.connector, &position, &lsn)
					.await
					.map_err(|e| Refused::Bad(e.to_string()))?;
			}
			return Ok(());
		}
		let last = events
			.last()
			.and_then(Event::position)
			.unwrap_or(Position::new(lsn, 0));
		// The resume point is known before the log has the changes, so a shipment right after the append
		// finds it (the pending lock is held across the append; `on_shipped` waits for it).
		let mut pending = self.pending.lock().await;
		let place = (body.position.to_string(), body.lsn);
		pending
			.append(&self.log, events, last, place)
			.await
			.map_err(|e| Refused::Bad(e.to_string()))
	}

	/// Save the resume point of the newest position now in object storage.
	pub async fn on_shipped(&self, shipped: Position) -> Result<(), String> {
		let mut pending = self.pending.lock().await;
		if let Some((position, lsn)) = pending.shipped(shipped) {
			let db = self.db.lock().await;
			positions::save_source_position(&db, &self.connector, &position, &lsn)
				.await
				.map_err(|e| e.to_string())?;
		}
		Ok(())
	}

	pub async fn position(&self) -> Result<SourcePosition, String> {
		let db = self.db.lock().await;
		Ok(
			match positions::source_position(&db, &self.connector)
				.await
				.map_err(|e| e.to_string())?
			{
				Some((position, lsn)) => SourcePosition {
					position,
					lsn: Some(lsn),
				},
				None => SourcePosition::default(),
			},
		)
	}

	/// Follow the log's shipped position for as long as the core runs.
	pub async fn run(self: Arc<Self>) {
		let mut shipped = self.log.subscribe_shipped();
		while shipped.changed().await.is_ok() {
			let p = *shipped.borrow();
			if let Err(e) = self.on_shipped(p).await {
				tracing::warn!(connector = %self.connector, error = %e, "saving a source's position");
			}
		}
	}
}

#[cfg(test)]
mod place_tests;

#[cfg(test)]
mod tests {
	use super::{Refused, check_push};
	use crate::event::{Event, Op, Position, Source};

	pub(super) fn change(lsn: u64, seq: u32, n: i64) -> Event {
		let p = Position::new(lsn, seq);
		Event {
			id: Event::make_id("src:m", p),
			node: "src:m".into(),
			lsn: format!("{lsn:016X}"),
			seq,
			xid: None,
			commit_time: "2026-12-23T00:00:00.000000Z".into(),
			schema: "app".into(),
			table: "t".into(),
			op: Op::Insert,
			key: serde_json::json!({ "id": n })
				.as_object()
				.cloned()
				.unwrap_or_default(),
			before: None,
			after: serde_json::json!({ "id": n }).as_object().cloned(),
			unchanged: Vec::new(),
			source: Source::Outside,
			marker: None,
			more: false,
		}
	}

	/// A repeat of what the log holds is taken; a change at a place the log is past and does
	/// not hold, or out of order, is refused (409), never dropped with a success.
	#[tokio::test]
	async fn a_push_that_would_be_dropped_is_refused() {
		let dir = std::env::temp_dir().join(format!("pheme-src-{}", std::process::id()));
		std::fs::create_dir_all(&dir).unwrap();
		let log = crate::log::tests::unshipped_log(1 << 20, &dir);
		log.append(vec![change(10, 0, 1), change(10, 1, 2), change(20, 0, 3)])
			.await
			.unwrap();
		let again = vec![change(10, 1, 2), change(20, 0, 3), change(30, 0, 4)];
		assert_eq!(
			check_push(&log, &again).await,
			Ok(()),
			"a source sending again"
		);
		let other = vec![change(15, 0, 9)];
		assert!(
			matches!(check_push(&log, &other).await, Err(Refused::Conflict(_))),
			"a place the log is past"
		);
		let changed = vec![change(20, 0, 7)];
		assert!(
			matches!(check_push(&log, &changed).await, Err(Refused::Conflict(_))),
			"not the change held there"
		);
		let backwards = vec![change(40, 0, 5), change(35, 0, 6)];
		assert!(
			matches!(
				check_push(&log, &backwards).await,
				Err(Refused::Conflict(_))
			),
			"out of order"
		);
		let _ = std::fs::remove_dir_all(&dir);
	}
}
