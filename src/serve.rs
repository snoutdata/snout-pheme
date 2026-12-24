//! What the core serves one destination connector: its first copy, then the stored log merged over
//! the pipeline's nodes, one batch at a time.
//!
//! A batch stays outstanding until it is acknowledged, and is served again until then, so a child
//! that restarts gets the same batch back. A connector's places move only on an acknowledgement, and
//! are saved before it is answered: a crash after a delivery and before its acknowledgement sends
//! that batch again (a repeat), never skips it.
//!
//! The merge takes the node whose next change is oldest by commit time (a choice, not a promise).
//! A chunk move's marker on the node the chunk moved TO holds that node until the node it moved FROM
//! has passed its own marker of the same move; the markers themselves are never delivered. That a
//! FROM marker was passed is kept among the places (`~move/<chunk>/<epoch>/<from>/<to>`), so it survives a
//! restart.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::{Mutex, RwLock, watch};

use crate::api_types::{
	Batch, BatchKind, ChildState, ChildStatus, ConnectorConfig, ConnectorStatus, CopyMode,
};
use crate::cluster::{self, Shape};
use crate::config::Database;
use crate::copy::NodeCopy;
use crate::event::{
	Event, Op, Position, lsn_text, now_micros, parse_rfc3339_micros, rfc3339_micros,
};
use crate::lease::Lease;
use crate::limit;
use crate::log::{LogError, NodeLog, READ_BYTES, Store};
use crate::positions::{self, CopyTable};
use crate::reader::SharedHealth;
use crate::turns::{From, Given, Kept, SMALL, Turns};

/// A pipeline's logs, one per node (or one for an outside source), as the readers add them.
pub struct Pipeline {
	pub id: String,
	pub retention_days: u32,
	/// `schema.table` of a project source; empty for an outside one.
	pub tables: Vec<String>,
	pub logs: RwLock<BTreeMap<String, Arc<NodeLog>>>,
	/// How to reach each node, for a first copy.
	pub databases: RwLock<BTreeMap<String, Database>>,
	pub health: RwLock<BTreeMap<String, SharedHealth>>,
	/// Nodes of the shape the core could not open yet, and why (asked again on the catalog clock): shown
	/// as waiting, so a node it cannot reach is never only a line in its log.
	pub unopened: RwLock<BTreeMap<String, String>>,
	pub shape: watch::Receiver<Shape>,
	/// Whether the source is the project (a first copy is the core's) or outside (it is the source's).
	pub project_source: bool,
	/// Its connectors' ids.
	pub connector_ids: Vec<String>,
	/// Its logs were opened at the start (a node that could not be, for a reason other than its credentials,
	/// counts as tried, as before the API served at once). Until then a destination is told to come back: a
	/// place it saved in a log not open yet would read as a node read before (`positions::node_seen`).
	pub opened: std::sync::atomic::AtomicBool,
}

impl Pipeline {
	/// Opened, once no node of it waits for its credentials.
	pub async fn mark_opened(&self) {
		let waiting = self
			.unopened
			.read()
			.await
			.values()
			.any(|why| why.starts_with("waiting for credentials"));
		if !waiting {
			self.opened
				.store(true, std::sync::atomic::Ordering::Release);
		}
	}

	pub fn is_opened(&self) -> bool {
		self.opened.load(std::sync::atomic::Ordering::Acquire)
	}

	pub fn connector_ids(&self) -> Vec<String> {
		self.connector_ids.clone()
	}

	async fn logs(&self) -> Vec<(String, Arc<NodeLog>)> {
		self.logs
			.read()
			.await
			.iter()
			.map(|(k, v)| (k.clone(), v.clone()))
			.collect()
	}
}

const MOVE_PREFIX: &str = "~move/";
const EPOCH_KEY: &str = "~copy_epoch";
/// For a connector that started from now: the Lepis epoch then. A move whose markers both came
/// before it may have its old node's marker behind this connector's start.
const SINCE_KEY: &str = "~since_epoch";
/// A node held at a marker this long shows on the connector's status.
const MARKER_WAIT_SHOWN: std::time::Duration = std::time::Duration::from_secs(600);

/// What an acknowledgement does.
enum Next {
	Log(BTreeMap<String, Position>),
	/// A table's `copy_start`: nothing to save, its rows come next.
	CopyStart(String),
	Copy {
		table: Box<CopyTable>,
		last_key: Option<Value>,
		rows: i64,
	},
}

struct Outstanding {
	batch: Given,
	next: Next,
}

enum Phase {
	Copying,
	Live,
	Gap(String),
}

struct State {
	positions: BTreeMap<String, Position>,
	outstanding: Option<Outstanding>,
	phase: Phase,
	/// The node being copied now, its snapshot held.
	copying: Option<NodeCopy>,
	child: ChildStatus,
	child_since: Instant,
	batches: u64,
	loaded: bool,
	/// A node held at a chunk move's marker: since when, and which.
	held: Option<(Instant, String)>,
	/// The first copy waiting (a node to be open and read, a table to join the publication): since when,
	/// and the sentence.
	copy_wait: Option<(Instant, String)>,
	/// Listed tables found not on a node at its snapshot (`node`, `schema.table`): skipped, not planned again
	/// until the core restarts.
	absent: std::collections::HashSet<(String, String)>,
	/// Each (node, `schema.table`) copied: the LSN of its copy's first snapshot. Its log changes before that
	/// are in the copy, so they are not sent (a table made again: the old table's rows would come back).
	copied_at: HashMap<(String, String), u64>,
	/// The first copy's last error, shown until a page is read again, and when it is tried next.
	copy_error: Option<String>,
	copy_retry_at: Option<Instant>,
	/// Tables whose `copy_start` was delivered since the core started.
	started: HashSet<String>,
}

pub struct Connector {
	pub cfg: ConnectorConfig,
	pub pipeline: Arc<Pipeline>,
	db: Arc<Mutex<tokio_postgres::Client>>,
	store: Arc<Store>,
	turns: Arc<Turns>,
	lease: Arc<Lease>,
	state: Mutex<State>,
	/// Per node, the commit time of the next change this connector has not confirmed, as its last batch read
	/// it: the status's delay without a read of the log (never object storage).
	next_unread: std::sync::Mutex<HashMap<String, i64>>,
	/// What is stored and not delivered, as `look_stored` last found it: the status's word on what retention
	/// deletes next, without a read of object storage.
	stored: std::sync::Mutex<Stored>,
	/// The status last told, for while a delivery holds the state.
	last_status: std::sync::Mutex<Option<ConnectorStatus>>,
}

/// The stored changes a connector has not delivered.
#[derive(Default)]
struct Stored {
	/// None: not known. `Some(None)`: there are none. Else when the oldest was stored.
	oldest: Option<Option<i64>>,
	/// Per node, the segment found last: from which place, its last position, when it was stored. It is the
	/// answer for every place in between, so a connector that does not move costs no listing.
	segments: HashMap<String, (Position, Position, Option<i64>)>,
}

/// How long the status waits for a connector's state before it tells the last one it gave.
const STATUS_WAIT: std::time::Duration = std::time::Duration::from_millis(300);

fn wanted(cfg: &ConnectorConfig, pipeline: &Pipeline, e: &Event) -> bool {
	let name = format!("{}.{}", e.schema, e.table);
	match &cfg.tables {
		Some(t) => t.contains(&name),
		None => pipeline.tables.is_empty() || pipeline.tables.contains(&name),
	}
}

fn commit_micros(e: &Event) -> i64 {
	parse_rfc3339_micros(&e.commit_time).unwrap_or(i64::MAX)
}

/// The longest a first copy keeps one snapshot of a node (`PHEME_COPY_SNAPSHOT_SECS`, 10 minutes by default).
fn copy_snapshot_max() -> Duration {
	static MAX: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
	*MAX.get_or_init(|| {
		Duration::from_secs(
			std::env::var("PHEME_COPY_SNAPSHOT_SECS")
				.ok()
				.and_then(|v| v.parse().ok())
				.filter(|s| *s > 0)
				.unwrap_or(600),
		)
	})
}

/// How long a failed first copy waits before it starts again.
const COPY_RETRY: Duration = Duration::from_secs(5);

/// How long the first copy waits for a node before the connector shows it (`waiting`, which node).
const COPY_WAIT_SHOWN: Duration = Duration::from_secs(60);

/// The first copy waits: since when, and the sentence the status shows once it has waited a while. A wait
/// that does not pass by itself (a table not in the publication) is shown at once.
fn copy_waits(st: &mut State, why: String) {
	copy_waits_shown(st, why, false);
}

fn copy_waits_shown(st: &mut State, why: String, at_once: bool) {
	if st.copy_wait.as_ref().is_none_or(|(_, w)| *w != why) {
		let since = if at_once {
			Instant::now()
				.checked_sub(COPY_WAIT_SHOWN + Duration::from_secs(1))
				.unwrap_or_else(Instant::now)
		} else {
			Instant::now()
		};
		st.copy_wait = Some((since, why));
	}
}

fn node_waited(node: &str) -> String {
	format!("the first copy waits for node {node} to be open and read")
}

/// The nodes a project source reads: the home, and each data node by its log name.
fn expected_nodes(shape: &crate::cluster::Shape) -> Vec<String> {
	let mut out = vec![crate::run::HOME.to_string()];
	out.extend(
		shape
			.members
			.iter()
			.filter(|m| !m.home)
			.map(|m| m.name.clone()),
	);
	out
}

fn move_key(e: &Event) -> Option<String> {
	// One move per (chunk, epoch, from, to): a table distributed to several nodes writes one per target.
	e.marker
		.as_ref()
		.map(|m| format!("{MOVE_PREFIX}{}/{}/{}/{}", m.chunk, m.epoch, m.from, m.to))
}

impl Connector {
	pub fn new(
		cfg: ConnectorConfig,
		pipeline: Arc<Pipeline>,
		db: Arc<Mutex<tokio_postgres::Client>>,
		store: Arc<Store>,
		turns: Arc<Turns>,
		lease: Arc<Lease>,
	) -> Connector {
		Connector {
			cfg,
			pipeline,
			db,
			store,
			turns,
			lease,
			next_unread: Default::default(),
			stored: Default::default(),
			last_status: Default::default(),
			state: Mutex::new(State {
				positions: BTreeMap::new(),
				outstanding: None,
				phase: Phase::Live,
				copying: None,
				child: ChildStatus {
					state: ChildState::Live,
					detail: None,
					attempts: 0,
				},
				child_since: Instant::now(),
				batches: 0,
				loaded: false,
				held: None,
				copy_wait: None,
				absent: Default::default(),
				copied_at: Default::default(),
				started: Default::default(),
				copy_error: None,
				copy_retry_at: None,
			}),
		}
	}

	/// Read its places (once), and decide whether it copies first.
	async fn load(&self, st: &mut State) -> Result<(), String> {
		if st.loaded {
			return Ok(());
		}
		let db = self.db.lock().await;
		let mut saved: BTreeMap<String, Position> =
			positions::connector_positions(&db, &self.cfg.id)
				.await
				.map_err(|e| e.to_string())?
				.into_iter()
				.collect();
		let epoch = saved.get(EPOCH_KEY).map(|p| p.seq).unwrap_or(0);
		let fresh = epoch != self.cfg.copy_epoch || saved.is_empty();
		if epoch != self.cfg.copy_epoch {
			positions::reset_connector(&db, &self.cfg.id)
				.await
				.map_err(|e| e.to_string())?;
			saved.clear();
		}
		drop(db);
		self.copy_counted_tables(fresh).await?;
		let db = self.db.lock().await;
		let copies = positions::copy_tables(&db, &self.cfg.id)
			.await
			.map_err(|e| e.to_string())?;
		let nodes_known = saved.keys().any(|k| !k.starts_with('~'));
		// Copy again (`copy_epoch` raised) is a first copy whatever the connector was made with: from now
		// would jump past the gap it was asked for.
		let copies_rows = copies_rows(
			self.cfg.copy,
			self.cfg.copy_epoch,
			self.pipeline.project_source,
		);
		// A live connector copies a listed table no node has a plan row for (added to its list, or found
		// made again: `copy_counted_tables`); a node that joined later is no copy, its rows a move carried
		// were sent already.
		let missing = copies_rows && nodes_known && {
			let shape = self.pipeline.shape.borrow().clone();
			let nodes: Vec<String> = saved
				.keys()
				.filter(|k| !k.starts_with('~'))
				.cloned()
				.collect();
			unplanned_node(nodes.iter(), &copies, &self.listed_tables(), &shape, true).is_some()
		};
		st.copied_at = copied_since(&copies);
		st.phase = if nodes_known && !missing && copies.iter().all(|t| t.state == "done") {
			Phase::Live
		} else if copies_rows {
			crate::copy::resume_note(&db, &self.cfg.id, &copies)
				.await
				.map_err(|e| e.to_string())?;
			positions::set_state(&db, &self.cfg.id, "copying", None)
				.await
				.map_err(|e| e.to_string())?;
			Phase::Copying
		} else {
			// From now (or an outside source, whose own first copy is in its log): each node from
			// where its log is now, or from the start of an outside source's log.
			for (node, log) in self.pipeline.logs().await {
				let from = if self.pipeline.project_source {
					log.last_appended()
				} else {
					Position::ZERO
				};
				saved.entry(node).or_insert(from);
			}
			let epoch = self.pipeline.shape.borrow().epoch.max(0) as u64;
			saved
				.entry(SINCE_KEY.into())
				.or_insert(Position::new(epoch, 0));
			Phase::Live
		};
		saved.insert(EPOCH_KEY.into(), Position::new(0, self.cfg.copy_epoch));
		let list: Vec<(String, Position)> = saved.iter().map(|(k, v)| (k.clone(), *v)).collect();
		drop(db);
		let mut db = self.db.lock().await;
		positions::save_connector_positions(&mut db, &self.cfg.id, &list)
			.await
			.map_err(|e| e.to_string())?;
		st.positions = saved;
		st.loaded = true;
		Ok(())
	}

	/// A table's `copy_start`: its id names the connector's copy of the table (the copy epoch
	/// and the table's two counts), so the same copy sends the same id.
	fn copy_start(&self, t: &CopyTable, restarts: i32, snapshot_lsn: u64) -> Event {
		let name = format!("{}.{}", t.schema, t.table);
		let mut count = format!(
			"{}.{}.{}",
			self.cfg.copy_epoch,
			self.cfg.table_added.get(&name).copied().unwrap_or(0),
			self.cfg.table_remade.get(&name).copied().unwrap_or(0)
		);
		if restarts > 0 {
			count.push_str(&format!(".r{restarts}"));
		}
		Event {
			id: format!("copy_start/{name}/{count}"),
			node: t.node.clone(),
			lsn: lsn_text(snapshot_lsn),
			seq: 0,
			xid: None,
			commit_time: rfc3339_micros(now_micros()),
			schema: t.schema.clone(),
			table: t.table.clone(),
			op: Op::CopyStart,
			key: Default::default(),
			before: None,
			after: None,
			unchanged: Vec::new(),
			source: crate::event::Source::Copy,
			marker: None,
			more: false,
		}
	}

	/// The table counts the configuration carries: a table whose `table_remade` is above the count it was
	/// last copied at is copied again on every node, whatever `copy` says; one whose `table_added` is, when the
	/// connector copies. A new connector, or a new copy epoch, saves the counts and copies as `copy` says.
	async fn copy_counted_tables(&self, fresh: bool) -> Result<(), String> {
		let copies_rows = copies_rows(
			self.cfg.copy,
			self.cfg.copy_epoch,
			self.pipeline.project_source,
		);
		let mut db = self.db.lock().await;
		let saved = positions::copy_counts(&db, &self.cfg.id)
			.await
			.map_err(|e| e.to_string())?;
		let tables: std::collections::BTreeSet<&String> = self
			.cfg
			.table_added
			.keys()
			.chain(self.cfg.table_remade.keys())
			.collect();
		let mut just_saved = Vec::new();
		for t in tables {
			let added = self.cfg.table_added.get(t).copied().unwrap_or(0);
			let remade = self.cfg.table_remade.get(t).copied().unwrap_or(0);
			let (was_added, was_remade) = saved.get(t).copied().unwrap_or((0, 0));
			if (added, remade) == (was_added, was_remade) {
				continue;
			}
			if copy_counted_again((added, remade), (was_added, was_remade), fresh, copies_rows) {
				tracing::info!(connector = %self.cfg.id, table = %t, added, remade, "a new first copy of the table");
				positions::copy_table_again(&mut db, &self.cfg.id, t, added, remade)
					.await
					.map_err(|e| e.to_string())?;
			} else {
				just_saved.push((t.clone(), added, remade));
			}
		}
		positions::save_copy_counts(&mut db, &self.cfg.id, &just_saved)
			.await
			.map_err(|e| e.to_string())
	}

	/// The tables this connector streams: its own list, or the pipeline's.
	fn listed_tables(&self) -> Vec<String> {
		self.cfg
			.tables
			.clone()
			.unwrap_or_else(|| self.pipeline.tables.clone())
	}

	/// The next batch, or none after `wait`.
	pub async fn batch(&self, max: usize, wait: Duration) -> Result<Option<Given>, String> {
		let deadline = tokio::time::Instant::now() + wait;
		if self.cfg.kind == "cluster" {
			let left = self.lease.left();
			if left > Duration::ZERO {
				tokio::time::sleep(left.min(wait)).await;
				if self.lease.left() > Duration::ZERO {
					return Ok(None);
				}
			}
		}
		let Some(batch) = self.made(max, wait).await? else {
			return Ok(None);
		};
		// A large one waits here for its turn, the state free meanwhile. None by then: it is asked for again.
		if let Given::Disk(kept) = &batch
			&& !self.turns.take(&self.cfg.id, kept.bytes, deadline).await
		{
			return Ok(None);
		}
		Ok(Some(batch))
	}

	/// Whether a batch is still the one this connector is to deliver, asked before it is written (`lease.rs`).
	pub async fn still(&self, batch_id: &str) -> Result<bool, String> {
		self.lease.still().await?;
		let st = self.state.lock().await;
		Ok(st
			.outstanding
			.as_ref()
			.is_some_and(|o| o.batch.id() == batch_id))
	}

	/// The batch outstanding, or a new one.
	async fn made(&self, max: usize, wait: Duration) -> Result<Option<Given>, String> {
		let max = max.clamp(1, 10_000);
		let deadline = Instant::now() + wait;
		loop {
			{
				let mut st = self.state.lock().await;
				self.load(&mut st).await?;
				if let Some(o) = &st.outstanding {
					return Ok(Some(o.batch.clone()));
				}
				let from = self.source_of(&st).await;
				let making = self.turns.making(from).await;
				let built = match st.phase {
					Phase::Copying if st.copy_retry_at.is_some_and(|at| Instant::now() < at) => {
						None
					}
					Phase::Copying => match self.copy_batch(&mut st, max).await {
						Ok(built) => {
							if built.is_some() {
								st.copy_error = None;
							}
							built
						}
						// A copy that cannot go on (its snapshot's connection died, a
						// node went) is dropped and started again, its tables going on from their last
						// key; the error is shown meanwhile, never a "copying" that does nothing.
						Err(e) => {
							tracing::warn!(connector = %self.cfg.id, error = %e, "the first copy failed; it starts again");
							if let Some(c) = st.copying.take() {
								c.finish().await;
							}
							st.copy_error = Some(if limit::is_too_large(&e) {
								e
							} else {
								format!("the first copy failed and starts again: {e}")
							});
							st.copy_retry_at = Some(Instant::now() + COPY_RETRY);
							None
						}
					},
					Phase::Live => self.log_batch(&mut st, max).await?,
					Phase::Gap(_) => None,
				};
				if let Some((events, kind, next)) = built {
					st.batches += 1;
					let batch = Batch {
						batch_id: format!("{}-{}-{}", self.cfg.id, now_micros(), st.batches),
						kind,
						events,
					};
					let bytes = batch.events.iter().map(Event::weight).sum::<usize>();
					let batch = if bytes > SMALL {
						// Written from the changes as they are: they are not held once more as text.
						let kept = tokio::task::block_in_place(|| Kept::write(&self.store, &batch));
						let kept = kept.map_err(|e| format!("keeping a batch on the disk: {e}"))?;
						Given::Disk(Arc::new(kept))
					} else {
						Given::Memory(Arc::new(batch))
					};
					drop(making);
					st.outstanding = Some(Outstanding {
						batch: batch.clone(),
						next,
					});
					return Ok(Some(batch));
				}
			}
			if Instant::now() >= deadline {
				return Ok(None);
			}
			tokio::time::sleep(Duration::from_millis(100).min(deadline - Instant::now())).await;
		}
	}

	async fn source_of(&self, st: &State) -> From {
		if matches!(st.phase, Phase::Copying) {
			return From::Copy;
		}
		for (node, log) in self.pipeline.logs().await {
			let at = st.positions.get(&node).copied().unwrap_or(Position::ZERO);
			if log.is_far(at).await {
				return From::Far;
			}
		}
		From::Near
	}

	/// A page of the first copy, starting a node's snapshot when its turn comes.
	/// Whether its first copy is running (`run.rs` keeps Lepis's hold while it is).
	pub async fn copying(&self) -> bool {
		matches!(self.state.lock().await.phase, Phase::Copying)
	}

	async fn copy_batch(
		&self,
		st: &mut State,
		max: usize,
	) -> Result<Option<(Vec<Event>, BatchKind, Next)>, String> {
		let _ = max;
		loop {
			let tables = {
				let db = self.db.lock().await;
				positions::copy_tables(&db, &self.cfg.id)
					.await
					.map_err(|e| e.to_string())?
			};
			let shape = self.pipeline.shape.borrow().clone();
			let databases = self.pipeline.databases.read().await.clone();
			// Every node the shape names must be open before the copy can be called done: a node that
			// failed to open at start (no credentials file yet, say) would otherwise be copied by nobody.
			if let Some(missing) = expected_nodes(&shape)
				.into_iter()
				.find(|n| !databases.contains_key(n))
			{
				copy_waits(st, node_waited(&missing));
				return Ok(None);
			}
			// A node with a listed table not planned yet: plan it now (at a new snapshot).
			let listed = self.listed_tables();
			let streaming = st.positions.keys().any(|k| !k.starts_with('~'));
			let unplanned = {
				let absent = &st.absent;
				let planned: Vec<CopyTable> = tables
					.iter()
					.cloned()
					.chain(absent.iter().filter_map(|(node, t)| {
						let (schema, table) = t.split_once('.')?;
						Some(CopyTable {
							node: node.clone(),
							schema: schema.to_string(),
							table: table.to_string(),
							snapshot_lsn: 0,
							state: "done".to_string(),
							last_key: None,
							rows: 0,
							restarts: 0,
						})
					}))
					.collect();
				unplanned_node(databases.keys(), &planned, &listed, &shape, streaming)
			};
			let pending_node = tables
				.iter()
				.find(|t| t.state != "done")
				.map(|t| t.node.clone());
			let node = match (pending_node, unplanned) {
				(Some(n), _) => n,
				(None, Some(n)) => n,
				(None, None) => {
					self.finish_copy(st, &tables).await?;
					return Ok(None);
				}
			};
			if st.copying.as_ref().is_none_or(|c| c.node != node) {
				if let Some(old) = st.copying.take() {
					old.finish().await;
				}
				let healthy = self
					.pipeline
					.health
					.read()
					.await
					.get(&node)
					.and_then(|h| h.lock().ok().map(|h| h.state == "reading"))
					.unwrap_or(false);
				if !healthy {
					// The node's slot must exist before its snapshot, so the log has every change after it.
					copy_waits(st, node_waited(&node));
					return Ok(None);
				}
				st.copy_wait = None;
				// On a split project no chunk may move while the nodes are copied one by one: a row moved
				// between two nodes' snapshots would be missed. Hold Lepis, and wait out a move running now.
				// A cluster not split yet is held too, so its first split waits for the
				// copy; one whose Lepis keeps no holds can be held by nothing, and is copied as before.
				if shape.is_split() || shape.cluster {
					let db = self.db.lock().await;
					let free =
						cluster::hold(&db, &cluster::holder(&self.pipeline.id, &self.cfg.id))
							.await?;
					if !free && (shape.is_split() || cluster::has_holds(&db).await?) {
						return Ok(None);
					}
				}
				let database = databases.get(&node).ok_or("the node is gone")?;
				let copy = NodeCopy::begin(database, &node, &self.cfg.id).await?;
				let wanted: Vec<(String, String)> = copy_list(&self.listed_tables(), &shape, &node)
					.into_iter()
					.filter(|(s, t)| {
						!tables
							.iter()
							.any(|c| c.node == node && &c.schema == s && &c.table == t)
					})
					.collect();
				let (list, absent, unpublished) = copy.sort_tables(&wanted).await?;
				if let Some(t) = unpublished.first() {
					// Its changes after this snapshot would not be read: wait for it to be added.
					copy.finish().await;
					tracing::warn!(connector = %self.cfg.id, node = %node, table = %t, "not in the stream's publication yet; the first copy waits");
					copy_waits_shown(
						st,
						format!("the first copy waits for {t} to join the stream on node {node}"),
						true,
					);
					return Ok(None);
				}
				for t in absent {
					tracing::warn!(connector = %self.cfg.id, node = %node, table = %t, "a listed table not on the node: skipped");
					st.absent.insert((node.clone(), t));
				}
				let db = self.db.lock().await;
				positions::plan_copy(&db, &self.cfg.id, &node, &list, copy.snapshot_lsn)
					.await
					.map_err(|e| e.to_string())?;
				positions::copy_snapshot_set(&db, &self.cfg.id, &node, copy.snapshot_lsn)
					.await
					.map_err(|e| e.to_string())?;
				drop(db);
				st.copying = Some(copy);
				continue;
			}
			let Some(table) = tables
				.iter()
				.find(|t| t.node == node && t.state != "done")
				.cloned()
			else {
				if let Some(c) = st.copying.take() {
					c.finish().await;
				}
				continue;
			};
			let name = format!("{}.{}", table.schema, table.table);
			let begun = copy_begun(&tables, &table.schema, &table.table);
			if !begun && !st.started.contains(&name) {
				let Some(copy) = st.copying.as_ref() else {
					continue;
				};
				let restarts = tables
					.iter()
					.filter(|t| t.schema == table.schema && t.table == table.table)
					.map(|t| t.restarts)
					.max()
					.unwrap_or(0);
				let start = self.copy_start(&table, restarts, copy.snapshot_lsn);
				return Ok(Some((vec![start], BatchKind::Copy, Next::CopyStart(name))));
			}
			let Some(copy) = st.copying.as_mut() else {
				continue;
			};
			// The copy age limit: a snapshot held for hours holds back the node's vacuum. On a node no chunk
			// moves to or from (a project not split) it is let go and a new one taken, each table going on
			// after its last key; its log is still read from the first snapshot. A split project waits for the
			// per-chunk rule, since a move between two snapshots changes what "after the last key" holds.
			if !shape.is_split() && copy.taken.elapsed() > copy_snapshot_max() {
				tracing::info!(connector = %self.cfg.id, node = %node, "the first copy's snapshot is let go after its age limit; a new one is taken");
				if let Some(c) = st.copying.take() {
					c.finish().await;
				}
				continue;
			}
			// The key changed under the copy (its replica identity): the rows sent so far are told by another
			// key, so the table starts over from nothing with a new copy_start, on every node.
			if copy.key_changed(&table).await? {
				tracing::warn!(connector = %self.cfg.id, table = %name, "the table's key changed during the first copy: copied again from nothing");
				st.started.remove(&name);
				// A new snapshot, after the change: the table's first snapshot is that one.
				if let Some(c) = st.copying.take() {
					c.finish().await;
				}
				let db = self.db.lock().await;
				positions::copy_restart(&db, &self.cfg.id, &table.schema, &table.table)
					.await
					.map_err(|e| e.to_string())?;
				continue;
			}
			let (events, last_key) = copy.page(&table).await?;
			// Rewritten since the snapshot: this page may be empty or short for it. The snapshot is
			// dropped and the node's copy goes on at a new one after the table's last key, its log still
			// read from the first snapshot (repeats, never a gap).
			if copy.rewritten(&table).await? {
				tracing::warn!(connector = %self.cfg.id, node = %node, table = %format!("{}.{}", table.schema, table.table), "rewritten during the first copy: copied again from its first row at a new snapshot");
				if let Some(c) = st.copying.take() {
					c.finish().await;
				}
				let db = self.db.lock().await;
				positions::copy_from_first_row(&db, &self.cfg.id, &table)
					.await
					.map_err(|e| e.to_string())?;
				continue;
			}
			let rows = events.len() as i64;
			let events: Vec<Event> = events
				.into_iter()
				.map(|e| if self.cfg.keys_only { e.keys_only() } else { e })
				.collect();
			if events.is_empty() {
				// An empty page ends the table with nothing to deliver.
				let db = self.db.lock().await;
				positions::copy_progress(&db, &self.cfg.id, &table, "done", None, 0)
					.await
					.map_err(|e| e.to_string())?;
				continue;
			}
			return Ok(Some((
				events,
				BatchKind::Copy,
				Next::Copy {
					table: Box::new(table),
					last_key,
					rows,
				},
			)));
		}
	}

	/// Every node copied: each node's place is just before its snapshot's changes (copy_end_positions).
	async fn finish_copy(&self, st: &mut State, tables: &[CopyTable]) -> Result<(), String> {
		if let Some(c) = st.copying.take() {
			c.finish().await;
		}
		st.copied_at = copied_since(tables);
		// A node already streaming (a table added to a live stream) keeps its place: its new tables'
		// snapshots are newer than it, so their changes follow on from there. On a live connector a node
		// with no place yet (it joined meanwhile) reads its log from the start, as it would have.
		let streaming = st.positions.keys().any(|k| !k.starts_with('~'));
		for (node, at) in copy_end_positions(tables) {
			st.positions
				.entry(node)
				.or_insert(if streaming { Position::ZERO } else { at });
		}
		let list: Vec<(String, Position)> =
			st.positions.iter().map(|(k, v)| (k.clone(), *v)).collect();
		let mut db = self.db.lock().await;
		positions::save_connector_positions(&mut db, &self.cfg.id, &list)
			.await
			.map_err(|e| e.to_string())?;
		positions::set_state(&db, &self.cfg.id, "live", None)
			.await
			.map_err(|e| e.to_string())?;
		st.phase = Phase::Live;
		Ok(())
	}

	/// Changes from the stored log, merged over the nodes.
	async fn log_batch(
		&self,
		st: &mut State,
		max: usize,
	) -> Result<Option<(Vec<Event>, BatchKind, Next)>, String> {
		// Another Postgres is given each source transaction whole, up to `READ_BYTES`, whatever `max` says.
		let whole = self.cfg.kind == "cluster";
		let logs = self.pipeline.logs().await;
		let mut next = st.positions.clone();
		let mut heads: BTreeMap<String, VecDeque<Event>> = BTreeMap::new();
		// The nodes whose log has more than was read: once theirs are used up, which node is next is not known.
		let mut more: HashSet<&String> = HashSet::new();
		for (node, log) in &logs {
			let at = *next.entry(node.clone()).or_insert(Position::ZERO);
			let read = if whole {
				log.read_transactions(at, max).await
			} else {
				log.read_after(at, max).await.map(|events| (events, None))
			};
			match read {
				Ok((events, waits)) => {
					let mut next_unread = self.next_unread.lock().expect("the next unread");
					match events.first().map(commit_micros).or(waits) {
						Some(at) => next_unread.insert(node.clone(), at),
						None => next_unread.remove(node),
					};
					drop(next_unread);
					let last = events.last().and_then(Event::position);
					if last.is_some_and(|l| l < log.last_appended()) {
						more.insert(node);
					}
					heads.insert(node.clone(), events.into());
				}
				Err(LogError::Gap(floor)) => {
					let why = format!(
						"node {node}: this connector stopped at {at}, and the changes before {floor} are no longer kept; it needs a new first copy"
					);
					let db = self.db.lock().await;
					positions::set_state(&db, &self.cfg.id, "gap", Some(&why))
						.await
						.map_err(|e| e.to_string())?;
					st.phase = Phase::Gap(why);
					return Ok(None);
				}
				Err(e) => return Err(e.to_string()),
			}
		}
		let mut out = Vec::new();
		let mut room = READ_BYTES;
		let mut blocked: HashSet<String> = HashSet::new();
		// The node whose transaction is being taken, while there is more of it.
		let mut inside: Option<String> = None;
		loop {
			let node = if let Some(node) = inside.take().filter(|n| !blocked.contains(n)) {
				node
			} else {
				if out.len() >= max || room == 0 || more.iter().any(|n| heads[*n].is_empty()) {
					break;
				}
				let pick = heads
					.iter()
					.filter(|(n, q)| !q.is_empty() && !blocked.contains(*n))
					.min_by_key(|(_, q)| q.front().map(commit_micros).unwrap_or(i64::MAX));
				let Some((node, queue)) = pick else {
					break;
				};
				// One that does not fit any more begins the next batch.
				if whole && !out.is_empty() && first_weight(queue) > room {
					break;
				}
				node.clone()
			};
			let Some(event) = heads.get_mut(&node).and_then(VecDeque::pop_front) else {
				continue;
			};
			if whole
				&& heads[&node]
					.front()
					.is_some_and(|following| following.with(&event))
			{
				inside = Some(node.clone());
			}
			let Some(position) = event.position() else {
				continue;
			};
			if event.op == Op::Marker {
				let (Some(marker), Some(key)) = (event.marker.as_ref(), move_key(&event)) else {
					next.insert(node.clone(), position);
					continue;
				};
				if marker.to == node {
					// The old node's marker may be behind this connector's start (it started from
					// now during the move): the move's markers both came before it, and the old
					// node's next change here is newer than this marker, so nothing older is left.
					let before_start = next
						.get(SINCE_KEY)
						.is_some_and(|p| (marker.epoch.max(0) as u64) <= p.lsn)
						&& heads
							.get(&marker.from)
							.and_then(|q| q.front())
							.is_some_and(|e| commit_micros(e) > commit_micros(&event));
					if next.get(&key).is_some_and(|p| p.seq == 1) || before_start {
						next.insert(key, Position::new(0, 0));
						next.insert(node.clone(), position);
						st.held = None;
					} else {
						if st.held.as_ref().is_none_or(|(_, n)| *n != node) {
							st.held = Some((
								Instant::now(),
								format!(
									"node {node} waits for node {} to pass the move of chunk {}",
									marker.from, marker.chunk
								),
							));
						}
						// Wait for the old node's marker; nothing after it on this node goes first.
						if let Some(queue) = heads.get_mut(&node) {
							queue.push_front(event);
						}
						blocked.insert(node.clone());
					}
				} else if marker.from == node {
					next.insert(key, Position::new(0, 1));
					next.insert(node.clone(), position);
					// The new node may go on now.
					blocked.remove(&marker.to);
				} else {
					// Read on a node that is neither end of the move: not this node's to pass.
					next.insert(node.clone(), position);
				}
				continue;
			}
			next.insert(node.clone(), position);
			if !in_copy(&st.copied_at, &node, &event, position)
				&& wanted(&self.cfg, &self.pipeline, &event)
			{
				let mut event = if self.cfg.keys_only {
					event.keys_only()
				} else {
					event
				};
				// The log's own.
				event.more = false;
				room = room.saturating_sub(event.weight());
				out.push(event);
			}
		}
		if blocked.is_empty() {
			st.held = None;
		}
		if out.is_empty() {
			if next != st.positions {
				// Only skipped changes and markers: their places move without a delivery.
				self.save_positions(&next).await?;
				st.positions = next;
			}
			return Ok(None);
		}
		Ok(Some((out, BatchKind::Log, Next::Log(next))))
	}

	async fn save_positions(&self, positions: &BTreeMap<String, Position>) -> Result<(), String> {
		let list: Vec<(String, Position)> =
			positions.iter().map(|(k, v)| (k.clone(), *v)).collect();
		let mut db = self.db.lock().await;
		positions::save_connector_positions(&mut db, &self.cfg.id, &list)
			.await
			.map_err(|e| e.to_string())
	}

	/// Delivered: the places move past the batch (saved first).
	pub async fn ack(&self, batch_id: &str) -> Result<bool, String> {
		let mut st = self.state.lock().await;
		let Some(o) = st.outstanding.take_if(|o| o.batch.id() == batch_id) else {
			return Ok(false);
		};
		self.turns.give_back(&self.cfg.id);
		match o.next {
			Next::CopyStart(name) => {
				st.started.insert(name);
			}
			Next::Log(next) => {
				if let Err(e) = self.save_positions(&next).await {
					st.outstanding = Some(Outstanding {
						batch: o.batch,
						next: Next::Log(next),
					});
					return Err(e);
				}
				st.positions = next;
			}
			Next::Copy {
				table,
				last_key,
				rows,
			} => {
				let db = self.db.lock().await;
				let state = if last_key.is_some() {
					"copying"
				} else {
					"done"
				};
				positions::copy_progress(&db, &self.cfg.id, &table, state, last_key.as_ref(), rows)
					.await
					.map_err(|e| e.to_string())?;
			}
		}
		Ok(true)
	}

	/// Some of the outstanding batch's events set aside, then the batch acknowledged.
	pub async fn set_aside(
		&self,
		batch_id: &str,
		ids: &[String],
		error: &str,
	) -> Result<bool, String> {
		if self.cfg.set_aside_after.is_none() {
			return Err(
				"this connector does not set rows aside; it waits until they are taken".into(),
			);
		}
		let events: Vec<Event> = {
			let st = self.state.lock().await;
			let Some(o) = st.outstanding.as_ref().filter(|o| o.batch.id() == batch_id) else {
				return Ok(false);
			};
			let named = |events: &[Event]| -> Vec<Event> {
				let some = events.iter().filter(|e| ids.contains(&e.id));
				some.cloned().collect()
			};
			match &o.batch {
				Given::Memory(batch) => named(&batch.events),
				Given::Disk(kept) => {
					let _one = self.turns.making(From::Near).await;
					let text = tokio::fs::read(&kept.path)
						.await
						.map_err(|e| format!("reading the batch back: {e}"))?;
					let batch: Batch = serde_json::from_slice(&text).map_err(|e| e.to_string())?;
					drop(text);
					let mut events = batch.events;
					events.retain(|e| ids.contains(&e.id));
					events
				}
			}
		};
		{
			let mut db = self.db.lock().await;
			positions::set_aside(&mut db, &self.cfg.id, &events, error)
				.await
				.map_err(|e| e.to_string())?;
		}
		self.ack(batch_id).await
	}

	pub async fn child_status(&self, status: ChildStatus) -> Result<(), String> {
		let mut st = self.state.lock().await;
		// It has let its batch go, and asks for it again.
		if status.state != ChildState::Live {
			self.turns.give_back(&self.cfg.id);
		}
		if st.child.state != status.state {
			st.child_since = Instant::now();
		}
		st.child = status.clone();
		if matches!(st.phase, Phase::Live) {
			let label = match status.state {
				ChildState::Live => "live",
				ChildState::Retrying => "retrying",
				ChildState::Waiting => "waiting",
				ChildState::Stopped => "stopped",
			};
			let db = self.db.lock().await;
			positions::set_state(&db, &self.cfg.id, label, status.detail.as_deref())
				.await
				.map_err(|e| e.to_string())?;
		}
		Ok(())
	}

	/// Find how old the oldest stored change is that this connector has not delivered, for the status. Its own clock
	/// (`run.rs`), since it lists object storage. What cannot be found leaves the last answer.
	pub async fn look_stored(&self) {
		match self.oldest_stored().await {
			Ok(oldest) => self.stored.lock().expect("the stored").oldest = oldest,
			Err(e) => {
				tracing::warn!(connector = %self.cfg.id, error = %e, "how old its oldest undelivered change is")
			}
		}
	}

	async fn oldest_stored(&self) -> Result<Option<Option<i64>>, String> {
		if !self.pipeline.is_opened() {
			return Ok(None);
		}
		let loaded = {
			let st = self.state.lock().await;
			match (&st.phase, st.loaded) {
				(Phase::Live, true) => Some(st.positions.clone()),
				// A first copy's changes are kept; one in a gap says so.
				(_, true) => return Ok(None),
				(_, false) => None,
			}
		};
		let positions = match loaded {
			Some(p) => p,
			// A paused one asks for nothing, so its places are not read (`load`) after the core starts.
			None => {
				let db = self.db.lock().await;
				let saved: BTreeMap<String, Position> =
					positions::connector_positions(&db, &self.cfg.id)
						.await
						.map_err(|e| e.to_string())?
						.into_iter()
						.collect();
				let copies = positions::copy_tables(&db, &self.cfg.id)
					.await
					.map_err(|e| e.to_string())?;
				if saved.get(EPOCH_KEY).map_or(0, |p| p.seq) != self.cfg.copy_epoch
					|| !saved.keys().any(|k| !k.starts_with('~'))
					|| copies.iter().any(|t| t.state != "done")
				{
					return Ok(None);
				}
				saved
			}
		};
		let mut oldest: Option<i64> = None;
		for (node, log) in self.pipeline.logs().await {
			let at = positions.get(&node).copied().unwrap_or(Position::ZERO);
			let known = self
				.stored
				.lock()
				.expect("the stored")
				.segments
				.get(&node)
				.copied()
				.filter(|(from, last, _)| *from <= at && at < *last);
			let gone = at < log.floor().await;
			let next = match known {
				Some((_, last, stored)) if !gone => Ok(Some((last, stored))),
				_ => log.next_stored(at).await,
			};
			let stored = match next {
				Ok(None) => continue,
				Ok(Some((last, stored))) => {
					let mut found = self.stored.lock().expect("the stored");
					found.segments.insert(node.clone(), (at, last, stored));
					// Without a time retention keeps it.
					match stored {
						Some(t) => t,
						None => continue,
					}
				}
				Err(LogError::Gap(_)) => 0,
				Err(e) => return Err(e.to_string()),
			};
			oldest = Some(oldest.map_or(stored, |o| o.min(stored)));
		}
		// A node not open yet may hold older ones: nothing found is not nothing there.
		if oldest.is_none() && !self.pipeline.unopened.read().await.is_empty() {
			return Ok(None);
		}
		Ok(Some(oldest))
	}

	/// Never reads object storage and never waits out a delivery: a state held longer than STATUS_WAIT
	/// (a batch read from object storage, a page of a copy) tells the status last given.
	pub async fn status(&self) -> ConnectorStatus {
		let Ok(st) = tokio::time::timeout(STATUS_WAIT, self.state.lock()).await else {
			if let Some(last) = self.last_status.lock().expect("the last status").clone() {
				return last;
			}
			return ConnectorStatus {
				id: self.cfg.id.clone(),
				state: "starting".into(),
				detail: Some("its first batch is being read".into()),
				..Default::default()
			};
		};
		let held = st
			.held
			.as_ref()
			.filter(|(since, _)| since.elapsed() > MARKER_WAIT_SHOWN)
			.map(|(_, why)| why.clone());
		let copy_wait = st
			.copy_wait
			.as_ref()
			.filter(|(since, _)| since.elapsed() > COPY_WAIT_SHOWN)
			.map(|(_, why)| why.clone());
		let (state, detail) =
			shown_state(&st.phase, st.copy_error.clone(), copy_wait, held, &st.child);
		let positions = st.positions.clone();
		let attempts = st.child.attempts;
		drop(st);
		let mut oldest: Option<i64> = None;
		for (node, log) in self.pipeline.logs().await {
			let at = positions.get(&node).copied().unwrap_or(Position::ZERO);
			if at >= log.last_appended() {
				continue;
			}
			let known = self
				.next_unread
				.lock()
				.expect("the next unread")
				.get(&node)
				.copied();
			let t = match known {
				Some(t) => Some(t),
				None => log
					.read_after_held(at, 1)
					.await
					.and_then(|n| n.first().map(commit_micros)),
			};
			if let Some(t) = t {
				oldest = Some(oldest.map_or(t, |o| o.min(t)));
			}
		}
		let set_aside = {
			let db = self.db.lock().await;
			positions::set_aside_count(&db, &self.cfg.id)
				.await
				.unwrap_or(0)
		};
		let copied_rows = {
			let db = self.db.lock().await;
			positions::copied_rows(&db, &self.cfg.id).await.unwrap_or(0)
		};
		let oldest_stored = self.stored.lock().expect("the stored").oldest;
		let status = ConnectorStatus {
			id: self.cfg.id.clone(),
			state,
			detail,
			delay_ms: oldest.map(|t| ((now_micros() - t).max(0) / 1000) as u64),
			set_aside,
			attempts,
			copied_rows,
			oldest_stored_ms: oldest_stored
				.map(|t| t.map_or(0, |t| ((now_micros() - t) / 1000).max(1) as u64)),
		};
		*self.last_status.lock().expect("the last status") = Some(status.clone());
		status
	}
}

/// What the transaction at the head of a node's changes weighs.
fn first_weight(queue: &VecDeque<Event>) -> usize {
	let Some(first) = queue.front() else {
		return 0;
	};
	let rest = queue.iter().skip(1).take_while(|e| e.with(first));
	first.weight() + rest.map(Event::weight).sum::<usize>()
}

/// Whether a connector takes a first copy: made with one, or asked for one by Copy again (`copy_epoch` above
/// 0) whatever it was made with, on a project source (an outside source's copy is in its own log).
fn copies_rows(copy: CopyMode, copy_epoch: u32, project_source: bool) -> bool {
	project_source && (copy == CopyMode::Initial || copy_epoch > 0)
}

/// Whether a table's counts (`table_added`, `table_remade`) against the ones it was copied at ask for a new
/// copy of it: made again, for every connector; added again, for one that copies; never for a new connector or a
/// new copy epoch, whose own copy takes it (the counts are only saved).
fn copy_counted_again(
	now: (u32, u32),
	copied_at: (u32, u32),
	fresh: bool,
	copies_rows: bool,
) -> bool {
	!fresh && (now.1 > copied_at.1 || (now.0 > copied_at.0 && copies_rows))
}

/// The tables a node's first copy takes: every listed one on the home, the sharded ones on a data node.
fn copy_list(tables: &[String], shape: &Shape, node: &str) -> Vec<(String, String)> {
	let home = shape
		.members
		.iter()
		.find(|m| m.name == node)
		.is_none_or(|m| m.home);
	tables
		.iter()
		.filter_map(|t| {
			t.split_once('.')
				.map(|(s, n)| (s.to_string(), n.to_string()))
		})
		.filter(|(s, n)| home || shape.is_sharded(s, n))
		.collect()
}

/// A node whose listed tables are not all planned for this connector's first copy (a table added to the
/// stream, a node new to it): copied for those tables at a new snapshot.
/// `streaming`: the connector already streams, so only a table no node has a row for counts (a node that
/// joined later was sent its moved rows by the stream); before, a node with any table unplanned does.
fn unplanned_node<'a>(
	nodes: impl Iterator<Item = &'a String>,
	planned: &[CopyTable],
	tables: &[String],
	shape: &Shape,
	streaming: bool,
) -> Option<String> {
	nodes
		.into_iter()
		.find(|n| {
			copy_list(tables, shape, n).iter().any(|(s, t)| {
				!planned
					.iter()
					.any(|c| (streaming || &c.node == *n) && &c.schema == s && &c.table == t)
			})
		})
		.cloned()
}

/// Where each node's stream starts once its first copy is done: just before its OLDEST table snapshot's changes,
/// so a table copied from an earlier snapshot (a table list changed, a restart) gets every change after its own
/// A table copied from a later one is sent some changes again: repeats, never a gap.
/// Whether any row of a table's copy was delivered on any node (a page acked: a last key, rows, or done).
/// Until then a `copy_start` may go (again: a page delivered and not acked leaves no last key, so the copy
/// starts over from its first row after it); after, never, or a receiver would clear rows it keeps.
fn copy_begun(tables: &[CopyTable], schema: &str, table: &str) -> bool {
	tables.iter().any(|t| {
		t.schema == schema
			&& t.table == table
			&& (t.state == "done" || t.last_key.is_some() || t.rows > 0)
	})
}

/// A log change the table's copy on that node already holds: committed before the copy's first snapshot.
fn in_copy(
	copied_at: &HashMap<(String, String), u64>,
	node: &str,
	e: &Event,
	position: Position,
) -> bool {
	copied_at
		.get(&(node.to_string(), format!("{}.{}", e.schema, e.table)))
		.is_some_and(|first| position.lsn < *first)
}

/// Each (node, `schema.table`) of a copy and its first snapshot's LSN.
fn copied_since(tables: &[CopyTable]) -> HashMap<(String, String), u64> {
	tables
		.iter()
		.map(|t| {
			(
				(t.node.clone(), format!("{}.{}", t.schema, t.table)),
				t.snapshot_lsn,
			)
		})
		.collect()
}

fn copy_end_positions(tables: &[CopyTable]) -> BTreeMap<String, Position> {
	let mut ends: BTreeMap<String, Position> = BTreeMap::new();
	for t in tables {
		let at = Position::new(t.snapshot_lsn.saturating_sub(1), u32::MAX);
		ends.entry(t.node.clone())
			.and_modify(|e| *e = (*e).min(at))
			.or_insert(at);
	}
	ends
}

/// The state and detail a connector shows. In its first copy, the copy's own error or wait first; then what its
/// child says when it cannot deliver (a refused role, credentials not written yet): never "copying" while the
/// child takes no page.
fn shown_state(
	phase: &Phase,
	copy_error: Option<String>,
	copy_wait: Option<String>,
	held: Option<String>,
	child: &ChildStatus,
) -> (String, Option<String>) {
	let childs = || match child.state {
		ChildState::Live => ("live".to_string(), None),
		ChildState::Retrying => ("retrying".to_string(), child.detail.clone()),
		ChildState::Waiting => ("waiting".to_string(), child.detail.clone()),
		ChildState::Stopped => ("stopped".to_string(), child.detail.clone()),
	};
	match phase {
		// Looked at again all the same: the row may be made smaller.
		Phase::Copying if copy_error.as_deref().is_some_and(limit::is_too_large) => {
			("stopped".to_string(), copy_error)
		}
		Phase::Copying if copy_error.is_some() => ("retrying".to_string(), copy_error),
		Phase::Copying if child.state != ChildState::Live => childs(),
		Phase::Copying => match copy_wait {
			Some(why) => ("waiting".to_string(), Some(why)),
			None => ("copying".to_string(), None),
		},
		Phase::Gap(why) => ("gap".to_string(), Some(why.clone())),
		Phase::Live if held.is_some() => ("waiting".to_string(), held),
		Phase::Live => childs(),
	}
}

#[cfg(test)]
mod tests {

	// A connector refused by its role during its first copy showed "copying"
	// with no detail, so nobody could see why nothing arrived.
	#[test]
	fn a_copy_shows_why_its_child_cannot_deliver() {
		use super::{Phase, shown_state};
		use crate::api_types::{ChildState, ChildStatus};
		let child = |state, detail: Option<&str>| ChildStatus {
			state,
			detail: detail.map(String::from),
			attempts: 4,
		};
		let refused = child(
			ChildState::Retrying,
			Some("assuming role: 403 Forbidden: AccessDenied"),
		);
		assert_eq!(
			shown_state(&Phase::Copying, None, None, None, &refused),
			(
				"retrying".to_string(),
				Some("assuming role: 403 Forbidden: AccessDenied".to_string())
			)
		);
		let waiting = child(
			ChildState::Waiting,
			Some("waiting for credentials: not written yet"),
		);
		assert_eq!(
			shown_state(
				&Phase::Copying,
				None,
				Some("the table is not published".into()),
				None,
				&waiting
			)
			.0,
			"waiting"
		);
		assert_eq!(
			shown_state(&Phase::Copying, None, None, None, &waiting)
				.1
				.as_deref(),
			Some("waiting for credentials: not written yet")
		);
		let live = child(ChildState::Live, None);
		assert_eq!(
			shown_state(&Phase::Copying, None, None, None, &live),
			("copying".to_string(), None)
		);
		assert_eq!(
			shown_state(
				&Phase::Copying,
				None,
				Some("the table is not published".into()),
				None,
				&live
			),
			(
				"waiting".to_string(),
				Some("the table is not published".to_string())
			)
		);
		assert_eq!(
			shown_state(
				&Phase::Copying,
				Some("reading the table".into()),
				None,
				None,
				&refused
			),
			(
				"retrying".to_string(),
				Some("reading the table".to_string())
			),
			"the copy's own error first"
		);
		assert_eq!(
			shown_state(&Phase::Live, None, None, None, &refused).0,
			"retrying"
		);
		assert_eq!(
			shown_state(&Phase::Live, None, None, Some("held".into()), &live).0,
			"waiting"
		);
	}
	use crate::cluster::{Member, Shape};

	fn member(id: i32, name: &str, home: bool) -> Member {
		Member {
			id,
			name: name.into(),
			host: "h".into(),
			port: 5432,
			dbname: "d".into(),
			home,
		}
	}

	fn table(node: &str, name: &str, snapshot_lsn: u64) -> crate::positions::CopyTable {
		crate::positions::CopyTable {
			node: node.into(),
			schema: "public".into(),
			table: name.into(),
			snapshot_lsn,
			state: "done".into(),
			last_key: None,
			rows: 0,
			restarts: 0,
		}
	}

	// Copy again on a connector made from now is a first copy, never from now again.
	#[test]
	fn copy_again_copies_whatever_the_connector_was_made_with() {
		use crate::api_types::CopyMode;
		assert!(super::copies_rows(CopyMode::Initial, 0, true));
		assert!(
			!super::copies_rows(CopyMode::None, 0, true),
			"made from now"
		);
		assert!(super::copies_rows(CopyMode::None, 1, true), "Copy again");
		assert!(
			!super::copies_rows(CopyMode::Initial, 1, false),
			"an outside source"
		);
	}

	// copy_start: again only while no page of the table was acked on any node.
	#[test]
	fn copy_start_goes_only_before_any_row_was_acked() {
		let pending = |node: &str| crate::positions::CopyTable {
			state: "pending".into(),
			..table(node, "items", 0x10)
		};
		let planned = vec![pending("home"), pending("n2")];
		assert!(
			!super::copy_begun(&planned, "public", "items"),
			"nothing acked: a page sent and lost included"
		);
		let mut acked = planned.clone();
		acked[0].last_key = Some(serde_json::json!({ "id": 7 }));
		acked[0].rows = 1000;
		assert!(
			super::copy_begun(&acked, "public", "items"),
			"one node's page acked"
		);
		let mut rewritten = acked.clone();
		rewritten[0].last_key = None;
		assert!(
			super::copy_begun(&rewritten, "public", "items"),
			"copied again from its first row after a rewrite"
		);
		let mut empty = planned.clone();
		empty[1].state = "done".into();
		assert!(
			super::copy_begun(&empty, "public", "items"),
			"an empty table done on one node"
		);
		assert!(
			!super::copy_begun(&acked, "public", "orders"),
			"another table"
		);
	}

	// A table made again while the connector was behind: the old table's changes before the new copy's
	// first snapshot are not sent (they would come back as rows nothing deletes); from it on they are.
	#[test]
	fn a_change_the_copy_holds_is_not_sent() {
		let copies = vec![table("home", "items", 0x3000), table("n2", "items", 0x5000)];
		let at = super::copied_since(&copies);
		let event = |table: &str| crate::event::Event {
			schema: "public".into(),
			table: table.into(),
			..serde_json::from_value(serde_json::json!({
				"id": "x", "node": "home", "lsn": "0/1", "seq": 0, "commit_time": "",
				"schema": "", "table": "", "op": "insert", "source": "project"
			}))
			.unwrap()
		};
		let p = |lsn| crate::event::Position::new(lsn, 0);
		assert!(super::in_copy(&at, "home", &event("items"), p(0x2FFF)));
		assert!(
			!super::in_copy(&at, "home", &event("items"), p(0x3000)),
			"at the snapshot: after it"
		);
		assert!(
			super::in_copy(&at, "n2", &event("items"), p(0x4000)),
			"each node its own snapshot"
		);
		assert!(
			!super::in_copy(&at, "home", &event("orders"), p(0x10)),
			"a table not copied"
		);
		assert!(
			!super::in_copy(&at, "n3", &event("items"), p(0x10)),
			"a node not copied"
		);
	}

	// 516's contract: a table made again is copied for every connector, one added again only for one that
	// copies; a new connector or copy epoch saves the counts and copies as it would.
	#[test]
	fn the_table_counts_ask_for_a_copy_of_that_table() {
		use super::copy_counted_again as again;
		assert!(
			again((0, 1), (0, 0), false, false),
			"made again, a from-now connector too"
		);
		assert!(
			again((2, 0), (1, 0), false, true),
			"taken off and put back, a copying connector"
		);
		assert!(
			!again((2, 0), (1, 0), false, false),
			"added again, from now: the count is only saved"
		);
		assert!(
			!again((2, 1), (0, 0), true, true),
			"a new connector, or a new copy epoch"
		);
		assert!(!again((1, 1), (1, 1), false, true), "nothing new");
	}

	// A table added to a live stream is planned on every node that holds it; a node whose
	// tables are all planned is not.
	#[test]
	fn a_table_added_to_the_stream_is_planned() {
		let shape = Shape {
			members: vec![member(1, "home", true), member(2, "n2", false)],
			sharded: [("public".to_string(), "orders".to_string())]
				.into_iter()
				.collect(),
			..Shape::default()
		};
		let listed = vec!["public.orders".to_string(), "public.items".to_string()];
		let nodes = ["home".to_string(), "n2".to_string()];
		let planned = vec![table("home", "orders", 100), table("n2", "orders", 100)];
		for streaming in [false, true] {
			assert_eq!(
				super::unplanned_node(nodes.iter(), &planned, &listed, &shape, streaming),
				Some("home".into()),
				"items has no row on any node"
			);
		}
		let planned = vec![
			table("home", "orders", 100),
			table("home", "items", 300),
			table("n2", "orders", 100),
		];
		assert_eq!(
			super::unplanned_node(nodes.iter(), &planned, &listed, &shape, false),
			None,
			"items is not on n2"
		);
		// A data node that joined a live stream later (n3, no rows): no copy, its moved rows came by the stream.
		let shape3 = Shape {
			members: vec![
				member(1, "home", true),
				member(2, "n2", false),
				member(3, "n3", false),
			],
			..shape.clone()
		};
		let nodes3 = ["home".to_string(), "n2".to_string(), "n3".to_string()];
		assert_eq!(
			super::unplanned_node(nodes3.iter(), &planned, &listed, &shape3, true),
			None,
			"a node new to a live stream"
		);
		assert_eq!(
			super::unplanned_node(nodes3.iter(), &planned, &listed, &shape3, false),
			Some("n3".into()),
			"a first copy plans every node"
		);
		assert_eq!(
			super::copy_list(&listed, &shape, "n2"),
			vec![("public".to_string(), "orders".to_string())]
		);
	}

	// Table a copied from S1, a table b added later and copied from S2 > S1 after a restart.
	// The node's stream must start before S1, or a's changes between S1 and S2 are never sent.
	#[test]
	fn a_node_streams_from_its_oldest_copy_snapshot() {
		let ends = super::copy_end_positions(&[table("home", "a", 100), table("home", "b", 200)]);
		assert_eq!(ends["home"], crate::event::Position::new(99, u32::MAX));
		let ends = super::copy_end_positions(&[table("home", "b", 200), table("home", "a", 100)]);
		assert_eq!(ends["home"], crate::event::Position::new(99, u32::MAX));
	}

	#[test]
	fn the_first_copy_waits_for_the_home_and_every_data_node() {
		assert_eq!(super::expected_nodes(&Shape::default()), vec!["home"]);
		let shape = Shape {
			members: vec![
				member(1, "n1", true),
				member(2, "n2", false),
				member(3, "n3", false),
			],
			..Shape::default()
		};
		assert_eq!(super::expected_nodes(&shape), vec!["home", "n2", "n3"]);
	}
}
