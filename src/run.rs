//! The core, put together: the home database, the stored logs, a reader per node, the outside
//! sources, the connectors' API, and the clocks (seal and ship every second, retention every hour,
//! the Lepis catalog every 30 s). On SIGTERM the readers stop and the logs ship what they hold.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::sync::{Mutex, RwLock, watch};

use crate::api::{self, Api};
use crate::api_types::SourceConfig;
use crate::cluster::{self, Shape};
use crate::config::{CoreConfig, Database};
use crate::event::Position;
use crate::lease::Lease;
use crate::limit;
use crate::log::{NodeLog, SEAL_EVERY, Store};
use crate::positions;
use crate::reader::{self, Health, NodeReader};
use crate::restarts::{self, Restarts};
use crate::s3::S3;
use crate::serve::{Connector, Pipeline};
use crate::source::{self, SourceFeed, SourceSlot};
use crate::status::Board;
use crate::turns::Turns;

/// The home node's name in every log, whether or not the project is split.
pub const HOME: &str = "home";
/// How often the core looks whether its connection to the home still stands.
const LOOK_AT_HOME: Duration = Duration::from_secs(1);
const CATALOG_EVERY: Duration = Duration::from_secs(30);
/// How soon after a reader asks (`NodeReader::catalog_now`) the catalog is read again: often enough to find a
/// readdressed node in seconds, never a read per failed connection.
const CATALOG_SOONEST: Duration = Duration::from_secs(2);
/// How soon a node that would not open is asked again: doubled at each refusal up to the catalog's own
/// clock, so a node down for hours is asked (and warned about) no more often than the catalog is read.
const NODE_RETRY: Duration = Duration::from_secs(2);

fn next_retry(unopened: bool, retry: Duration) -> Duration {
	if unopened {
		(retry * 2).min(CATALOG_EVERY)
	} else {
		NODE_RETRY
	}
}
const RETAIN_EVERY: Duration = Duration::from_secs(3600);
/// How often retention looks for a log that is due: one just opened is taken within this.
const RETAIN_LOOK: Duration = Duration::from_secs(5);
/// How often each destination's oldest stored change is looked for (`Connector::look_stored`): the status is read
/// once a minute.
const STORED_LOOK: Duration = Duration::from_secs(30);
/// Well inside `cluster::HOLD_FOR_SECS`.
const HOLD_EVERY: Duration = Duration::from_secs(30);

/// What a log holds at most when only the slot is known: `confirmed_flush_lsn` is an END lsn, and the
/// next transaction's commit record may start exactly there, so everything AT it is still to come.
fn before_lsn(confirmed: u64) -> Position {
	if confirmed == 0 {
		Position::ZERO
	} else {
		Position::new(confirmed - 1, u32::MAX)
	}
}

/// Every node of a project, by its log name, and how to reach it.
fn nodes(shape: &Shape, home: &Database) -> BTreeMap<String, (Database, bool)> {
	let mut out = BTreeMap::new();
	out.insert(HOME.to_string(), (home.clone(), true));
	for m in shape.members.iter().filter(|m| !m.home) {
		out.insert(m.name.clone(), (home.at(&m.host, m.port, &m.dbname), false));
	}
	out
}

struct Ctx {
	cfg: CoreConfig,
	store: Arc<Store>,
	db: Arc<Mutex<tokio_postgres::Client>>,
	shape: watch::Receiver<Shape>,
	stop: watch::Receiver<bool>,
	catalog_now: Arc<tokio::sync::Notify>,
}

impl Ctx {
	/// A node no longer in the catalog whose stored changes a connector may still need: its log is
	/// opened, read only, with no reader (Lepis removed it only once its slot confirmed everything,
	/// so the stored log holds all of it).
	async fn add_retired_node(&self, pipeline: &Arc<Pipeline>, node: &str) -> Result<(), String> {
		if pipeline.logs.read().await.contains_key(node) {
			return Ok(());
		}
		let floor = {
			let db = self.db.lock().await;
			positions::floor(&db, &pipeline.id, node)
				.await
				.map_err(|e| reader::pg_error(&e))?
		};
		let log = NodeLog::open(self.store.clone(), &pipeline.id, node, floor, floor)
			.await
			.map_err(|e| e.to_string())?;
		let health = Health {
			state: "removed".into(),
			..Health::default()
		};
		pipeline.logs.write().await.insert(node.to_string(), log);
		pipeline
			.health
			.write()
			.await
			.insert(node.to_string(), Arc::new(StdMutex::new(health)));
		Ok(())
	}

	/// Open the logs of every node with stored changes that the catalog no longer lists.
	async fn add_retired_nodes(
		&self,
		pipeline: &Arc<Pipeline>,
		connectors: &[String],
		live: &BTreeMap<String, (Database, bool)>,
	) {
		let known = {
			let db = self.db.lock().await;
			positions::logged_nodes(&db, &pipeline.id, connectors).await
		};
		match known {
			Ok(nodes) => {
				for node in nodes
					.iter()
					.filter(|n| !live.contains_key(*n) && !n.starts_with("src:"))
				{
					if let Err(e) = self.add_retired_node(pipeline, node).await {
						tracing::warn!(pipeline = %pipeline.id, node = %node, error = %e, "opening a removed node's log");
					}
				}
			}
			Err(e) => {
				tracing::warn!(pipeline = %pipeline.id, error = %e, "reading the nodes with stored changes")
			}
		}
	}

	/// Open a node's log and start its reader, once; a node it cannot open yet is kept with why.
	async fn add_node(
		&self,
		pipeline: &Arc<Pipeline>,
		node: &str,
		database: Database,
		home: bool,
	) -> Result<(), String> {
		let r = self.open_node(pipeline, node, database, home).await;
		let mut unopened = pipeline.unopened.write().await;
		match &r {
			Ok(()) => {
				unopened.remove(node);
			}
			Err(why) => {
				unopened.insert(node.to_string(), why.clone());
			}
		}
		r
	}

	async fn open_node(
		&self,
		pipeline: &Arc<Pipeline>,
		node: &str,
		database: Database,
		home: bool,
	) -> Result<(), String> {
		if pipeline.logs.read().await.contains_key(node) {
			// Known: only its address may have moved (its reader reads the shape at each connection).
			pipeline
				.databases
				.write()
				.await
				.insert(node.to_string(), database);
			return Ok(());
		}
		let slot = reader::slot_name(&pipeline.id);
		let client = reader::connect(&database, "snout-pheme")
			.await
			.map_err(|e| reader::pg_error(&e))?;
		let held = reader::slot_confirmed(&client, &slot)
			.await
			.map_err(|e| reader::pg_error(&e))?;
		drop(client);
		let connectors: Vec<String> = self
			.cfg
			.config
			.pipelines
			.iter()
			.find(|p| p.id == pipeline.id)
			.map(|p| p.connectors.iter().map(|c| c.id.clone()).collect())
			.unwrap_or_default();
		let (floor, seen) = {
			let db = self.db.lock().await;
			let floor = positions::floor(&db, &pipeline.id, node)
				.await
				.map_err(|e| reader::pg_error(&e))?;
			let seen = positions::node_seen(&db, &pipeline.id, node, &connectors)
				.await
				.map_err(|e| reader::pg_error(&e));
			(floor, seen)
		};
		// No slot and no record: a stream that starts here. Turning streams off drops both and leaves the stored log,
		// which would stop the new stream as a lost slot. No connector has a place in it. A node with any record keeps
		// its log and its stop.
		if starts_here(held, seen)? {
			let gone = NodeLog::forget(&self.store, &pipeline.id, node)
				.await
				.map_err(|e| e.to_string())?;
			if gone > 0 {
				tracing::info!(pipeline = %pipeline.id, node, segments = gone,
					"a new stream: what an earlier one stored of this node is deleted");
			}
		}
		let confirmed = held.unwrap_or(0);
		let log = NodeLog::open_node(
			self.store.clone(),
			&pipeline.id,
			node,
			before_lsn(confirmed),
			floor,
		)
		.await
		.map_err(|e| e.to_string())?;
		let health = Arc::new(StdMutex::new(Health::default()));
		pipeline
			.logs
			.write()
			.await
			.insert(node.to_string(), log.clone());
		pipeline
			.databases
			.write()
			.await
			.insert(node.to_string(), database.clone());
		pipeline
			.health
			.write()
			.await
			.insert(node.to_string(), health.clone());
		let r = NodeReader {
			pipeline: pipeline.id.clone(),
			node: node.to_string(),
			home,
			database,
			log,
			shape: self.shape.clone(),
			health,
			tables: pipeline.tables.clone(),
			home_db: self.db.clone(),
			connectors,
			catalog_now: self.catalog_now.clone(),
			row_most: limit::core_row_most(),
			failed_over: std::sync::atomic::AtomicBool::new(false),
			chunks: Default::default(),
			primary_keys: Default::default(),
			own_tables: Default::default(),
		};
		tokio::spawn(r.run(self.stop.clone()));
		Ok(())
	}
}

/// Whether a node's stream starts here, so that what an earlier one stored of it may be deleted: it has no slot, and its
/// records were read and hold nothing of it. Records that could not be read say nothing, and nothing is deleted.
fn starts_here(slot: Option<u64>, seen: Result<(bool, bool), String>) -> Result<bool, String> {
	let (read, ours) = seen?;
	Ok(slot.is_none() && !read && !ours)
}

/// The home database, waited for: the login and its line in pg_hba.conf may come a moment after the core
/// does (the host writes them as it brings the services up, and again on a promoted copy), and a core that
/// exited on the first refusal would wait for the host's next repair to be started again.
async fn home_database(database: &Database) -> tokio_postgres::Client {
	let mut wait = Duration::from_secs(1);
	loop {
		match reader::connect(database, "snout-pheme").await {
			Ok(client) => return client,
			Err(e) => {
				tracing::warn!(error = %reader::pg_error(&e), retry_in_s = wait.as_secs(), "the home database");
				tokio::time::sleep(wait).await;
				wait = (wait * 2).min(Duration::from_secs(30));
			}
		}
	}
}

/// The home's connection, made again whenever it has ended: Postgres ends every one of them when it restarts, and when one of its
/// processes dies. Without it no place is saved any more, so no batch counts as delivered.
async fn keep_connected(db: Arc<Mutex<tokio_postgres::Client>>, database: Database) {
	let mut look = tokio::time::interval(LOOK_AT_HOME);
	loop {
		look.tick().await;
		if !db.lock().await.is_closed() {
			continue;
		}
		tracing::warn!("the connection to the project's database ended; it is made again");
		let made = home_database(&database).await;
		*db.lock().await = made;
		tracing::info!("connected to the project's database again");
	}
}

/// A log that waits for its credentials: how a core starts when its host gives them (the host writes them once it has made
/// the container), so said, not warned; the status says it, and a wait that lasts is for whoever watches the status.
fn waits_for_credentials(why: &str) -> bool {
	why.starts_with("waiting for credentials")
}

/// A source connector's log, opened as soon as it can be: without its credentials (the host writes them once
/// the pod runs) or its storage, the core keeps serving, the node shows waiting with why, and the source is told
/// to come back. Never an exit: a core that exited would wait for the host's next repair to be started again.
async fn open_source(
	pipeline: Arc<Pipeline>,
	store: Arc<Store>,
	db: Arc<Mutex<tokio_postgres::Client>>,
	connector: String,
	slot: SourceSlot,
) {
	let node = source::node_name(&connector);
	let mut wait = NODE_RETRY;
	loop {
		match open_source_log(&pipeline, &store, &db, &connector, &node).await {
			Ok(log) => {
				pipeline.unopened.write().await.remove(&node);
				pipeline
					.logs
					.write()
					.await
					.insert(node.clone(), log.clone());
				let feed = SourceFeed::new(&connector, log, db.clone());
				let _ = slot.set(feed.clone());
				pipeline
					.opened
					.store(true, std::sync::atomic::Ordering::Release);
				tokio::spawn(feed.run());
				tracing::info!(pipeline = %pipeline.id, connector = %connector, "a source's log is open");
				return;
			}
			Err(why) => {
				if waits_for_credentials(&why) {
					tracing::info!(pipeline = %pipeline.id, connector = %connector, why = %why, retry_in_s = wait.as_secs(), "a source's log waits");
				} else {
					tracing::warn!(pipeline = %pipeline.id, connector = %connector, error = %why, retry_in_s = wait.as_secs(), "opening a source's log");
				}
				pipeline.unopened.write().await.insert(node.clone(), why);
				tokio::time::sleep(wait).await;
				wait = (wait * 2).min(Duration::from_secs(30));
			}
		}
	}
}

async fn open_source_log(
	pipeline: &Pipeline,
	store: &Arc<Store>,
	db: &Mutex<tokio_postgres::Client>,
	connector: &str,
	node: &str,
) -> Result<Arc<NodeLog>, String> {
	let (saved, floor) = {
		let db = db.lock().await;
		let saved = positions::source_position(&db, connector)
			.await
			.map_err(|e| reader::pg_error(&e))?;
		(
			saved,
			positions::floor(&db, &pipeline.id, node)
				.await
				.map_err(|e| reader::pg_error(&e))?,
		)
	};
	let confirmed = saved
		.and_then(|(_, lsn)| u64::from_str_radix(&lsn, 16).ok())
		.unwrap_or(0);
	// Every change at the saved lsn was accepted (`SourceFeed::accept` drops at or before it).
	NodeLog::open(
		store.clone(),
		&pipeline.id,
		node,
		Position::new(confirmed, u32::MAX),
		floor,
	)
	.await
	.map_err(|e| e.to_string())
}

pub async fn run(cfg: CoreConfig) -> Result<(), String> {
	let home = home_database(&cfg.database).await;
	positions::migrate(&home)
		.await
		.map_err(|e| format!("making snout_pheme's tables: {}", reader::pg_error(&e)))?;
	let shape_now = cluster::read(&home).await.unwrap_or_default();
	let lease = Arc::new(Lease::start(&home, &cfg.database, &cfg.data_dir).await?);
	let db = Arc::new(Mutex::new(home));
	tokio::spawn(keep_connected(db.clone(), cfg.database.clone()));
	let s3 = S3::new(
		cfg.s3_bucket.clone(),
		cfg.s3_region.clone(),
		cfg.s3_endpoint.clone(),
		cfg.credentials_file.clone(),
	);
	let store = Store::new(
		s3,
		cfg.s3_prefix.clone(),
		cfg.data_dir.clone(),
		cfg.local_bytes,
	);
	// The batches of a core that was killed are made again.
	let given = store.given_dir();
	let _ = std::fs::remove_dir_all(&given);
	std::fs::create_dir_all(&given).map_err(|e| format!("{}: {e}", given.display()))?;
	let turns = Turns::new();
	let restarts = Arc::new(Restarts::open(&cfg.data_dir, restarts::seconds()));
	let (shape_tx, shape_rx) = watch::channel(shape_now);
	let (stop_tx, stop_rx) = watch::channel(false);
	let ctx = Arc::new(Ctx {
		cfg: cfg.clone(),
		store: store.clone(),
		db: db.clone(),
		shape: shape_rx.clone(),
		stop: stop_rx.clone(),
		catalog_now: Arc::new(tokio::sync::Notify::new()),
	});

	let mut pipelines = Vec::new();
	let mut connectors = std::collections::HashMap::new();
	let mut sources = std::collections::HashMap::new();
	for p in &cfg.config.pipelines {
		let (project_source, tables) = match &p.source {
			SourceConfig::Project { tables } => (true, tables.clone()),
			SourceConfig::Connector { .. } => (false, Vec::new()),
		};
		let pipeline = Arc::new(Pipeline {
			id: p.id.clone(),
			retention_days: p.retention_days.clamp(1, 30),
			tables,
			logs: RwLock::new(BTreeMap::new()),
			databases: RwLock::new(BTreeMap::new()),
			health: RwLock::new(BTreeMap::new()),
			unopened: RwLock::new(BTreeMap::new()),
			shape: shape_rx.clone(),
			project_source,
			connector_ids: p.connectors.iter().map(|c| c.id.clone()).collect(),
			opened: std::sync::atomic::AtomicBool::new(false),
		});
		match &p.source {
			SourceConfig::Project { .. } => {
				let live = nodes(&shape_rx.borrow(), &cfg.database);
				for (node, (database, is_home)) in live.clone() {
					if let Err(e) = ctx.add_node(&pipeline, &node, database, is_home).await {
						// The reader's own loop would retry a connection; a log that cannot open is
						// retried by the catalog clock below, within seconds (`NODE_RETRY`).
						if waits_for_credentials(&e) {
							tracing::info!(pipeline = %p.id, node = %node, why = %e, "a node waits");
						} else {
							tracing::warn!(pipeline = %p.id, node = %node, error = %e, "opening a node");
						}
					}
				}
				let ids: Vec<String> = p.connectors.iter().map(|c| c.id.clone()).collect();
				ctx.add_retired_nodes(&pipeline, &ids, &live).await;
				pipeline.mark_opened().await;
			}
			SourceConfig::Connector { connector } => {
				let slot: SourceSlot = Arc::new(tokio::sync::OnceCell::new());
				tokio::spawn(open_source(
					pipeline.clone(),
					store.clone(),
					db.clone(),
					connector.clone(),
					slot.clone(),
				));
				sources.insert(connector.clone(), slot);
			}
		}
		for c in &p.connectors {
			connectors.insert(
				c.id.clone(),
				Arc::new(Connector::new(
					c.clone(),
					pipeline.clone(),
					db.clone(),
					store.clone(),
					turns.clone(),
					lease.clone(),
				)),
			);
		}
		pipelines.push(pipeline);
	}

	// Seal and ship every second.
	{
		let pipelines = pipelines.clone();
		tokio::spawn(async move {
			let mut every = tokio::time::interval(SEAL_EVERY);
			loop {
				every.tick().await;
				for p in &pipelines {
					for (node, log) in p.logs.read().await.iter() {
						if let Err(e) = log.tick().await {
							tracing::warn!(pipeline = %p.id, node = %node, error = %e, "sealing the log");
						}
					}
				}
			}
		});
	}

	// How long until retention deletes what a destination has not delivered, one that is paused too. Each on its
	// own: one whose state a delivery holds keeps no other waiting.
	for c in connectors.values() {
		let c = c.clone();
		tokio::spawn(async move {
			let mut every = tokio::time::interval(STORED_LOOK);
			every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
			loop {
				every.tick().await;
				c.look_stored().await;
			}
		});
	}

	// Retention every hour for each log, the first time as soon as it is open: a log opens once its credentials
	// are written (as a host does), after the core started, and its first pass is not an hour late.
	{
		let pipelines = pipelines.clone();
		let db = db.clone();
		tokio::spawn(async move {
			let mut last: std::collections::HashMap<(String, String), tokio::time::Instant> =
				std::collections::HashMap::new();
			let mut every = tokio::time::interval(RETAIN_LOOK);
			loop {
				every.tick().await;
				for p in &pipelines {
					let due: Vec<(String, Arc<NodeLog>)> = p
						.logs
						.read()
						.await
						.iter()
						.filter(|(node, _)| {
							last.get(&(p.id.clone(), (*node).clone()))
								.is_none_or(|at| at.elapsed() >= RETAIN_EVERY)
						})
						.map(|(node, log)| (node.clone(), log.clone()))
						.collect();
					if due.is_empty() {
						continue;
					}
					for (node, _) in &due {
						last.insert((p.id.clone(), node.clone()), tokio::time::Instant::now());
					}
					let ids: Vec<String> = p.connector_ids();
					let reading = {
						let db = db.lock().await;
						positions::copies_read_from(&db, &ids).await
					};
					let reading = match reading {
						Ok(r) => r,
						Err(e) => {
							// Not knowing what a first copy will read, nothing is deleted this hour.
							tracing::warn!(pipeline = %p.id, error = %e, "retention: the first copies' places");
							continue;
						}
					};
					for (node, log) in &due {
						// The floor is saved before any segment is deleted; a failed save deletes nothing.
						let saved = log
							.retain_with(p.retention_days, reading.get(node).copied(), |floor| {
								let db = db.clone();
								let id = p.id.clone();
								let node = node.clone();
								async move {
									let db = db.lock().await;
									positions::save_floor(&db, &id, &node, floor)
										.await
										.map_err(|e| format!("saving the log's floor: {e}"))
								}
							})
							.await;
						if let Err(e) = saved {
							tracing::warn!(pipeline = %p.id, node = %node, error = %e, "retention")
						}
						// Counted after retention deleted what it does, so the count is what is kept.
						if let Err(e) = log.count_stored().await {
							tracing::warn!(pipeline = %p.id, node = %node, error = %e, "counting the stored log");
						}
					}
				}
			}
		});
	}

	// The Lepis catalog: new nodes get a log and a reader.
	{
		let ctx = ctx.clone();
		let pipelines = pipelines.clone();
		tokio::spawn(async move {
			let mut retry = NODE_RETRY;
			loop {
				let read = {
					let db = ctx.db.lock().await;
					cluster::read(&db).await
				};
				// A node that would not open (its credentials file not written yet, say: the host writes it a
				// moment after the core starts) is asked again soon, not at the next catalog reading.
				let mut unopened = false;
				match read {
					Ok(shape) => {
						if *shape_tx.borrow() != shape {
							shape_tx.send_replace(shape.clone());
						}
						for p in pipelines.iter().filter(|p| p.project_source) {
							let live = nodes(&shape, &ctx.cfg.database);
							// A node that left the shape before it was opened is not waited for.
							p.unopened.write().await.retain(|n, _| live.contains_key(n));
							for (node, (database, home)) in live {
								if let Err(e) = ctx.add_node(p, &node, database, home).await {
									unopened = true;
									if waits_for_credentials(&e) {
										tracing::info!(pipeline = %p.id, node = %node, why = %e, "a node waits");
									} else {
										tracing::warn!(pipeline = %p.id, node = %node, error = %e, "opening a node");
									}
								}
							}
							p.mark_opened().await;
						}
					}
					Err(e) => tracing::warn!(error = %e, "reading the lepis catalog"),
				}
				tokio::select! {
					_ = tokio::time::sleep(if unopened { retry } else { CATALOG_EVERY }) => {}
					_ = ctx.catalog_now.notified() => tokio::time::sleep(CATALOG_SOONEST).await,
				}
				retry = next_retry(unopened, retry);
			}
		});
	}

	// Lepis's hold while a first copy runs on a split project, renewed before it lapses; let go after.
	{
		let ctx = ctx.clone();
		let connectors: Vec<Arc<Connector>> = connectors.values().cloned().collect();
		tokio::spawn(async move {
			let mut every = tokio::time::interval(HOLD_EVERY);
			loop {
				every.tick().await;
				// A cluster not split yet too: its first split may start under the copy.
				if !{
					let shape = ctx.shape.borrow();
					shape.is_split() || shape.cluster
				} {
					continue;
				}
				for c in &connectors {
					let holder = cluster::holder(&c.pipeline.id, &c.cfg.id);
					let copying = c.copying().await;
					let db = ctx.db.lock().await;
					let done = if copying {
						cluster::hold(&db, &holder).await.map(drop)
					} else {
						cluster::release(&db, &holder).await
					};
					if let Err(e) = done {
						tracing::warn!(connector = %c.cfg.id, error = %e, "keeping lepis.hold");
					}
				}
			}
		});
	}

	let board = Arc::new(Board::new(pipelines.clone(), store.clone()));
	let api = Arc::new(Api {
		token: cfg.api_token.clone(),
		connectors,
		sources,
		status: board,
		restarts: restarts.clone(),
		heard: crate::heard::Heard::new(std::time::Instant::now()),
	});
	let address = SocketAddr::from((Ipv4Addr::LOCALHOST, cfg.api_port));
	let listener = tokio::net::TcpListener::bind(address)
		.await
		.map_err(|e| format!("listening on {address}: {e}"))?;
	tracing::info!(%address, pipelines = pipelines.len(), "snout-pheme is serving its connectors");
	let shutdown = async move {
		let mut term =
			tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
		tokio::select! {
			_ = tokio::signal::ctrl_c() => {}
			_ = async { match term.as_mut() { Some(t) => { t.recv().await; } None => std::future::pending::<()>().await } } => {}
		}
		restarts.stopping();
	};
	axum::serve(listener, api::router(api))
		.with_graceful_shutdown(shutdown)
		.await
		.map_err(|e| e.to_string())?;
	// Stop reading, then ship what the logs hold, so a restart reads little again.
	stop_tx.send_replace(true);
	for p in &pipelines {
		for (node, log) in p.logs.read().await.iter() {
			if let Err(e) = log.flush().await {
				tracing::warn!(pipeline = %p.id, node = %node, error = %e, "the last shipping");
			}
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	#[test]
	fn an_unopened_node_is_asked_again_sooner_then_at_the_catalog_clock() {
		let mut retry = NODE_RETRY;
		let mut seen = vec![];
		for _ in 0..6 {
			seen.push(retry.as_secs());
			retry = next_retry(true, retry);
		}
		assert_eq!(seen, vec![2, 4, 8, 16, 30, 30]);
		assert_eq!(next_retry(false, retry), NODE_RETRY);
	}

	use super::*;

	#[test]
	fn only_a_node_without_a_slot_and_with_no_record_starts_here() {
		use super::starts_here;
		assert_eq!(starts_here(None, Ok((false, false))), Ok(true));
		assert_eq!(starts_here(None, Ok((true, true))), Ok(false));
		// Its slot was being made when the core ended.
		assert_eq!(starts_here(None, Ok((false, true))), Ok(false));
		assert_eq!(starts_here(Some(0), Ok((false, false))), Ok(false));
		let unread = "the database did not answer".to_string();
		assert_eq!(starts_here(None, Err(unread.clone())), Err(unread));
	}

	#[test]
	fn a_reopened_log_holds_everything_before_the_slot_end_only() {
		assert_eq!(before_lsn(0), Position::ZERO);
		let p = before_lsn(0x100);
		assert!(p < Position::new(0x100, 0));
		assert!(p > Position::new(0xff, 7));
	}
}
