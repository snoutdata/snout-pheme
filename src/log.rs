//! The stored log of one node (or one outside source) of one pipeline.
//!
//! Changes are appended to an open segment in memory, which connectors read at once. Every second it
//! has data (or at 4 MiB) it is sealed: written to the local disk, then shipped to object storage.
//! `shipped()` is the last position in object storage, and only up to it may a node's slot be
//! confirmed. A crash loses the open and unshipped segments, never anything shipped; their changes
//! come again from the slot, which was never confirmed past them.
//!
//! An object is named `<last>_<first>.seg` (each a `Position::key`), so a listing that starts after
//! a position's key begins with the segment holding the next change, and a reader far behind the
//! local copy finds its place in object storage with one listing. The local disk holds the newest
//! segments, up to the budget every log shares; older ones are read back from object storage.
//!
//! A record is `u32 length (LE), u32 crc32c of the body (LE), body (the event as JSON)`.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Mutex, watch};

use crate::event::{Event, Position, now_micros, parse_rfc3339_micros};
use crate::s3::S3;

/// The owner's words while the log takes nothing more. Both end by themselves.
pub const LOG_FULL: &str = "Changes are coming in faster than they can be stored. Your stream waits a moment and goes on by itself.";
pub const NOT_STORED: &str = "Changes cannot be stored right now. Your stream waits and goes on by itself. Your changes are kept meanwhile, but not forever.";

/// A segment is sealed at this size even within its second.
const SEAL_BYTES: usize = 4 * 1024 * 1024;
/// One read gives about this much at most (`Event::weight`); a change larger than it comes alone.
pub const READ_BYTES: usize = 4 * 1024 * 1024;
/// Where the last reads ended, kept for the next ones: a few a connector.
const MARKS: usize = 64;
/// How often the open segment is sealed and shipped.
pub const SEAL_EVERY: Duration = Duration::from_secs(1);
/// Object storage refusing for longer than this stops the readers (the log cannot be written).
const SHIP_FAILING: Duration = Duration::from_secs(60);
/// Unshipped data past this also stops the readers until it is shipped.
const UNSHIPPED_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum LogError {
	#[error("the changes before {0} are no longer kept")]
	Gap(Position),
	#[error("{0}")]
	Storage(String),
	#[error("a segment is damaged: {0}")]
	Damaged(String),
	/// The node sent another transaction at the last stored one's commit, or went past it: the stored log
	/// holds a commit this database never had (a copy promoted before it received it).
	#[error(
		"the stored log holds a transaction committed at {} that this database never had; this node is stopped until its tables are copied again",
		crate::event::lsn_text(*.0)
	)]
	Diverged(u64),
	/// The local disk's budget is reached (the log may share the database's disk only
	/// with an enforced size). Nothing was appended; the reader stops and its slot keeps the rest.
	#[error("the local log is full ({0} of {1} bytes); reading waits until it is shipped")]
	Full(u64, u64),
}

/// What every log shares: object storage, the local directory, the local budget.
pub struct Store {
	pub s3: S3,
	/// `<ref>/pheme/`.
	pub prefix: String,
	pub dir: PathBuf,
	pub budget: u64,
	/// Bytes of sealed segments on the local disk (this process's: the directory starts empty).
	used: AtomicU64,
	/// Of those, the batches being delivered.
	given: AtomicU64,
	/// Bytes of every log's open segment, not yet on the disk.
	open: AtomicU64,
}

impl Store {
	pub fn new(s3: S3, prefix: String, dir: PathBuf, budget: u64) -> Arc<Store> {
		Arc::new(Store {
			s3,
			prefix,
			dir,
			budget,
			used: AtomicU64::new(0),
			given: AtomicU64::new(0),
			open: AtomicU64::new(0),
		})
	}

	pub fn used(&self) -> u64 {
		self.used.load(Ordering::Relaxed)
	}

	/// Where the batches being delivered are, the large ones (`turns.rs`).
	pub fn given_dir(&self) -> PathBuf {
		self.dir.join("given")
	}

	/// Room on the disk for a batch of these bytes, which counts as the log's own. With the log full there is still some: a
	/// log that waits for a delivery to end would otherwise wait for itself.
	pub fn given_more(&self, bytes: u64) -> bool {
		const ALWAYS: u64 = 128 * 1024 * 1024;
		let given = self.given.fetch_add(bytes, Ordering::Relaxed);
		if given > 0 && given + bytes > ALWAYS && self.held() + bytes > self.budget {
			self.given.fetch_sub(bytes, Ordering::Relaxed);
			return false;
		}
		self.used.fetch_add(bytes, Ordering::Relaxed);
		true
	}

	pub fn given_less(&self, bytes: u64) {
		self.given.fetch_sub(bytes, Ordering::Relaxed);
		self.used.fetch_sub(bytes, Ordering::Relaxed);
	}

	/// Everything the local log holds or is about to write: what the budget limits.
	pub fn held(&self) -> u64 {
		self.used() + self.open.load(Ordering::Relaxed)
	}

	/// Shipped segments are dropped down to this, leaving room for a second of writing, so the
	/// budget stops readers only when segments cannot be shipped.
	fn evict_to(&self) -> u64 {
		self.budget
			.saturating_sub((self.budget / 8).max(64 * 1024 * 1024).min(self.budget / 2))
	}
}

/// One record.
pub fn encode(event: &Event, out: &mut Vec<u8>) {
	let body = crate::event::json_bytes(event).unwrap_or_default();
	out.reserve(body.len() + 8);
	out.extend_from_slice(&(body.len() as u32).to_le_bytes());
	out.extend_from_slice(&crc32c::crc32c(&body).to_le_bytes());
	out.extend_from_slice(&body);
}

/// Write a segment, and wait for the disk to have a large one: what a file was given and the disk has not taken yet counts
/// as this container's memory, and cannot be freed when that runs out. A slow disk slows the reader down instead.
async fn write_out(path: &Path, data: &[u8]) -> std::io::Result<()> {
	const WAITS_FROM: usize = 1024 * 1024;
	let mut file = tokio::fs::File::create(path).await?;
	file.write_all(data).await?;
	file.flush().await?;
	if data.len() >= WAITS_FROM {
		file.sync_data().await?;
	}
	Ok(())
}

/// Every record of a segment, checked.
pub fn decode(data: &[u8]) -> Result<Vec<Event>, LogError> {
	let mut all = Reading::new(Position::ZERO, usize::MAX, usize::MAX);
	all.whole = true;
	all.take(data)?;
	Ok(all.events)
}

/// Changes being read in order, until there are enough.
struct Reading {
	after: Position,
	max: usize,
	room: usize,
	/// Every record, whatever its position.
	whole: bool,
	events: Vec<Event>,
}

impl Reading {
	fn new(after: Position, max: usize, room: usize) -> Reading {
		Reading {
			after,
			max,
			room,
			whole: false,
			events: Vec::new(),
		}
	}

	fn full(&self) -> bool {
		self.events.len() >= self.max || self.room == 0
	}

	/// The next records, from the first of `data`; how many bytes of it were read.
	fn take(&mut self, data: &[u8]) -> Result<usize, LogError> {
		let mut at = 0;
		while at < data.len() && !self.full() {
			let (event, size) = record(&data[at..])?;
			at += size;
			if self.whole || event.position().is_some_and(|p| p > self.after) {
				self.room = self.room.saturating_sub(event.weight());
				self.events.push(event);
			}
		}
		Ok(at)
	}
}

/// The first record of `data`, checked, and its size.
fn record(data: &[u8]) -> Result<(Event, usize), LogError> {
	{
		if data.len() < 8 {
			return Err(LogError::Damaged("a record is cut short".into()));
		}
		let len = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
		let crc = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
		let body = data
			.get(8..8 + len)
			.ok_or_else(|| LogError::Damaged("a record is cut short".into()))?;
		if crc32c::crc32c(body) != crc {
			return Err(LogError::Damaged(
				"a record's checksum does not match".into(),
			));
		}
		let event = serde_json::from_slice(body).map_err(|e| LogError::Damaged(e.to_string()))?;
		Ok((event, 8 + len))
	}
}

/// `<last>_<first>.seg`.
pub fn segment_name(first: Position, last: Position) -> String {
	format!("{}_{}.seg", last.key(), first.key())
}

/// A stored segment's name: `<last>_<first>_<previous>.seg`, `previous` the last position of the node's
/// segment before it, so a reader that finds any segment missing stops; `<last>_<first>.seg`
/// when the previous one is not known (the first after an older Pheme).
pub fn stored_segment_name(first: Position, last: Position, previous: Option<Position>) -> String {
	match previous {
		Some(p) => format!("{}_{}_{}.seg", last.key(), first.key(), p.key()),
		None => segment_name(first, last),
	}
}

/// The inverse of `segment_name`, from a name or a whole key: `(first, last)`.
pub fn parse_segment_name(key: &str) -> Option<(Position, Position)> {
	let name = key.rsplit('/').next()?.strip_suffix(".seg")?;
	let mut parts = name.split('_');
	let (last, first) = (parts.next()?, parts.next()?);
	Some((Position::parse_key(first)?, Position::parse_key(last)?))
}

/// The previous segment's last position a stored segment's name carries, if it does.
pub fn parse_segment_previous(key: &str) -> Option<Position> {
	let name = key.rsplit('/').next()?.strip_suffix(".seg")?;
	Position::parse_key(name.split('_').nth(2)?)
}

/// A node name as one path segment (`src:c_1` stays readable; `/` cannot appear).
fn node_dir(node: &str) -> String {
	node.replace('/', "_")
}

struct Segment {
	first: Position,
	last: Position,
	path: Option<PathBuf>,
	bytes: u64,
	shipped: bool,
	/// The commit time of its first change, for the delay.
	first_commit: i64,
}

struct Inner {
	/// The open segment's records, as they will be on the disk, and the first one's place and commit time.
	open: Vec<u8>,
	open_first: Option<(Position, i64)>,
	/// Where a read that ended at a position ended: in the segment that begins at the second, so many bytes in. The next
	/// read from there decodes nothing twice.
	marks: VecDeque<(Position, Position, usize)>,
	/// Sealed segments on the local disk, by first position.
	local: BTreeMap<Position, Segment>,
	/// The local copy is complete from here on (everything after it is local or open).
	local_from: Position,
	last_appended: Position,
	shipped: Position,
	/// Changes at or before this were deleted by retention.
	floor: Position,
	failing_since: Option<(Instant, String)>,
	/// Since when the local disk has refused a seal, and why.
	seal_failing: Option<(Instant, String)>,
	/// One segment read back from object storage.
	cache: Option<(String, Bytes)>,
	/// The last stored transaction (its commit lsn and xid), while the node has not begun it again: kept
	/// at an open whose slot restarts before it, so a node that never had it (a promoted copy) is caught
	/// rather than its own changes in that range taken for repeats.
	expect: Option<(u64, Option<u32>)>,
	/// Where the slot restarted when this log was opened: changes past it are changes this log holds,
	/// as opposed to the slot's own position (which says nothing about whether the node was ever read).
	opened_at: Position,
	/// The xid of the last change appended (or found stored at open), for `arm`.
	last_xid: Option<u32>,
	/// The last position of the newest segment in object storage, the next one's `previous`; none when
	/// not known (no `~head` yet).
	last_stored: Option<Position>,
	/// The word the log last said that it waits with.
	told_waiting: Option<&'static str>,
}

impl Inner {
	/// Where a read after `after` starts: the segment, and how far into it.
	fn mark(&self, after: Position) -> Option<(Position, usize)> {
		let found = self.marks.iter().find(|(at, ..)| *at == after);
		found.map(|(_, segment, n)| (*segment, *n))
	}
}

/// A file from `from` on.
async fn read_file(path: &Path, from: usize) -> std::io::Result<Vec<u8>> {
	let mut file = tokio::fs::File::open(path).await?;
	file.seek(std::io::SeekFrom::Start(from as u64)).await?;
	let mut data = Vec::new();
	file.read_to_end(&mut data).await?;
	Ok(data)
}

/// One node's log in one pipeline.
pub struct NodeLog {
	store: Arc<Store>,
	pub pipeline: String,
	pub node: String,
	inner: Mutex<Inner>,
	appended: watch::Sender<Position>,
	shipped: watch::Sender<Position>,
	/// Bytes in object storage at the last count (`count_stored`); u64::MAX before one.
	stored_bytes: std::sync::atomic::AtomicU64,
	/// A shipping is running: object storage that hangs never holds up sealing.
	shipping: std::sync::atomic::AtomicBool,
}

impl NodeLog {
	/// The object storage prefix of this log: `<ref>/pheme/<pipeline>/<node>/`.
	/// Every byte of this node's log in object storage, by a listing (retention's hourly pass, after it deletes,
	/// keeps it in `stored_bytes`, and each segment stored after adds its bytes): a log kept for a long first copy
	/// can grow, and the status shows it.
	pub async fn count_stored(&self) -> Result<u64, LogError> {
		let prefix = Self::object_prefix(&self.store, &self.pipeline, &self.node);
		let mut total = 0u64;
		let mut after: Option<String> = None;
		loop {
			let page = self
				.store
				.s3
				.list_after(&prefix, after.as_deref(), 1000)
				.await
				.map_err(|e| LogError::Storage(e.to_string()))?;
			total += page.iter().filter_map(|o| o.size).sum::<u64>();
			let Some(end) = page.last() else {
				break;
			};
			after = Some(end.key.clone());
			if page.len() < 1000 {
				break;
			}
		}
		self.stored_bytes.store(total, Ordering::Relaxed);
		Ok(total)
	}

	/// Bytes of this node's log on the local disk: its kept segments and the open one.
	pub async fn local_bytes(&self) -> u64 {
		let inner = self.inner.lock().await;
		inner.local.values().map(|s| s.bytes).sum::<u64>() + inner.open.len() as u64
	}

	/// What the last count found, if one ran.
	pub fn stored_bytes(&self) -> Option<u64> {
		match self.stored_bytes.load(Ordering::Relaxed) {
			u64::MAX => None,
			n => Some(n),
		}
	}

	fn object_prefix(store: &Store, pipeline: &str, node: &str) -> String {
		format!("{}{pipeline}/{}/", store.prefix, node_dir(node))
	}

	/// The object naming a node's newest stored segment's last position, written after each one:
	/// `<pipeline>/<node>.head`, beside the node's prefix and never under it, so no listing of segments sees it.
	fn head_key(store: &Store, pipeline: &str, node: &str) -> String {
		format!("{}{pipeline}/{}.head", store.prefix, node_dir(node))
	}

	/// Delete all that is stored of a node: what an earlier stream under this name left, before a new one starts.
	/// The segments first and the head last, so one that stops midway is found and finished at the next start.
	/// Returns how many segments there were.
	pub async fn forget(store: &Arc<Store>, pipeline: &str, node: &str) -> Result<u64, LogError> {
		let storage = |e: crate::s3::S3Error| LogError::Storage(e.to_string());
		let prefix = Self::object_prefix(store, pipeline, node);
		let mut gone = 0;
		loop {
			let page = store
				.s3
				.list_after(&prefix, None, 1000)
				.await
				.map_err(storage)?;
			if page.is_empty() {
				break;
			}
			gone += page.len() as u64;
			for some in page.chunks(16) {
				let mut deletes = tokio::task::JoinSet::new();
				for object in some {
					let (store, key) = (store.clone(), object.key.clone());
					deletes.spawn(async move { store.s3.delete(&key).await });
				}
				while let Some(done) = deletes.join_next().await {
					done.map_err(|e| LogError::Storage(e.to_string()))?
						.map_err(storage)?;
				}
			}
		}
		let head = Self::head_key(store, pipeline, node);
		store.s3.delete(&head).await.map_err(storage)?;
		Ok(gone)
	}

	fn local_dir(&self) -> PathBuf {
		self.store
			.dir
			.join("log")
			.join(&self.pipeline)
			.join(node_dir(&self.node))
	}

	/// Open a node's log. `confirmed` is where its slot (or source) restarts; `floor` what retention
	/// has deleted. The shipped position is read from object storage: the last segment after
	/// `confirmed`. Local files from before are dropped (unshipped ones come again from the slot).
	pub async fn open(
		store: Arc<Store>,
		pipeline: &str,
		node: &str,
		confirmed: Position,
		floor: Position,
	) -> Result<Arc<NodeLog>, LogError> {
		Self::open_with(store, pipeline, node, confirmed, floor, false).await
	}

	/// A project node's log, read again from its slot: the slot replays exactly what was stored after
	/// `confirmed`, so the last stored change must come again before anything newer (`LogError::Diverged`).
	pub async fn open_node(
		store: Arc<Store>,
		pipeline: &str,
		node: &str,
		confirmed: Position,
		floor: Position,
	) -> Result<Arc<NodeLog>, LogError> {
		Self::open_with(store, pipeline, node, confirmed, floor, true).await
	}

	async fn open_with(
		store: Arc<Store>,
		pipeline: &str,
		node: &str,
		confirmed: Position,
		floor: Position,
		check: bool,
	) -> Result<Arc<NodeLog>, LogError> {
		let prefix = Self::object_prefix(&store, pipeline, node);
		// The newest stored segment: `~head` names one at or before it, and any newer is listed after it.
		let head = store
			.s3
			.get(&Self::head_key(&store, pipeline, node))
			.await
			.map_err(|e| LogError::Storage(e.to_string()))?
			.and_then(|b| Position::parse_key(std::str::from_utf8(&b).ok()?.trim()));
		let mut last_stored = head;
		if let Some(h) = head {
			let mut after = format!("{prefix}{}", h.key());
			loop {
				let page = store
					.s3
					.list_after(&prefix, Some(&after), 1000)
					.await
					.map_err(|e| LogError::Storage(e.to_string()))?;
				let Some(end) = page.last() else {
					break;
				};
				after = end.key.clone();
				for object in &page {
					if let Some((_, l)) = parse_segment_name(&object.key) {
						last_stored = last_stored.max(Some(l));
					}
				}
				if page.len() < 1000 {
					break;
				}
			}
		}
		let mut shipped = confirmed;
		let mut last_key = None;
		let mut after = format!("{prefix}{}", confirmed.key());
		loop {
			let page = store
				.s3
				.list_after(&prefix, Some(&after), 1000)
				.await
				.map_err(|e| LogError::Storage(e.to_string()))?;
			let Some(last) = page.last() else {
				break;
			};
			after = last.key.clone();
			for object in &page {
				if let Some((_, l)) = parse_segment_name(&object.key) {
					last_stored = last_stored.max(Some(l));
					if l > shipped {
						shipped = l;
						last_key = Some(object.key.clone());
					}
				}
			}
			if page.len() < 1000 {
				break;
			}
		}
		let expect = match last_key.filter(|_| check) {
			Some(key) => {
				let data = store
					.s3
					.get(&key)
					.await
					.map_err(|e| LogError::Storage(e.to_string()))?
					.ok_or_else(|| LogError::Storage(format!("{key} is gone")))?;
				decode(&data)?
					.iter()
					.rev()
					.find_map(|e| e.position().map(|p| (p.lsn, e.xid)))
			}
			None => None,
		};
		let log = Arc::new(NodeLog {
			store,
			pipeline: pipeline.to_string(),
			node: node.to_string(),
			inner: Mutex::new(Inner {
				open: Vec::new(),
				open_first: None,
				marks: VecDeque::new(),
				local: BTreeMap::new(),
				local_from: shipped,
				last_appended: shipped,
				shipped,
				floor,
				failing_since: None,
				seal_failing: None,
				cache: None,
				expect,
				opened_at: confirmed,
				last_xid: expect.and_then(|(_, xid)| xid),
				last_stored,
				told_waiting: None,
			}),
			appended: watch::channel(shipped).0,
			shipping: std::sync::atomic::AtomicBool::new(false),
			shipped: watch::channel(shipped).0,
			stored_bytes: std::sync::atomic::AtomicU64::new(u64::MAX),
		});
		let dir = log.local_dir();
		let _ = tokio::fs::remove_dir_all(&dir).await;
		tokio::fs::create_dir_all(&dir)
			.await
			.map_err(|e| LogError::Storage(format!("{}: {e}", dir.display())))?;
		Ok(log)
	}

	/// Append changes in order. A change at or before the last appended one is dropped: after a
	/// restart the slot sends again what object storage already has. Refused whole, with nothing
	/// appended, when the changes would take the local log past its budget.
	pub async fn append(&self, events: Vec<Event>) -> Result<(), LogError> {
		// Not only every second (`tick`): a fast writer fills the room a second had left while there are stored segments
		// that may go.
		self.evict().await;
		let mut inner = self.inner.lock().await;
		let mut last = inner.last_appended;
		let mut first = None;
		let mut xid = None;
		let mut data = Vec::new();
		for event in events {
			let Some(position) = event.position() else {
				continue;
			};
			if position <= last {
				continue;
			}
			if first.is_none() {
				let commit = parse_rfc3339_micros(&event.commit_time).unwrap_or_else(now_micros);
				first = Some((position, commit));
			}
			encode(&event, &mut data);
			last = position;
			xid = event.xid;
		}
		if first.is_none() {
			return Ok(());
		}
		let bytes = data.len();
		let held = self.store.held();
		if held + bytes as u64 > self.store.budget {
			return Err(LogError::Full(held, self.store.budget));
		}
		self.store.open.fetch_add(bytes as u64, Ordering::Relaxed);
		inner.last_appended = last;
		inner.last_xid = xid;
		if inner.open.is_empty() {
			inner.open = data;
			inner.open_first = first;
		} else {
			inner.open.extend_from_slice(&data);
		}
		let full = inner.open.len() >= SEAL_BYTES;
		drop(inner);
		self.appended.send_replace(last);
		if full {
			let _ = self.seal().await;
		}
		Ok(())
	}

	/// Whether this log holds changes past where the slot restarted when it was opened (stored ones, or
	/// appended since): the node was read, whatever its slot says.
	pub async fn holds_changes(&self) -> Option<Position> {
		let inner = self.inner.lock().await;
		(inner.last_appended > inner.opened_at).then_some(inner.last_appended)
	}

	/// At each connection: the last change this log holds, when the slot restarts before it, must come
	/// again before anything newer (`begin`). A reconnect inside one process (a node's standby promoted
	/// while the core runs) is checked as a restart is.
	pub async fn arm(&self, restart: Position) {
		let mut inner = self.inner.lock().await;
		inner.expect = (inner.last_appended > restart && inner.last_appended > inner.opened_at)
			.then_some((inner.last_appended.lsn, inner.last_xid));
		if let Some((lsn, _)) = inner.expect {
			tracing::info!(pipeline = %self.pipeline, node = %self.node, commit = %crate::event::lsn_text(lsn),
				"the slot restarts before the stored end: its last stored transaction must come again");
		}
	}

	/// A transaction the node begins (pgoutput's BEGIN: its commit lsn and xid, before any filter). Until
	/// the last stored one comes again, another at its commit lsn or any after it means the stored log
	/// holds a commit this database never had.
	pub async fn begin(&self, lsn: u64, xid: u32) -> Result<(), LogError> {
		let mut inner = self.inner.lock().await;
		match inner.expect {
			Some((at, stored)) if lsn == at && stored.is_none_or(|x| x == xid) => {
				inner.expect = None;
				tracing::info!(pipeline = %self.pipeline, node = %self.node, "the last stored transaction came again");
				Ok(())
			}
			Some((at, _)) if lsn >= at => Err(LogError::Diverged(at)),
			_ => Ok(()),
		}
	}

	/// Whether the readers may go on: no for a minute of refusals, or too much unshipped.
	/// The word is the owner's; what is behind it goes to our log, once each time it begins.
	pub async fn writable(&self) -> Result<(), String> {
		let mut inner = self.inner.lock().await;
		let refused = self.refusal(&inner);
		let word = refused.as_ref().map(|(word, _)| *word);
		if word != inner.told_waiting {
			inner.told_waiting = word;
			if let Some((_, why)) = &refused {
				tracing::warn!(pipeline = %self.pipeline, node = %self.node, "waiting: {why}");
			}
		}
		word.map_or(Ok(()), |word| Err(word.to_string()))
	}

	/// Why nothing more can be taken now: the owner's sentence, and the numbers.
	fn refusal(&self, inner: &Inner) -> Option<(&'static str, String)> {
		if let Some((since, error)) = inner.failing_since.as_ref().or(inner.seal_failing.as_ref())
			&& since.elapsed() > SHIP_FAILING
		{
			return Some((
				NOT_STORED,
				format!(
					"the log has been refused for {} s: {error}",
					since.elapsed().as_secs()
				),
			));
		}
		if self.store.held() >= self.store.budget {
			return Some((
				LOG_FULL,
				format!("the local log is full ({} bytes)", self.store.budget),
			));
		}
		let unshipped: u64 = inner
			.local
			.values()
			.filter(|s| !s.shipped)
			.map(|s| s.bytes)
			.sum::<u64>()
			+ inner.open.len() as u64;
		if unshipped > UNSHIPPED_BYTES {
			return Some((
				LOG_FULL,
				format!("{unshipped} bytes of the log wait to be shipped"),
			));
		}
		None
	}

	/// Write the open segment to the local disk.
	async fn seal(&self) -> Result<(), LogError> {
		let mut inner = self.inner.lock().await;
		let Some((first, first_commit)) = inner.open_first else {
			return Ok(());
		};
		let last = inner.last_appended;
		let path = self.local_dir().join(segment_name(first, last));
		if let Err(e) = write_out(&path, &inner.open).await {
			// The disk refused: keep the changes open and try again next second. It counts as a
			// refusal, so `writable` stops the readers before memory grows without bound.
			let error = format!("{}: {e}", path.display());
			if inner.seal_failing.is_none() {
				inner.seal_failing = Some((Instant::now(), error.clone()));
			}
			return Err(LogError::Storage(error));
		}
		let bytes = std::mem::take(&mut inner.open).len() as u64;
		inner.open_first = None;
		inner.seal_failing = None;
		self.store.open.fetch_sub(bytes, Ordering::Relaxed);
		self.store.used.fetch_add(bytes, Ordering::Relaxed);
		inner.local.insert(
			first,
			Segment {
				first,
				last,
				path: Some(path),
				bytes,
				shipped: false,
				first_commit,
			},
		);
		Ok(())
	}

	/// Ship every sealed segment not yet in object storage, in order.
	async fn ship(&self) -> Result<(), LogError> {
		loop {
			let next = {
				let inner = self.inner.lock().await;
				inner
					.local
					.values()
					.find(|s| !s.shipped)
					.map(|s| (s.first, s.last, s.path.clone()))
			};
			let Some((first, last, Some(path))) = next else {
				return Ok(());
			};
			let previous = self.inner.lock().await.last_stored;
			let result = async {
				let data = tokio::fs::read(&path)
					.await
					.map_err(|e| format!("{}: {e}", path.display()))?;
				let key = format!(
					"{}{}",
					Self::object_prefix(&self.store, &self.pipeline, &self.node),
					stored_segment_name(first, last, previous)
				);
				let size = data.len() as u64;
				self.store
					.s3
					.put(&key, Bytes::from(data))
					.await
					.map_err(|e| e.to_string())
					.map(|()| size)
			}
			.await;
			let mut inner = self.inner.lock().await;
			match result {
				Ok(size) => {
					// The count stays current between listings: each stored segment adds its bytes.
					let _ =
						self.stored_bytes
							.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
								// Not counted yet (MAX) stays so; `then_some` would add first, and overflow.
								if n == u64::MAX {
									None
								} else {
									Some(n.saturating_add(size))
								}
							});
					inner.failing_since = None;
					if let Some(s) = inner.local.get_mut(&first) {
						s.shipped = true;
					}
					inner.shipped = inner.shipped.max(last);
					inner.last_stored = inner.last_stored.max(Some(last));
					let shipped = inner.shipped;
					drop(inner);
					self.shipped.send_replace(shipped);
					// The head may lag (a failed write, a stop): an open lists every segment after it.
					let head = Self::head_key(&self.store, &self.pipeline, &self.node);
					if let Err(e) = self.store.s3.put(&head, Bytes::from(last.key())).await {
						tracing::warn!(node = %self.node, error = %e, "writing the stored log's head");
					}
				}
				Err(e) => {
					if inner.failing_since.is_none() {
						inner.failing_since = Some((Instant::now(), e.clone()));
					}
					return Err(LogError::Storage(e));
				}
			}
		}
	}

	/// Drop the oldest shipped local segments while every log together is over the budget.
	async fn evict(&self) {
		while self.store.used() > self.store.evict_to() {
			let victim = {
				let mut inner = self.inner.lock().await;
				let Some(first) = inner.local.iter().find(|(_, s)| s.shipped).map(|(k, _)| *k)
				else {
					return;
				};
				// Only the oldest may go, so what is local stays one run.
				if inner.local.keys().next() != Some(&first) {
					return;
				}
				let s = inner.local.remove(&first);
				if let Some(s) = &s {
					inner.local_from = inner.local_from.max(s.last);
				}
				s
			};
			let Some(s) = victim else {
				return;
			};
			if let Some(path) = s.path {
				let _ = tokio::fs::remove_file(&path).await;
			}
			self.store.used.fetch_sub(s.bytes, Ordering::Relaxed);
		}
	}

	/// Seal and evict now, and ship in the background unless a shipping is still running; the
	/// caller runs it every `SEAL_EVERY`. A sealing failure is returned; a shipping failure is logged.
	pub async fn tick(self: &Arc<Self>) -> Result<(), LogError> {
		let sealed = self.seal().await;
		self.evict().await;
		if !self.shipping.swap(true, Ordering::AcqRel) {
			let log = self.clone();
			tokio::spawn(async move {
				if let Err(e) = log.ship().await {
					tracing::warn!(pipeline = %log.pipeline, node = %log.node, error = %e, "shipping the log");
				}
				log.evict().await;
				log.shipping.store(false, Ordering::Release);
			});
		}
		sealed
	}

	/// Seal, ship and evict, waiting for the shipping: at shutdown.
	pub async fn flush(&self) -> Result<(), LogError> {
		self.seal().await?;
		let shipped = self.ship().await;
		self.evict().await;
		shipped
	}

	/// The last position in object storage.
	pub fn shipped(&self) -> Position {
		*self.shipped.borrow()
	}

	pub fn subscribe_shipped(&self) -> watch::Receiver<Position> {
		self.shipped.subscribe()
	}

	pub fn last_appended(&self) -> Position {
		*self.appended.borrow()
	}

	/// Wait until something after `after` is appended, at most `wait`.
	pub async fn wait_after(&self, after: Position, wait: Duration) {
		let mut rx = self.appended.subscribe();
		let _ = tokio::time::timeout(wait, rx.wait_for(|p| *p > after)).await;
	}

	/// The delay of this log: now minus the commit time of its oldest change not yet in object
	/// storage, or 0 when everything appended is shipped.
	pub async fn delay_micros(&self) -> u64 {
		let inner = self.inner.lock().await;
		let oldest = inner
			.local
			.values()
			.find(|s| !s.shipped)
			.map(|s| s.first_commit)
			.or_else(|| inner.open_first.map(|(_, commit)| commit));
		oldest.map_or(0, |t| (now_micros() - t).max(0) as u64)
	}

	pub async fn floor(&self) -> Position {
		self.inner.lock().await.floor
	}

	/// `read_after` from the local copy alone: none when `after` is before it (only object storage holds
	/// that), or on any error. For the status, which never waits on object storage.
	pub async fn read_after_held(&self, after: Position, max: usize) -> Option<Vec<Event>> {
		self.read_from(after, max, READ_BYTES, false).await.ok()
	}

	/// Whether what follows `after` is read back from object storage.
	pub async fn is_far(&self, after: Position) -> bool {
		after < self.inner.lock().await.local_from
	}

	/// Since when object storage has refused or not answered this log's writes, and its last error.
	pub async fn storage_failing(&self) -> Option<(std::time::Duration, String)> {
		let inner = self.inner.lock().await;
		inner
			.failing_since
			.as_ref()
			.or(inner.seal_failing.as_ref())
			.map(|(since, error)| (since.elapsed(), error.clone()))
	}

	/// Up to `max` changes after `after`, in order: from the local copy and the open segment, or
	/// read back from object storage when `after` is older than the local copy. Never skips: what
	/// is older than the local copy comes only from object storage, and the local files and the
	/// open segment are taken under one lock, so a seal between them cannot hide a change.
	pub async fn read_after(&self, after: Position, max: usize) -> Result<Vec<Event>, LogError> {
		self.read_from(after, max, READ_BYTES, true).await
	}

	/// As `read_after`, and no source transaction is cut that fits in one read (`READ_BYTES`), whatever `max` says: `max` or
	/// more changes, up to a transaction's end. A larger one comes in parts. One whose rest is not in the log yet
	/// (`Event::more`) is left for later; its commit time is told then.
	///
	/// What a Pheme before 0.1.5 stored has no such mark: a transaction it logged in parts may be cut where the log ended.
	pub async fn read_transactions(
		&self,
		after: Position,
		max: usize,
	) -> Result<(Vec<Event>, Option<i64>), LogError> {
		// One more than asked for: it tells whether the one before it was its transaction's last.
		let mut events = self.read_after(after, max.saturating_add(1)).await?;
		let mut step = 16;
		loop {
			let Some((last, at)) = events.last().and_then(|e| Some((e, e.position()?))) else {
				return Ok((events, None));
			};
			let begins = events
				.iter()
				.rposition(|e| !e.with(last))
				.map_or(0, |i| i + 1);
			let begins = begins.min(events.len() - 1);
			// Those before the last one's transaction are whole.
			if begins >= max {
				events.truncate(begins);
				return Ok((events, None));
			}
			let room = READ_BYTES.saturating_sub(events.iter().map(Event::weight).sum());
			if room == 0 {
				// The next read has it whole, if it fits in one.
				if begins > 0 {
					events.truncate(begins);
				}
				return Ok((events, None));
			}
			let ends = at == self.last_appended();
			let rest = if ends {
				Vec::new()
			} else {
				self.read_from(at, step, room, true).await?
			};
			if rest.is_empty() {
				if !last.more {
					return Ok((events, None));
				}
				let waits = parse_rfc3339_micros(&last.commit_time);
				events.truncate(begins);
				return Ok((events, waits));
			}
			step = (step * 4).min(1000);
			events.extend(rest);
		}
	}

	async fn read_from(
		&self,
		after: Position,
		max: usize,
		room: usize,
		remote_ok: bool,
	) -> Result<Vec<Event>, LogError> {
		// The floor, where the local copy starts, its segments and the open changes, under one lock:
		// an eviction between them would move the start past a segment this read then skips.
		let (floor, local_from, paths, open, mark) = {
			let inner = self.inner.lock().await;
			let mark = inner.mark(after);
			let paths: Vec<(Position, PathBuf)> = inner
				.local
				.values()
				.filter(|s| s.last > after)
				.filter_map(|s| s.path.clone().map(|p| (s.first, p)))
				.collect();
			// The open ones when no segment comes before them; else the next read has them.
			let open = inner
				.open_first
				.filter(|_| paths.is_empty())
				.map(|(first, _)| {
					let from = mark.filter(|(s, _)| *s == first).map_or(0, |(_, n)| n);
					(first, from, inner.open[from..].to_vec())
				});
			(inner.floor, inner.local_from, paths, open, mark)
		};
		if after < floor {
			return Err(LogError::Gap(floor));
		}
		if after < local_from && !remote_ok {
			return Err(LogError::Storage("held in object storage only".into()));
		}
		if after < local_from {
			// Everything before `local_from` that was ever logged is in object storage. Nothing
			// listed after `after` means nothing was logged between (a quiet database whose slot
			// moved on, then a restart): the local copy follows on.
			let remote = self.read_remote(after, max, room).await;
			// Retention saves and sets the floor before it deletes: read again, a floor that moved past
			// `after` while the listing ran means what it listed may follow a deleted segment.
			let floor_now = self.inner.lock().await.floor;
			if after < floor_now {
				return Err(LogError::Gap(floor_now));
			}
			match remote? {
				Some(remote) if !remote.is_empty() => return Ok(remote),
				Some(_) => {
					return Err(LogError::Storage(format!(
						"object storage lists a segment after {} that holds nothing after it",
						after.key()
					)));
				}
				None => {
					// Nothing listed after `after`, yet the newest stored segment ends past it: that
					// segment is gone, and the local copy would follow on past the hole.
					let last_stored = self.inner.lock().await.last_stored;
					if let Some(l) = last_stored.filter(|l| *l > after) {
						return Err(LogError::Gap(l));
					}
				}
			}
		}
		let mut reading = Reading::new(after, max, room);
		let mut ended = None;
		for (first, path) in paths {
			if reading.full() {
				break;
			}
			let from = mark.filter(|(s, _)| *s == first).map_or(0, |(_, n)| n);
			// A segment evicted meanwhile is read back from object storage next time; what follows
			// it is not served now, so nothing is skipped.
			let Ok(data) = read_file(&path, from).await else {
				return Ok(reading.events);
			};
			ended = Some((first, from + reading.take(&data)?));
		}
		if let Some((first, from, data)) = open {
			ended = Some((first, from + reading.take(&data)?));
		}
		self.marked(&reading.events, ended).await;
		Ok(reading.events)
	}

	/// The next read after these starts where this one ended.
	async fn marked(&self, events: &[Event], ended: Option<(Position, usize)>) {
		if let (Some(last), Some((segment, at))) = (events.last().and_then(Event::position), ended)
		{
			let mut inner = self.inner.lock().await;
			inner.marks.retain(|(after, ..)| *after != last);
			if inner.marks.len() >= MARKS {
				inner.marks.pop_front();
			}
			inner.marks.push_back((last, segment, at));
		}
	}

	/// The stored segment that holds the first change after `after`: its last position, and when it was stored, which
	/// is what `retain_with` goes by. None when nothing stored is after `after`. Lists object storage, and reads no
	/// segment. A `Gap` when some of what is after `after` is deleted already.
	pub async fn next_stored(
		&self,
		after: Position,
	) -> Result<Option<(Position, Option<i64>)>, LogError> {
		let (floor, last_stored) = {
			let inner = self.inner.lock().await;
			(inner.floor, inner.last_stored)
		};
		if after < floor {
			return Err(LogError::Gap(floor));
		}
		if after >= self.shipped() || last_stored.is_some_and(|l| l <= after) {
			return Ok(None);
		}
		let prefix = Self::object_prefix(&self.store, &self.pipeline, &self.node);
		let next = self
			.store
			.s3
			.list_after(&prefix, Some(&format!("{prefix}{}_~", after.key())), 4)
			.await
			.map_err(|e| LogError::Storage(e.to_string()))?
			.into_iter()
			.find_map(|o| {
				let (_, last) = parse_segment_name(&o.key).filter(|(_, last)| *last > after)?;
				Some((last, o.last_modified, parse_segment_previous(&o.key)))
			});
		match next {
			Some((_, _, Some(previous))) if previous > after => Err(LogError::Gap(previous)),
			Some((last, stored, _)) => Ok(Some((last, stored))),
			None => match last_stored {
				Some(l) => Err(LogError::Gap(l)),
				None => Ok(None),
			},
		}
	}

	/// The first segment in object storage holding a change after `after`, from it up to `max`
	/// changes. Names are `<last>_<first>.seg`, so the listing starts past every name whose last is
	/// `after` itself (`_~` sorts after any first position), and a segment is used only if its last
	/// is after `after`.
	/// `None` when object storage lists nothing after `after`.
	async fn read_remote(
		&self,
		after: Position,
		max: usize,
		room: usize,
	) -> Result<Option<Vec<Event>>, LogError> {
		let prefix = Self::object_prefix(&self.store, &self.pipeline, &self.node);
		let objects = self
			.store
			.s3
			.list_after(&prefix, Some(&format!("{prefix}{}_~", after.key())), 4)
			.await
			.map_err(|e| LogError::Storage(e.to_string()))?;
		if objects.is_empty() {
			return Ok(None);
		}
		let Some(object) = objects
			.into_iter()
			.find(|o| parse_segment_name(&o.key).is_some_and(|(_, last)| last > after))
		else {
			return Ok(Some(Vec::new()));
		};
		// The segment before it ended past `after`, yet is not listed: it is gone, whatever took it.
		if let Some(previous) = parse_segment_previous(&object.key)
			&& previous > after
		{
			return Err(LogError::Gap(previous));
		}
		let mark;
		let cached = {
			let inner = self.inner.lock().await;
			mark = inner.mark(after);
			inner
				.cache
				.as_ref()
				.filter(|(k, _)| *k == object.key)
				.map(|(_, data)| data.clone())
		};
		let data = match cached {
			Some(data) => data,
			None => {
				let data = self
					.store
					.s3
					.get(&object.key)
					.await
					.map_err(|e| LogError::Storage(e.to_string()))?
					.ok_or_else(|| LogError::Storage(format!("{} is gone", object.key)))?;
				self.inner.lock().await.cache = Some((object.key.clone(), data.clone()));
				data
			}
		};
		let first = parse_segment_name(&object.key).map(|(first, _)| first);
		let from = mark
			.filter(|(s, n)| Some(*s) == first && *n <= data.len())
			.map_or(0, |(_, n)| n);
		let mut reading = Reading::new(after, max, room);
		let at = from + reading.take(&data[from..])?;
		self.marked(&reading.events, first.map(|f| (f, at))).await;
		Ok(Some(reading.events))
	}
	/// Retention with nowhere to save the floor (tests).
	#[cfg(test)]
	pub async fn retain(&self, days: u32) -> Result<Option<Position>, LogError> {
		self.retain_with(days, None, |_| async { Ok(()) }).await
	}

	/// Delete what is older than `days` from object storage, oldest first, never the newest segment.
	/// The new floor is saved by `save` and set here BEFORE anything is deleted, so a delete that fails or a
	/// core that stops midway leaves the floor at or past every segment gone; a segment
	/// still there below the floor is only space. Returns the new floor when it moved.
	pub async fn retain_with<F, Fut>(
		&self,
		days: u32,
		keep_from: Option<Position>,
		save: F,
	) -> Result<Option<Position>, LogError>
	where
		F: Fn(Position) -> Fut,
		Fut: std::future::Future<Output = Result<(), String>>,
	{
		let cutoff = now_micros() - i64::from(days) * 86_400 * 1_000_000;
		let prefix = Self::object_prefix(&self.store, &self.pipeline, &self.node);
		let shipped = self.shipped();
		let mut floor = None;
		// Never the newest segment, however old and wherever the slot is: its last transaction is what a
		// restart on a copy whose slot is behind it checks (`begin`). One is deleted only once a newer one
		// is listed.
		let mut held: Option<(String, Position)> = None;
		let mut doomed: Vec<String> = Vec::new();
		let mut after: Option<String> = None;
		'pages: loop {
			let page = self
				.store
				.s3
				.list_after(&prefix, after.as_deref(), 1000)
				.await
				.map_err(|e| LogError::Storage(e.to_string()))?;
			let Some(end) = page.last() else {
				break;
			};
			after = Some(end.key.clone());
			for object in &page {
				let Some((_, last)) = parse_segment_name(&object.key) else {
					continue;
				};
				// `keep_from`: a first copy running reads this node's log from its first snapshot on, however
				// long it takes; what it will read is kept past the retention days.
				let keep = object.last_modified.is_none_or(|t| t >= cutoff)
					|| last >= shipped
					|| keep_from.is_some_and(|k| last >= k);
				if let Some((key, l)) = held.take() {
					doomed.push(key);
					floor = Some(l);
				}
				if keep {
					break 'pages;
				}
				held = Some((object.key.clone(), last));
			}
			if page.len() < 1000 {
				break;
			}
		}
		let Some(f) = floor else {
			return Ok(None);
		};
		// Saved, then set for the readers here, then deleted: a failed save changes nothing.
		save(f).await.map_err(LogError::Storage)?;
		{
			let mut inner = self.inner.lock().await;
			inner.floor = inner.floor.max(f);
		}
		for key in &doomed {
			self.store
				.s3
				.delete(key)
				.await
				.map_err(|e| LogError::Storage(e.to_string()))?;
		}
		Ok(floor)
	}
}

/// A directory's size, for the status.
pub async fn dir_bytes(dir: &Path) -> u64 {
	let mut total = 0;
	let mut stack = vec![dir.to_path_buf()];
	while let Some(d) = stack.pop() {
		let Ok(mut entries) = tokio::fs::read_dir(&d).await else {
			continue;
		};
		while let Ok(Some(entry)) = entries.next_entry().await {
			match entry.metadata().await {
				Ok(m) if m.is_dir() => stack.push(entry.path()),
				Ok(m) => total += m.len(),
				Err(_) => {}
			}
		}
	}
	total
}

#[cfg(test)]
pub(crate) mod tests {
	use super::*;

	/// A log that never ships (object storage refusing is the same for the budget: nothing is
	/// shipped, so nothing may be evicted).
	pub(crate) fn unshipped_log(budget: u64, dir: &std::path::Path) -> Arc<NodeLog> {
		unshipped_log_expecting(budget, dir, Position::ZERO, None)
	}

	/// The same, opened as a node whose log was stored up to `shipped`, its last change `expect`.
	fn unshipped_log_expecting(
		budget: u64,
		dir: &std::path::Path,
		shipped: Position,
		expect: Option<(u64, Option<u32>)>,
	) -> Arc<NodeLog> {
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some("http://127.0.0.1:9".into()),
			dir.join("none.json"),
		);
		log_on(s3, budget, dir, shipped, expect)
	}

	/// A node's log over `s3`, stored up to `shipped`.
	fn log_on(
		s3: crate::s3::S3,
		budget: u64,
		dir: &std::path::Path,
		shipped: Position,
		expect: Option<(u64, Option<u32>)>,
	) -> Arc<NodeLog> {
		let store = Store::new(s3, "p/".into(), dir.to_path_buf(), budget);
		Arc::new(NodeLog {
			store,
			pipeline: "p_1".into(),
			node: "home".into(),
			inner: Mutex::new(Inner {
				open: Vec::new(),
				open_first: None,
				marks: VecDeque::new(),
				local: BTreeMap::new(),
				local_from: shipped,
				last_appended: shipped,
				shipped,
				floor: Position::ZERO,
				failing_since: None,
				seal_failing: None,
				cache: None,
				expect,
				opened_at: Position::ZERO,
				last_xid: expect.and_then(|(_, xid)| xid),
				last_stored: None,
				told_waiting: None,
			}),
			appended: watch::channel(shipped).0,
			shipping: std::sync::atomic::AtomicBool::new(false),
			shipped: watch::channel(shipped).0,
			stored_bytes: std::sync::atomic::AtomicU64::new(u64::MAX),
		})
	}

	fn change(lsn: u64) -> Event {
		let mut e: Event = serde_json::from_value(serde_json::json!({
			"id": "x", "node": "home", "lsn": crate::event::lsn_text(lsn), "seq": 0, "xid": 1,
			"commit_time": "2026-12-20T00:00:00.000000Z", "schema": "public", "table": "t", "op": "insert",
			"key": {"id": lsn}, "after": {"id": lsn, "pad": "x".repeat(900)}, "source": "project"
		}))
		.expect("an event");
		e.id = format!("home/{lsn}/0");
		e
	}

	/// An object storage stand-in: a listing (sorted, `start-after`, `max-keys`) and deletes, every object
	/// `days_old` days old unless named in `fresh`.
	async fn stand_in(
		keys: &[String],
		days_old: i64,
		fresh: &[String],
	) -> (String, Arc<std::sync::Mutex<BTreeMap<String, i64>>>) {
		stand_in_failing(keys, days_old, fresh, None).await
	}

	/// The stand-in, its `fail_delete`th delete (from 1) answered 500.
	async fn stand_in_failing(
		keys: &[String],
		days_old: i64,
		fresh: &[String],
		fail_delete: Option<usize>,
	) -> (String, Arc<std::sync::Mutex<BTreeMap<String, i64>>>) {
		use axum::extract::{Path as UrlPath, Query, State};
		type Objects = Arc<std::sync::Mutex<BTreeMap<String, i64>>>;
		let now = now_micros();
		let objects: Objects = Arc::new(std::sync::Mutex::new(
			keys.iter()
				.map(|k| {
					let age = if fresh.contains(k) { 0 } else { days_old };
					(k.clone(), now - age * 86_400 * 1_000_000)
				})
				.collect(),
		));
		async fn list(
			State(o): State<Objects>,
			Query(q): Query<std::collections::HashMap<String, String>>,
		) -> String {
			let prefix = q.get("prefix").cloned().unwrap_or_default();
			let after = q.get("start-after").cloned().unwrap_or_default();
			let max: usize = q
				.get("max-keys")
				.and_then(|m| m.parse().ok())
				.unwrap_or(1000);
			let o = o.lock().expect("the objects");
			let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
			for (k, t) in o
				.iter()
				.filter(|(k, _)| k.starts_with(&prefix) && **k > after)
				.take(max)
			{
				let at = crate::event::rfc3339_micros(*t);
				xml.push_str(&format!(
					"<Contents><Key>{k}</Key><LastModified>{at}</LastModified></Contents>"
				));
			}
			xml + "</ListBucketResult>"
		}
		type Deletes = Arc<std::sync::Mutex<(usize, Option<usize>)>>;
		async fn delete(
			State((o, d)): State<(Objects, Deletes)>,
			UrlPath(key): UrlPath<String>,
		) -> axum::http::StatusCode {
			let mut d = d.lock().expect("the deletes");
			d.0 += 1;
			if Some(d.0) == d.1 {
				return axum::http::StatusCode::INTERNAL_SERVER_ERROR;
			}
			o.lock().expect("the objects").remove(&key);
			axum::http::StatusCode::NO_CONTENT
		}
		async fn list_of(
			State((o, _)): State<(Objects, Deletes)>,
			q: Query<std::collections::HashMap<String, String>>,
		) -> String {
			list(State(o), q).await
		}
		let deletes: Deletes = Arc::new(std::sync::Mutex::new((0, fail_delete)));
		let app = axum::Router::new()
			.route("/b/", axum::routing::get(list_of))
			.route("/b/{*key}", axum::routing::delete(delete))
			.with_state((objects.clone(), deletes));
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
			.await
			.expect("a port");
		let address = format!("http://{}", listener.local_addr().expect("an address"));
		tokio::spawn(async move { axum::serve(listener, app).await });
		(address, objects)
	}

	// The reader's side: retention that sets the floor and deletes a segment after a read has
	// checked the floor, before it lists, must make that read a gap, never the next segment served as if
	// nothing were missing.
	/// A stand-in serving these objects (list, get), and its address.
	async fn object_store(objects: Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>) -> String {
		use axum::extract::{Path as UrlPath, Query, State};
		type Objects = Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>;
		async fn list(
			State(o): State<Objects>,
			Query(q): Query<std::collections::HashMap<String, String>>,
		) -> String {
			let prefix = q.get("prefix").cloned().unwrap_or_default();
			let after = q.get("start-after").cloned().unwrap_or_default();
			let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
			for (k, v) in o
				.lock()
				.expect("the objects")
				.iter()
				.filter(|(k, _)| k.starts_with(&prefix) && **k > after)
			{
				xml.push_str(&format!(
					"<Contents><Key>{k}</Key><LastModified>2026-12-20T00:00:00.000000Z</LastModified><Size>{}</Size></Contents>",
					v.len()
				));
			}
			xml + "</ListBucketResult>"
		}
		async fn get(
			State(o): State<Objects>,
			UrlPath(key): UrlPath<String>,
		) -> Result<Vec<u8>, axum::http::StatusCode> {
			o.lock()
				.expect("the objects")
				.get(&key)
				.cloned()
				.ok_or(axum::http::StatusCode::NOT_FOUND)
		}
		async fn put(
			State(o): State<Objects>,
			UrlPath(key): UrlPath<String>,
			body: axum::body::Bytes,
		) -> axum::http::StatusCode {
			o.lock().expect("the objects").insert(key, body.to_vec());
			axum::http::StatusCode::OK
		}
		let app = axum::Router::new()
			.route("/b/", axum::routing::get(list))
			.route("/b/{*key}", axum::routing::get(get).put(put))
			.with_state(objects);
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
			.await
			.expect("a port");
		let address = format!("http://{}", listener.local_addr().expect("an address"));
		tokio::spawn(async move { axum::serve(listener, app).await });
		address
	}

	// A segment stored before the first count (stored_bytes not known yet) leaves it unknown, and never overflows
	// adding to it (a debug build stopped shipping at the first segment); counted, each one adds its bytes.
	#[tokio::test]
	async fn storing_before_the_first_count_keeps_it_unknown() {
		let dir = std::env::temp_dir().join(format!("pheme-count-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let objects = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
		let address = object_store(objects.clone()).await;
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(address),
			dir.join("aws.json"),
		);
		let log = log_on(s3, 1 << 20, &dir, Position::ZERO, None);
		log.append(vec![change(10)]).await.expect("appended");
		log.flush().await.expect("stored");
		assert_eq!(log.stored_bytes(), None);
		let counted = log.count_stored().await.expect("counted");
		log.append(vec![change(20)]).await.expect("appended");
		log.flush().await.expect("stored");
		let segments: u64 = objects
			.lock()
			.expect("the objects")
			.iter()
			.filter(|(k, _)| !k.ends_with(".head"))
			.map(|(_, v)| v.len() as u64)
			.sum();
		assert!(log.stored_bytes().is_some_and(|n| n > counted));
		assert_eq!(log.stored_bytes(), Some(segments));
		let _ = std::fs::remove_dir_all(&dir);
	}

	// The head: a quiet node restarted with its head written reads on from its local copy (the
	// head is beside the node's segments, never listed with them); with its newest segment gone, a read
	// before it is a gap, though nothing after it names it.
	#[tokio::test]
	async fn the_head_finds_the_newest_segment_and_its_loss() {
		let dir = std::env::temp_dir().join(format!("pheme-head-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let p = |lsn| Position::new(lsn, 0);
		let segment = |lsn: u64, previous: Option<u64>| {
			let mut out = Vec::new();
			encode(&change(lsn), &mut out);
			(
				format!(
					"p/p_1/home/{}",
					stored_segment_name(p(lsn - 5), p(lsn + 4), previous.map(p))
				),
				out,
			)
		};
		let head = ("p/p_1/home.head".to_string(), p(29).key().into_bytes());
		for newest_gone in [false, true] {
			let mut objects: BTreeMap<String, Vec<u8>> =
				[segment(15, None), segment(25, Some(19)), head.clone()]
					.into_iter()
					.collect();
			if newest_gone {
				objects.remove(&segment(25, Some(19)).0);
			}
			let address = object_store(Arc::new(std::sync::Mutex::new(objects))).await;
			let s3 = crate::s3::S3::new(
				"b".into(),
				"us-west-2".into(),
				Some(address),
				dir.join("aws.json"),
			);
			let store = Store::new(s3, "p/".into(), dir.clone(), 1 << 20);
			// A quiet node: its slot moved on to 100.
			let log = NodeLog::open_with(store, "p_1", "home", p(100), Position::ZERO, false)
				.await
				.expect("opened");
			assert_eq!(log.inner.lock().await.last_stored, Some(p(29)));
			match (newest_gone, log.read_after(p(29), 10).await) {
				(_, Ok(e)) => assert!(e.is_empty(), "caught up, nothing to read"),
				(_, Err(e)) => panic!("a caught-up read: {e}"),
			}
			match (newest_gone, log.read_after(p(19), 10).await) {
				(false, Ok(e)) => assert_eq!(e.len(), 1, "the change at 25"),
				(true, Err(LogError::Gap(at))) => assert_eq!(at, p(29)),
				(gone, other) => panic!("newest gone {gone}: {other:?}"),
			}
		}
	}

	// A segment missing from object storage, whatever took it (a bucket rule, a hand, a bug),
	// is a gap: the segment after it names its predecessor's last position.
	#[tokio::test]
	async fn a_missing_segment_is_a_gap() {
		use axum::extract::{Path as UrlPath, Query, State};
		let dir = std::env::temp_dir().join(format!("pheme-missing-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let p = |lsn| Position::new(lsn, 0);
		let segment = |lsn: u64, previous: Option<u64>| {
			let mut out = Vec::new();
			encode(&change(lsn), &mut out);
			(
				format!(
					"p/p_1/home/{}",
					stored_segment_name(p(lsn - 5), p(lsn + 4), previous.map(p))
				),
				out,
			)
		};
		type Objects = Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>;
		// The second segment (20..29) is gone; the third names it as its predecessor.
		let objects: Objects = Arc::new(std::sync::Mutex::new(
			[segment(15, None), segment(35, Some(29))]
				.into_iter()
				.collect(),
		));
		async fn list(
			State(o): State<Objects>,
			Query(q): Query<std::collections::HashMap<String, String>>,
		) -> String {
			let prefix = q.get("prefix").cloned().unwrap_or_default();
			let after = q.get("start-after").cloned().unwrap_or_default();
			let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
			for k in o
				.lock()
				.expect("the objects")
				.keys()
				.filter(|k| k.starts_with(&prefix) && **k > after)
			{
				xml.push_str(&format!(
					"<Contents><Key>{k}</Key><LastModified>2026-12-20T00:00:00.000000Z</LastModified></Contents>"
				));
			}
			xml + "</ListBucketResult>"
		}
		async fn get(
			State(o): State<Objects>,
			UrlPath(key): UrlPath<String>,
		) -> Result<Vec<u8>, axum::http::StatusCode> {
			o.lock()
				.expect("the objects")
				.get(&key)
				.cloned()
				.ok_or(axum::http::StatusCode::NOT_FOUND)
		}
		let app = axum::Router::new()
			.route("/b/", axum::routing::get(list))
			.route("/b/{*key}", axum::routing::get(get))
			.with_state(objects.clone());
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
			.await
			.expect("a port");
		let address = format!("http://{}", listener.local_addr().expect("an address"));
		tokio::spawn(async move { axum::serve(listener, app).await });
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(address),
			dir.join("aws.json"),
		);
		let log = log_on(s3, 1 << 20, &dir, p(100), None);
		// Read after the first segment: the next one listed names 29 as its predecessor, past 19.
		match log.read_after(p(19), 10).await {
			Err(LogError::Gap(at)) => assert_eq!(at, p(29)),
			other => panic!("served as if nothing were missing: {other:?}"),
		}
		// Old names (no predecessor) stay readable.
		assert_eq!(
			parse_segment_name(&segment(15, None).0),
			Some((p(10), p(19)))
		);
		assert_eq!(
			parse_segment_name(&segment(35, Some(29)).0),
			Some((p(30), p(39)))
		);
		assert_eq!(parse_segment_previous(&segment(15, None).0), None);
	}

	#[tokio::test]
	async fn a_read_racing_retention_is_a_gap() {
		use axum::extract::{Path as UrlPath, Query, State};
		let dir = std::env::temp_dir().join(format!("pheme-race-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let p = |lsn| Position::new(lsn, 0);
		let segment = |lsn: u64| {
			let mut out = Vec::new();
			encode(&change(lsn), &mut out);
			(
				format!("p/p_1/home/{}", segment_name(p(lsn - 5), p(lsn + 4))),
				out,
			)
		};
		type Objects = Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>;
		type Log = Arc<std::sync::OnceLock<Arc<NodeLog>>>;
		let objects: Objects = Arc::new(std::sync::Mutex::new(
			[segment(15), segment(25), segment(35)]
				.into_iter()
				.collect(),
		));
		let log_cell: Log = Arc::new(std::sync::OnceLock::new());
		async fn list(
			State((o, log)): State<(Objects, Log)>,
			Query(q): Query<std::collections::HashMap<String, String>>,
		) -> String {
			// Retention runs now, between the read's floor check and this listing: the floor first, then the
			// oldest segment goes.
			if let Some(log) = log.get() {
				log.inner.try_lock().expect("the log is not locked").floor = Position::new(19, 0);
			}
			let mut o = o.lock().expect("the objects");
			let first = o.keys().next().cloned();
			if let Some(k) = first.filter(|k| k.contains("000000000000000A")) {
				o.remove(&k);
			}
			let prefix = q.get("prefix").cloned().unwrap_or_default();
			let after = q.get("start-after").cloned().unwrap_or_default();
			let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
			for k in o.keys().filter(|k| k.starts_with(&prefix) && **k > after) {
				xml.push_str(&format!(
					"<Contents><Key>{k}</Key><LastModified>2026-12-20T00:00:00.000000Z</LastModified></Contents>"
				));
			}
			xml + "</ListBucketResult>"
		}
		async fn get(
			State((o, _)): State<(Objects, Log)>,
			UrlPath(key): UrlPath<String>,
		) -> Result<Vec<u8>, axum::http::StatusCode> {
			o.lock()
				.expect("the objects")
				.get(&key)
				.cloned()
				.ok_or(axum::http::StatusCode::NOT_FOUND)
		}
		let app = axum::Router::new()
			.route("/b/", axum::routing::get(list))
			.route("/b/{*key}", axum::routing::get(get))
			.with_state((objects.clone(), log_cell.clone()));
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
			.await
			.expect("a port");
		let address = format!("http://{}", listener.local_addr().expect("an address"));
		tokio::spawn(async move { axum::serve(listener, app).await });
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(address),
			dir.join("aws.json"),
		);
		let log = log_on(s3, 1 << 20, &dir, p(100), None);
		let _ = log_cell.set(log.clone());
		// Read after 12: the change at 15 is in the segment retention deletes meanwhile.
		match log.read_after(p(12), 10).await {
			Err(LogError::Gap(floor)) => assert_eq!(floor, p(19)),
			other => panic!("served as if nothing were missing: {other:?}"),
		}
	}

	// A delete that fails midway must leave the floor at or past every segment already gone,
	// or a destination behind it is served the next segment as if nothing were missing.
	#[tokio::test]
	async fn retention_records_its_floor_before_a_delete_can_fail() {
		let dir = std::env::temp_dir().join(format!("pheme-retain-fail-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let p = |lsn| Position::new(lsn, 0);
		let names: Vec<String> = [(10, 19), (20, 29), (30, 39), (40, 49)]
			.iter()
			.map(|(f, l)| format!("p/p_1/home/{}", segment_name(p(*f), p(*l))))
			.collect();
		let (address, objects) = stand_in_failing(&names, 10, &names[3..], Some(2)).await;
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(address),
			dir.join("aws.json"),
		);
		let log = log_on(s3, 1 << 20, &dir, p(100), None);
		assert!(log.retain(7).await.is_err(), "the second delete fails");
		let gone_to = names
			.iter()
			.zip([19, 29, 39, 49])
			.filter(|(n, _)| !objects.lock().expect("the objects").contains_key(*n))
			.map(|(_, l)| l)
			.max();
		assert_eq!(
			gone_to,
			Some(19),
			"the first segment went, the second did not"
		);
		assert!(
			log.floor().await >= p(19),
			"the floor covers the deleted segment"
		);
	}

	/// A first copy running reads the log from its first snapshot: what it will read stays past retention.
	#[tokio::test]
	async fn retention_keeps_what_a_running_copy_reads() {
		let dir = std::env::temp_dir().join(format!("pheme-retain-copy-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let p = |lsn| Position::new(lsn, 0);
		let names: Vec<String> = [(10, 19), (20, 29), (30, 39), (40, 49)]
			.iter()
			.map(|(f, l)| format!("p/p_1/home/{}", segment_name(p(*f), p(*l))))
			.collect();
		let (address, objects) = stand_in(&names, 10, &[]).await;
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(address),
			dir.join("aws.json"),
		);
		let log = log_on(s3, 1 << 20, &dir, p(100), None);
		// The copy's first snapshot at 25: the segment holding 20..29 and every later one stay.
		let floor = log
			.retain_with(7, Some(p(24)), |_| async { Ok(()) })
			.await
			.expect("retention");
		assert_eq!(floor, Some(p(19)));
		let left: Vec<String> = objects
			.lock()
			.expect("the objects")
			.keys()
			.cloned()
			.collect();
		assert_eq!(
			left,
			names[1..].to_vec(),
			"only what the copy will not read goes"
		);
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[tokio::test]
	async fn the_oldest_stored_change_after_a_place_is_the_one_retention_deletes_first() {
		let dir = std::env::temp_dir().join(format!("pheme-next-stored-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let p = |lsn| Position::new(lsn, 0);
		let names: Vec<String> = [(10, 19, None), (20, 29, Some(19)), (30, 39, Some(29))]
			.iter()
			.map(|(f, l, before)| {
				format!(
					"p/p_1/home/{}",
					stored_segment_name(p(*f), p(*l), before.map(p))
				)
			})
			.collect();
		let (address, objects) = stand_in(&names, 5, &names[2..]).await;
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(address),
			dir.join("aws.json"),
		);
		let log = log_on(s3, 1 << 20, &dir, p(100), None);
		log.inner.lock().await.last_stored = Some(p(39));
		let days = |at: Option<(Position, Option<i64>)>| {
			at.map(|(last, t)| (last, (now_micros() - t.expect("a time")) / 86_400_000_000))
		};
		let next = |at: u64| log.next_stored(p(at));
		assert_eq!(days(next(9).await.expect("listed")), Some((p(19), 5)));
		// In the middle of a segment: that one, not the next; at its end, the next.
		assert_eq!(days(next(24).await.expect("listed")), Some((p(29), 5)));
		assert_eq!(days(next(29).await.expect("listed")), Some((p(39), 0)));
		// Everything stored is behind it, however far the slot is past it: a quiet database.
		assert_eq!(next(39).await.expect("listed"), None);
		assert_eq!(next(70).await.expect("listed"), None);
		assert_eq!(next(100).await.expect("listed"), None);
		// A segment it needs is gone, whether or not the floor says so.
		objects.lock().expect("the objects").remove(&names[1]);
		assert!(matches!(next(24).await, Err(LogError::Gap(_))));
		objects.lock().expect("the objects").clear();
		assert!(matches!(next(35).await, Err(LogError::Gap(_))));
		log.inner.lock().await.floor = p(29);
		assert!(matches!(next(24).await, Err(LogError::Gap(_))));
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[tokio::test]
	async fn what_an_earlier_stream_stored_of_a_node_goes_whole_and_no_other_nodes() {
		let dir = std::env::temp_dir().join(format!("pheme-forget-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let p = |lsn| Position::new(lsn, 0);
		let mut names: Vec<String> = (1..=40)
			.map(|n| format!("p/p_1/home/{}", segment_name(p(n * 10), p(n * 10 + 9))))
			.collect();
		names.push(format!("p/p_1/home2/{}", segment_name(p(10), p(19))));
		names.push(format!("p/p_2/home/{}", segment_name(p(10), p(19))));
		names.push(format!("p2/p_1/home/{}", segment_name(p(10), p(19))));
		let (address, objects) = stand_in(&names, 1, &[]).await;
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(address),
			dir.join("aws.json"),
		);
		let log = log_on(s3, 1 << 20, &dir, p(0), None);
		let forgot = NodeLog::forget(&log.store, "p_1", "home").await;
		assert_eq!(forgot.expect("deleted"), 40);
		let left: Vec<String> = objects
			.lock()
			.expect("the objects")
			.keys()
			.cloned()
			.collect();
		assert_eq!(left, names[40..].to_vec());
		let again = NodeLog::forget(&log.store, "p_1", "home").await;
		assert_eq!(again.expect("nothing left"), 0);
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[tokio::test]
	async fn retention_never_deletes_the_newest_segment() {
		let dir = std::env::temp_dir().join(format!("pheme-retain-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).expect("a directory");
		std::fs::write(
			dir.join("aws.json"),
			r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
		)
		.expect("credentials");
		let p = |lsn| Position::new(lsn, 0);
		let names: Vec<String> = [(10, 19), (20, 29), (30, 39)]
			.iter()
			.map(|(f, l)| format!("p/p_1/home/{}", segment_name(p(*f), p(*l))))
			.collect();
		// Every segment past retention, the slot (`shipped`, as an open sets it) past all of them: a quiet node.
		let (address, objects) = stand_in(&names, 10, &[]).await;
		let s3 = |a: &str| {
			crate::s3::S3::new(
				"b".into(),
				"us-west-2".into(),
				Some(a.to_string()),
				dir.join("aws.json"),
			)
		};
		let log = log_on(s3(&address), 1 << 20, &dir, p(100), None);
		assert_eq!(log.retain(7).await.expect("retention"), Some(p(29)));
		let left: Vec<String> = objects
			.lock()
			.expect("the objects")
			.keys()
			.cloned()
			.collect();
		assert_eq!(left, [names[2].clone()], "the newest segment is kept");
		assert_eq!(log.floor().await, p(29));
		// Again: the newest stays, the floor does not move.
		assert_eq!(log.retain(7).await.expect("retention"), None);
		assert_eq!(objects.lock().expect("the objects").len(), 1);
		// A newer segment inside retention: every older one goes.
		let (address, objects) = stand_in(&names, 10, &names[2..]).await;
		let log = log_on(s3(&address), 1 << 20, &dir, p(100), None);
		assert_eq!(log.retain(7).await.expect("retention"), Some(p(29)));
		let left: Vec<String> = objects
			.lock()
			.expect("the objects")
			.keys()
			.cloned()
			.collect();
		assert_eq!(left, [names[2].clone()]);
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[tokio::test]
	async fn a_node_that_never_had_the_last_stored_transaction_is_stopped_not_read_past() {
		let dir = std::env::temp_dir().join(format!("pheme-diverged-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
		let stored = Position::new(30, 4);
		let log = |expect| unshipped_log_expecting(1 << 20, &dir, stored, expect);
		// The same history: earlier transactions, then the stored one, then newer ones.
		let same = log(Some((30, Some(7))));
		for (lsn, xid) in [(20, 6), (30, 7), (40, 8), (50, 9)] {
			same.begin(lsn, xid).await.expect("the same history");
		}
		// Whatever our filters keep of it: the check is on the transaction, before them.
		same.append(vec![change(40)]).await.expect("newer");
		// Another transaction at its commit lsn.
		let other = log(Some((30, Some(7))));
		other.begin(20, 6).await.expect("earlier");
		assert!(matches!(
			other.begin(30, 9).await,
			Err(LogError::Diverged(30))
		));
		// None at it: the node goes past it.
		let past = log(Some((30, Some(7))));
		assert!(matches!(
			past.begin(35, 9).await,
			Err(LogError::Diverged(30))
		));
		// Nothing stored after the slot's position: nothing to check.
		let fresh = log(None);
		fresh.begin(35, 9).await.expect("no stored tail");
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[tokio::test]
	async fn a_reconnect_is_checked_as_a_restart_and_a_slot_position_is_not_a_read() {
		let dir = std::env::temp_dir().join(format!("pheme-arm-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
		// Opened where a (synced) slot restarts, nothing stored past it: no change held, nothing to check.
		let log = unshipped_log_expecting(1 << 20, &dir, Position::new(50, u32::MAX), None);
		log.inner.lock().await.opened_at = Position::new(50, u32::MAX);
		assert_eq!(log.holds_changes().await, None);
		log.arm(Position::new(10, 0)).await;
		log.begin(60, 1).await.expect("nothing armed");
		// Changes appended in this process, then a reconnect to a copy whose slot restarts before them.
		let mut e = change(70);
		e.xid = Some(9);
		log.append(vec![e]).await.expect("appended");
		assert_eq!(log.holds_changes().await, Some(Position::new(70, 0)));
		log.arm(Position::new(60, u32::MAX)).await;
		assert!(matches!(
			log.begin(75, 4).await,
			Err(LogError::Diverged(70))
		));
		// The same history: it comes again.
		log.arm(Position::new(60, u32::MAX)).await;
		log.begin(70, 9).await.expect("the same history");
		// A slot past it: nothing to check.
		log.arm(Position::new(70, u32::MAX)).await;
		log.begin(80, 5).await.expect("confirmed past it");
		// A transaction appended in part (a large one flushed in pieces), the connection dropped inside it,
		// the same server again: its BEGIN (the same commit lsn and xid) comes again and clears the check.
		let mut piece = change(90);
		piece.xid = Some(11);
		log.append(vec![piece]).await.expect("a piece");
		log.arm(Position::new(80, u32::MAX)).await;
		log.begin(90, 11)
			.await
			.expect("the same transaction begun again");
		// A brand-new node (or one whose slot the core just made): opened at the slot's start, nothing held.
		let fresh = unshipped_log_expecting(1 << 20, &dir, Position::ZERO, None);
		assert_eq!(fresh.holds_changes().await, None);
		fresh.arm(Position::ZERO).await;
		assert!(fresh.inner.lock().await.expect.is_none());
		let _ = std::fs::remove_dir_all(&dir);
	}

	/// For another Postgres: whole transactions, whatever was asked for, over sealed and open segments; the one whose
	/// rest is to come is left; the one no read can hold comes in parts.
	#[tokio::test]
	async fn a_transaction_that_fits_is_read_whole() {
		let dir = std::env::temp_dir().join(format!("pheme-whole-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
		let log = unshipped_log(1 << 30, &dir);
		let of = |lsn: u64, seqs: std::ops::Range<u32>, size: usize, more: bool| -> Vec<Event> {
			let mut all: Vec<Event> = seqs
				.map(|seq| {
					let mut e = change(lsn);
					e.id = Event::make_id("home", Position::new(lsn, seq));
					e.seq = seq;
					e.after = Some(serde_json::Map::from_iter([(
						"x".to_string(),
						"y".repeat(size).into(),
					)]));
					e
				})
				.collect();
			all.last_mut().expect("some").more = more;
			all
		};
		let places = |events: &[Event]| -> Vec<(u64, u32)> {
			let at = events.iter().filter_map(Event::position);
			at.map(|p| (p.lsn, p.seq)).collect()
		};
		log.append(of(10, 0..1, 10, false)).await.expect("one");
		log.append(of(20, 0..3, 10, true))
			.await
			.expect("its first piece");
		// One asked for: one given, and not the next, which is not whole yet.
		let (some, waits) = log
			.read_transactions(Position::ZERO, 1)
			.await
			.expect("read");
		assert_eq!((places(&some), waits), (vec![(10, 0)], None));
		let (some, _) = log
			.read_transactions(Position::ZERO, 9)
			.await
			.expect("read");
		assert_eq!(places(&some), vec![(10, 0)]);
		// Nothing but it: nothing yet, and its commit time is known.
		let after = Position::new(10, 0);
		let (some, waits) = log.read_transactions(after, 1).await.expect("read");
		assert!(some.is_empty() && waits.is_some());
		// Its rest, in another segment: all of it, though one was asked for, and nobody waits for the next one.
		log.seal().await.expect("sealed");
		log.append(of(20, 3..40, 10, false))
			.await
			.expect("its rest");
		let (some, waits) = log.read_transactions(after, 1).await.expect("read");
		assert_eq!((some.len(), waits), (40, None));
		// Two transactions, asked for 41 changes: the second whole too.
		log.append(of(30, 0..5, 10, false)).await.expect("another");
		let (some, _) = log.read_transactions(after, 41).await.expect("read");
		assert_eq!(some.len(), 45);
		// One of 3 MB after others is not cut by the room they took: it comes with the next read, whole.
		log.append(of(40, 0..2, 1 << 20, false))
			.await
			.expect("2 MB");
		log.append(of(50, 0..3, 1 << 20, false))
			.await
			.expect("3 MB");
		let (some, _) = log
			.read_transactions(Position::new(30, 4), 100)
			.await
			.expect("read");
		assert_eq!(places(&some), vec![(40, 0), (40, 1)]);
		let (some, _) = log
			.read_transactions(Position::new(40, 1), 1)
			.await
			.expect("read");
		assert_eq!(some.len(), 3);
		// One of 12 MB comes in parts, before its end is there too.
		log.append(of(60, 0..6, 1 << 20, false))
			.await
			.expect("6 MB");
		let after = Position::new(50, 2);
		let (some, _) = log.read_transactions(after, 1).await.expect("read");
		assert!((4..6).contains(&some.len()), "{}", some.len());
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[tokio::test]
	async fn every_change_is_read_once_whatever_is_open_or_sealed() {
		let dir = std::env::temp_dir().join(format!("pheme-marks-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
		let log = unshipped_log(1 << 30, &dir);
		let (mut at, mut read) = (Position::ZERO, Vec::new());
		for lsn in 1..=300u64 {
			let mut e = change(lsn);
			// Every 50th is larger than a read gives: it comes alone.
			let size = if lsn % 50 == 0 { READ_BYTES + 1 } else { 10 };
			let mut row = serde_json::Map::new();
			row.insert("v".into(), "x".repeat(size).into());
			e.after = Some(row);
			log.append(vec![e]).await.expect("room");
			if lsn % 37 == 0 {
				log.seal().await.expect("sealed");
			}
			if lsn % 3 == 0 {
				let some = log.read_after(at, 2).await.expect("read");
				let weight: usize = some.iter().map(Event::weight).sum();
				assert!(some.len() <= 1 || weight < 2 * READ_BYTES + 1000);
				at = some.last().and_then(Event::position).unwrap_or(at);
				read.extend(some.iter().filter_map(|e| e.position().map(|p| p.lsn)));
			}
		}
		loop {
			let some = log.read_after(at, 7).await.expect("read");
			let Some(last) = some.last().and_then(Event::position) else {
				break;
			};
			at = last;
			read.extend(some.iter().filter_map(|e| e.position().map(|p| p.lsn)));
		}
		assert_eq!(read, (1..=300).collect::<Vec<u64>>());
		// Read again from the middle, where no read ended.
		let again = log
			.read_after(Position::new(120, 0), 3)
			.await
			.expect("read");
		let lsns: Vec<u64> = again
			.iter()
			.filter_map(|e| e.position().map(|p| p.lsn))
			.collect();
		assert_eq!(lsns, [121, 122, 123]);
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[tokio::test]
	async fn the_local_log_never_passes_its_budget() {
		let dir = std::env::temp_dir().join(format!("pheme-budget-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
		let budget = 200 * 1024;
		let log = unshipped_log(budget, &dir);
		let mut refused = false;
		for lsn in 1..2_000u64 {
			match log.append(vec![change(lsn)]).await {
				Ok(()) => {}
				Err(LogError::Full(..)) => {
					refused = true;
					break;
				}
				Err(e) => panic!("{e}"),
			}
			if lsn % 50 == 0 {
				let _ = log.seal().await;
				log.evict().await;
			}
			assert!(log.store.held() <= budget);
		}
		assert!(refused, "the budget was never reached");
		let _ = log.seal().await;
		log.evict().await;
		let on_disk: u64 = walk(&dir);
		assert!(
			on_disk <= budget,
			"{on_disk} bytes on disk past a budget of {budget}"
		);
		assert!(matches!(
			log.append(vec![change(9_999)]).await,
			Err(LogError::Full(..))
		));
		let _ = std::fs::remove_dir_all(&dir);
	}

	/// A log whose segments are in object storage takes changes faster than the clock drops them: room is made as they come.
	#[tokio::test]
	async fn a_log_that_is_stored_never_refuses() {
		let dir = std::env::temp_dir().join(format!("pheme-room-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
		let budget = 200 * 1024;
		let log = unshipped_log(budget, &dir);
		for lsn in 1..5_000u64 {
			log.append(vec![change(lsn)]).await.expect("there is room");
			assert!(log.store.held() <= budget);
			if lsn % 50 == 0 {
				let _ = log.seal().await;
				for s in log.inner.lock().await.local.values_mut() {
					s.shipped = true;
				}
			}
		}
		let _ = std::fs::remove_dir_all(&dir);
	}

	fn walk(dir: &std::path::Path) -> u64 {
		std::fs::read_dir(dir)
			.map(|it| {
				it.flatten()
					.map(|e| {
						let p = e.path();
						if p.is_dir() {
							walk(&p)
						} else {
							e.metadata().map_or(0, |m| m.len())
						}
					})
					.sum()
			})
			.unwrap_or(0)
	}

	use crate::event::{Op, Source};

	fn event(lsn: u64, seq: u32) -> Event {
		let p = Position::new(lsn, seq);
		Event {
			id: Event::make_id("home", p),
			node: "home".into(),
			lsn: crate::event::lsn_text(lsn),
			seq,
			xid: Some(1),
			commit_time: crate::event::rfc3339_micros(now_micros()),
			schema: "public".into(),
			table: "t".into(),
			op: Op::Insert,
			key: Default::default(),
			before: None,
			after: None,
			unchanged: Vec::new(),
			source: Source::Project,
			marker: None,
			more: false,
		}
	}

	#[test]
	fn records_round_trip_and_are_checked() {
		let mut data = Vec::new();
		encode(&event(10, 0), &mut data);
		encode(&event(10, 1), &mut data);
		let back = decode(&data).unwrap();
		assert_eq!(back.len(), 2);
		assert_eq!(back[1].position(), Some(Position::new(10, 1)));
		let last = data.len() - 1;
		data[last] ^= 1;
		assert!(matches!(decode(&data), Err(LogError::Damaged(_))));
	}

	#[test]
	fn names_sort_by_what_they_hold() {
		let a = segment_name(Position::new(1, 0), Position::new(5, 2));
		let b = segment_name(Position::new(6, 0), Position::new(9, 0));
		assert!(a < b);
		assert_eq!(
			parse_segment_name(&format!("x/p/home/{b}")),
			Some((Position::new(6, 0), Position::new(9, 0)))
		);
		// A listing after position 5/2's key starts with the segment that ENDS there or later.
		let after = Position::new(5, 2).key();
		assert!(a.as_str() > after.as_str());
		let after = Position::new(5, 3).key();
		assert!(a.as_str() < after.as_str() && b.as_str() > after.as_str());
	}

	#[test]
	fn a_remote_read_starts_past_the_segment_that_ends_at_its_place() {
		let a = segment_name(Position::new(1, 0), Position::new(5, 2));
		let b = segment_name(Position::new(6, 0), Position::new(9, 0));
		// `read_remote` lists after `<after>_~`: the segment ending AT `after` sorts before it.
		let start = format!("{}_~", Position::new(5, 2).key());
		assert!(a.as_str() < start.as_str());
		assert!(b.as_str() > start.as_str());
	}
}
