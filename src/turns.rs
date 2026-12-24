//! Large batches, by turns. A batch is held by the core while it is made, and by its connector's process, two or three times
//! over, until it is delivered; twenty connectors that each hold a row of many megabytes are more than either container has.
//!
//! - The core makes large batches one at a time and writes each to its disk (`Given::Disk`): what it holds does not grow with
//!   the number of its connectors.
//! - A connector is given a large batch once its size fits in a budget all of them share, first come, first served. It gives
//!   its share back with the batch's end, and while it waits to try again: one whose destination is away holds nothing, and
//!   one that is slow holds what its batch takes, for `Turns::time` at most.
//! - A batch of up to `SMALL` bytes takes nothing and waits for nobody.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, MutexGuard, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::limit;

/// What a batch may take without a turn.
pub const SMALL: usize = 256 * 1024;

/// The budget without a container's limit.
const ROOM: usize = 64 * 1024 * 1024;

pub struct Turns {
	room: Arc<Semaphore>,
	/// Of the room, in KiB.
	all: u32,
	held: std::sync::Mutex<HashMap<String, (OwnedSemaphorePermit, Instant)>>,
	/// One batch is made at a time, of each: from the local log, from object storage, from a first copy's page. One that waits
	/// for object storage, or for a data node, holds up no other kind.
	near: Mutex<()>,
	far: Mutex<()>,
	copied: Mutex<()>,
}

/// Where a batch's changes come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum From {
	Near,
	Far,
	Copy,
}

impl Turns {
	pub fn new() -> Arc<Turns> {
		Turns::of(limit::core_row_most().min(ROOM))
	}

	fn of(bytes: usize) -> Arc<Turns> {
		let all = (bytes / 1024).max(1) as u32;
		Arc::new(Turns {
			room: Arc::new(Semaphore::new(all as usize)),
			all,
			held: Default::default(),
			near: Default::default(),
			far: Default::default(),
			copied: Default::default(),
		})
	}

	pub async fn making(&self, from: From) -> MutexGuard<'_, ()> {
		match from {
			From::Near => self.near.lock().await,
			From::Far => self.far.lock().await,
			From::Copy => self.copied.lock().await,
		}
	}

	/// How long a connector may try to deliver so many bytes before it gives its turn back (`deliver.rs` ends the attempt).
	pub fn time(bytes: usize) -> Duration {
		Duration::from_secs(60 + bytes as u64 / 125_000)
	}

	/// Room for this connector's batch, by `deadline`. One it has already (its process started again) is kept.
	pub async fn take(&self, connector: &str, bytes: usize, deadline: Instant) -> bool {
		if bytes <= SMALL {
			return true;
		}
		// Its own clock is a little longer than the connector's: that one ends the attempt.
		let until = || Instant::now() + Turns::time(bytes) + Duration::from_secs(15);
		if let Some(turn) = self.held.lock().expect("the turns").get_mut(connector) {
			turn.1 = until();
			return true;
		}
		let share = (bytes.div_ceil(1024) as u32).min(self.all);
		// One future until it is there: it keeps its place in the line.
		let room = self.room.clone().acquire_many_owned(share);
		tokio::pin!(room);
		loop {
			let now = Instant::now();
			self.held
				.lock()
				.expect("the turns")
				.retain(|_, turn| turn.1 > now);
			tokio::select! {
				got = &mut room => {
					let Ok(permit) = got else {
						return false;
					};
					let mut held = self.held.lock().expect("the turns");
					held.insert(connector.to_string(), (permit, until()));
					return true;
				}
				_ = tokio::time::sleep_until(deadline.min(now + Duration::from_secs(1))) => {
					if Instant::now() >= deadline {
						return false;
					}
				}
			}
		}
	}

	pub fn give_back(&self, connector: &str) {
		self.held.lock().expect("the turns").remove(connector);
	}
}

/// A batch as it is given: from memory when it is small, from the core's disk when it is not.
#[derive(Clone)]
pub enum Given {
	Memory(Arc<crate::api_types::Batch>),
	Disk(Arc<Kept>),
}

impl Given {
	pub fn id(&self) -> &str {
		match self {
			Given::Memory(batch) => &batch.batch_id,
			Given::Disk(kept) => &kept.batch_id,
		}
	}
}

/// A batch's JSON on the disk, there until it is settled. It counts as the log's own there.
pub struct Kept {
	pub batch_id: String,
	pub path: PathBuf,
	pub bytes: usize,
	store: Arc<crate::log::Store>,
}

impl Kept {
	/// `dir` is emptied when the core starts: the batches of one that was killed are made again, under new ids, from the places
	/// that were saved.
	pub fn write(
		store: &Arc<crate::log::Store>,
		batch: &crate::api_types::Batch,
	) -> std::io::Result<Kept> {
		use std::io::Write;
		// By the batch: one that is still being sent when it is settled takes only its own file with it.
		let name = crate::sigv4::sha256_hex(batch.batch_id.as_bytes());
		let path = store.given_dir().join(format!("{name}.json"));
		let mut out = std::io::BufWriter::with_capacity(256 * 1024, std::fs::File::create(&path)?);
		serde_json::to_writer(&mut out, batch)?;
		out.flush()?;
		let file = out.get_ref();
		let bytes = file.metadata()?.len();
		if !store.given_more(bytes) {
			let _ = std::fs::remove_file(&path);
			return Err(std::io::Error::other(
				"the disk is full of changes that could not be stored; it is tried again",
			));
		}
		let kept = Kept {
			batch_id: batch.batch_id.clone(),
			path,
			bytes: bytes as usize,
			store: store.clone(),
		};
		// What the disk has not taken counts as the container's memory.
		file.sync_data()?;
		Ok(kept)
	}
}

impl Drop for Kept {
	fn drop(&mut self) {
		let _ = std::fs::remove_file(&self.path);
		self.store.given_less(self.bytes as u64);
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const MB: usize = 1 << 20;

	fn soon() -> Instant {
		Instant::now() + Duration::from_millis(50)
	}

	/// Small ones pass whatever is held; large ones share, wait, keep their order, and get what is given back.
	#[tokio::test(start_paused = true)]
	async fn large_ones_share_and_small_ones_never_wait() {
		let turns = Turns::of(16 * MB);
		assert!(turns.take("slow", 4 * MB, soon()).await);
		assert!(turns.take("b", 12 * MB, soon()).await);
		assert!(!turns.take("c", 4 * MB, soon()).await);
		assert!(turns.take("c", SMALL, soon()).await);
		// Asked for again, it is still its own.
		assert!(turns.take("b", 12 * MB, soon()).await);
		// A row that takes it all is first in the line: one that fits does not pass it.
		let first = {
			let turns = turns.clone();
			tokio::spawn(async move {
				let far = Instant::now() + Duration::from_secs(30);
				turns.take("whole", 40 * MB, far).await
			})
		};
		tokio::time::sleep(Duration::from_millis(5)).await;
		turns.give_back("b");
		assert!(!turns.take("d", 4 * MB, soon()).await);
		turns.give_back("slow");
		assert!(first.await.expect("ran"));
		assert!(!turns.take("d", 4 * MB, soon()).await);
		turns.give_back("whole");
		assert!(turns.take("d", 4 * MB, soon()).await);
	}

	/// One that never came back (its process is gone) does not hold the others up for ever.
	#[tokio::test(start_paused = true)]
	async fn a_turn_ends() {
		let turns = Turns::of(16 * MB);
		assert!(turns.take("gone", 16 * MB, soon()).await);
		let far = Instant::now() + Duration::from_secs(600);
		let began = Instant::now();
		assert!(turns.take("next", MB, far).await);
		let took = began.elapsed();
		assert!(
			took > Turns::time(16 * MB) && took < Turns::time(16 * MB) + Duration::from_secs(20)
		);
	}
}
