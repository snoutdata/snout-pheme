//! Two sources that read one binlog, brought to the same commit, so that one place holds for both (`added.rs`).
//!
//! The added tables' source says when it is close. The main source stops after a commit. The other stops at that one, or
//! where it is if it is past it, and then the main source reads on to there. Each saves its place where it stops.
//!
//! This only brings them together. Whether they are at one place is asked of the two saved places, in the transaction that
//! makes them one (`Door::join`), so a fault in who waits for whom, and when, costs a meeting.
//!
//! **Not so `Reader::is_at`.** The place that is saved is the one it says yes to, and that transaction believes it: a yes
//! too early leaves changes out for good, one too late brings them twice. Three builds with such a fault each failed
//! `it-private-added.sh` that way. Whoever changes it, or what makes `between` true in `follow.rs`, runs all of its steps.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::BinlogPosition;

/// The added tables' source is close when it gets, within this, to where the main source was.
pub(super) const CLOSE: Duration = Duration::from_secs(1);
/// The longest one stands still for the other. Well within the hold of its place, and MySQL's patience with a reader.
pub(super) const STANDS: Duration = Duration::from_secs(30);
/// After a meeting that came to nothing.
pub(super) const NEXT_TRY: Duration = Duration::from_secs(60);
/// How often both look for each other while nothing comes from the binlog.
pub(super) const LOOKS: Duration = Duration::from_millis(100);

/// A place between two transactions of the binlog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Spot {
	pub file: String,
	pub pos: u64,
}

impl Spot {
	fn number(&self) -> Option<u64> {
		BinlogPosition {
			file: self.file.clone(),
			pos: self.pos,
			..BinlogPosition::default()
		}
		.lsn()
	}
}

/// A source as it is before it reads its next event.
#[derive(Debug, Clone)]
pub(super) struct Reader {
	/// After the last commit it read.
	pub at: Spot,
	/// The end of the last event it read in that file, 0 before the first.
	pub read_to: u64,
	/// Everything it read is done with: nothing is open, and it may stop.
	pub between: bool,
}

impl Reader {
	/// Everything before `spot` is read, and nothing after it. There may be no commit just before it: a new file begins
	/// with events that change nothing, and a snapshot's place is after them.
	fn is_at(&self, spot: &Spot) -> bool {
		self.between
			&& self.at.file == spot.file
			&& (self.at.pos == spot.pos || (self.at.pos < spot.pos && self.read_to >= spot.pos))
	}

	fn is_past(&self, spot: &Spot) -> bool {
		self.at.number() > spot.number()
	}
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Step {
	#[default]
	Apart,
	/// The added tables' source is close.
	Close,
	/// The main source stands here, its place saved.
	Main(Spot),
	/// The added tables' source stands here, its place saved in the opening of this number.
	Added(Spot, i64),
	/// The main source makes the two one.
	Joining,
	Joined,
}

/// What a source does before its next event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Next {
	ReadOn,
	/// Close enough to say so.
	Near,
	/// Stop, and save this place.
	Stand(Spot),
}

#[derive(Debug, Default)]
pub(super) struct Meet {
	step: watch::Sender<Step>,
	/// Where the main source is, while it follows.
	main: Mutex<Option<Spot>>,
	/// Where the main source was, and when the other saw it there.
	seen: Mutex<Option<(Spot, Instant)>>,
	not_before: Mutex<Option<Instant>>,
	stopped: AtomicBool,
}

impl Meet {
	/// The added tables' source waits for a person: the main one has nothing to meet.
	pub fn stop(&self) {
		self.stopped.store(true, Ordering::Relaxed);
	}

	pub fn is_stopped(&self) -> bool {
		self.stopped.load(Ordering::Relaxed)
	}

	/// The main source, before its next event.
	pub fn main_next(&self, now: &Reader) -> Next {
		if now.between {
			*self.main.lock().expect("the main source's place") = Some(now.at.clone());
		}
		let step = self.step.borrow().clone();
		match step {
			Step::Close if now.between => Next::Stand(now.at.clone()),
			Step::Added(spot, _) if now.is_at(&spot) => Next::Stand(spot),
			Step::Added(spot, _) if now.is_past(&spot) => {
				self.part();
				Next::ReadOn
			}
			_ => Next::ReadOn,
		}
	}

	/// The added tables' source, before its next event.
	pub fn added_next(&self, now: &Reader) -> Next {
		let step = self.step.borrow().clone();
		match step {
			Step::Apart if now.between && !stays_apart() && self.is_near(now) => Next::Near,
			Step::Main(spot) if now.is_at(&spot) => Next::Stand(spot),
			Step::Main(spot) if now.between && now.is_past(&spot) => Next::Stand(now.at.clone()),
			_ => Next::ReadOn,
		}
	}

	fn is_near(&self, now: &Reader) -> bool {
		let mut not_before = self.not_before.lock().expect("the next try");
		if not_before.is_some_and(|t| Instant::now() < t) {
			return false;
		}
		*not_before = None;
		let mut seen = self.seen.lock().expect("the main source's place");
		let Some((spot, when)) = &*seen else {
			let main = self.main.lock().expect("the main source's place").clone();
			*seen = main.map(|spot| (spot, Instant::now()));
			return false;
		};
		if !now.is_at(spot) && !now.is_past(spot) {
			return false;
		}
		let near = when.elapsed() < CLOSE;
		*seen = None;
		near
	}

	fn turn(&self, turn: impl FnOnce(&Step) -> Option<Step>) -> bool {
		self.step.send_if_modified(|step| match turn(step) {
			Some(next) => {
				tracing::debug!(step = ?next, "the two sources");
				*step = next;
				true
			}
			None => false,
		})
	}

	pub fn near(&self) {
		self.turn(|step| (*step == Step::Apart).then_some(Step::Close));
	}

	/// The main source stands at `spot`, saved. The other's opening when that one stands there too: the two are to be
	/// made one now, and the other waits until it hears how it went.
	pub fn main_stands(&self, spot: &Spot) -> Option<i64> {
		let mut both = None;
		self.turn(|step| match step {
			Step::Close => Some(Step::Main(spot.clone())),
			Step::Added(at, epoch) if at == spot => {
				both = Some(*epoch);
				Some(Step::Joining)
			}
			_ => None,
		});
		both
	}

	/// The added tables' source stands at `spot`, saved. False when the main source has gone on meanwhile.
	pub fn added_stands(&self, spot: &Spot, epoch: i64) -> bool {
		self.turn(|step| matches!(step, Step::Main(_)).then(|| Step::Added(spot.clone(), epoch)))
	}

	pub fn joined(&self) {
		self.turn(|_| Some(Step::Joined));
	}

	/// This meeting came to nothing: both read on, and another is tried later.
	pub fn part(&self) {
		if self.turn(|step| (!matches!(step, Step::Apart | Step::Joined)).then_some(Step::Apart)) {
			*self.not_before.lock().expect("the next try") = Some(Instant::now() + NEXT_TRY);
		}
	}

	/// The main source does not follow any more. What it was making one is, or is not: its next run reads the place.
	pub fn main_left(&self) {
		*self.main.lock().expect("the main source's place") = None;
		*self.seen.lock().expect("the main source's place") = None;
		self.part();
	}

	/// The added tables' source does not follow any more. While the main source makes the two one, that goes on without it.
	pub fn added_left(&self) {
		*self.seen.lock().expect("the main source's place") = None;
		self.turn(|step| {
			matches!(step, Step::Close | Step::Main(_) | Step::Added(..)).then_some(Step::Apart)
		});
	}

	/// The main source waits for the other's answer, a while at most.
	pub async fn main_waits(&self, at_most: Duration) {
		let mut step = self.step.subscribe();
		let _ = tokio::time::timeout(
			at_most,
			step.wait_for(|step| !matches!(step, Step::Main(_))),
		)
		.await;
	}

	pub fn main_is_waiting(&self) -> bool {
		matches!(*self.step.borrow(), Step::Main(_))
	}

	/// The added tables' source waits for the main one to get there, and to make the two one. Whether it did.
	pub async fn added_waits(&self) -> bool {
		let mut step = self.step.subscribe();
		let came = tokio::time::timeout(
			STANDS,
			step.wait_for(|step| !matches!(step, Step::Added(..))),
		)
		.await
		.is_ok();
		if !came {
			// Unless the main source got there just now.
			let gone = self.turn(|step| matches!(step, Step::Added(..)).then_some(Step::Apart));
			if gone {
				*self.not_before.lock().expect("the next try") = Some(Instant::now() + NEXT_TRY);
			}
		}
		let ended = step.wait_for(|step| *step != Step::Joining).await;
		ended.is_ok_and(|step| *step == Step::Joined)
	}
}

/// Added tables that never join, for the tests of what happens to them until then: a debug build's alone.
#[cfg(debug_assertions)]
fn stays_apart() -> bool {
	std::env::var_os("PHEME_TEST_APART").is_some()
}

#[cfg(not(debug_assertions))]
fn stays_apart() -> bool {
	false
}

#[cfg(test)]
#[path = "meet_tests.rs"]
mod tests;
