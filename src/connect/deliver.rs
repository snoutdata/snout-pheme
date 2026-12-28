//! The one delivery loop every destination runs: get a batch,
//! deliver it, ack it. A failure is retried with backoff (1 s doubling to 60 s), reported as
//! `retrying` with the error, and never skipped; with `set_aside_after: n`, once the destination has
//! refused the batch's events n times (`Cause::Event`; an outage never counts) the batch is set aside
//! through the core and the loop goes on.
//!
//! The core may restart while a batch is out: it answers the ack with 409, and the batch is dropped
//! here and asked for again, from the last place the core saved.
//!
//! A destination only implements `Destination::deliver`. When it can tell that part of a batch
//! arrived (a webhook lane, the first SQS entries, confirmed RabbitMQ messages), it marks them in a
//! `Progress`, so the retry sends only the rest and per-row order is kept.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use crate::api_types::{Batch, ChildState, ChildStatus, ConnectorConfig, SetAside};
use crate::connect::api::{Core, CoreError};
use crate::connect::steps::Steps;
use crate::event::Event;
use crate::turns::{SMALL, Turns};

/// Whether a failure is about the events or about the destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
	/// The destination read the events and will not take them: only this counts towards
	/// `set_aside_after`.
	Event,
	/// It could not be asked, or it answered about itself (unreachable, a timeout, 5xx, throttling, a
	/// login, a setting): the events wait, however long.
	Outage,
	/// It has nothing to call the destination with yet (an SQS connector before the host has written
	/// its credentials): an outage reported as `waiting`, never `retrying`, and never set aside.
	Waiting,
}

/// Why a destination did not take a batch: the sentence the status and the alert show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
	pub text: String,
	pub cause: Cause,
	/// The ids of the events it is about, where it is not the whole batch: only those are set aside.
	pub events: Vec<String>,
}

impl Refusal {
	pub fn event(text: impl Into<String>) -> Refusal {
		Refusal {
			text: text.into(),
			cause: Cause::Event,
			events: Vec::new(),
		}
	}

	/// The same, about these events alone.
	pub fn of(self, events: Vec<String>) -> Refusal {
		Refusal { events, ..self }
	}

	pub fn outage(text: impl Into<String>) -> Refusal {
		Refusal {
			text: text.into(),
			cause: Cause::Outage,
			events: Vec::new(),
		}
	}

	pub fn waiting(text: impl Into<String>) -> Refusal {
		Refusal {
			text: text.into(),
			cause: Cause::Waiting,
			events: Vec::new(),
		}
	}
}

impl fmt::Display for Refusal {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(&self.text)
	}
}

/// A sentence alone is an outage: nothing is ever set aside for a failure nobody classed.
impl From<String> for Refusal {
	fn from(s: String) -> Refusal {
		Refusal::outage(s)
	}
}

/// Only used through generics in this crate, so the futures' auto traits do not matter.
#[allow(async_fn_in_trait)]
pub trait Destination {
	/// Deliver these events, in order. `Ok` once the destination has every one of them; the same
	/// batch (same `batch_id`) comes again after a refusal.
	async fn deliver(&mut self, batch_id: &str, events: &[Event]) -> Result<(), Refusal>;

	/// These events were refused together, as often as it takes to set them aside, and which of them it was is not known.
	/// True: from now on they are sent one by one, in their order. False: they stand and fall together.
	fn one_by_one(&mut self, _events: &[String]) -> bool {
		false
	}

	/// Where its `deliver` tells each step it takes: a call, a transaction.
	fn steps(&self) -> Steps {
		Steps::default()
	}

	/// Its last `deliver` was ended before it answered.
	fn given_up(&mut self) {}

	/// A large batch has ended, whichever way. On return nothing of it is held any more, buffers of connections included:
	/// the core hears of the end only then, and gives the memory's turn to another connector at once.
	async fn let_go(&mut self) {}
}

/// Which events of the current batch a destination already has.
#[derive(Debug, Default)]
pub struct Progress {
	batch_id: String,
	done: HashSet<String>,
	/// Those that go in calls of their own: their call was refused, and not said for which of them.
	alone: HashSet<String>,
	pub steps: Steps,
}

impl Progress {
	/// Start on a batch; a new batch forgets the last one's.
	pub fn begin(&mut self, batch_id: &str) {
		if self.batch_id != batch_id {
			self.batch_id = batch_id.to_string();
			self.done.clear();
			self.alone.clear();
		}
	}

	pub fn goes_alone(&self, event_id: &str) -> bool {
		self.alone.contains(event_id)
	}

	/// For `Destination::one_by_one`.
	pub fn one_by_one(&mut self, events: &[String]) -> bool {
		self.alone.extend(events.iter().cloned());
		true
	}

	/// Events that could go together, cut so that each that goes alone does. Their order stays.
	pub fn together<'e>(&self, events: Vec<&'e Event>) -> Vec<Vec<&'e Event>> {
		let mut out: Vec<Vec<&Event>> = Vec::new();
		let mut open = false;
		for e in events {
			let alone = self.goes_alone(&e.id);
			match out.last_mut().filter(|_| open && !alone) {
				Some(some) => some.push(e),
				None => out.push(vec![e]),
			}
			open = !alone;
		}
		out
	}

	pub fn mark(&mut self, event_id: &str) {
		self.done.insert(event_id.to_string());
	}

	pub fn has(&self, event_id: &str) -> bool {
		self.done.contains(event_id)
	}

	/// The events still to send, in their order.
	pub fn pending<'a>(&self, events: &'a [Event]) -> Vec<&'a Event> {
		events
			.iter()
			.filter(|e| !self.done.contains(&e.id))
			.collect()
	}
}

/// 1 s doubling to 60 s.
#[derive(Debug, Clone, Copy)]
pub struct Backoff {
	pub first: Duration,
	pub max: Duration,
}

impl Backoff {
	pub const STANDARD: Backoff = Backoff {
		first: Duration::from_secs(1),
		max: Duration::from_secs(60),
	};

	/// The wait after the `attempts`-th failure (from 1).
	pub fn after(&self, attempts: u32) -> Duration {
		let doublings = attempts.saturating_sub(1).min(16);
		self.first.saturating_mul(1 << doublings).min(self.max)
	}
}

/// What follows a failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
	Retry(Duration),
	SetAside,
}

/// After `attempts` failures on one batch.
pub fn after_failure(attempts: u32, set_aside_after: Option<u32>, backoff: &Backoff) -> Next {
	match set_aside_after {
		Some(n) if attempts >= n.max(1) => Next::SetAside,
		_ => Next::Retry(backoff.after(attempts)),
	}
}

/// How one connector takes its batches (its `ConnectorConfig`).
#[derive(Debug, Clone)]
pub struct Delivery {
	pub connector: String,
	pub max_batch: u32,
	/// The long poll: the core answers 204 after this long with nothing.
	pub wait_ms: u64,
	pub keys_only: bool,
	pub set_aside_after: Option<u32>,
	pub backoff: Backoff,
}

/// The shortest long poll, so an idle connector asks the core a few times a minute, not in a loop.
const MIN_WAIT_MS: u64 = 10_000;

impl Delivery {
	pub fn new(connector: &str, config: Option<&ConnectorConfig>) -> Delivery {
		Delivery {
			connector: connector.to_string(),
			max_batch: config.map(|c| c.max_batch.max(1)).unwrap_or(1),
			wait_ms: config.map(|c| c.max_wait_ms).unwrap_or(0).max(MIN_WAIT_MS),
			keys_only: config.map(|c| c.keys_only).unwrap_or(false),
			set_aside_after: config.and_then(|c| c.set_aside_after),
			backoff: Backoff::STANDARD,
		}
	}
}

/// How a batch ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
	Delivered {
		attempts: u32,
	},
	SetAside {
		attempts: u32,
	},
	/// The core no longer holds this batch (it restarted meanwhile): nothing was settled, and the
	/// next batch it gives starts at the last place it saved.
	Dropped,
	/// A large one that was not taken: not held while it waits, and to be asked for again.
	LetGo,
}

/// The core failing to give a batch is reported from this many times in a row (a restart is not).
const BATCH_FAILURES_SHOWN: u32 = 5;

/// The loop, for good.
pub async fn run<C: Core, D: Destination>(core: &C, delivery: &Delivery, destination: &mut D) {
	let connector = &delivery.connector;
	report(core, connector, ChildState::Live, None, 0).await;
	let mut failures = 0;
	let mut tried = Tried::default();
	loop {
		match core
			.batch(connector, delivery.max_batch, delivery.wait_ms)
			.await
		{
			Ok(batch) => {
				if failures >= BATCH_FAILURES_SHOWN {
					report(core, connector, ChildState::Live, None, 0).await;
				}
				failures = 0;
				if let Some(batch) = batch {
					let large = weight(&batch) > SMALL;
					let settled = attempt(core, delivery, destination, &batch, &mut tried).await;
					drop(batch);
					if large {
						destination.let_go().await;
					}
					let ended = settle(core, delivery, settled, &tried).await;
					if ended == Outcome::LetGo {
						tokio::time::sleep(delivery.backoff.after(tried.since)).await;
					}
				}
			}
			Err(e) => {
				failures += 1;
				tracing::warn!(connector = %connector, error = %e, "getting a batch");
				if failures >= BATCH_FAILURES_SHOWN {
					let why = Some(format!("no batch: {e}"));
					report(core, connector, ChildState::Retrying, why, failures).await;
				}
				tokio::time::sleep(delivery.backoff.first).await;
			}
		}
	}
}

/// One batch, until it is delivered and acked, set aside, or no longer the core's.
pub async fn deliver_batch<C: Core, D: Destination>(
	core: &C,
	delivery: &Delivery,
	destination: &mut D,
	batch: &Batch,
) -> Outcome {
	let mut tried = Tried::default();
	let settled = attempt(core, delivery, destination, batch, &mut tried).await;
	settle(core, delivery, settled, &tried).await
}

fn weight(batch: &Batch) -> usize {
	batch.events.iter().map(Event::weight).sum()
}

/// What the core is to be told of an attempt, once nothing of the batch is held.
#[derive(Debug)]
enum Settled {
	Delivered,
	SetAside(SetAside),
	/// A large one that was not taken, and why.
	Refused(ChildState, String),
}

async fn settle<C: Core>(
	core: &C,
	delivery: &Delivery,
	settled: Settled,
	tried: &Tried,
) -> Outcome {
	let connector = &delivery.connector;
	let attempts = tried.attempts;
	match settled {
		Settled::Delivered => {
			let told = until_told(core, delivery, "acknowledging a batch", || {
				core.ack(connector, &tried.batch_id)
			})
			.await;
			if attempts > 0 {
				report(core, connector, ChildState::Live, None, 0).await;
			}
			if told {
				Outcome::Delivered {
					attempts: attempts + 1,
				}
			} else {
				Outcome::Dropped
			}
		}
		Settled::SetAside(aside) => {
			let told = until_told(core, delivery, "setting a batch aside", || {
				core.set_aside(connector, &aside)
			})
			.await;
			report(core, connector, ChildState::Live, None, 0).await;
			if told {
				Outcome::SetAside { attempts }
			} else {
				Outcome::Dropped
			}
		}
		Settled::Refused(state, why) => {
			report(core, connector, state, Some(why), attempts).await;
			Outcome::LetGo
		}
	}
}

/// What is known of a batch over its attempts. A large one is not held between two of them: it is let go, and asked for again.
#[derive(Debug, Default)]
struct Tried {
	batch_id: String,
	/// Every failure, for the status; and the destination's refusals of these events alone, for `set_aside_after`.
	attempts: u32,
	refusals: u32,
	/// Failures since the last thing set aside: the wait between two.
	since: u32,
	/// Those refused often enough already, in a call with others: refused alone, they are set aside at once.
	suspects: Vec<String>,
	/// What is set aside of it, and why. The rest is delivered first, then both are told in one call.
	aside: Vec<String>,
	why: String,
}

async fn attempt<C: Core, D: Destination>(
	core: &C,
	delivery: &Delivery,
	destination: &mut D,
	batch: &Batch,
	tried: &mut Tried,
) -> Settled {
	let bytes = weight(batch);
	let large = bytes > SMALL;
	if tried.batch_id != batch.batch_id {
		*tried = Tried {
			batch_id: batch.batch_id.clone(),
			..Tried::default()
		};
	}
	let connector = &delivery.connector;
	// As they came, not copied: a batch may be large.
	let as_is = !delivery.keys_only && !batch.events.iter().any(Event::is_marker);
	let mut events: Cow<'_, [Event]> = if as_is {
		Cow::Borrowed(&batch.events)
	} else {
		let left = batch.events.iter().filter(|e| !e.is_marker());
		left.map(|e| {
			if delivery.keys_only {
				e.keys_only()
			} else {
				e.clone()
			}
		})
		.collect()
	};
	if !tried.aside.is_empty() {
		events.to_mut().retain(|e| !tried.aside.contains(&e.id));
	}
	let steps = destination.steps();
	loop {
		let result = if events.is_empty() {
			Ok(())
		} else {
			let time = Turns::time(bytes);
			let sent = destination.deliver(&batch.batch_id, &events);
			match tokio::time::timeout(if large { time } else { Duration::MAX }, sent).await {
				Ok(result) => result,
				// The others wait for the memory this batch takes.
				Err(_) => {
					destination.given_up();
					Err(Refusal::outage(format!(
						"it did not take a batch of {} MB within {} s",
						bytes.div_ceil(1 << 20),
						time.as_secs()
					)))
				}
			}
		};
		steps.done();
		let refusal = match result {
			Ok(()) if !tried.aside.is_empty() => {
				return Settled::SetAside(SetAside {
					batch_id: batch.batch_id.clone(),
					event_ids: tried.aside.clone(),
					error: tried.why.clone(),
				});
			}
			Ok(()) => return Settled::Delivered,
			Err(refusal) => refusal,
		};
		tried.attempts += 1;
		tried.since += 1;
		tracing::warn!(
			connector = %connector,
			batch = %batch.batch_id,
			attempts = tried.attempts,
			cause = ?refusal.cause,
			error = %refusal,
			"the destination did not take a batch"
		);
		if refusal.cause == Cause::Event {
			tried.refusals += 1;
			let alone = matches!(&refusal.events[..], [one] if tried.suspects.contains(one));
			if alone && delivery.set_aside_after.is_some()
				|| after_failure(tried.refusals, delivery.set_aside_after, &delivery.backoff)
					== Next::SetAside
			{
				if refusal.events.len() > 1 && destination.one_by_one(&refusal.events) {
					tried.suspects.extend(refusal.events);
					continue;
				}
				let ids = if refusal.events.is_empty() {
					events.iter().map(|e| e.id.clone()).collect()
				} else {
					refusal.events
				};
				events.to_mut().retain(|e| !ids.contains(&e.id));
				tried.aside.extend(ids);
				if !tried.why.is_empty() {
					tried.why.push_str("; ");
				}
				tried.why.push_str(&refusal.text);
				(tried.refusals, tried.since) = (0, 0);
				continue;
			}
		}
		let state = if refusal.cause == Cause::Waiting {
			ChildState::Waiting
		} else {
			ChildState::Retrying
		};
		if large {
			return Settled::Refused(state, refusal.text);
		}
		report(core, connector, state, Some(refusal.text), tried.attempts).await;
		tokio::time::sleep(delivery.backoff.after(tried.since)).await;
	}
}

/// Tell the core how a batch ended (an ack, a set-aside), again for as long as it is away. False when
/// it answers that the batch is not the one it holds, or refuses the call: the batch is not settled,
/// and the core gives again whatever is still to deliver.
async fn until_told<C, F, Fut>(core: &C, delivery: &Delivery, what: &str, mut call: F) -> bool
where
	C: Core,
	F: FnMut() -> Fut,
	Fut: Future<Output = Result<(), CoreError>>,
{
	let connector = &delivery.connector;
	let mut attempts = 0;
	loop {
		match call().await {
			Ok(()) => {
				if attempts >= BATCH_FAILURES_SHOWN {
					report(core, connector, ChildState::Live, None, 0).await;
				}
				return true;
			}
			Err(CoreError::Conflict(e)) => {
				tracing::warn!(connector = %connector, error = %e, "{what}: the core no longer holds it; asking for the next one");
				return false;
			}
			Err(CoreError::Refused(e)) => {
				tracing::error!(connector = %connector, error = %e, "{what}: refused; asking for the batch again");
				report(
					core,
					connector,
					ChildState::Retrying,
					Some(format!("{what}: {e}")),
					1,
				)
				.await;
				tokio::time::sleep(delivery.backoff.first).await;
				return false;
			}
			Err(CoreError::Away(e)) => {
				attempts += 1;
				tracing::warn!(connector = %connector, attempts, error = %e, "{what}");
				if attempts >= BATCH_FAILURES_SHOWN {
					let why = Some(format!("{what}: {e}"));
					report(core, connector, ChildState::Retrying, why, attempts).await;
				}
				tokio::time::sleep(delivery.backoff.after(attempts)).await;
			}
		}
	}
}

/// What the child is going through, for the status and alerts. Best effort: a failure is logged.
pub async fn report<C: Core>(
	core: &C,
	connector: &str,
	state: ChildState,
	detail: Option<String>,
	attempts: u32,
) {
	let status = ChildStatus {
		state,
		detail,
		attempts,
	};
	if let Err(e) = core.status(connector, &status).await {
		tracing::warn!(connector, error = %e, "reporting the status");
	}
}

#[cfg(test)]
mod tests {
	use std::cell::RefCell;

	use super::*;
	use crate::api_types::BatchKind;
	use crate::event::{Op, Source};

	#[derive(Default)]
	struct FakeCore {
		calls: RefCell<Vec<String>>,
		/// What the next acks and set-asides answer, in order; then success.
		answers: RefCell<Vec<CoreError>>,
		/// What it gives, in order; then nothing.
		batches: RefCell<std::collections::VecDeque<Batch>>,
	}

	impl FakeCore {
		fn answer(&self) -> Result<(), CoreError> {
			let mut answers = self.answers.borrow_mut();
			if answers.is_empty() {
				Ok(())
			} else {
				Err(answers.remove(0))
			}
		}
	}

	impl Core for FakeCore {
		async fn batch(&self, _: &str, _: u32, _: u64) -> Result<Option<Batch>, CoreError> {
			let next = self.batches.borrow_mut().pop_front();
			if next.is_none() {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
			Ok(next)
		}

		async fn ack(&self, _: &str, batch_id: &str) -> Result<(), CoreError> {
			self.calls.borrow_mut().push(format!("ack {batch_id}"));
			self.answer()
		}

		async fn set_aside(&self, _: &str, set_aside: &SetAside) -> Result<(), CoreError> {
			self.calls.borrow_mut().push(format!(
				"set-aside {} {} {}",
				set_aside.batch_id,
				set_aside.event_ids.join(","),
				set_aside.error
			));
			self.answer()
		}

		async fn status(&self, _: &str, status: &ChildStatus) -> Result<(), CoreError> {
			self.calls
				.borrow_mut()
				.push(format!("status {:?} {}", status.state, status.attempts));
			Ok(())
		}
	}

	/// Refuses the first `refusals` attempts.
	struct FakeDestination {
		refusals: u32,
		refusal: Refusal,
		attempts: u32,
		got: Vec<String>,
	}

	impl Destination for FakeDestination {
		async fn deliver(&mut self, _: &str, events: &[Event]) -> Result<(), Refusal> {
			self.attempts += 1;
			if self.attempts <= self.refusals {
				return Err(self.refusal.clone());
			}
			self.got.extend(events.iter().map(|e| e.id.clone()));
			Ok(())
		}
	}

	fn event(seq: u32, op: Op) -> Event {
		Event {
			id: format!("home/0000000000000001/{seq}"),
			node: "home".into(),
			lsn: "0/1".into(),
			seq,
			xid: None,
			commit_time: "2026-12-20T00:00:00.000000Z".into(),
			schema: "public".into(),
			table: "t".into(),
			op,
			key: Default::default(),
			before: None,
			after: None,
			unchanged: Vec::new(),
			source: Source::Project,
			marker: None,
			more: false,
		}
	}

	fn batch() -> Batch {
		Batch {
			batch_id: "b1".into(),
			kind: BatchKind::Log,
			events: vec![
				event(0, Op::Insert),
				event(1, Op::Marker),
				event(2, Op::Update),
			],
		}
	}

	fn delivery(set_aside_after: Option<u32>) -> Delivery {
		Delivery {
			connector: "c_a1".into(),
			max_batch: 10,
			wait_ms: 0,
			keys_only: false,
			set_aside_after,
			backoff: Backoff {
				first: Duration::ZERO,
				max: Duration::ZERO,
			},
		}
	}

	#[test]
	fn backoff_doubles_to_a_minute() {
		let b = Backoff::STANDARD;
		let waits: Vec<u64> = (1..=8).map(|n| b.after(n).as_secs()).collect();
		assert_eq!(waits, vec![1, 2, 4, 8, 16, 32, 60, 60]);
		assert_eq!(b.after(1_000), Duration::from_secs(60));
	}

	#[test]
	fn set_aside_only_when_asked_and_after_n() {
		let b = Backoff::STANDARD;
		assert_eq!(
			after_failure(50, None, &b),
			Next::Retry(Duration::from_secs(60))
		);
		assert_eq!(
			after_failure(2, Some(3), &b),
			Next::Retry(Duration::from_secs(2))
		);
		assert_eq!(after_failure(3, Some(3), &b), Next::SetAside);
	}

	#[tokio::test]
	async fn retries_until_delivered_never_skips() {
		let core = FakeCore::default();
		let mut dest = FakeDestination {
			refusals: 3,
			refusal: Refusal::event("no"),
			attempts: 0,
			got: Vec::new(),
		};
		let outcome = deliver_batch(&core, &delivery(None), &mut dest, &batch()).await;
		assert_eq!(outcome, Outcome::Delivered { attempts: 4 });
		// The marker is never delivered; the rest in order.
		assert_eq!(
			dest.got,
			vec!["home/0000000000000001/0", "home/0000000000000001/2"]
		);
		assert_eq!(
			core.calls.into_inner(),
			vec![
				"status Retrying 1",
				"status Retrying 2",
				"status Retrying 3",
				"ack b1",
				"status Live 0"
			]
		);
	}

	#[tokio::test]
	async fn sets_aside_after_n_attempts() {
		let core = FakeCore::default();
		let mut dest = FakeDestination {
			refusals: u32::MAX,
			refusal: Refusal::event("no"),
			attempts: 0,
			got: Vec::new(),
		};
		let outcome = deliver_batch(&core, &delivery(Some(2)), &mut dest, &batch()).await;
		assert_eq!(outcome, Outcome::SetAside { attempts: 2 });
		assert_eq!(
			core.calls.into_inner(),
			vec![
				"status Retrying 1",
				"set-aside b1 home/0000000000000001/0,home/0000000000000001/2 no",
				"status Live 0"
			]
		);
	}

	/// The core gives the memory's turn to another connector as soon as it hears that a large batch has ended: it hears it
	/// only once nothing of the batch is held.
	#[tokio::test]
	async fn a_large_batch_is_let_go_before_the_core_hears_of_it() {
		struct Holds<'a>(&'a FakeCore, u32);
		impl Destination for Holds<'_> {
			async fn deliver(&mut self, _: &str, _: &[Event]) -> Result<(), Refusal> {
				self.0.calls.borrow_mut().push("deliver".into());
				self.1 += 1;
				if self.1 == 1 {
					return Err(Refusal::outage("away".to_string()));
				}
				Ok(())
			}
			async fn let_go(&mut self) {
				self.0.calls.borrow_mut().push("let go".into());
			}
		}
		let core = FakeCore::default();
		core.batches.borrow_mut().extend([large(), large()]);
		let mut dest = Holds(&core, 0);
		let delivery = delivery(None);
		let ends = run(&core, &delivery, &mut dest);
		assert!(
			tokio::time::timeout(Duration::from_millis(300), ends)
				.await
				.is_err()
		);
		let calls: Vec<String> = core.calls.borrow().iter().take(7).cloned().collect();
		assert_eq!(
			calls,
			vec![
				"status Live 0",
				"deliver",
				"let go",
				"status Retrying 1",
				"deliver",
				"let go",
				"ack b1"
			]
		);
	}

	fn large() -> Batch {
		let mut e = event(0, Op::Insert);
		e.after = Some(
			[("body".to_string(), "x".repeat(SMALL + 1).into())]
				.into_iter()
				.collect(),
		);
		Batch {
			events: vec![e],
			..batch()
		}
	}

	/// Two transactions of a batch are refused, each with its own words: only their events are set aside, all of them,
	/// and the rest is delivered before that is told.
	#[tokio::test]
	async fn only_the_refused_transactions_are_set_aside() {
		struct Refuses(Vec<String>);
		impl Destination for Refuses {
			async fn deliver(&mut self, _: &str, events: &[Event]) -> Result<(), Refusal> {
				let of = |lsn: &str| -> Vec<String> {
					let all = events.iter().filter(|e| e.lsn == lsn);
					all.map(|e| e.id.clone()).collect()
				};
				for bad in ["0/1", "0/3"] {
					let ids = of(bad);
					if !ids.is_empty() {
						return Err(Refusal {
							events: ids,
							..Refusal::event(format!("no to {bad}"))
						});
					}
				}
				self.0.extend(events.iter().map(|e| e.id.clone()));
				Ok(())
			}
		}
		let at = |lsn: &str, seq: u32| Event {
			id: format!("{lsn}:{seq}"),
			lsn: lsn.into(),
			..event(seq, Op::Insert)
		};
		let core = FakeCore::default();
		let mut dest = Refuses(Vec::new());
		let mut batch = batch();
		batch.events = vec![at("0/1", 0), at("0/1", 1), at("0/2", 0), at("0/3", 0)];
		let outcome = deliver_batch(&core, &delivery(Some(1)), &mut dest, &batch).await;
		assert_eq!(outcome, Outcome::SetAside { attempts: 2 });
		assert_eq!(dest.0, vec!["0/2:0"]);
		assert_eq!(
			core.calls.into_inner(),
			vec![
				"set-aside b1 0/1:0,0/1:1,0/3:0 no to 0/1; no to 0/3",
				"status Live 0"
			]
		);
	}

	/// A call of three is refused, and not for which: after the refusals it takes, each goes alone, and only the bad one is
	/// set aside. Its neighbours arrive once each, in order.
	#[tokio::test]
	async fn a_refused_calls_events_go_one_by_one() {
		struct Calls(Progress, Vec<String>, u32);
		impl Destination for Calls {
			async fn deliver(&mut self, batch_id: &str, events: &[Event]) -> Result<(), Refusal> {
				self.0.begin(batch_id);
				for call in self.0.together(self.0.pending(events)) {
					self.2 += 1;
					let ids: Vec<String> = call.iter().map(|e| e.id.clone()).collect();
					if ids.iter().any(|id| id == "bad") {
						return Err(Refusal::event("422").of(ids));
					}
					ids.iter().for_each(|id| self.0.mark(id));
					self.1.extend(ids);
				}
				Ok(())
			}

			fn one_by_one(&mut self, events: &[String]) -> bool {
				self.0.one_by_one(events)
			}
		}
		let at = |id: &str| Event {
			id: id.into(),
			..event(0, Op::Insert)
		};
		let core = FakeCore::default();
		let mut dest = Calls(Progress::default(), Vec::new(), 0);
		let mut batch = batch();
		batch.events = vec![at("a"), at("bad"), at("c")];
		let outcome = deliver_batch(&core, &delivery(Some(2)), &mut dest, &batch).await;
		assert_eq!(outcome, Outcome::SetAside { attempts: 3 });
		assert_eq!(dest.1, vec!["a", "c"]);
		// Twice together, then a, bad, and c.
		assert_eq!(dest.2, 5);
		let told = core.calls.into_inner();
		assert!(
			told.contains(&"set-aside b1 bad 422".to_string()),
			"{told:?}"
		);
	}

	/// Nothing to call with yet: `waiting` with why, tried again, never set aside, then delivered.
	#[tokio::test]
	async fn waits_for_credentials_and_never_sets_aside() {
		let core = FakeCore::default();
		let mut dest = FakeDestination {
			refusals: 2,
			refusal: Refusal::waiting("waiting for credentials"),
			attempts: 0,
			got: Vec::new(),
		};
		let outcome = deliver_batch(&core, &delivery(Some(1)), &mut dest, &batch()).await;
		assert_eq!(outcome, Outcome::Delivered { attempts: 3 });
		assert_eq!(
			core.calls.into_inner(),
			vec![
				"status Waiting 1",
				"status Waiting 2",
				"ack b1",
				"status Live 0"
			]
		);
	}

	/// 31: the core restarted while the batch was being delivered and does not know it.
	#[tokio::test]
	async fn an_ack_the_core_does_not_know_drops_the_batch() {
		let core = FakeCore {
			answers: RefCell::new(vec![CoreError::Conflict("409".into()); 1_000]),
			..FakeCore::default()
		};
		let mut dest = FakeDestination {
			refusals: 0,
			refusal: Refusal::event("no"),
			attempts: 0,
			got: Vec::new(),
		};
		let outcome = tokio::time::timeout(
			Duration::from_secs(5),
			deliver_batch(&core, &delivery(None), &mut dest, &batch()),
		)
		.await;
		assert_eq!(outcome, Ok(Outcome::Dropped));
		assert_eq!(core.calls.into_inner(), vec!["ack b1"]);
	}

	#[tokio::test]
	async fn a_set_aside_the_core_does_not_know_drops_the_batch() {
		let core = FakeCore {
			answers: RefCell::new(vec![CoreError::Conflict("409".into()); 1_000]),
			..FakeCore::default()
		};
		let mut dest = FakeDestination {
			refusals: u32::MAX,
			refusal: Refusal::event("no"),
			attempts: 0,
			got: Vec::new(),
		};
		let outcome = tokio::time::timeout(
			Duration::from_secs(5),
			deliver_batch(&core, &delivery(Some(1)), &mut dest, &batch()),
		)
		.await;
		assert_eq!(outcome, Ok(Outcome::Dropped));
	}

	#[tokio::test]
	async fn an_ack_is_tried_again_while_the_core_is_away() {
		let core = FakeCore {
			answers: RefCell::new(vec![CoreError::Away("503".into()); 5]),
			..FakeCore::default()
		};
		let mut dest = FakeDestination {
			refusals: 0,
			refusal: Refusal::event("no"),
			attempts: 0,
			got: Vec::new(),
		};
		let outcome = deliver_batch(&core, &delivery(None), &mut dest, &batch()).await;
		assert_eq!(outcome, Outcome::Delivered { attempts: 1 });
		let acks = core.calls.into_inner();
		assert_eq!(acks.iter().filter(|c| *c == "ack b1").count(), 6);
	}

	/// 25: an outage is waited out, whatever `set_aside_after` says.
	#[tokio::test]
	async fn an_outage_never_sets_a_batch_aside() {
		let core = FakeCore::default();
		let mut dest = FakeDestination {
			refusals: 50,
			refusal: Refusal::outage("connection refused"),
			attempts: 0,
			got: Vec::new(),
		};
		let outcome = deliver_batch(&core, &delivery(Some(2)), &mut dest, &batch()).await;
		assert_eq!(outcome, Outcome::Delivered { attempts: 51 });
		assert!(
			!core
				.calls
				.into_inner()
				.iter()
				.any(|c| c.starts_with("set-aside"))
		);
	}

	#[test]
	fn progress_forgets_a_finished_batch() {
		let events = vec![event(0, Op::Insert), event(1, Op::Insert)];
		let mut p = Progress::default();
		p.begin("b1");
		p.mark(&events[0].id);
		assert_eq!(p.pending(&events).len(), 1);
		p.begin("b1");
		assert_eq!(p.pending(&events).len(), 1);
		p.begin("b2");
		assert_eq!(p.pending(&events).len(), 2);
	}
}
