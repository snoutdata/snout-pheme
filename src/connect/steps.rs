//! The step a connector's work is at (a request, a page of a first copy, a transaction) and how long it may take. The core hears of
//! work under way for that long and no longer: work that hangs goes quiet, though its process lives (`heard.rs`).

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

/// Often enough to be heard twice within the core's `QUIET`, with the 60 s a wait for a batch takes.
const TELL_EVERY: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Default)]
pub struct Steps(Arc<Mutex<Option<Instant>>>);

impl Steps {
	/// A step begins, and has ended after `limit`, whichever way. Of several at the same time, the longest counts.
	pub fn within(&self, limit: Duration) {
		let until = Instant::now() + limit;
		let mut now = self.0.lock().expect("the step");
		*now = Some(now.map_or(until, |other| other.max(until)));
	}

	/// The work is over: from here on the connector asks the core by itself.
	pub fn done(&self) {
		*self.0.lock().expect("the step") = None;
	}

	pub fn under_way(&self) -> bool {
		let until = *self.0.lock().expect("the step");
		until.is_some_and(|until| Instant::now() < until)
	}

	/// Tells it, now and then, for good.
	pub async fn tell<F, Fut>(self, mut tell: F)
	where
		F: FnMut() -> Fut,
		Fut: Future<Output = ()>,
	{
		loop {
			tokio::time::sleep(TELL_EVERY).await;
			if self.under_way() {
				tell().await;
			}
		}
	}
}

#[cfg(test)]
mod tests;
