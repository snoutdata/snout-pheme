//! When each connector last asked the core for anything. What a connector says of itself is the last word it gave: one that hangs, or
//! whose process is gone, would stay `live` with nothing arriving. After `QUIET` without a request the status says that instead.
//!
//! Work keeps no connector quiet that long: a source asks every 5 s while it follows, a destination waits 60 s at most for its next
//! batch, and what takes longer is told to be under way (`connect/steps.rs`).

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::api_types::PipelineStatus;
use crate::source::node_name;

pub const QUIET: Duration = Duration::from_secs(120);

pub struct Heard {
	/// The core's start: one not heard since is quiet from then on.
	since: Instant,
	last: Mutex<HashMap<String, Instant>>,
}

impl Heard {
	pub fn new(now: Instant) -> Heard {
		Heard {
			since: now,
			last: Mutex::new(HashMap::new()),
		}
	}

	pub fn from(&self, connector: &str, now: Instant) {
		let mut last = self.last.lock().expect("when each was heard");
		match last.get_mut(connector) {
			Some(at) => *at = now,
			None => {
				last.insert(connector.to_string(), now);
			}
		}
	}

	/// In place of `live` and `copying`, of those that are quiet. Every other word says already that something is the matter.
	pub fn tell(&self, pipelines: &mut [PipelineStatus], now: Instant) {
		let last = self.last.lock().expect("when each was heard");
		for p in pipelines {
			for c in &mut p.connectors {
				let at = last.get(&c.id).copied().unwrap_or(self.since);
				let quiet = now.saturating_duration_since(at);
				if quiet < QUIET || !matches!(c.state.as_str(), "live" | "copying") {
					continue;
				}
				c.state = "retrying".into();
				c.detail = Some(sentence(quiet));
				// A source's node counts from the changes it was given: with none coming, its 0 would say that all is here.
				for node in p.nodes.iter_mut().filter(|n| n.node == node_name(&c.id)) {
					node.delay_ms = None;
					node.detail.get_or_insert_with(|| sentence(quiet));
				}
			}
		}
	}
}

fn sentence(quiet: Duration) -> String {
	format!(
		"This connector has not been heard from for {} minutes, so its changes are waiting. It goes on from where it stopped once it runs again.",
		quiet.as_secs() / 60
	)
}

#[cfg(test)]
mod tests;
