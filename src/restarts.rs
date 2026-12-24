//! The times Pheme ended without being told to: the core, killed or crashed, and each connector's process. Several in a short
//! while are told in the status and stay told across the restarts themselves: between two of them everything looks well.
//!
//! The core keeps them on its disk (`restarts.json`). It leaves a mark there while it runs, and one that starts and finds the
//! mark counts an end. A connector's process is told by its supervisor when those before it ended, and tells the core.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::api_types::PipelineStatus;

/// Several: this many within `WITHIN`.
const SEVERAL: usize = 3;
/// Seconds.
pub const WITHIN: i64 = 600;

const CORE: &str = "";

pub struct Restarts {
	file: PathBuf,
	mark: PathBuf,
	/// Seconds since 1970, by connector; the core's under `CORE`.
	ends: Mutex<BTreeMap<String, BTreeSet<i64>>>,
}

pub fn seconds() -> i64 {
	crate::event::now_micros() / 1_000_000
}

impl Restarts {
	/// At the core's start.
	pub fn open(dir: &Path, now: i64) -> Restarts {
		let (file, mark) = (dir.join("restarts.json"), dir.join("running"));
		let ends = std::fs::read(&file)
			.ok()
			.and_then(|text| serde_json::from_slice(&text).ok())
			.unwrap_or_default();
		let restarts = Restarts {
			file,
			mark,
			ends: Mutex::new(ends),
		};
		if restarts.mark.exists() {
			restarts.add(CORE, &[now], now);
		} else if let Err(e) = std::fs::write(&restarts.mark, b"") {
			tracing::warn!("marking that the core runs: {e}");
		}
		restarts
	}

	/// The core was told to stop.
	pub fn stopping(&self) {
		let _ = std::fs::remove_file(&self.mark);
	}

	/// A connector's ends, as often as it tells them.
	pub fn connector(&self, id: &str, ends: &[i64], now: i64) {
		if !ends.is_empty() {
			self.add(id, ends, now);
		}
	}

	fn add(&self, whose: &str, some: &[i64], now: i64) {
		let mut ends = self.ends.lock().expect("the restarts");
		let before = ends.clone();
		ends.entry(whose.to_string()).or_default().extend(some);
		for times in ends.values_mut() {
			times.retain(|t| now - t < WITHIN && *t <= now + 60);
		}
		ends.retain(|_, times| !times.is_empty());
		if *ends == before {
			return;
		}
		// Whole or not at all: the next end may come while it is written.
		let new = self.file.with_extension("new");
		let text = serde_json::to_vec(&*ends).unwrap_or_default();
		if let Err(e) = std::fs::write(&new, text).and_then(|()| std::fs::rename(&new, &self.file))
		{
			tracing::warn!("keeping the restarts: {e}");
		}
	}

	fn count(&self, whose: &str, now: i64) -> usize {
		let ends = self.ends.lock().expect("the restarts");
		let recent = |times: &BTreeSet<i64>| times.iter().filter(|t| now - **t < WITHIN).count();
		ends.get(whose).map_or(0, recent)
	}

	/// The sentence in place of what a stream says, but for what is worse: a gap, or a stop.
	pub fn tell(&self, pipelines: &mut [PipelineStatus], now: i64) {
		let core = self.count(CORE, now);
		for p in pipelines {
			// One that lost its place lost it for every destination.
			let lost = p.nodes.iter().any(|n| worse(&n.state));
			for node in &mut p.nodes {
				if core >= SEVERAL && !worse(&node.state) {
					node.detail = Some(sentence(core));
				}
			}
			for c in &mut p.connectors {
				let n = core.max(self.count(&c.id, now));
				if n >= SEVERAL && !lost && !worse(&c.state) {
					c.state = "retrying".into();
					c.detail = Some(sentence(n));
				}
			}
		}
	}
}

/// Changes are lost to it, or it will not go on by itself: its own words say so.
fn worse(state: &str) -> bool {
	!matches!(
		state,
		"live" | "retrying" | "copying" | "waiting" | "starting" | "reading" | "connecting"
	)
}

fn sentence(n: usize) -> String {
	format!(
		"Pheme stopped unexpectedly {n} times in the last 10 minutes and was started again. Your changes are kept meanwhile and will be sent once it runs steadily."
	)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::api_types::{ConnectorStatus, NodeStatus};

	fn status(node: &str, connector: &str) -> Vec<PipelineStatus> {
		vec![PipelineStatus {
			id: "p1".into(),
			nodes: vec![NodeStatus {
				node: "home".into(),
				state: node.into(),
				detail: None,
				delay_ms: None,
				retained_bytes: None,
				shipped: None,
				stored_bytes: None,
				local_bytes: None,
			}],
			connectors: vec![ConnectorStatus {
				id: "c1".into(),
				state: connector.into(),
				detail: (connector == "gap").then(|| "changes are gone".into()),
				..Default::default()
			}],
		}]
	}

	#[test]
	fn three_ends_in_ten_minutes_are_told_across_the_restarts() {
		let dir = tempfile::tempdir().expect("a directory");
		// The first start of all is no restart, and one after a stop is none.
		Restarts::open(dir.path(), 1000).stopping();
		Restarts::open(dir.path(), 1010);
		Restarts::open(dir.path(), 1020);
		let two = Restarts::open(dir.path(), 1030);
		let mut told = status("reading", "live");
		two.tell(&mut told, 1030);
		assert_eq!(told[0].connectors[0].state, "live");
		let three = Restarts::open(dir.path(), 1040);
		three.tell(&mut told, 1040);
		assert_eq!(told[0].connectors[0].state, "retrying");
		let said = "Pheme stopped unexpectedly 3 times in the last 10 minutes and was started again. Your changes are kept meanwhile and will be sent once it runs steadily.";
		assert_eq!(told[0].connectors[0].detail.as_deref(), Some(said));
		assert_eq!(told[0].nodes[0].detail.as_deref(), Some(said));
		// And over, once it has run for a while.
		let mut told = status("reading", "live");
		three.tell(&mut told, 1040 + WITHIN);
		assert_eq!(told[0].connectors[0].detail, None);
	}

	/// "Your changes are kept" is not said of a stream that has lost some, or that stands still.
	#[test]
	fn a_gap_and_a_stop_keep_their_own_words() {
		let dir = tempfile::tempdir().expect("a directory");
		let restarts = Restarts::open(dir.path(), 1000);
		restarts.connector("c1", &[900, 950, 990], 1000);
		// Told twice, counted once.
		restarts.connector("c1", &[900, 950, 990], 1001);
		let mut told = status("lost", "gap");
		restarts.tell(&mut told, 1001);
		assert_eq!(told[0].connectors[0].state, "gap");
		assert_eq!(
			told[0].connectors[0].detail.as_deref(),
			Some("changes are gone")
		);
		let mut told = status("lost", "live");
		restarts.tell(&mut told, 1001);
		assert_eq!(told[0].connectors[0].detail, None);
		let mut told = status("reading", "stopped");
		restarts.tell(&mut told, 1001);
		assert_eq!(told[0].connectors[0].state, "stopped");
		let mut told = status("reading", "retrying");
		restarts.tell(&mut told, 1001);
		assert!(
			told[0].connectors[0]
				.detail
				.as_deref()
				.is_some_and(|d| d.contains(" 3 times "))
		);
		// The core did not end: its nodes say nothing.
		assert_eq!(told[0].nodes[0].detail, None);
	}
}
