//! What `/v1/status` reports of the readers, the logs and the sources' children: each node's delay
//! (never one average), what it holds back, and the local disk. The connectors' part comes from `serve.rs`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use crate::api_types::{ChildStatus, ConnectorStatus, NodeStatus, PipelineStatus};
use crate::log::Store;
use crate::serve::Pipeline;

const STARTING: Duration = Duration::from_secs(60);

pub struct Board {
	pub pipelines: Vec<Arc<Pipeline>>,
	pub store: Arc<Store>,
	since: Instant,
	sources: Mutex<BTreeMap<String, ChildStatus>>,
}

impl Board {
	pub fn new(pipelines: Vec<Arc<Pipeline>>, store: Arc<Store>) -> Board {
		Board {
			pipelines,
			store,
			since: Instant::now(),
			sources: Mutex::new(BTreeMap::new()),
		}
	}

	pub async fn source_child(&self, id: &str, status: ChildStatus) {
		self.sources.lock().await.insert(id.to_string(), status);
	}

	pub async fn local(&self) -> (u64, u64) {
		(self.store.used(), self.store.budget)
	}

	pub async fn pipelines(&self) -> Vec<PipelineStatus> {
		let sources = self.sources.lock().await.clone();
		let mut out = Vec::new();
		for p in &self.pipelines {
			let health = p.health.read().await.clone();
			let mut nodes = Vec::new();
			for (node, log) in p.logs.read().await.iter() {
				let h = health
					.get(node)
					.and_then(|h| h.lock().ok().map(|h| h.clone()))
					.unwrap_or_default();
				// A node Lepis removed has nothing left to read: not a node of the stream any more.
				if h.state == "removed" {
					continue;
				}
				let (state, detail) =
					node_word(&h, log.writable().await, log.storage_failing().await);
				nodes.push(NodeStatus {
					node: node.clone(),
					state,
					detail,
					delay_ms: Some(log.delay_micros().await / 1000),
					retained_bytes: h.retained_bytes,
					shipped: Some(log.shipped().to_string()),
					stored_bytes: log.stored_bytes(),
					local_bytes: Some(log.local_bytes().await),
				});
			}
			for (node, why) in p.unopened.read().await.iter() {
				if nodes.iter().any(|n: &NodeStatus| &n.node == node) {
					continue;
				}
				nodes.push(unopened_status(node, why, self.since.elapsed()));
			}
			let mut connectors = Vec::new();
			for (id, child) in &sources {
				if p.logs
					.read()
					.await
					.contains_key(&crate::source::node_name(id))
				{
					connectors.push(ConnectorStatus {
						id: id.clone(),
						state: format!("{:?}", child.state).to_lowercase(),
						detail: child.detail.clone(),
						delay_ms: None,
						set_aside: 0,
						attempts: child.attempts,
						copied_rows: 0,
						oldest_stored_ms: None,
					});
				}
			}
			out.push(PipelineStatus {
				id: p.id.clone(),
				nodes,
				connectors,
			});
		}
		out
	}
}

/// A node of the shape the core could not open yet (its address refuses it, its server is down): waiting,
/// with why, never absent. Its changes stay in its slot until it is opened.
fn unopened_status(node: &str, why: &str, up: Duration) -> NodeStatus {
	// An outside source's changes wait at the source (its binlog), a project node's in its slot.
	let kept = if node.starts_with("src:") {
		"at its source"
	} else {
		"in its slot"
	};
	// A wait for credentials says so first, for whoever reads the status: past the first minute, in which the host brings them.
	let detail = if why.starts_with("waiting for credentials") && up < STARTING {
		"Pheme has just started.".to_string()
	} else if why.starts_with("waiting for credentials") {
		format!("{why}; its changes wait {kept} and are read once it can")
	} else {
		format!(
			"the node cannot be opened yet ({why}); its changes wait {kept} and are read once it can"
		)
	};
	NodeStatus {
		node: node.to_string(),
		state: "waiting".into(),
		detail: Some(detail),
		delay_ms: None,
		retained_bytes: None,
		shipped: None,
		stored_bytes: None,
		local_bytes: None,
	}
}

/// A node's state and why. One that stopped stays so, whatever its log says: a log that takes nothing now is over by
/// itself once it is stored again, and "stopped" is what somebody has to do something about.
fn node_word(
	h: &crate::reader::Health,
	writable: Result<(), String>,
	failing: Option<(std::time::Duration, String)>,
) -> (String, Option<String>) {
	if h.state == "stopped" {
		return (h.state.clone(), h.detail.clone());
	}
	if let Err(why) = writable {
		return ("waiting".into(), Some(why));
	}
	let state = if h.state.is_empty() {
		"reading".to_string()
	} else {
		h.state.clone()
	};
	let detail = h.detail.clone().or_else(|| {
		// Changes keep coming and are kept on the local disk meanwhile.
		let (for_how_long, error) = failing?;
		let since = crate::event::rfc3339_micros(
			crate::event::now_micros() - for_how_long.as_micros() as i64,
		);
		Some(format!(
			"object storage has not answered since {since}: {error}"
		))
	});
	(state, detail)
}

#[cfg(test)]
mod unopened_tests {
	#[test]
	fn a_full_log_waits_and_never_hides_a_stop() {
		let health = |state: &str, detail: Option<&str>| crate::reader::Health {
			state: state.into(),
			detail: detail.map(str::to_string),
			..Default::default()
		};
		let full = || Err(crate::log::LOG_FULL.to_string());
		assert_eq!(
			super::node_word(&health("reading", None), full(), None),
			("waiting".into(), Some(crate::log::LOG_FULL.into()))
		);
		assert_eq!(
			super::node_word(&health("stopped", Some("the slot is gone")), full(), None),
			("stopped".into(), Some("the slot is gone".into()))
		);
		assert_eq!(
			super::node_word(&health("", None), Ok(()), None),
			("reading".into(), None)
		);
	}

	use super::*;

	#[test]
	fn a_node_the_core_cannot_open_is_shown_waiting_with_why() {
		let s = unopened_status(
			"n5",
			"pg_hba.conf rejects connection (28000)",
			Duration::ZERO,
		);
		assert_eq!(s.state, "waiting");
		let detail = s.detail.unwrap_or_default();
		assert!(detail.contains("pg_hba.conf rejects"), "{detail}");
		assert!(detail.contains("wait in its slot"), "{detail}");
	}

	#[test]
	fn a_source_without_credentials_says_it_waits_for_them_first() {
		let why = crate::s3::S3Error::Credentials(
			"reading /run/pheme/aws.json: No such file or directory".into(),
		)
		.to_string();
		let s = unopened_status("src:c1", &why, Duration::from_secs(5));
		assert!(
			s.detail
				.is_some_and(|d| d.starts_with("Pheme has just started"))
		);
		let s = unopened_status("src:c1", &why, STARTING);
		assert_eq!(s.state, "waiting");
		let detail = s.detail.unwrap_or_default();
		assert!(
			detail.starts_with("waiting for credentials: reading /run/pheme/aws.json"),
			"{detail}"
		);
		assert!(detail.contains("wait at its source"), "{detail}");
	}
}
