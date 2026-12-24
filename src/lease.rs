//! One writer at a time for a destination that is a database. After a failover or a move the project's streams run on another
//! server, and a connector of the old one may still have a batch in hand: it stood still, or its network did, or the whole
//! server. Written then, its rows would lie over newer ones and stay. A receiver of events has their ids for that; a table has
//! not.
//!
//! So a transaction at a cluster destination ends with a look at the target's own clock, sent with its COMMIT, and is refused
//! there past `HOLDS`. That time counts from a reading of that clock BEFORE the core was asked and answered yes. A core that is
//! new to its project gives such a destination nothing for `WAITS`: by then whatever an older one still holds is refused.
//!
//! The core's yes is a commit in the project's database, begun after it was asked. A read would not do: a server that stood
//! still while its standby was promoted wakes up believing that it is the primary. It can write too, but its commit is not
//! acknowledged, because the standby it waits for is gone. (One without a synchronous standby is never replaced by itself.)

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::config::Database;
use crate::positions::{self, quote_literal};
use crate::reader::connect;

/// How long after the clock was read a transaction may commit.
pub const HOLDS: Duration = Duration::from_secs(20);
/// `HOLDS`, and what the clocks of a target of several servers may differ by.
const WAITS: Duration = Duration::from_secs(25);
/// How long the core waits for its own commit: no answer is a no.
const ANSWERS: Duration = Duration::from_secs(5);

type Written = JoinHandle<Result<bool, String>>;

pub struct Lease {
	/// From when batches are given to a destination that is a database.
	from: Instant,
	id: String,
	database: Database,
	db: Mutex<Asked>,
}

#[derive(Default)]
struct Asked {
	client: Option<Arc<tokio_postgres::Client>>,
	/// A commit that was not answered in time. Its answer says nothing of now, and nothing more is written until it is there:
	/// each would be one more session that waits.
	unanswered: Option<Written>,
}

impl Lease {
	/// At the core's start. One that ran last for this project, by the name on its disk, waits for nothing: its own
	/// connectors' processes ended with it, or ask it before they write.
	pub async fn start(
		home: &tokio_postgres::Client,
		database: &Database,
		dir: &Path,
	) -> Result<Lease, String> {
		let file = dir.join("core");
		let mine = std::fs::read_to_string(&file).unwrap_or_default();
		let last = positions::last_core(home)
			.await
			.map_err(|e| e.to_string())?;
		let lease = |from, id| Lease {
			from,
			id,
			database: database.clone(),
			db: Default::default(),
		};
		let now = Instant::now();
		if last.as_deref().is_some_and(|last| last == mine) {
			return Ok(lease(now, mine));
		}
		let id = format!("{}-{}", crate::event::now_micros(), std::process::id());
		positions::this_core(home, &id)
			.await
			.map_err(|e| e.to_string())?;
		// None before it: nobody else has written there.
		let wait = if last.is_some() {
			WAITS
		} else {
			Duration::ZERO
		};
		// On the disk once the wait is over: one that is killed during it waits again.
		let name = id.clone();
		tokio::spawn(async move {
			tokio::time::sleep(wait).await;
			if let Err(e) = std::fs::write(&file, name) {
				tracing::warn!("keeping this core's name: {e}");
			}
		});
		Ok(lease(now + wait, id))
	}

	/// How long it is still to wait.
	pub fn left(&self) -> Duration {
		self.from.saturating_duration_since(Instant::now())
	}

	/// Whether this is still the project's core, on the server that takes its writes.
	pub async fn still(&self) -> Result<(), String> {
		let end = Instant::now() + ANSWERS;
		let late = || "the project's database did not confirm a write in time".to_string();
		let mut asked = tokio::time::timeout_at(end, self.db.lock())
			.await
			.map_err(|_| late())?;
		if let Some(before) = asked.unanswered.as_mut() {
			tokio::time::timeout_at(end, before)
				.await
				.map_err(|_| late())?
				.ok();
			asked.unanswered = None;
		}
		let client = match asked.client.clone().filter(|c| !c.is_closed()) {
			Some(client) => client,
			None => {
				let made = tokio::time::timeout_at(end, self.session())
					.await
					.map_err(|_| late())??;
				asked.client = Some(made.clone());
				made
			}
		};
		// Answered to a simple query once it is committed. Never cancelled when it is late, and with no time limit in the
		// session: Postgres answers a commit whose wait for the standby is cancelled as if the standby had it.
		let sql = format!(
			"update snout_pheme.core set since = now() where id = {}",
			quote_literal(&self.id)
		);
		let mut written: Written = tokio::spawn(async move {
			let answer = client.simple_query(&sql).await.map_err(|e| e.to_string())?;
			Ok(answer
				.iter()
				.any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::CommandComplete(1))))
		});
		match tokio::time::timeout_at(end, &mut written).await {
			Ok(Ok(Ok(true))) => Ok(()),
			Ok(Ok(Ok(false))) => Err("another core runs this project's streams now".into()),
			Ok(Ok(Err(e))) => Err(e),
			Ok(Err(e)) => Err(e.to_string()),
			Err(_) => {
				asked.unanswered = Some(written);
				Err(late())
			}
		}
	}

	async fn session(&self) -> Result<Arc<tokio_postgres::Client>, String> {
		let client = connect(&self.database, "snout-pheme")
			.await
			.map_err(|e| e.to_string())?;
		client
			.batch_execute("set synchronous_commit = on; set statement_timeout = 0")
			.await
			.map_err(|e| e.to_string())?;
		Ok(Arc::new(client))
	}
}
