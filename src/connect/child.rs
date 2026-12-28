//! One connector's child process (`snout-pheme --child <id>`): reads its spec and its own API
//! token from STDIN (one JSON line, the only place its secret ever comes from), then runs its kind for
//! good.

use std::io::BufRead;

use serde::{Deserialize, Serialize};

use crate::api_types::{ChildState, ConnectorSpec, Role};
use crate::connect::api::CoreClient;
use crate::connect::cluster::Cluster;
use crate::connect::deliver::{self, Delivery, Destination, report};
use crate::connect::home::Home;
use crate::connect::mysql::MySqlSource;
use crate::connect::rabbitmq::RabbitMq;
use crate::connect::sqs::Sqs;
use crate::connect::steps::Steps;
use crate::connect::webhook::Webhook;

/// What the supervisor hands one child: its spec, secret included, and its own token for the core's API.
#[derive(Serialize, Deserialize)]
pub struct Handed {
	pub token: String,
	pub spec: ConnectorSpec,
}

pub async fn run(expected_id: Option<&str>) -> Result<(), String> {
	let mut line = String::new();
	// One line, written and closed by the supervisor before anything else happens: read it plainly.
	std::io::stdin()
		.lock()
		.read_line(&mut line)
		.map_err(|e| format!("reading the spec from STDIN: {e}"))?;
	let Handed { token, spec } = serde_json::from_str(line.trim())
		.map_err(|e| format!("the spec on STDIN does not parse: {e}"))?;
	drop(line);
	if let Some(id) = expected_id
		&& id != spec.id
	{
		return Err(format!("started as {id}, given the spec of {}", spec.id));
	}
	let core = CoreClient::new(token)?;
	tracing::info!(connector = %spec.id, kind = %spec.kind, "running");
	tell_ends(core.clone(), spec.id.clone());
	let result = match (spec.role, spec.kind.as_str()) {
		(Role::Source, "mysql") => match MySqlSource::new(&spec, Home::Core(core.clone())) {
			Ok(source) => {
				tell_alive(&core, &spec.id, source.steps.clone());
				source.run().await;
				Ok(())
			}
			Err(e) => Err(e),
		},
		(Role::Destination, "webhook") => destination(&core, &spec, Webhook::new(&spec)).await,
		(Role::Destination, "sqs") => destination(&core, &spec, Sqs::new(&spec)).await,
		(Role::Destination, "rabbitmq") => destination(&core, &spec, RabbitMq::new(&spec)).await,
		(Role::Destination, "cluster") => {
			destination(&core, &spec, Cluster::new(&spec, core.clone())).await
		}
		(role, kind) => Err(format!("no connector of kind {kind} as a {role:?}")),
	};
	// A setting that cannot work waits for a person: stopped, said once, and no restart loop.
	if let Err(e) = result {
		tracing::error!(connector = %spec.id, error = %e, "stopped");
		report(&core, &spec.id, ChildState::Stopped, Some(e), 0).await;
		std::future::pending::<()>().await;
	}
	Ok(())
}

/// While its work is under way, and only then (`steps.rs`).
fn tell_alive(core: &CoreClient, id: &str, steps: Steps) {
	let (core, id) = (core.clone(), id.to_string());
	tokio::spawn(async move {
		// One not told is told again before the core takes it for quiet.
		steps
			.tell(|| async {
				let _ = core.alive(&id).await;
			})
			.await;
	});
}

/// The core counts them, however often it has ended itself.
fn tell_ends(core: CoreClient, id: String) {
	let ends: Vec<i64> = std::env::var("PHEME_ENDED")
		.ok()
		.and_then(|text| serde_json::from_str(&text).ok())
		.unwrap_or_default();
	if ends.is_empty() {
		return;
	}
	tokio::spawn(async move {
		while core.ended(&id, &ends).await.is_err() {
			tokio::time::sleep(std::time::Duration::from_secs(2)).await;
		}
	});
}

async fn destination<D: Destination>(
	core: &CoreClient,
	spec: &ConnectorSpec,
	made: Result<D, String>,
) -> Result<(), String> {
	let mut destination = made?;
	tell_alive(core, &spec.id, destination.steps());
	let delivery = Delivery::new(&spec.id, spec.delivery.as_ref());
	deliver::run(core, &delivery, &mut destination).await;
	Ok(())
}
