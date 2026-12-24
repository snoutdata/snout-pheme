//! Where a source's changes go and where its place comes from: the core of a project's pod
//! (`source_link.rs`), or the target database itself (`place.rs`, started from a settings file).

use crate::api_types::{ChildState, SourceEvents, SourcePosition};
use crate::connect::api::CoreClient;
use crate::connect::deliver;
use crate::connect::place::{Door, PlaceError, Target};
use crate::connect::source_link::{LinkError, SourceLink};

#[derive(Clone)]
pub enum Home {
	Core(CoreClient),
	Place(Box<Target>),
}

/// One opening of it: after an error, another is opened and the place asked for again.
pub enum Link {
	Core(SourceLink),
	Place(Box<Door>),
}

impl From<PlaceError> for LinkError {
	fn from(e: PlaceError) -> LinkError {
		match e {
			// Held is tried again: the other program may have gone.
			PlaceError::Lost(why) | PlaceError::Held(why) => LinkError::Lost(why),
			PlaceError::Displaced(why) | PlaceError::Stopped(why) => LinkError::Stopped(why),
		}
	}
}

impl Home {
	pub async fn link(&self, source: &str) -> Result<Link, LinkError> {
		match self {
			Home::Core(core) => core
				.link(source)
				.await
				.map(Link::Core)
				.map_err(LinkError::Lost),
			Home::Place(target) => Ok(Link::Place(Box::new(target.open().await?))),
		}
	}

	pub async fn report(
		&self,
		source: &str,
		state: ChildState,
		detail: Option<String>,
		attempts: u32,
	) {
		match self {
			Home::Core(core) => deliver::report(core, source, state, detail, attempts).await,
			Home::Place(target) => {
				let state = match state {
					ChildState::Live => "live",
					ChildState::Retrying => "retrying",
					ChildState::Waiting => "waiting",
					ChildState::Stopped => "stopped",
				};
				tracing::info!(source, state, detail = detail.as_deref(), "state");
				if let Err(e) = target.say(state, detail.as_deref()).await {
					tracing::warn!(source, error = %e, "writing the state to the project");
				}
			}
		}
	}
}

impl Link {
	pub async fn position(&mut self) -> Result<SourcePosition, LinkError> {
		match self {
			Link::Core(link) => link.position().await,
			Link::Place(door) => Ok(door.position().await?),
		}
	}

	pub async fn push(&mut self, body: &SourceEvents) -> Result<(), LinkError> {
		match self {
			Link::Core(link) => link.push(body).await,
			Link::Place(door) => Ok(door.apply(body).await?),
		}
	}

	/// Whether a transaction may go in several pushes, its place moved by the last one only: the core's
	/// log takes it so; the target has each transaction whole.
	pub fn in_pieces(&self) -> bool {
		matches!(self, Link::Core(_))
	}
}
