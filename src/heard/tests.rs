use super::*;
use crate::api_types::{ConnectorStatus, NodeStatus};

fn node(name: &str) -> NodeStatus {
	NodeStatus {
		node: name.into(),
		state: "reading".into(),
		detail: None,
		delay_ms: Some(0),
		retained_bytes: None,
		shipped: None,
		stored_bytes: None,
		local_bytes: None,
	}
}

/// A source `s`, its destination `d` with a delay of its own, and the source's node.
fn status(source: &str, destination: &str) -> Vec<PipelineStatus> {
	let connector = |id: &str, state: &str, delay_ms| ConnectorStatus {
		id: id.into(),
		state: state.into(),
		delay_ms,
		..Default::default()
	};
	vec![PipelineStatus {
		id: "p".into(),
		nodes: vec![node("src:s"), node("home")],
		connectors: vec![
			connector("s", source, None),
			connector("d", destination, Some(7000)),
		],
	}]
}

fn states(told: &[PipelineStatus]) -> Vec<&str> {
	told[0]
		.connectors
		.iter()
		.map(|c| c.state.as_str())
		.collect()
}

#[test]
fn a_connector_not_heard_for_two_minutes_is_not_live() {
	let start = Instant::now();
	let heard = Heard::new(start);
	let at = |secs| start + Duration::from_secs(secs);
	heard.from("s", at(100));
	heard.from("d", at(100));
	let mut told = status("live", "copying");
	heard.tell(&mut told, at(219));
	assert_eq!(
		states(&told),
		["live", "copying"],
		"a long wait is no silence"
	);
	assert_eq!(told[0].nodes[0].delay_ms, Some(0));
	heard.tell(&mut told, at(100 + 185));
	assert_eq!(states(&told), ["retrying", "retrying"]);
	let said = "This connector has not been heard from for 3 minutes, so its changes are waiting. It goes on from where it stopped once it runs again.";
	assert_eq!(told[0].connectors[0].detail.as_deref(), Some(said));
	assert_eq!(
		told[0].connectors[1].delay_ms,
		Some(7000),
		"true, and it grows"
	);
	assert_eq!(
		told[0].nodes[0].delay_ms, None,
		"nothing came, so nothing is known"
	);
	assert_eq!(told[0].nodes[1].delay_ms, Some(0), "not this source's");
	// Over with its next request.
	heard.from("s", at(300));
	heard.from("d", at(300));
	let mut told = status("live", "live");
	heard.tell(&mut told, at(301));
	assert_eq!(states(&told), ["live", "live"]);
}

#[test]
fn one_alone_is_told_and_one_never_heard_counts_from_the_start() {
	let start = Instant::now();
	let heard = Heard::new(start);
	let mut told = status("live", "live");
	heard.tell(&mut told, start + Duration::from_secs(119));
	assert_eq!(states(&told), ["live", "live"]);
	heard.from("d", start + Duration::from_secs(119));
	heard.tell(&mut told, start + Duration::from_secs(121));
	assert_eq!(states(&told), ["retrying", "live"]);
}

#[test]
fn what_says_already_that_something_is_the_matter_stays() {
	let start = Instant::now();
	let heard = Heard::new(start);
	for state in ["stopped", "gap", "waiting", "retrying"] {
		let mut told = status(state, state);
		heard.tell(&mut told, start + Duration::from_secs(3600));
		assert_eq!(states(&told), [state, state]);
		assert_eq!(told[0].connectors[0].detail, None);
	}
}
