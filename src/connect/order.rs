//! What may go at the same time and what may not: two changes
//! of one row are never sent together, and a truncate, the start of a table's copy, a row whose key
//! changed or an op this build does not know is a barrier: sent alone, after everything before it and before everything after it.
//!
//! A row is told by its key. Where the key is not the row's own (REPLICA IDENTITY FULL gives the whole
//! row as the key, so each update of one row has another), or the event does not say (a keys-only
//! event has no row to compare the key with), the whole table counts as one row.

use std::collections::{HashMap, HashSet};

use crate::event::{Event, Op};

/// What a change shares its order with.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Scope {
	/// One row, or a whole table where a row cannot be told.
	Of(String),
	/// Everything.
	Barrier,
}

/// `schema.table`, as one name nothing else can spell.
pub fn table_name(e: &Event) -> String {
	format!("{}.{}", e.schema, e.table)
}

/// The op as an event spells it.
pub fn op_name(op: Op) -> String {
	serde_json::to_value(op)
		.ok()
		.and_then(|v| v.as_str().map(str::to_string))
		.unwrap_or_default()
}

/// Whether the op empties its table: a truncate, or the first event of a table's copy
/// (every row of the table follows it).
pub fn empties(op: Op) -> bool {
	matches!(op, Op::Truncate | Op::CopyStart)
}

/// Everything that is not one row's change is a barrier: a truncate, `copy_start`, and any op this
/// build does not know.
fn is_row(op: Op) -> bool {
	matches!(op, Op::Insert | Op::Update | Op::Delete | Op::Read)
}

/// Whether this event shows a key that is not known to be its row's own.
fn row_unknown(e: &Event) -> bool {
	if e.key.is_empty() {
		return true;
	}
	match e.op {
		// The whole row as the key (REPLICA IDENTITY FULL), or no row to compare the key with.
		Op::Insert | Op::Update | Op::Read => e
			.after
			.as_ref()
			.is_none_or(|row| row.keys().all(|c| e.key.contains_key(c))),
		// With the default identity a delete too carries its key only: its table's other events tell,
		// and with none of them in the batch a row is deleted once.
		_ => false,
	}
}

/// An update that gave its row another key.
pub fn key_changed(e: &Event) -> bool {
	e.op == Op::Update
		&& e.before.as_ref().is_some_and(|before| {
			e.key
				.iter()
				.any(|(column, new)| before.get(column).is_some_and(|old| old != new))
		})
}

/// Each event's scope, judged over all of them: one event of a table whose rows cannot be told makes
/// it so for the table's others too.
fn scopes(events: &[Event]) -> Vec<Scope> {
	let mut whole: HashSet<(&str, &str)> = HashSet::new();
	let mut keys: HashMap<(&str, &str), Vec<&String>> = HashMap::new();
	for e in events.iter().filter(|e| is_row(e.op)) {
		let table = (e.schema.as_str(), e.table.as_str());
		let columns: Vec<&String> = e.key.keys().collect();
		// Another set of key columns: the identity changed between the two.
		let same = *keys.entry(table).or_insert_with(|| columns.clone()) == columns;
		if !same || row_unknown(e) {
			whole.insert(table);
		}
	}
	events
		.iter()
		.map(|e| {
			if !is_row(e.op) {
				Scope::Barrier
			} else if whole.contains(&(e.schema.as_str(), e.table.as_str())) {
				Scope::Of(table_name(e))
			} else if key_changed(e) {
				Scope::Barrier
			} else {
				Scope::Of(e.row_identity())
			}
		})
		.collect()
}

/// End a stage: its lanes that hold something, and the same number of empty ones to go on with.
fn close<'a>(stage: &mut Vec<Vec<&'a Event>>, out: &mut Vec<Vec<Vec<&'a Event>>>) {
	let lanes = stage.len();
	let mut done = std::mem::replace(stage, vec![Vec::new(); lanes]);
	done.retain(|lane| !lane.is_empty());
	if !done.is_empty() {
		out.push(done);
	}
}

/// The events in stages, each stage's lanes (at most `lanes`) sent at the same time and one stage
/// after another. With one lane, everything is one call in order.
pub fn stages(events: &[Event], lanes: u32) -> Vec<Vec<Vec<&Event>>> {
	let lanes = lanes.max(1) as usize;
	if events.is_empty() {
		return Vec::new();
	}
	if lanes == 1 {
		return vec![vec![events.iter().collect()]];
	}
	let mut out: Vec<Vec<Vec<&Event>>> = Vec::new();
	let mut stage: Vec<Vec<&Event>> = vec![Vec::new(); lanes];
	for (e, scope) in events.iter().zip(scopes(events)) {
		match scope {
			Scope::Of(what) => stage[crc32c::crc32c(what.as_bytes()) as usize % lanes].push(e),
			Scope::Barrier => {
				close(&mut stage, &mut out);
				out.push(vec![vec![e]]);
			}
		}
	}
	close(&mut stage, &mut out);
	out
}

/// The events in waves, in order: within one wave no two are about the same row, and a barrier is
/// alone in its own. When part of a wave arrives and the rest goes again, no change has passed an
/// earlier one of its row.
pub fn waves(events: &[Event]) -> Vec<Vec<&Event>> {
	let mut out: Vec<Vec<&Event>> = Vec::new();
	let mut wave: Vec<&Event> = Vec::new();
	let mut held: HashSet<Scope> = HashSet::new();
	for (e, scope) in events.iter().zip(scopes(events)) {
		let barrier = scope == Scope::Barrier;
		if (barrier || held.contains(&scope)) && !wave.is_empty() {
			out.push(std::mem::take(&mut wave));
			held.clear();
		}
		wave.push(e);
		if barrier {
			out.push(std::mem::take(&mut wave));
		} else {
			held.insert(scope);
		}
	}
	if !wave.is_empty() {
		out.push(wave);
	}
	out
}

/// An event's id where a destination takes at most `max` bytes: whole, or its SHA-256 as 64 hex
/// digits. Never cut: two ids cut alike would be one message to a queue that drops repeats.
pub fn fitting_id(id: &str, max: usize) -> String {
	if id.len() <= max {
		id.to_string()
	} else {
		crate::sigv4::sha256_hex(id.as_bytes())
	}
}

#[cfg(test)]
pub mod tests {
	use serde_json::{Map, Value, json};

	use super::*;
	use crate::event::Source;

	fn map(v: Value) -> Map<String, Value> {
		v.as_object().cloned().unwrap_or_default()
	}

	/// An event of `public.<table>`, its number as its id.
	pub fn event(
		seq: u32,
		table: &str,
		op: Op,
		key: Value,
		before: Option<Value>,
		after: Option<Value>,
	) -> Event {
		Event {
			id: format!("home/0000000000000001/{seq}"),
			node: "home".into(),
			lsn: "0/1".into(),
			seq,
			xid: None,
			commit_time: "2026-12-20T00:00:00.000000Z".into(),
			schema: "public".into(),
			table: table.into(),
			op,
			key: map(key),
			before: before.map(map),
			after: after.map(map),
			unchanged: Vec::new(),
			source: Source::Project,
			marker: None,
			more: false,
		}
	}

	/// An update of row `id` of a table with a primary key.
	pub fn update(seq: u32, id: i64) -> Event {
		event(
			seq,
			"orders",
			Op::Update,
			json!({"id": id}),
			None,
			Some(json!({"id": id, "n": seq})),
		)
	}

	fn seqs(events: &[&Event]) -> Vec<u32> {
		events.iter().map(|e| e.seq).collect()
	}

	/// The stage each event is in.
	fn stage_of(stages: &[Vec<Vec<&Event>>]) -> HashMap<u32, usize> {
		stages
			.iter()
			.enumerate()
			.flat_map(|(i, lanes)| lanes.iter().flatten().map(move |e| (e.seq, i)))
			.collect()
	}

	#[test]
	fn a_truncate_goes_alone_between_the_lanes() {
		let mut events: Vec<Event> = (0..20).map(|i| update(i, i64::from(i))).collect();
		events.push(event(20, "orders", Op::Truncate, json!({}), None, None));
		events.extend((21..40).map(|i| update(i, i64::from(i))));
		let stages = stages(&events, 4);
		let at = stage_of(&stages);
		assert!((0..20).all(|i| at[&i] < at[&20]));
		assert!((21..40).all(|i| at[&i] > at[&20]));
		assert_eq!(stages[at[&20]].concat().len(), 1);
		assert!(stages[0].len() > 1, "the rows still use the lanes");
		assert_eq!(stages.concat().concat().len(), events.len());
	}

	/// `copy_start` empties its table, as a truncate: alone, after what came before it and before the
	/// rows that follow, in lanes and in waves.
	#[test]
	fn a_copys_start_goes_alone() {
		let op = Op::CopyStart;
		assert!(empties(op));
		assert_eq!(op_name(op), "copy_start");
		let mut events: Vec<Event> = (0..10).map(|i| update(i, i64::from(i))).collect();
		events.push(event(10, "orders", op, json!({}), None, None));
		events.extend((11..20).map(|i| update(i, i64::from(i))));
		let made = stages(&events, 4);
		let at = stage_of(&made);
		assert!((0..10).all(|i| at[&i] < at[&10]) && (11..20).all(|i| at[&i] > at[&10]));
		assert_eq!(made[at[&10]].concat().len(), 1);
		let made: Vec<Vec<u32>> = waves(&events).iter().map(|w| seqs(w)).collect();
		assert_eq!(
			made,
			vec![(0..10).collect(), vec![10], (11..20).collect::<Vec<_>>()]
		);
	}

	#[test]
	fn a_key_change_goes_alone_between_the_lanes() {
		let events = vec![
			update(0, 1),
			event(
				1,
				"orders",
				Op::Update,
				json!({"id": 2}),
				Some(json!({"id": 1, "n": null})),
				Some(json!({"id": 2, "n": 1})),
			),
			event(
				2,
				"orders",
				Op::Insert,
				json!({"id": 1}),
				None,
				Some(json!({"id": 1, "n": 2})),
			),
		];
		let at = stage_of(&stages(&events, 8));
		assert_eq!((at[&0], at[&1], at[&2]), (0, 1, 2));
	}

	#[test]
	fn a_whole_row_identity_or_none_keeps_a_table_in_one_lane() {
		// REPLICA IDENTITY FULL: the key is the new row, another one at each update.
		let full: Vec<Event> = (0..30)
			.map(|i| {
				event(
					i,
					"notes",
					Op::Update,
					json!({"id": 7, "n": i + 1}),
					Some(json!({"id": 7, "n": i})),
					Some(json!({"id": 7, "n": i + 1})),
				)
			})
			.collect();
		let made = stages(&full, 8);
		assert_eq!(made.len(), 1);
		assert_eq!(made[0].len(), 1);
		assert_eq!(seqs(&made[0][0]), (0..30).collect::<Vec<_>>());
		// Keys only: whether the key is the row's own is not said.
		let keys: Vec<Event> = full.iter().map(Event::keys_only).collect();
		assert_eq!(stages(&keys, 8).concat().len(), 1);
		// No key at all.
		let none: Vec<Event> = (0..30)
			.map(|i| {
				event(
					i,
					"logs",
					Op::Insert,
					json!({}),
					None,
					Some(json!({"n": i})),
				)
			})
			.collect();
		assert_eq!(stages(&none, 8).concat().len(), 1);
		// A delete of a FULL table is told by its table's other events.
		let mut mixed = full;
		mixed.push(event(
			30,
			"notes",
			Op::Delete,
			json!({"id": 7, "n": 30}),
			Some(json!({"id": 7, "n": 30})),
			None,
		));
		assert_eq!(stages(&mixed, 8).concat().len(), 1);
	}

	#[test]
	fn one_lane_is_one_call() {
		let mut events: Vec<Event> = (0..5).map(|i| update(i, 1)).collect();
		events.push(event(5, "orders", Op::Truncate, json!({}), None, None));
		let made = stages(&events, 1);
		assert_eq!(made.concat().len(), 1);
		assert_eq!(seqs(&made[0][0]), vec![0, 1, 2, 3, 4, 5]);
	}

	#[test]
	fn a_wave_holds_one_change_of_a_row_and_a_barrier_is_alone() {
		let events = vec![
			update(0, 1),
			update(1, 2),
			update(2, 1),
			update(3, 3),
			event(4, "orders", Op::Truncate, json!({}), None, None),
			update(5, 4),
		];
		let made: Vec<Vec<u32>> = waves(&events).iter().map(|w| seqs(w)).collect();
		assert_eq!(made, vec![vec![0, 1], vec![2, 3], vec![4], vec![5]]);
	}

	#[test]
	fn a_long_id_is_hashed_whole() {
		let copied = "home/copy/3/00000000016B3748/12";
		assert_eq!(fitting_id(copied, 255), copied);
		let long = format!("{}/copy/3/00000000016B3748/1", "n".repeat(300));
		let other = format!("{}/copy/3/00000000016B3748/2", "n".repeat(300));
		assert_eq!(fitting_id(&long, 255).len(), 64);
		assert_ne!(fitting_id(&long, 255), fitting_id(&other, 255));
	}
}
