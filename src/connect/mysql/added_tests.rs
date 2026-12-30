use super::*;
use crate::connect::foreign::{ForeignKey, Rule};
use crate::connect::mysql::{Copied, Part, Route, Table};

fn names(list: &[&str]) -> Vec<String> {
	list.iter().map(|t| t.to_string()).collect()
}

fn table() -> Table {
	Table {
		columns: Vec::new(),
		key: Vec::new(),
		unique: None,
		ahead: None,
	}
}

/// A place at one commit, with these tables.
fn place(tables: &[&str]) -> BinlogPosition {
	BinlogPosition {
		file: "binlog.000007".into(),
		pos: 4567,
		server: Some("a-uuid".into()),
		file_time: Some(1_700_000_000),
		tables: tables.iter().map(|t| (t.to_string(), table())).collect(),
		route: Some(Route {
			database: "shop".into(),
			schema: "public".into(),
		}),
		..BinlogPosition::default()
	}
}

fn added(tables: &[&str]) -> BinlogPosition {
	BinlogPosition {
		joins: Some("shop".into()),
		..place(tables)
	}
}

fn row(name: &str, tables: &[&str], copying: bool) -> Row {
	let place = BinlogPosition {
		copying,
		..added(tables)
	};
	(name.to_string(), Some(place))
}

fn as_said((rounds, gone): (Vec<Round>, Vec<String>)) -> (Vec<String>, Vec<String>) {
	let said = |r: Round| format!("{}: {}", r.name, r.tables.join(" "));
	(rounds.into_iter().map(said).collect(), gone)
}

#[test]
fn each_added_table_has_its_turn_and_those_tied_have_it_together() {
	let ties = [
		("c".to_string(), "a".to_string()),
		("d".to_string(), "c".to_string()),
		("b".to_string(), "running".to_string()),
	];
	let of = |rows: &[Row]| {
		as_said(rounds(
			"shop",
			&names(&["a", "b", "c", "d", "e"]),
			rows,
			&ties,
		))
	};
	assert_eq!(
		of(&[]),
		(
			names(&["shop + a: a c d", "shop + b: b", "shop + e: e"]),
			vec![]
		)
	);
	// One without a place yet is that of its name, and of no use when no table has it any more.
	let rows = [
		("shop + b".to_string(), None),
		("shop + gone".to_string(), None),
	];
	assert_eq!(of(&rows).1, names(&["shop + gone"]));
}

#[test]
fn a_copy_that_was_begun_goes_on_in_its_own_row() {
	let of = |added: &[&str], rows: &[Row], ties: &[(String, String)]| {
		as_said(rounds("shop", &names(added), rows, ties))
	};
	// `a` was first in the settings when the copy of the two began.
	let begun = [row("shop + a", &["a", "b"], true)];
	let tied = [("b".to_string(), "a".to_string())];
	assert_eq!(
		of(&["b", "a"], &begun, &tied),
		(names(&["shop + a: b a"]), vec![])
	);
	// One that follows takes no other table in: that one would have none of its rows.
	let follows = [row("shop + a", &["a"], false)];
	assert_eq!(
		of(&["a", "b"], &follows, &tied),
		(names(&["shop + a: a", "shop + b: b"]), vec![])
	);
	// Taken out of the settings while it was copied.
	assert_eq!(
		of(&["b"], &follows, &[]),
		(names(&["shop + b: b"]), names(&["shop + a"]))
	);
	assert_eq!(of(&[], &follows, &[]), (vec![], names(&["shop + a"])));
}

#[test]
fn two_places_at_one_commit_are_one_ordinary_place() {
	let key = |child: &str| ForeignKey {
		name: format!("{child}_fk"),
		child: child.into(),
		parent: format!("{child}_parent"),
		columns: Default::default(),
		on_delete: Rule::Cascade,
		on_update: Rule::Stay,
	};
	let main = BinlogPosition {
		nulled: [("orders.at".to_string(), 3), ("lines.at".to_string(), 9)].into(),
		keys: vec![key("orders")],
		tied: names(&["orders"]),
		tied_from: Some(5),
		..place(&["orders"])
	};
	let new = BinlogPosition {
		nulled: [("lines.at".to_string(), 1)].into(),
		keys: vec![key("lines")],
		tied: names(&["lines"]),
		..added(&["lines"])
	};
	let one = joined(&main, &new).unwrap();
	let expected = BinlogPosition {
		nulled: [("orders.at".to_string(), 3), ("lines.at".to_string(), 1)].into(),
		keys: vec![key("orders"), key("lines")],
		tied: names(&["orders", "lines"]),
		..place(&["lines", "orders"])
	};
	assert_eq!(one, expected);
	// A version that knows nothing of added tables reads it: no word of them is in it.
	assert!(serde_json::to_value(&one).unwrap().get("joins").is_none());
}

#[test]
fn two_places_that_are_not_at_one_commit_stay_two() {
	let main = place(&["orders"]);
	assert!(joined(&main, &added(&["lines"])).is_ok());
	let not = |change: fn(&mut BinlogPosition), why: &str| {
		let mut new = added(&["lines"]);
		change(&mut new);
		let said = joined(&main, &new).unwrap_err();
		assert!(said.contains(why), "{said}");
	};
	not(|p| p.pos += 1, "two places");
	not(|p| p.pos -= 1, "two places");
	not(|p| p.file = "binlog.000008".into(), "two places");
	not(|p| p.server = Some("another".into()), "two places");
	not(|p| p.file_time = Some(1_800_000_000), "two places");
	not(|p| p.file_time = None, "two places");
	not(|p| p.route = None, "two databases");
	not(|p| p.copying = true, "between two transactions");
	not(
		|p| {
			p.copied = Some(Copied {
				table: "lines".into(),
				key: Vec::new(),
				rows: 1,
			})
		},
		"between two transactions",
	);
	not(
		|p| {
			p.part = Some(Part {
				lsn: 1,
				seq: 1,
				rows_events: 1,
			})
		},
		"between two transactions",
	);
	not(|p| p.tied_from = p.lsn(), "ahead of its place");
	not(
		|p| p.tables = place(&["lines", "orders"]).tables,
		"both have the table orders",
	);

	// What neither knows is not the same.
	let blank = |p: BinlogPosition| BinlogPosition {
		file_time: None,
		..p
	};
	assert!(joined(&blank(main), &blank(added(&["lines"]))).is_err());
}

#[test]
fn the_second_reader_has_an_id_of_its_own() {
	let id = second_id("a-uuid", 88001, &[]);
	assert!(id >= 1 << 31);
	assert_eq!(
		id,
		second_id("a-uuid", 88001, &[88001, 7]),
		"the same at each start"
	);
	assert_ne!(
		id,
		second_id("a-uuid", 88002, &[]),
		"another copy from the same server"
	);
	assert_ne!(id, second_id("another", 88001, &[]));
	assert_eq!(
		second_id("a-uuid", 88001, &[id]),
		id.wrapping_add(1) | 1 << 31
	);
}
