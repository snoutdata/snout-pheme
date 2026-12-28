use mysql_async::binlog::value::BinlogValue;

use super::tests::{source, table};
use super::*;

fn with_skipped(names: &[&str]) -> Table {
	let mut t = table(&[("id", "int"), ("secret", "varchar"), ("note", "varchar")]);
	for c in &mut t.columns {
		c.skipped = names.contains(&c.name.as_str());
	}
	t
}

#[test]
fn a_column_left_out_is_in_no_event() {
	let source = source("stop");
	let t = with_skipped(&["secret"]);
	let want = serde_json::json!({ "id": 7, "note": "José" });
	// The copy does not ask for it, so its rows have two values.
	let copied = source.table_row(
		"t",
		&t,
		vec![Value::Int(7), Value::from("José")],
		&mut Counts::new(),
	);
	assert_eq!(copied.map(Json::Object), Ok(want.clone()));
	// The binlog has all three, the note in latin1. The secret is not even looked at: it would not fit.
	let kinds = [
		(ColumnType::MYSQL_TYPE_LONG, 0),
		(ColumnType::MYSQL_TYPE_VARCHAR, 51),
		(ColumnType::MYSQL_TYPE_VARCHAR, 8),
	];
	let columns: Vec<_> = kinds
		.iter()
		.map(|(kind, collation)| mysql_async::Column::new(*kind).with_character_set(*collation))
		.collect();
	let values = [
		Value::Int(7),
		Value::Bytes(b"s\xE9cret".to_vec()),
		Value::Bytes(b"Jos\xE9".to_vec()),
	];
	let values = values
		.into_iter()
		.map(|v| Some(BinlogValue::Value(v)))
		.collect();
	let row = source.binlog_row(
		"t",
		&t,
		BinlogRow::new(values, columns.into()),
		&mut Counts::new(),
	);
	assert_eq!(row.map(Json::Object), Ok(want));
}

#[test]
fn a_column_may_be_left_out_later_and_not_brought_back() {
	let (all, less) = (with_skipped(&[]), with_skipped(&["secret"]));
	assert_eq!(left_out("t", &all, &less, false), Ok(less.clone()));
	let back = left_out("t", &less, &all, false);
	assert!(matches!(back, Err(Stop::Stopped(why)) if why.contains("t.secret was left out")));
	// A copy that starts over reads every row again.
	assert_eq!(left_out("t", &less, &all, true), Ok(all));
}

/// What was copied of it before stays at the target, so the person is told; once, and not of one that never was.
#[test]
fn a_column_left_out_later_is_told() {
	let of = |names: &[&str]| BTreeMap::from([("t".to_string(), with_skipped(names))]);
	assert_eq!(
		newly_left_out(&of(&[]), &of(&["secret", "note"])),
		["t.secret", "t.note"]
	);
	assert_eq!(
		newly_left_out(&of(&["secret"]), &of(&["secret", "note"])),
		["t.note"]
	);
	for (then, now) in [
		(of(&["secret"]), of(&["secret"])),
		(of(&["secret"]), of(&[])),
		(BTreeMap::new(), of(&["secret"])),
	] {
		assert!(newly_left_out(&then, &now).is_empty());
	}
}

/// Renamed at the source, a column left out stays out in the changes read after it.
#[test]
fn a_rename_does_not_bring_a_column_back() {
	let was = with_skipped(&["secret"]);
	let mut now = with_skipped(&[]);
	now.columns[1].name = "pw".into();
	let steps = vec![Step::Rename("secret".into(), "pw".into())];
	let after = was.altered(&Change::Columns(steps), now, 10, 10);
	assert_eq!(
		(after.columns[1].name.as_str(), after.columns[1].skipped),
		("pw", true)
	);
}

#[test]
fn skip_columns_names_a_table_of_the_source() {
	let spec = |skip: Json| {
		ConnectorSpec {
		..serde_json::from_value(serde_json::json!({
			"id": "c", "kind": "mysql", "role": "source", "pipeline": "p",
			"settings": { "host": "h", "database": "shop", "tables": ["shop.users"], "server_id": 1, "skip_columns": skip },
			"secret": { "username": "u", "password": "p" },
		}))
		.expect("a spec")
	}
	};
	let home =
		|| Home::Core(crate::connect::api::CoreClient::at(0, String::new()).expect("a client"));
	let made = MySqlSource::new(
		&spec(serde_json::json!({ "shop.users": ["Secret"] })),
		home(),
	)
	.expect("a source");
	assert!(made.skips("users", "secret") && !made.skips("users", "id"));
	let wrong = MySqlSource::new(&spec(serde_json::json!({ "user": ["secret"] })), home());
	assert!(wrong.is_err_and(|why| why.contains("the table user, which is not in tables")));
}
