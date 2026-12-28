use mysql_async::consts::ColumnType::*;

use super::super::follow::check_columns;
use super::*;

/// A login's grant is narrowed after the copy: MySQL shows it one column less, the binlog still carries every one by its
/// place. All of one type here, so nothing but the count can tell, and without it `c` would be read from `b`.
#[test]
fn a_hidden_column_of_the_same_type_stops_by_the_count() {
	let table = |names: &[&str]| Table {
		columns: names
			.iter()
			.map(|name| Column {
				name: name.to_string(),
				data_type: "varchar".to_string(),
				column_type: "varchar(20)".to_string(),
				..Column::default()
			})
			.collect(),
		key: vec![0],
		unique: None,
		ahead: None,
	};
	let row = [Some(MYSQL_TYPE_VARCHAR); 4];
	assert_eq!(
		check_columns("t", &table(&["id", "a", "b", "c"]), &row, &[]),
		Ok(())
	);
	for seen in [["id", "a", "c"], ["id", "b", "c"], ["id", "a", "b"]] {
		let stopped = check_columns("t", &table(&seen), &row, &[]);
		assert!(
			stopped.is_err_and(|e| e.contains("4 then, 3 known")),
			"{seen:?}"
		);
	}
}
