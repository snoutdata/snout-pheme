use super::*;

fn text(data_type: &str, latin1: bool) -> Column {
	Column {
		name: "a".into(),
		data_type: data_type.into(),
		column_type: data_type.into(),
		latin1,
		..Column::default()
	}
}

fn read(column: &Column, bytes: &[u8], collation: u16) -> Result<Json, Misfit> {
	let value = BinlogValue::Value(Value::Bytes(bytes.to_vec()));
	binlog_to_json("t", column, value, collation)
}

#[test]
fn a_latin1_text_is_read_as_what_it_was_written_in() {
	for kind in [
		"char",
		"varchar",
		"tinytext",
		"text",
		"mediumtext",
		"longtext",
	] {
		assert_eq!(
			read(&text(kind, true), b"Jos\xE9 \x80", 8),
			Ok(Json::from("José €")),
			"{kind}"
		);
	}
	// These two bytes are UTF-8 too, for another text: only the collation tells.
	assert_eq!(
		read(&text("varchar", true), b"\xC3\xA9", 8),
		Ok(Json::from("Ã©"))
	);
	assert_eq!(
		read(&text("varchar", true), b"\xC3\xA9", 255),
		Ok(Json::from("é"))
	);
	// Converted since: the column is utf8mb4 today, the change was written before.
	assert_eq!(
		read(&text("varchar", false), b"Jos\xE9", 8),
		Ok(Json::from("José"))
	);
}

#[test]
fn a_text_that_may_be_read_wrong_is_not_read() {
	assert!(read(&text("varchar", true), b"\xC3\xA9", 0).is_err());
	assert_eq!(read(&text("varchar", true), b"Y", 0), Ok(Json::from("Y")));
	let other = read(&text("varchar", false), b"\xC3\xA9", 51);
	assert!(other.is_err_and(|m| m.text.contains("collation 51")));
	assert!(read(&text("varchar", true), b"a\0b", 8).is_err());
}

#[test]
fn bytes_and_labels_are_not_text() {
	assert_eq!(
		read(&text("varbinary", false), b"\xE9", 63),
		Ok(Json::from("\\xe9"))
	);
	let e = Column {
		column_type: "enum('café','x')".into(),
		..text("enum", false)
	};
	let label = binlog_to_json("t", &e, BinlogValue::Value(Value::Int(1)), 8);
	assert_eq!(label, Ok(Json::from("café")));
}
