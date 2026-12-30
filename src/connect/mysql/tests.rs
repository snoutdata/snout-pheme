use super::follow::{check_columns, check_unknown};
use super::*;

#[test]
fn a_compressed_transactions_size_is_read() {
	let info = "compression='ZSTD', decompressed_size=3185 bytes";
	assert_eq!(follow::unpacked_size(info), Some(3185));
	assert_eq!(follow::unpacked_size("COMMIT"), None);
}

#[test]
fn position_as_lsn() {
	let p = BinlogPosition {
		file: "mysql-bin.000123".into(),
		pos: 4567,
		..BinlogPosition::default()
	};
	assert_eq!(p.lsn(), Some((123u64 << 32) | 4567));
	assert_eq!(format!("{:016X}", p.lsn().unwrap_or(0)), "0000007B000011D7");
	// A later file is always after, whatever the offset.
	let next = BinlogPosition {
		file: "mysql-bin.000124".into(),
		pos: 4,
		..BinlogPosition::default()
	};
	assert!(next.lsn() > p.lsn());
	assert_eq!(
		serde_json::to_string(&p).unwrap_or_default(),
		r#"{"file":"mysql-bin.000123","pos":4567}"#
	);
	let copying: BinlogPosition =
		serde_json::from_str(r#"{"file":"b.000001","pos":4,"copying":true}"#).unwrap_or(p.clone());
	assert!(copying.copying);
	assert_eq!(
		BinlogPosition {
			file: "nonumber".into(),
			pos: 4,
			..BinlogPosition::default()
		}
		.lsn(),
		None
	);
}

#[test]
fn event_ids_from_the_position() {
	let table = Table {
		columns: vec![Column {
			name: "id".into(),
			data_type: "int".into(),
			column_type: "int".into(),
			..Column::default()
		}],
		key: vec![0],
		unique: None,
		ahead: None,
	};
	let row = source("stop")
		.table_row("orders", &table, vec![Value::Int(42)], &mut Counts::new())
		.unwrap_or_default();
	let mut e = Event {
		id: String::new(),
		node: "src:c_src1".into(),
		lsn: String::new(),
		seq: 0,
		xid: None,
		commit_time: String::new(),
		schema: "shop".into(),
		table: "orders".into(),
		op: Op::Insert,
		key: row.clone(),
		before: None,
		after: Some(row),
		unchanged: Vec::new(),
		source: Source::Outside,
		marker: None,
		more: false,
	};
	stamp(
		&mut e,
		"src:c_src1",
		Position::new((123u64 << 32) | 4567, 2),
		"2026-12-20T00:00:00.000000Z",
	);
	assert_eq!(e.id, "src:c_src1/0000007B000011D7/2");
	assert_eq!(e.position(), Some(Position::new((123u64 << 32) | 4567, 2)));
}

pub(super) fn source(zero_dates: &str) -> MySqlSource {
	MySqlSource {
		id: "c_src1".into(),
		node: "src:c_src1".into(),
		settings: serde_json::from_value(serde_json::json!({
			"host": "h", "database": "shop", "tables": ["t"], "server_id": 1, "zero_dates": zero_dates,
		}))
		.expect("the settings"),
		secret: Secret {
			username: String::new(),
			password: String::new(),
		},
		home: Home::Core(crate::connect::api::CoreClient::at(0, String::new()).expect("a client")),
		private: None,
		ca: None,
		server: None,
		fold: false,
		note: None,
		steps: Steps::default(),
		named: Vec::new(),
		added: Added::default(),
		joins: None,
	}
}

#[test]
fn quotes_a_name() {
	assert_eq!(quote("we`ird"), "`we``ird`");
}

fn column(name: &str, data_type: &str) -> Column {
	Column {
		name: name.into(),
		data_type: data_type.into(),
		column_type: data_type.into(),
		..Column::default()
	}
}

pub(super) fn table(columns: &[(&str, &str)]) -> Table {
	Table {
		columns: columns.iter().map(|(n, t)| column(n, t)).collect(),
		key: vec![0],
		unique: None,
		ahead: None,
	}
}

/// The control plane sends `null` for a source saved without tables, and a certificate as its owner gave it.
#[test]
fn settings_that_cannot_work_are_told_in_words() {
	let made = |change: serde_json::Value| {
		let mut settings = serde_json::json!({ "host": "h", "database": "shop", "tables": ["shop.t", "u"], "server_id": 1 });
		for (name, value) in change.as_object().expect("an object") {
			settings[name] = value.clone();
		}
		let spec: ConnectorSpec = serde_json::from_value(serde_json::json!({
			"id": "s", "kind": "mysql", "role": "source", "pipeline": "p", "settings": settings,
			"secret": { "username": "u", "password": "p" },
		}))
		.expect("a spec");
		let core = crate::connect::api::CoreClient::at(0, String::new()).expect("a client");
		MySqlSource::new(&spec, Home::Core(core))
	};
	let source = made(serde_json::json!({})).expect("a source");
	assert_eq!(source.settings.tables, ["t", "u"]);
	assert!(source.ca.is_none());
	for none in [serde_json::json!(null), serde_json::json!([])] {
		let why = made(serde_json::json!({ "tables": none }))
			.err()
			.unwrap_or_default();
		assert!(why.contains("it names no tables"), "{why}");
	}
	let why = made(serde_json::json!({ "ca_certificate": "hello" }))
		.err()
		.unwrap_or_default();
	assert!(why.contains("-----BEGIN CERTIFICATE-----"), "{why}");
}

/// As a pod starts it, from the environment: a private MySQL is refused, whatever its settings say.
#[tokio::test]
async fn no_private_address_from_the_environment() {
	if std::env::var_os("PHEME_TEST_PRIVATE_DESTINATIONS").is_some() {
		return;
	}
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let spec: ConnectorSpec = serde_json::from_value(serde_json::json!({
		"id": "s", "kind": "mysql", "role": "source", "pipeline": "p",
		"settings": { "host": "127.0.0.1", "port": listener.local_addr().unwrap().port(), "database": "shop",
			"tables": ["t"], "server_id": 1 },
		"secret": { "username": "u", "password": "p" },
	}))
	.unwrap();
	let core = crate::connect::api::CoreClient::at(0, String::new()).expect("a client");
	let source = MySqlSource::new(&spec, Home::Core(core)).unwrap();
	let Err(Stop::Retry(why)) = source.opts().await else {
		panic!("a private address was let through");
	};
	assert!(why.contains("127.0.0.1"), "{why}");
}

#[test]
fn a_settings_file_never_says_to_add_the_source_again() {
	let said = for_settings_file(&format!("a. {COPY_AGAIN}"));
	assert_eq!(
		said,
		format!("a. Its changes can no longer be followed from here; {PLACE_COPY_AGAIN}.")
	);
	for step in [
		"stop this program",
		"empty its tables",
		"pheme.place",
		"start it again",
	] {
		assert!(said.contains(step), "{step}");
	}
	// Every sentence there is, as it is written in the code: one worded another way would pass through.
	let all = [
		include_str!("../mysql.rs"),
		include_str!("copy.rs"),
		include_str!("follow.rs"),
		include_str!("page.rs"),
		include_str!("check.rs"),
		include_str!("rights.rs"),
		include_str!("../mysql_statement.rs"),
		include_str!("../mysql_value.rs"),
		include_str!("../place.rs"),
		include_str!("../foreign.rs"),
		include_str!("../settings.rs"),
		include_str!("../home.rs"),
	];
	let mut found = 0;
	for source in all {
		let code = source.split("\nmod tests {").next().unwrap_or_default();
		for line in code.lines() {
			let was = line.to_lowercase();
			if was.contains("add it again") {
				found += 1;
			}
			let line = for_settings_file(line).to_lowercase();
			assert!(
				!line.contains("add it again") && !line.contains("remove this source"),
				"{line}"
			);
		}
	}
	assert!(
		found >= 3,
		"the sentences are not where this looks: {found}"
	);
}

#[test]
fn an_alter_behind_the_table_is_read_from_the_statement() {
	let steps = |s: &[Step]| Change::Columns(s.to_vec());
	let add = |n: &str, w: Where| Step::Add(n.into(), w);
	let names = |t: &Table| {
		t.columns
			.iter()
			.map(|c| format!("{} {}", c.name, c.data_type))
			.collect::<Vec<_>>()
			.join(", ")
	};
	let was = table(&[("id", "int"), ("a", "int"), ("b", "text")]);
	// At 10: the table already is what the ALTERs at 20 and 30 make of it.
	let now = table(&[("id", "int"), ("x", "date"), ("bb", "text"), ("y", "int")]);
	let one = was.altered(
		&steps(&[add("x", Where::After("id".into()))]),
		now.clone(),
		10,
		40,
	);
	assert_eq!(names(&one), "id int, x date, a int, b text");
	let taken = one.ahead.clone().expect("x's type is the table's");
	assert_eq!((taken.until, taken.columns), (40, vec!["x".to_string()]));
	// Rows are read, and an index made: the same columns, whatever the table is by now.
	let mut read = one.clone();
	if let Some(a) = &mut read.ahead {
		a.read = Some(a.until);
	}
	assert!(!read.misread(&Change::Keys, 20));
	assert_eq!(
		read.altered(&Change::Keys, now.clone(), 20, 45).columns,
		one.columns
	);
	// One that leaves x alone goes on, and is not taken for more than it says.
	let two = steps(&[
		Step::Drop("a".into()),
		Step::Rename("B".into(), "bb".into()),
	]);
	assert!(!read.misread(&two, 30));
	let read = read.altered(&two, now.clone(), 30, 45);
	assert_eq!(names(&read), "id int, x date, bb text");
	// x itself, or what is not known: its rows were read with a type that may be a later one.
	let known: Table = serde_json::from_value(serde_json::json!(read)).expect("the place keeps it");
	for change in [
		steps(&[Step::Drop("X".into())]),
		steps(&[Step::Rename("x".into(), "z".into())]),
		Change::Unknown,
	] {
		assert!(known.misread(&change, 35), "{change:?}");
		assert!(
			!known.misread(&change, 41),
			"{change:?} came after the reading"
		);
		assert!(!one.misread(&change, 35), "{change:?}: no row was read");
	}
	// Past the table's reading nothing is in doubt, and a place looks as it always did.
	let last = known.altered(&steps(&[add("y", Where::Last)]), now.clone(), 50, 50);
	assert_eq!(last.columns, now.columns);
	assert_eq!(last.ahead, None);
	assert!(!serde_json::json!(last).to_string().contains("ahead"));
	// A step that does not fit, a new column that is gone by now, a change of the key: the table's word.
	for change in [
		steps(&[Step::Drop("nope".into())]),
		steps(&[add("gone", Where::Last)]),
		steps(&[Step::Rename("id".into(), "id2".into())]),
		Change::Unknown,
	] {
		let t = was.altered(&change, now.clone(), 10, 40);
		assert_eq!(t.columns, now.columns, "{change:?}");
		assert_eq!(t.ahead.map(|a| a.columns.len()), Some(4), "{change:?}");
	}
}

#[test]
fn a_zero_date_is_null_and_counted_only_when_asked() {
	let t = table(&[("id", "int"), ("d", "date"), ("ts", "timestamp")]);
	let row = || {
		vec![
			Value::Int(1),
			Value::Date(0, 0, 0, 0, 0, 0, 0),
			Value::Int(0),
		]
	};
	let mut nulled = Counts::new();
	assert!(
		source("stop")
			.table_row("t", &t, row(), &mut nulled)
			.is_err()
	);
	assert!(nulled.is_empty());
	let made = source("null").table_row("t", &t, row(), &mut nulled);
	assert_eq!(
		made.map(Json::Object),
		Ok(serde_json::json!({ "id": 1, "d": null, "ts": null }))
	);
	assert_eq!(
		nulled_said(&nulled).as_deref(),
		Some("2 zero dates read as NULL: t.d 1, t.ts 1")
	);
	// One in the key says which row it is: a stop, whatever the setting.
	let keyed = Table {
		key: vec![1, 0],
		..t.clone()
	};
	assert!(
		source("null")
			.table_row("t", &keyed, row(), &mut nulled)
			.is_err_and(|m| m.text.contains("key"))
	);
	let partly = vec![
		Value::Int(1),
		Value::Date(2024, 0, 15, 0, 0, 0, 0),
		Value::NULL,
	];
	assert!(
		source("null")
			.table_row("t", &t, partly, &mut nulled)
			.is_err_and(|m| m.text.contains("2024-00-15"))
	);
}

#[test]
fn the_count_is_short_and_most_first() {
	assert_eq!(nulled_said(&Counts::new()), None);
	let many: Counts = (1..=8u64).map(|n| (format!("t.c{n}"), n)).collect();
	assert_eq!(
		nulled_said(&many).as_deref(),
		Some("36 zero dates read as NULL: t.c8 8, t.c7 7, t.c6 6, t.c5 5, t.c4 4, 3 more columns")
	);
}

fn part(index: &str, column: &str) -> IndexPart {
	IndexPart {
		index: index.into(),
		column: Some(column.into()),
		prefix: None,
		nullable: false,
	}
}

#[test]
fn a_unique_key_stands_in_for_a_primary_one() {
	let c = table(&[("a", "int"), ("b", "int"), ("c", "int")]).columns;
	let key = |parts: &[IndexPart]| key_of("shop.t", &c, parts, None);
	let some = |i: &[usize], name: &str| Ok((i.to_vec(), Some(name.to_string())));
	// The primary key whatever else there is, then the fewest columns, then the name.
	let all = [
		part("PRIMARY", "b"),
		part("PRIMARY", "a"),
		part("aa", "c"),
		part("ab", "c"),
		part("ab", "a"),
	];
	assert_eq!(key(&all), Ok((vec![1, 0], None)));
	assert_eq!(key(&all[2..]), some(&[2], "aa"));
	assert_eq!(key(&[part("z", "a"), part("y", "b")]), some(&[1], "y"));
	// A prefix, an expression or a column that can be NULL leaves the whole index out.
	for bad in [
		IndexPart {
			prefix: Some(10),
			..part("k", "a")
		},
		IndexPart {
			column: None,
			..part("k", "a")
		},
		IndexPart {
			nullable: true,
			..part("k", "a")
		},
	] {
		assert!(
			key(&[part("k", "b"), bad.clone()])
				.is_err_and(|e| e.contains("shop.t has no primary key"))
		);
		assert_eq!(
			key(&[part("k", "b"), bad, part("long", "a"), part("long", "b")]),
			some(&[0, 1], "long")
		);
	}
}

#[test]
fn the_unique_key_in_use_stays_or_the_source_stops() {
	let c = table(&[("a", "int"), ("b", "int"), ("c", "int")]).columns;
	let before = Table {
		columns: c.clone(),
		key: vec![0, 1],
		unique: Some("k".into()),
		ahead: None,
	};
	let key = |c: &[Column], parts: &[IndexPart]| key_of("shop.t", c, parts, Some(&before));
	let k = [part("k", "a"), part("k", "b")];
	// A primary key added, or a smaller unique one, changes nothing; nor does a new name.
	let mut more = vec![part("PRIMARY", "c"), part("j", "c")];
	more.extend(k.clone());
	assert_eq!(key(&c, &more), Ok((vec![0, 1], Some("k".into()))));
	assert_eq!(
		key(&c, &[part("n", "b"), part("n", "a")]),
		Ok((vec![0, 1], Some("n".into())))
	);
	// The columns moved: the same names, at their new places.
	let moved: Vec<Column> = [&c[2], &c[1], &c[0]].map(Clone::clone).to_vec();
	assert_eq!(key(&moved, &k), Ok((vec![2, 1], Some("k".into()))));
	let nullable = IndexPart {
		nullable: true,
		..k[1].clone()
	};
	for gone in [
		vec![part("PRIMARY", "c")],
		vec![k[0].clone()],
		vec![k[0].clone(), nullable],
	] {
		assert!(
			key(&c, &gone).is_err_and(|e| e.contains("no longer has the unique key k on (a, b)"))
		);
	}
	assert!(key(&c[..1], &k).is_err());
	// The primary key went, and a unique one is there: other rows may have been told apart by it.
	let primary = Table {
		unique: None,
		..before.clone()
	};
	assert!(key_of("shop.t", &c, &k, Some(&primary)).is_err_and(|e| e.contains("primary key")));
}

/// A place saved by an earlier build reads, and one with neither says no more than it did.
#[test]
fn an_earlier_builds_place_reads() {
	let saved = r#"{"file":"b.000001","pos":4,"tables":{"t":{"columns":[{"name":"id","data_type":"int","column_type":"int"}],"key":[0]}}}"#;
	let p: BinlogPosition = serde_json::from_str(saved).expect("the saved place");
	assert_eq!(p.tables["t"].unique, None);
	assert!(p.nulled.is_empty());
	assert_eq!(serde_json::to_string(&p).unwrap_or_default(), saved);
}

/// Asked for by the number MySQL orders by, and by all of a decimal's digits.
#[test]
fn a_page_starts_where_the_last_one_ended() {
	let mut t = table(&[
		("e", "enum"),
		("b", "bit"),
		("d", "decimal"),
		("t", "varchar"),
	]);
	t.key = vec![0, 1, 2, 3];
	t.columns[2].column_type = "decimal(30,2) unsigned".into();
	let (keys, marks) = page_key(&t);
	assert_eq!(
		keys,
		[
			"cast(`e` as unsigned)",
			"cast(`b` as unsigned)",
			"`d`",
			"`t`"
		]
	);
	assert_eq!(marks, ["?", "?", "cast(? as decimal(30,2))", "?"]);
}

/// By the index: no row comparison, no cast of an enum or a bit, and an enum's later labels by name.
#[test]
fn what_comes_after_a_key() {
	let mut t = table(&[("a", "int"), ("e", "enum"), ("b", "bit"), ("s", "set")]);
	t.key = vec![0, 1, 2];
	t.columns[1].column_type = "enum('p','q','r')".into();
	let (sql, values) = after_key(&t, &[Value::Int(5), Value::UInt(2), Value::UInt(9)]);
	assert_eq!(
		sql,
		"(`a` > ?) or (`a` = ? and `e` in (?)) or (`a` = ? and `e` = ? and `b` > ?)"
	);
	let text = |s: &str| Value::Bytes(s.into());
	assert_eq!(
		values,
		[
			Value::Int(5),
			Value::Int(5),
			text("r"),
			Value::Int(5),
			text("q"),
			Value::UInt(9)
		]
	);
	// The last label: nothing later; the empty error value, by its number.
	t.key = vec![1];
	assert_eq!(after_key(&t, &[Value::UInt(3)]).0, "(0 = 1)");
	assert_eq!(
		after_key(&t, &[Value::UInt(0)]).0,
		"(cast(`e` as unsigned) > ?)"
	);
	t.key = vec![3];
	assert_eq!(
		after_key(&t, &[Value::UInt(3)]).0,
		"(cast(`s` as unsigned) > ?)"
	);
}

#[test]
fn a_copy_that_lost_a_row_is_not_done() {
	assert_eq!(check_count("t", 5, 5), Ok(()));
	assert!(
		matches!(check_count("t", 4, 5), Err(Stop::Stopped(why)) if why.contains("read 4 rows of t"))
	);
}

#[test]
fn a_keys_place_keeps_every_value_whole() {
	for v in [
		Value::Int(-5),
		Value::UInt(u64::MAX),
		Value::Bytes(vec![0, 255, 39]),
		Value::Float(0.1),
		Value::Double(0.1),
		Value::Date(2026, 12, 23, 1, 2, 3, 4),
		Value::Time(true, 3, 1, 2, 3, 4),
	] {
		let text = serde_json::to_string(&KeyPart::of(&v)).unwrap_or_default();
		let back: Option<KeyPart> = serde_json::from_str(&text).unwrap_or_default();
		assert_eq!(back.and_then(|k| k.value()), Some(v));
	}
}

/// 21: rows written with other columns than the ones known.
#[test]
fn other_columns_than_the_binlogs_stop() {
	use ColumnType::*;
	let t = table(&[("id", "bigint"), ("name", "varchar"), ("n", "int")]);
	let then = [MYSQL_TYPE_LONGLONG, MYSQL_TYPE_VARCHAR, MYSQL_TYPE_LONG].map(Some);
	assert_eq!(check_columns("t", &t, &then, &[]), Ok(()));
	// A column more, then: `name` was read as whatever stood second.
	let more = [
		MYSQL_TYPE_LONGLONG,
		MYSQL_TYPE_BLOB,
		MYSQL_TYPE_VARCHAR,
		MYSQL_TYPE_LONG,
	]
	.map(Some);
	assert!(check_columns("t", &t, &more, &[]).is_err_and(|e| e.contains("4 then, 3 known")));
	let other = [MYSQL_TYPE_LONGLONG, MYSQL_TYPE_VARCHAR, MYSQL_TYPE_DATE].map(Some);
	assert!(check_columns("t", &t, &other, &[]).is_err());
	let names = ["id", "title", "n"].map(String::from);
	assert!(check_columns("t", &t, &then, &names).is_err());
}

/// 21, 22: a place keeps its columns; 7: a table with no columns there was never copied.
#[test]
fn a_saved_place_keeps_its_columns() {
	let then = table(&[("id", "int"), ("a", "int")]);
	let now = table(&[("id", "int"), ("b", "int")]);
	let p = BinlogPosition {
		file: "b.000001".into(),
		pos: 4,
		tables: BTreeMap::from([("t".to_string(), then.clone())]),
		..BinlogPosition::default()
	};
	let same = BTreeMap::from([("t".to_string(), now.clone())]);
	assert_eq!(
		resume(p.clone(), same.clone()).map(|p| p.tables["t"].clone()),
		Ok(then)
	);
	let mut more = same;
	more.insert("added".into(), now.clone());
	assert!(matches!(
		resume(p.clone(), more.clone()),
		Err(Stop::Stopped(_))
	));
	let copying = BinlogPosition { copying: true, ..p };
	assert_eq!(
		resume(copying, more).map(|p| p.tables["added"].clone()),
		Ok(now)
	);
}

/// A transaction in parts: each part's changes follow the last one's, at the one place, and that place survives the
/// saved form.
#[test]
fn the_parts_of_a_transaction_are_numbered_on() {
	let one = || {
		let mut e: Event = serde_json::from_value(serde_json::json!({
			"id": "", "node": "src:c", "lsn": "", "seq": 0, "commit_time": "", "schema": "app", "table": "t",
			"op": "insert", "key": {"id": 1}, "source": "outside"
		}))
		.unwrap();
		e.after = Some(e.key.clone());
		e
	};
	let time = "2026-12-24T00:00:00.000000Z";
	let mut first = vec![one(), one()];
	let next = number(&mut first, "src:c", 500, None, time);
	let here = BinlogPosition {
		file: "b.000001".into(),
		pos: 400,
		part: Some(Part {
			lsn: 500,
			seq: next,
			rows_events: 7,
		}),
		..BinlogPosition::default()
	};
	let saved: BinlogPosition =
		serde_json::from_value(serde_json::to_value(&here).unwrap()).unwrap();
	assert_eq!(saved, here);
	let mut rest = vec![one()];
	assert_eq!(
		number(&mut rest, "src:c", 500, saved.part.as_ref(), time),
		3
	);
	let places: Vec<Position> = first
		.iter()
		.chain(&rest)
		.filter_map(Event::position)
		.collect();
	assert_eq!(
		places,
		[
			Position::new(500, 0),
			Position::new(500, 1),
			Position::new(500, 2)
		]
	);
}

/// 22: each try's rows are above the last try's and below the changes that follow.
#[test]
fn every_try_of_a_copy_has_its_own_place() {
	let at = |copy_try| BinlogPosition {
		file: "b.000001".into(),
		pos: 1000,
		copying: true,
		copy_try,
		..BinlogPosition::default()
	};
	assert!(at(2).copy_lsn() > at(1).copy_lsn());
	assert!(at(1).copy_lsn() > at(1).lsn());
	assert!(at(COPY_TRIES).copy_lsn() < at(0).lsn().map(|l| l + 150));
	// A finished copy's place says try 0, and was saved with the rows' lsn: another run begins there, not before it.
	let rows = at(1).copy_lsn().unwrap_or(0);
	assert_eq!(begins_at(&at(0), rows), rows);
	assert_eq!(begins_at(&at(1), 0), rows);
}

#[test]
fn a_binlog_that_is_gone_is_not_retried() {
	assert!(binlog_gone(
		"Could not find first log file name in binary log index file"
	));
	assert!(binlog_gone(
		"Client requested master to start replication from position > file size"
	));
	// The place is in the middle of an event: another binlog than the one it was taken in.
	assert!(binlog_gone(
		"bogus data in log event; the first event 'binlog.000001' at 692"
	));
	assert!(!binlog_gone(
		"A slave with the same server_uuid/server_id as this slave has connected to the master"
	));
}

/// 6: what is read from the core and written to a destination has the digits it came with. Needs
/// serde_json's `float_roundtrip` and `arbitrary_precision` (Cargo.toml).
#[test]
fn numbers_pass_whole() {
	for number in [
		"5.3858971739056494e-20",
		"0.6353951055190775",
		"9007199254740993",
		"123456789012345678901234567890.123456789",
		"18446744073709551616",
	] {
		let text = format!(r#"{{"n":{number}}}"#);
		let read: Json = serde_json::from_str(&text).unwrap_or_default();
		assert_eq!(read.to_string(), text);
	}
}

/// 30: MariaDB's compressed rows are changes; an event marked ignorable is not.
#[test]
fn an_unknown_event_is_not_passed_over() {
	assert!(check_unknown(162, 0).is_ok());
	assert!(check_unknown(200, 0x80).is_ok());
	assert!(check_unknown(166, 0).is_err());
	assert!(check_unknown(200, 0).is_err());
}

/// A source's word in its first copy, as the core and `pheme.place` say it.
#[test]
fn a_first_copy_is_told_apart_from_following() {
	assert_eq!(ChildState::Copying.word(), "copying");
	assert_eq!(
		serde_json::to_value(ChildState::Copying).unwrap(),
		serde_json::json!("copying")
	);
	assert!(is_copying(
		&serde_json::json!({ "file": "b.1", "copying": true })
	));
	assert!(!is_copying(
		&serde_json::json!({ "file": "b.1", "copying": false })
	));
	assert!(!is_copying(&serde_json::json!({ "file": "b.1" })));
}
