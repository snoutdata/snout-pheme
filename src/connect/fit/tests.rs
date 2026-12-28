use super::*;

fn ours(columns: &[(&str, &str)]) -> Ours {
	Ours {
		columns: columns
			.iter()
			.map(|(name, kind)| Column {
				name: name.to_string(),
				data_type: kind.split(['(', ' ']).next().unwrap_or(kind).to_string(),
				column_type: kind.to_string(),
				..Column::default()
			})
			.collect(),
		key: vec!["id".to_string()],
		nullable: BTreeSet::new(),
		skip: Vec::new(),
	}
}

fn theirs(columns: &[(&str, &str)]) -> Theirs {
	Theirs {
		columns: columns
			.iter()
			.map(|(name, kind)| TheirColumn {
				name: name.to_string(),
				kind: kind.to_string(),
				not_null: false,
				has_default: false,
				always: false,
			})
			.collect(),
		uniques: vec![BTreeSet::from(["id".to_string()])],
		writes: true,
		truncates: true,
	}
}

fn told(ours: &Ours, theirs: &Theirs) -> Found {
	fit("t", "\"public\".\"t\"", ours, Some(theirs), "copy", true).0
}

#[test]
fn a_table_that_fits_has_nothing_against_it() {
	let same = [("id", "int"), ("note", "varchar(20)")];
	let found = told(
		&ours(&same),
		&theirs(&[("id", "integer"), ("note", "text")]),
	);
	assert_eq!(found, Found::default());
}

/// Every reason at once, each with its column.
#[test]
fn every_reason_is_told() {
	let mut mine = ours(&[
		("id", "int"),
		("Name", "text"),
		("gone", "int"),
		("made", "int"),
		("maybe", "int"),
		("secret", "text"),
	]);
	mine.nullable.insert("maybe".to_string());
	mine.columns[5].skipped = true;
	mine.skip.push("secret".to_string());
	let mut there = theirs(&[
		("id", "integer"),
		("name", "text"),
		("made", "integer"),
		("maybe", "integer"),
		("secret", "text"),
		("extra", "integer"),
	]);
	there.columns[2].always = true;
	for i in [3, 4, 5] {
		there.columns[i].not_null = true;
	}
	there.uniques = vec![BTreeSet::from(["id".to_string(), "made".to_string()])];
	there.writes = false;
	let found = told(&mine, &there);
	let starts = |list: &[String]| -> Vec<String> {
		list.iter()
			.map(|p| p.split(": ").next().unwrap_or("").to_string())
			.collect()
	};
	assert_eq!(
		starts(&found.problems),
		[
			"t", "t.Name", "t.gone", "t.made", "t.secret", "t.extra", "t"
		]
	);
	assert_eq!(starts(&found.notes), ["t.maybe"]);
	let none = fit("t", "x", &mine, None, "copy", true).0;
	assert_eq!(
		none.problems,
		["t: the project has no table x. Make it there"]
	);
}

#[test]
fn values_to_try_are_of_the_columns_own_size() {
	let values = |kind: &str, into: &str| -> Vec<(String, bool)> {
		let c = ours(&[("c", kind)]).columns.remove(0);
		samples_of("t", &c, into)
			.into_iter()
			.map(|s| (s.value, s.ordinary))
			.collect()
	};
	let v = |s: &str, ordinary: bool| (s.to_string(), ordinary);
	assert_eq!(
		values("int unsigned", "integer"),
		[v("1", true), v("4294967295", false)]
	);
	assert_eq!(
		values("decimal(5,2)", "numeric"),
		[v("0.5", true), v("999.99", false)]
	);
	assert_eq!(
		values("decimal(2,2)", "numeric"),
		[v("0.5", true), v("0.99", false)]
	);
	assert_eq!(values("tinyint(1)", "boolean"), [v("1", true)]);
	assert_eq!(
		values("tinyint(1)", "smallint"),
		[v("1", true), v("127", false)]
	);
	assert_eq!(
		values("enum('a','it''s')", "text"),
		[v("a", true), v("it's", true)]
	);
	assert_eq!(values("varchar(3)", "text"), [v("xxx", false)]);
	assert_eq!(values("bit(3)", "bit(3)"), [v("111", true)]);
}

/// By its result, not by its cause: a column nothing is copied into is told, unless somebody said so or it fills itself.
#[test]
fn a_column_nothing_is_copied_into_is_told() {
	let mut mine = ours(&[("id", "int"), ("Seen", "text")]);
	let mut there = theirs(&[
		("id", "integer"),
		("Seen", "text"),
		("hidden", "text"),
		("made", "text"),
		("dated", "date"),
	]);
	there.columns[3].always = true;
	there.columns[4].has_default = true;
	let starts = |list: &[String]| -> Vec<String> {
		list.iter()
			.map(|p| p.split(": ").next().unwrap_or("").to_string())
			.collect()
	};
	assert_eq!(
		starts(&told(&mine, &there).problems),
		["t.hidden", "t.dated"]
	);
	// A copy that runs is not stopped by a column added to the project since.
	let running = fit("t", "x", &mine, Some(&there), "copy", false).0;
	assert_eq!(
		(running.problems.len(), starts(&running.notes)),
		(0, vec!["t.hidden".to_string(), "t.dated".to_string()])
	);
	mine.skip = vec!["HIDDEN".to_string(), "dated".to_string()];
	assert_eq!(told(&mine, &there), Found::default());
	// Named nowhere: a slip of the pen, and the column it meant would be copied.
	mine.skip.push("secrt".to_string());
	assert!(told(&mine, &there).problems[0].starts_with("skip_columns leaves out t.secrt"));
}
