//! Whether a table of the project can take a table of a MySQL source, before a row is copied: its columns,
//! its key, its rights. Nothing is asked of a database here. What only Postgres can say, whether a type
//! takes a value, goes out as a `Sample`.

use std::collections::BTreeSet;

use crate::connect::mysql_value::Column;

/// A column in the project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TheirColumn {
	pub name: String,
	/// As `format_type` writes it: `character varying(20)`.
	pub kind: String,
	pub not_null: bool,
	pub has_default: bool,
	/// `GENERATED ALWAYS`: Postgres takes no value for it.
	pub always: bool,
}

/// A table in the project, as its login sees it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Theirs {
	pub columns: Vec<TheirColumn>,
	/// The columns of each unique key that tells every row apart: whole, not deferred, valid.
	pub uniques: Vec<BTreeSet<String>>,
	/// The schema's `usage`, and select, insert, update and delete on the table.
	pub writes: bool,
	pub truncates: bool,
}

/// A table of the source.
#[derive(Debug, Clone, Default)]
pub struct Ours {
	pub columns: Vec<Column>,
	/// The columns that say which row changed; none when the table has no usable key.
	pub key: Vec<String>,
	pub nullable: BTreeSet<String>,
	/// What the settings leave out, by name.
	pub skip: Vec<String>,
}

/// What stops a copy, and what may stop it later, by the values it meets.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Found {
	pub problems: Vec<String>,
	pub notes: Vec<String>,
}

/// A value for Postgres to try on a type, and what it means when the type refuses it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sample {
	pub value: String,
	pub kind: String,
	/// An ordinary value of the column: refused, nothing can be copied. Otherwise its largest.
	pub ordinary: bool,
	pub refused: String,
}

fn named(columns: &[Column], name: &str) -> bool {
	columns.iter().any(|c| c.name.eq_ignore_ascii_case(name))
}

/// Columns of the project that nothing is copied into, though nobody said so. Whatever the reason, a copy would call
/// itself done with them empty: MySQL does not show a login the columns it may not read.
pub fn unfed(name: &str, ours: &[Column], skip: &[String], theirs: &[TheirColumn]) -> Vec<String> {
	theirs
		.iter()
		.filter(|t| !t.always && !named(ours, &t.name))
		.filter(|t| !skip.iter().any(|s| s.eq_ignore_ascii_case(&t.name)))
		.map(|t| {
			format!(
				"{name}.{0}: the project has this column, and MySQL shows this login none of that name, so nothing would be copied into it. If MySQL has it, grant select on the whole table there; if it is the project's own, name {0} in skip_columns",
				t.name
			)
		})
		.collect()
}

/// Names in skip_columns that neither side has: most likely misspelled, with the column they meant copied.
pub fn strange_skips(
	name: &str,
	ours: &[Column],
	skip: &[String],
	theirs: &[TheirColumn],
) -> Vec<String> {
	skip.iter()
		.filter(|s| !named(ours, s) && !theirs.iter().any(|t| t.name.eq_ignore_ascii_case(s)))
		.map(|s| no_such_skip(name, s))
		.collect()
}

pub fn no_such_skip(name: &str, column: &str) -> String {
	format!(
		"skip_columns leaves out {name}.{column}, and {name} has no such column. If it was renamed, give its name of now; if it was dropped, take it out of skip_columns"
	)
}

/// `name` is the source's, `whole` the project's name for the table. `copying`: its first copy is not done.
pub fn fit(
	name: &str,
	whole: &str,
	ours: &Ours,
	theirs: Option<&Theirs>,
	login: &str,
	copying: bool,
) -> (Found, Vec<Sample>) {
	let mut found = Found::default();
	let mut samples = Vec::new();
	let none = Vec::new();
	let there = theirs.map_or(&none, |t| &t.columns);
	found
		.problems
		.extend(strange_skips(name, &ours.columns, &ours.skip, there));
	let Some(theirs) = theirs else {
		found.problems.push(format!(
			"{name}: the project has no table {whole}. Make it there"
		));
		return (found, samples);
	};
	if !theirs.writes {
		found.problems.push(format!(
			"{name}: the login {login} may not read and write {whole}. Run as the owner: grant select, insert, update, delete, truncate on {whole} to {login}, and grant usage on its schema"
		));
	} else if !theirs.truncates {
		found.notes.push(format!(
			"{name}: the login {login} may not empty {whole}, so a TRUNCATE in MySQL would wait. Run as the owner: grant truncate on {whole} to {login}"
		));
	}
	for c in ours.columns.iter().filter(|c| !c.skipped) {
		let Some(there) = theirs.columns.iter().find(|t| t.name == c.name) else {
			let alike = theirs
				.columns
				.iter()
				.find(|t| t.name.eq_ignore_ascii_case(&c.name));
			found.problems.push(match alike {
				Some(t) => format!(
					"{name}.{}: the project calls it {}, and Postgres tells the two apart. Rename it there to \"{}\"",
					c.name, t.name, c.name
				),
				None => format!(
					"{name}.{}: {whole} has no such column. Add it there, or leave it out with skip_columns",
					c.name
				),
			});
			continue;
		};
		if there.always {
			found.problems.push(format!(
				"{name}.{}: it is GENERATED ALWAYS in the project, which takes no value for it. Make it a plain column, or GENERATED BY DEFAULT",
				c.name
			));
			continue;
		}
		if there.not_null && ours.nullable.contains(&c.name) {
			found.notes.push(format!(
				"{name}.{}: it can be NULL in MySQL and is NOT NULL in the project, so the first NULL would wait. Let it be NULL there",
				c.name
			));
		}
		samples.extend(samples_of(name, c, &there.kind));
	}
	// Without a default there Postgres refuses the row, whoever left the column out.
	let (refused, rest): (Vec<_>, Vec<_>) = theirs
		.columns
		.iter()
		.filter(|t| {
			!ours
				.columns
				.iter()
				.any(|c| !c.skipped && c.name.eq_ignore_ascii_case(&t.name))
		})
		.cloned()
		.partition(|t| t.not_null && !t.has_default && !t.always);
	for t in refused {
		found.problems.push(format!(
			"{name}.{}: it is NOT NULL in the project, with no default, and nothing is copied into it. Give it a default there, let it be NULL, or drop it",
			t.name
		));
	}
	let unfed = unfed(name, &ours.columns, &ours.skip, &rest);
	match copying {
		true => found.problems.extend(unfed),
		false => found.notes.extend(unfed),
	}
	let key: BTreeSet<String> = ours.key.iter().cloned().collect();
	if !key.is_empty() && !theirs.uniques.contains(&key) {
		found.problems.push(format!(
			"{name}: {whole} needs a primary key or a unique key on exactly ({}), which tells its rows apart in MySQL",
			ours.key.join(", ")
		));
	}
	(found, samples)
}

/// Values of this column, as Pheme sends them, for the project's type.
fn samples_of(name: &str, c: &Column, kind: &str) -> Vec<Sample> {
	let mine = &c.column_type;
	let at = format!("{name}.{}", c.name);
	let ordinary = |value: &str| Sample {
		value: value.to_string(),
		kind: kind.to_string(),
		ordinary: true,
		refused: format!(
			"{at}: {mine} does not go into {kind} (\"{value}\" does not). Change the column's type in the project"
		),
	};
	let largest = |value: String, what: &str| Sample {
		value,
		kind: kind.to_string(),
		ordinary: false,
		refused: format!(
			"{at}: {mine} holds more than {kind} does: {what} would stop the copy. A wider type in the project takes them all"
		),
	};
	let unsigned = mine.contains("unsigned");
	let whole_number = |signed: &str, not: &str| {
		let most = if unsigned { not } else { signed };
		vec![
			ordinary("1"),
			largest(most.to_string(), &format!("a value like {most}")),
		]
	};
	match c.data_type.as_str() {
		// MySQL's boolean: any other number in it is told when it comes.
		"tinyint" if mine.starts_with("tinyint(1)") && kind == "boolean" => vec![ordinary("1")],
		"tinyint" => whole_number("127", "255"),
		"smallint" => whole_number("32767", "65535"),
		"mediumint" => whole_number("8388607", "16777215"),
		"int" | "integer" => whole_number("2147483647", "4294967295"),
		// Above this Pheme stops by itself, whatever the type.
		"bigint" => whole_number("9223372036854775807", "9223372036854775807"),
		"year" => vec![ordinary("2024")],
		"decimal" | "numeric" => {
			let (digits, scale) = c.digits();
			let nines = |n: usize| "9".repeat(n);
			let most = match scale {
				0 => nines(digits),
				s => format!(
					"{}.{}",
					if digits > s {
						nines(digits - s)
					} else {
						"0".into()
					},
					nines(s)
				),
			};
			let usual = if scale == 0 { "1" } else { "0.5" };
			vec![
				ordinary(usual),
				largest(most.clone(), &format!("a value like {most}")),
			]
		}
		"float" | "double" | "real" => vec![ordinary("1.5")],
		"date" => vec![ordinary("2024-01-31")],
		"datetime" => vec![ordinary("2024-01-31 10:20:30")],
		"timestamp" => vec![ordinary("2024-01-31 10:20:30+00")],
		"time" => vec![
			ordinary("10:20:30"),
			largest(
				"838:59:59".to_string(),
				"a time past 24 hours, or below zero,",
			),
		],
		"json" => vec![ordinary("{}")],
		"bit" => vec![ordinary(&"1".repeat(c.bits()))],
		"enum" => c.labels().iter().map(|l| ordinary(l)).collect(),
		"set" => {
			let labels = c.labels();
			let all = labels.join(",");
			labels
				.first()
				.map(|l| ordinary(l))
				.into_iter()
				.chain([largest(all, "all its labels together")])
				.collect()
		}
		"char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
			let most = match c.data_type.as_str() {
				"char" | "varchar" => c.length().unwrap_or(1),
				"tinytext" => 255,
				_ => 65_535,
			};
			vec![Sample {
				value: "x".repeat(most),
				kind: kind.to_string(),
				ordinary: false,
				refused: format!(
					"{at}: {mine} goes into {kind}. A text that is too long for it, or no {kind}, would stop the copy; the type text takes them all"
				),
			}]
		}
		"binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
			vec![ordinary("\\x00ff")]
		}
		_ => Vec::new(),
	}
}

#[cfg(test)]
mod tests;
