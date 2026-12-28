//! The order a table is read in by a first copy, a page at a time: its key, and where the next page starts.

use super::*;

/// One part of a unique index, from `information_schema.statistics`, in the index's order.
#[derive(Debug, Clone)]
pub(super) struct IndexPart {
	pub(super) index: String,
	/// None: an expression.
	pub(super) column: Option<String>,
	/// Only this much of the column.
	pub(super) prefix: Option<u64>,
	pub(super) nullable: bool,
}

/// `index_name`, `column_name`, `sub_part`, `nullable`.
pub(super) type IndexRow = (String, Option<String>, Option<u64>, Option<String>);

/// The columns that tell a row, and the unique key's name when it is not the primary key.
pub(super) type Key = (Vec<usize>, Option<String>);

/// A table's key: its primary key, or else its smallest unique key (then the first by name) whose columns
/// are all NOT NULL and whole. `before`, the key the table was read with until now, stays while a unique
/// key; what became of it otherwise is the error.
pub(super) fn key_of(
	name: &str,
	columns: &[Column],
	parts: &[IndexPart],
	before: Option<&Table>,
) -> Result<Key, String> {
	let mut indexes: BTreeMap<&str, Vec<&IndexPart>> = BTreeMap::new();
	for part in parts {
		indexes.entry(&part.index).or_default().push(part);
	}
	let place = |c: &str| columns.iter().position(|column| column.name == c);
	if let Some(primary) = indexes.get("PRIMARY")
		&& before.is_none_or(|b| b.unique.is_none())
	{
		let key: Option<Vec<usize>> = primary
			.iter()
			.map(|p| p.column.as_deref().and_then(place))
			.collect();
		return key
			.map(|key| (key, None))
			.ok_or_else(|| format!("{name}'s primary key names a column it does not list"));
	}
	let usable: Vec<(&str, Vec<usize>)> = indexes
		.iter()
		.filter_map(|(index, parts)| {
			let key: Option<Vec<usize>> = parts
				.iter()
				.map(|p| {
					p.column
						.as_deref()
						.filter(|_| p.prefix.is_none() && !p.nullable)
						.and_then(place)
				})
				.collect();
			Some((*index, key?))
		})
		.collect();
	let Some(before) = before else {
		return usable
			.into_iter()
			.min_by_key(|(index, key)| (key.len(), *index))
			.map(|(index, key)| (key, Some(index.to_string())))
			.ok_or_else(|| {
				format!(
					"{name} has no primary key, and no unique key whose columns are all NOT NULL and whole (not a prefix or an expression); Pheme needs one to say which row changed"
				)
			});
	};
	let Some(was) = &before.unique else {
		return Err(format!(
			"{name} no longer has the primary key its rows were told apart by. {COPY_AGAIN}"
		));
	};
	// By its columns: renamed, or made again beside itself, it tells the same rows apart.
	let names = before.key_names();
	let same: Option<Vec<usize>> = names.iter().map(|c| place(c)).collect();
	let mut wanted = same.clone().unwrap_or_default();
	wanted.sort_unstable();
	let kept = usable.iter().find(|(_, key)| {
		let mut key = key.clone();
		key.sort_unstable();
		!key.is_empty() && key == wanted
	});
	match (same, kept) {
		(Some(key), Some((index, _))) => Ok((key, Some(index.to_string()))),
		_ => Err(format!(
			"{name} no longer has the unique key {was} on ({}), all NOT NULL, that its rows were told apart by. {COPY_AGAIN}",
			names.join(", ")
		)),
	}
}

/// How the first copy asks for the rows after a key: each key column as it is compared and selected, and
/// the mark for its value. In the key's own order: MySQL orders an enum and a set by their number but
/// compares them with a text by label, and compares bits with a text as a number the text does not hold,
/// so rows were passed over. A decimal's value goes as a text, and is made a decimal again.
pub(super) fn page_key(table: &Table) -> (Vec<String>, Vec<String>) {
	table
		.key
		.iter()
		.map(|&i| {
			let c = &table.columns[i];
			let name = quote(&c.name);
			match c.data_type.as_str() {
				"enum" | "set" | "bit" => (format!("cast({name} as unsigned)"), "?".to_string()),
				"decimal" | "numeric" => {
					let size = c
						.column_type
						.split_once('(')
						.and_then(|(_, rest)| rest.split_once(')'))
						.map_or("65,30", |(size, _)| size);
					(name, format!("cast(? as decimal({size}))"))
				}
				_ => (name, "?".to_string()),
			}
		})
		.unzip()
}

/// Which rows come after a key, in the form MySQL finds by the index: `a > ? or (a = ? and b > ?)`. A row
/// comparison, `(a, b) > (?, ?)`, and an enum compared as a number read the index from its start for every page. The
/// key's values are as `page_key` selects them.
pub(super) fn after_key(table: &Table, last: &[Value]) -> (String, Vec<Value>) {
	let (keys, marks) = page_key(table);
	let mut values = Vec::new();
	let mut ways = Vec::new();
	for end in 0..last.len() {
		let mut all = Vec::new();
		for i in 0..=end {
			let column = &table.columns[table.key[i]];
			let name = quote(&column.name);
			let number = match last[i] {
				Value::UInt(n) => n as usize,
				Value::Int(n) => n as usize,
				_ => 0,
			};
			let labels = match column.data_type.as_str() {
				"enum" => column.labels(),
				_ => Vec::new(),
			};
			let label = |l: &String| Value::Bytes(l.clone().into_bytes());
			// An enum by its labels, all that come later; its empty error value (0) has none.
			let by_label = number > 0 && number <= labels.len();
			all.push(match (i == end, column.data_type.as_str()) {
				(false, _) if by_label => {
					values.push(label(&labels[number - 1]));
					format!("{name} = ?")
				}
				(true, _) if by_label => {
					let later = &labels[number..];
					values.extend(later.iter().map(label));
					match later.len() {
						0 => "0 = 1".to_string(),
						n => format!("{name} in ({})", vec!["?"; n].join(", ")),
					}
				}
				(last_one, kind) => {
					values.push(last[i].clone());
					let compared = if kind == "bit" { &name } else { &keys[i] };
					let sign = if last_one { ">" } else { "=" };
					format!("{compared} {sign} {}", marks[i])
				}
			});
		}
		ways.push(format!("({})", all.join(" and ")));
	}
	(ways.join(" or "), values)
}

/// How far an unfinished first copy is, where the place is kept with the rows (`place.rs`): the next try goes on
/// after this row, from a new snapshot. The binlog is still followed from the copy's first position, so what changed
/// in the rows already here, or between the snapshots, comes after.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Copied {
	pub(super) table: String,
	pub(super) key: Vec<KeyPart>,
	pub(super) rows: u64,
}

/// One value of a key as the place keeps it: whole, a float by its bits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum KeyPart {
	Int(i64),
	UInt(u64),
	Bytes(String),
	Float(u32),
	Double(u64),
	Date(u16, u8, u8, u8, u8, u8, u32),
	Time(bool, u32, u8, u8, u8, u32),
}

impl KeyPart {
	pub(super) fn of(value: &Value) -> Option<KeyPart> {
		Some(match value {
			Value::NULL => return None,
			Value::Int(n) => KeyPart::Int(*n),
			Value::UInt(n) => KeyPart::UInt(*n),
			Value::Bytes(b) => KeyPart::Bytes(hex::encode(b)),
			Value::Float(f) => KeyPart::Float(f.to_bits()),
			Value::Double(d) => KeyPart::Double(d.to_bits()),
			Value::Date(y, mo, d, h, mi, s, us) => KeyPart::Date(*y, *mo, *d, *h, *mi, *s, *us),
			Value::Time(neg, d, h, mi, s, us) => KeyPart::Time(*neg, *d, *h, *mi, *s, *us),
		})
	}

	pub(super) fn value(&self) -> Option<Value> {
		Some(match self {
			KeyPart::Int(n) => Value::Int(*n),
			KeyPart::UInt(n) => Value::UInt(*n),
			KeyPart::Bytes(text) => Value::Bytes(hex::decode(text).ok()?),
			KeyPart::Float(bits) => Value::Float(f32::from_bits(*bits)),
			KeyPart::Double(bits) => Value::Double(f64::from_bits(*bits)),
			KeyPart::Date(y, mo, d, h, mi, s, us) => Value::Date(*y, *mo, *d, *h, *mi, *s, *us),
			KeyPart::Time(neg, d, h, mi, s, us) => Value::Time(*neg, *d, *h, *mi, *s, *us),
		})
	}
}

/// The rows sent of a table against the rows its snapshot has.
pub(super) fn check_count(name: &str, sent: u64, there: u64) -> Result<(), Stop> {
	if sent == there {
		return Ok(());
	}
	Err(Stop::Stopped(format!(
		"the first copy read {sent} rows of {name}, and the table had {there} at that moment. This is a fault of Pheme's, so the copy is not \
		 called done. Tell SnoutData, and do not use the copied table until it is made again"
	)))
}

/// A page made to lose a row, for the test of the count above: a debug build's alone.
#[cfg(debug_assertions)]
pub(super) fn passed_over(name: &str, row: u64) -> bool {
	row == 1500 && std::env::var("PHEME_TEST_SKIP_ROW").is_ok_and(|table| table == name)
}

#[cfg(not(debug_assertions))]
pub(super) fn passed_over(_name: &str, _row: u64) -> bool {
	false
}
