//! A MySQL value as the event's JSON (Postgres text output by
//! type), from the first copy's rows and from the binlog alike.
//!
//! A value that does not fit Postgres (a zero date, an unsigned value past bigint, a NUL in text) is
//! never altered: it is a `Misfit`, and the source stops with its sentence. A wholly zero date is marked
//! (`Misfit::zero`): a source whose `zero_dates` is `null` reads it as NULL (`mysql.rs`).

use mysql_async::Value;
use mysql_async::binlog::jsonb::{JsonDom, JsonNumber, JsonScalar, Value as Jsonb};
use mysql_async::binlog::value::BinlogValue;
use mysql_async::consts::ColumnType;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::connect::charset::{self, Charset};

/// One column of a source table, from `information_schema.columns`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
	pub name: String,
	/// `data_type`, lower case: `int`, `varchar`, `datetime`, …
	pub data_type: String,
	/// `column_type`: `int(10) unsigned`, `enum('a','b')`, `bit(8)`, …
	pub column_type: String,
	/// Its text is latin1 at the source today. What a change in the binlog was written in is said there.
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub latin1: bool,
	/// Left out by the settings (`skip_columns`): never read in a copy, and passed over in the binlog's rows.
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub skipped: bool,
}

impl Column {
	/// Whether its values are text in a character set. An enum's and a set's are numbers of their labels.
	fn is_text(&self) -> bool {
		matches!(
			self.data_type.as_str(),
			"char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
		)
	}

	/// An enum's or a set's labels, in order.
	pub fn labels(&self) -> Vec<String> {
		let Some(start) = self.column_type.find('(') else {
			return Vec::new();
		};
		let mut labels = Vec::new();
		let mut current = String::new();
		let mut quoted = false;
		let mut chars = self.column_type[start + 1..].chars().peekable();
		while let Some(c) = chars.next() {
			match (quoted, c) {
				(false, '\'') => quoted = true,
				(true, '\'') if chars.peek() == Some(&'\'') => {
					chars.next();
					current.push('\'');
				}
				(true, '\'') => {
					quoted = false;
					labels.push(std::mem::take(&mut current));
				}
				(true, c) => current.push(c),
				(false, ')') => break,
				_ => {}
			}
		}
		labels
	}

	/// The N of `bit(N)` or `binary(N)`.
	pub fn length(&self) -> Option<usize> {
		let (_, rest) = self.column_type.split_once('(')?;
		rest.split_once(')')?.0.trim().parse().ok()
	}

	pub fn bits(&self) -> usize {
		self.length().unwrap_or(1)
	}

	/// The P and the S of `decimal(P,S)`.
	pub fn digits(&self) -> (usize, usize) {
		let size = self
			.column_type
			.split_once('(')
			.and_then(|(_, rest)| rest.split_once(')'));
		let (digits, scale) = size
			.and_then(|(s, _)| s.split_once(','))
			.unwrap_or(("10", "0"));
		(
			digits.trim().parse().unwrap_or(10),
			scale.trim().parse().unwrap_or(0),
		)
	}
}

/// Why a value cannot be carried, naming where it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Misfit {
	pub text: String,
	/// The value is MySQL's zero date, `0000-00-00` with no time of day: a way to write "none".
	pub zero: bool,
}

fn misfit(table: &str, column: &Column, why: &str) -> Misfit {
	Misfit {
		text: format!(
			"{table}.{}: {why}. Pheme does not alter a value, so the stream stops until the row or the column is changed at the source.",
			column.name
		),
		zero: false,
	}
}

/// A zero date, or one that is zero in part (`2024-00-15`): that one says something NULL would lose.
fn zero_date(table: &str, column: &Column, value: &str) -> Misfit {
	if value.bytes().any(|b| (b'1'..=b'9').contains(&b)) {
		return misfit(
			table,
			column,
			&format!(
				"the date {value} is zero in part, which does not fit Postgres and is not read as NULL"
			),
		);
	}
	Misfit {
		text: format!(
			"{table}.{}: a zero date ({value}) does not fit Postgres. The stream stops until this source's zero_dates is set to null, which reads zero dates as NULL.",
			column.name
		),
		zero: true,
	}
}

/// The value of `column` of `table` as JSON.
pub fn to_json(table: &str, column: &Column, value: Value) -> Result<Json, Misfit> {
	let m = |why: &str| misfit(table, column, why);
	let t = column.data_type.as_str();
	match value {
		Value::NULL => Ok(Json::Null),
		// An unsigned column read without the binlog's signedness (MySQL before 8.0): the raw bits.
		Value::Int(i) if i < 0 && column.column_type.contains("unsigned") => {
			let bits = match t {
				"tinyint" => 8,
				"smallint" => 16,
				"mediumint" => 24,
				"int" | "integer" => 32,
				_ => 64,
			};
			let u = if bits == 64 {
				i as u64
			} else {
				(i as u64) & ((1u64 << bits) - 1)
			};
			to_json(table, column, Value::UInt(u))
		}
		Value::Int(i) => match t {
			"enum" => Ok(Json::String(enum_label(column, i as u64))),
			"set" => Ok(Json::String(set_labels(column, i as u64))),
			"timestamp" => timestamp_from_unix(i, 0)
				.map(Json::String)
				.ok_or_else(|| zero_date(table, column, "0000-00-00 00:00:00")),
			"decimal" => Ok(Json::String(i.to_string())),
			_ => Ok(Json::from(i)),
		},
		Value::UInt(u) => match t {
			"enum" => Ok(Json::String(enum_label(column, u))),
			"set" => Ok(Json::String(set_labels(column, u))),
			"decimal" => Ok(Json::String(u.to_string())),
			_ => i64::try_from(u)
				.map(Json::from)
				.map_err(|_| m(&format!("the unsigned value {u} is past bigint"))),
		},
		Value::Float(f) => Ok(float(f64::from(f), &f.to_string())),
		Value::Double(d) => Ok(float(d, &d.to_string())),
		Value::Date(y, mo, d, h, mi, s, us) => {
			let date = format!("{y:04}-{mo:02}-{d:02}");
			if y == 0 || mo == 0 || d == 0 {
				let value = match t {
					"date" => date,
					_ => format!("{date} {}", clock(u32::from(h), mi, s, us)),
				};
				return Err(zero_date(table, column, &value));
			}
			Ok(Json::String(match t {
				"date" => date,
				"timestamp" => format!("{date} {}+00", clock(u32::from(h), mi, s, us)),
				_ => format!("{date} {}", clock(u32::from(h), mi, s, us)),
			}))
		}
		Value::Time(negative, days, h, mi, s, us) => {
			let sign = if negative { "-" } else { "" };
			Ok(Json::String(format!(
				"{sign}{}",
				clock(days * 24 + u32::from(h), mi, s, us)
			)))
		}
		Value::Bytes(bytes) => bytes_to_json(table, column, bytes),
	}
}

fn bytes_to_json(table: &str, column: &Column, bytes: Vec<u8>) -> Result<Json, Misfit> {
	let m = |why: &str| misfit(table, column, why);
	let text = |bytes: Vec<u8>| -> Result<String, Misfit> {
		let s = String::from_utf8(bytes).map_err(|_| m("the value is not UTF-8"))?;
		if s.contains('\0') {
			return Err(m("a NUL character does not fit Postgres text"));
		}
		Ok(s)
	};
	match column.data_type.as_str() {
		"tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "year" => {
			let s = text(bytes)?;
			if let Ok(i) = s.parse::<i64>() {
				Ok(Json::from(i))
			} else if s.parse::<u64>().is_ok() {
				Err(m(&format!("the unsigned value {s} is past bigint")))
			} else {
				Err(m(&format!("\"{s}\" is not a whole number")))
			}
		}
		"float" | "double" | "real" => {
			let s = text(bytes)?;
			Ok(s.parse::<f64>()
				.map(|d| float(d, &s))
				.unwrap_or(Json::String(s)))
		}
		"json" => {
			let s = text(bytes)?;
			serde_json::from_str(&s).map_err(|e| m(&format!("the JSON does not parse: {e}")))
		}
		"date" | "datetime" => {
			let s = text(bytes)?;
			if s.starts_with("0000") || s.get(5..7) == Some("00") || s.get(8..10) == Some("00") {
				return Err(zero_date(table, column, &s));
			}
			Ok(Json::String(s))
		}
		// The binlog's TIMESTAMP2: Unix seconds, and a fraction when there is one.
		"timestamp" => {
			let s = text(bytes)?;
			let (secs, frac) = s.split_once('.').unwrap_or((&s, "0"));
			let secs: i64 = secs
				.parse()
				.map_err(|_| m(&format!("\"{s}\" is not a timestamp")))?;
			let micros: u32 = format!("{frac:0<6}")[..6].parse().unwrap_or(0);
			timestamp_from_unix(secs, micros)
				.map(Json::String)
				.ok_or_else(|| zero_date(table, column, "0000-00-00 00:00:00"))
		}
		"bit" => Ok(Json::String(bit_string(&bytes, column.bits()))),
		"binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "geometry"
		| "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
		| "multipolygon" | "geometrycollection" | "geomcollection" | "vector" => {
			Ok(Json::String(format!("\\x{}", hex::encode(bytes))))
		}
		// decimal (numeric as a string), char, varchar, the texts, enum and set as text.
		_ => text(bytes).map(Json::String),
	}
}

/// A float as a number, from its shortest text; NaN and the infinities as Postgres spells them.
fn float(value: f64, shortest: &str) -> Json {
	if value.is_nan() {
		return Json::String("NaN".into());
	}
	if value.is_infinite() {
		return Json::String(if value > 0.0 { "Infinity" } else { "-Infinity" }.into());
	}
	shortest
		.parse::<f64>()
		.ok()
		.and_then(serde_json::Number::from_f64)
		.map(Json::Number)
		.unwrap_or(Json::Null)
}

/// `HH:MM:SS` and the fraction without its trailing zeros, as Postgres prints it.
fn clock(hours: u32, minutes: u8, seconds: u8, micros: u32) -> String {
	let mut s = format!("{hours:02}:{minutes:02}:{seconds:02}");
	if micros > 0 {
		s.push_str(format!(".{micros:06}").trim_end_matches('0'));
	}
	s
}

/// `2026-12-20 21:04:05.5+00` for Unix seconds; `None` for MySQL's zero timestamp.
fn timestamp_from_unix(secs: i64, micros: u32) -> Option<String> {
	if secs == 0 && micros == 0 {
		return None;
	}
	let iso = crate::event::rfc3339_micros(secs * 1_000_000 + i64::from(micros));
	// 2026-12-20T21:04:05.123456Z
	let h: u32 = iso[11..13].parse().ok()?;
	let mi: u8 = iso[14..16].parse().ok()?;
	let s: u8 = iso[17..19].parse().ok()?;
	Some(format!("{} {}+00", &iso[..10], clock(h, mi, s, micros)))
}

/// An enum's index (from 1) as its label; 0 is MySQL's empty error value.
fn enum_label(column: &Column, index: u64) -> String {
	column
		.labels()
		.get((index as usize).wrapping_sub(1))
		.cloned()
		.unwrap_or_default()
}

/// A set's bits as its labels, comma separated, as MySQL prints it.
fn set_labels(column: &Column, bits: u64) -> String {
	column
		.labels()
		.into_iter()
		.enumerate()
		.filter(|(i, _)| *i < 64 && bits & (1 << i) != 0)
		.map(|(_, label)| label)
		.collect::<Vec<_>>()
		.join(",")
}

/// Big-endian bytes as `n` binary digits, as Postgres prints `bit(n)`.
fn bit_string(bytes: &[u8], n: usize) -> String {
	let all: String = bytes.iter().map(|b| format!("{b:08b}")).collect();
	if all.len() >= n {
		all[all.len() - n..].to_string()
	} else {
		format!("{all:0>n$}")
	}
}

/// The value of `column` from a binlog row. Some types are written there in a form of their own: a set
/// as its bits, the year 0000 as 1900, `binary(n)` without its last zero bytes, JSON in MySQL's own
/// encoding. Each comes out as the first copy reads it. `collation` is the number the binlog gives the column.
pub fn binlog_to_json(
	table: &str,
	column: &Column,
	value: BinlogValue,
	collation: u16,
) -> Result<Json, Misfit> {
	let value = match value {
		BinlogValue::Value(v) => v,
		BinlogValue::Jsonb(j) => {
			return jsonb(j)
				.map_err(|e| misfit(table, column, &format!("the JSON value does not read: {e}")));
		}
		BinlogValue::JsonDiff(_) => {
			return Err(Misfit {
				text: format!(
					"{table}.{}: a partial JSON update; set binlog_row_value_options = '' so the binlog has whole values",
					column.name
				),
				zero: false,
			});
		}
	};
	let value = match (column.data_type.as_str(), value) {
		(_, Value::Bytes(bytes)) if column.is_text() => {
			Value::Bytes(match charset::of_collation(collation) {
				Charset::Latin1 => charset::latin1_to_utf8(bytes),
				Charset::Unsaid if column.latin1 && !bytes.is_ascii() => {
					return Err(misfit(
						table,
						column,
						"the binlog does not say which character set this text was written in (binlog_row_metadata)",
					));
				}
				Charset::Utf8 | Charset::Unsaid => bytes,
				Charset::Other => {
					return Err(misfit(
						table,
						column,
						&format!(
							"a text written in a character set Pheme does not read (MySQL's collation {collation})"
						),
					));
				}
			})
		}
		("set", Value::Bytes(bits)) => Value::UInt(
			bits.iter()
				.take(8)
				.enumerate()
				.fold(0, |all, (i, byte)| all | (u64::from(*byte) << (8 * i))),
		),
		// 1900 itself is not a year MySQL can hold.
		("year", Value::Bytes(y)) if y == b"1900" => Value::Int(0),
		("binary", Value::Bytes(mut bytes)) => {
			let length = column.length().unwrap_or(0);
			if bytes.len() < length {
				bytes.resize(length, 0);
			}
			Value::Bytes(bytes)
		}
		(_, v) => v,
	};
	to_json(table, column, value)
}

/// MySQL's encoded JSON, as MySQL prints it: a decimal is a number with all its digits, a date or a
/// time inside a document its text.
fn jsonb(value: Jsonb) -> Result<Json, String> {
	let io = |e: std::io::Error| e.to_string();
	macro_rules! array {
		($a:expr) => {
			$a.iter()
				.map(|v| jsonb(v.map_err(io)?))
				.collect::<Result<Vec<_>, _>>()
				.map(Json::Array)
		};
	}
	macro_rules! object {
		($o:expr) => {{
			let mut out = serde_json::Map::new();
			for entry in $o.iter() {
				let (key, v) = entry.map_err(io)?;
				let key = std::str::from_utf8(key.value_raw()).map_err(|e| e.to_string())?;
				out.insert(key.to_string(), jsonb(v)?);
			}
			Ok(Json::Object(out))
		}};
	}
	match value {
		Jsonb::SmallArray(a) => array!(a),
		Jsonb::LargeArray(a) => array!(a),
		Jsonb::SmallObject(o) => object!(o),
		Jsonb::LargeObject(o) => object!(o),
		Jsonb::F64(d) => serde_json::Number::from_f64(d)
			.map(Json::Number)
			.ok_or_else(|| format!("{d} is not a JSON number")),
		Jsonb::Opaque(o) => {
			let packed = || {
				o.data_raw()
					.first_chunk::<8>()
					.map(|b| i64::from_le_bytes(*b))
					.ok_or_else(|| "a short date or time".to_string())
			};
			match o.value_type() {
				ColumnType::MYSQL_TYPE_NEWDECIMAL => match Jsonb::Opaque(o).parse().map_err(io)? {
					JsonDom::Scalar(JsonScalar::Number(JsonNumber::Decimal(d))) => {
						serde_json::from_str(&d.to_string()).map_err(|e| format!("{d}: {e}"))
					}
					_ => Err("a decimal that does not read".to_string()),
				},
				ColumnType::MYSQL_TYPE_DATE => {
					Ok(Json::String(packed_datetime(packed()?)[..10].to_string()))
				}
				ColumnType::MYSQL_TYPE_DATETIME | ColumnType::MYSQL_TYPE_TIMESTAMP => {
					Ok(Json::String(packed_datetime(packed()?)))
				}
				ColumnType::MYSQL_TYPE_TIME => Ok(Json::String(packed_time(packed()?))),
				_ => Ok(Json::from(Jsonb::Opaque(o).parse().map_err(io)?)),
			}
		}
		scalar => Json::try_from(scalar).map_err(|e| e.to_string()),
	}
}

/// MySQL's packed DATETIME as it prints one inside JSON.
fn packed_datetime(packed: i64) -> String {
	let (whole, micros) = (packed >> 24, packed & 0xFF_FFFF);
	let (days, time) = (whole >> 17, whole & 0x1_FFFF);
	let months = days >> 5;
	format!(
		"{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{micros:06}",
		months / 13,
		months % 13,
		days & 31,
		time >> 12,
		(time >> 6) & 63,
		time & 63
	)
}

/// MySQL's packed TIME as it prints one inside JSON.
fn packed_time(packed: i64) -> String {
	let sign = if packed < 0 { "-" } else { "" };
	let packed = packed.abs();
	let (whole, micros) = (packed >> 24, packed & 0xFF_FFFF);
	format!(
		"{sign}{:02}:{:02}:{:02}.{micros:06}",
		(whole >> 12) & 1023,
		(whole >> 6) & 63,
		whole & 63
	)
}

#[cfg(test)]
mod text_tests;

#[cfg(test)]
mod tests {
	use super::*;

	fn col(name: &str, data_type: &str, column_type: &str) -> Column {
		Column {
			name: name.into(),
			data_type: data_type.into(),
			column_type: column_type.into(),
			..Column::default()
		}
	}

	#[test]
	fn numbers() {
		let signed = col("n", "bigint", "bigint");
		assert_eq!(to_json("t", &signed, Value::Int(-5)), Ok(Json::from(-5)));
		let c = col("n", "bigint", "bigint unsigned");
		assert_eq!(to_json("t", &c, Value::UInt(7)), Ok(Json::from(7)));
		let err = to_json("t", &c, Value::UInt(u64::MAX));
		assert!(err.is_err_and(|Misfit { text: m, .. }| {
			m.starts_with("t.n: the unsigned value 18446744073709551615 is past bigint")
		}));
		// Without the binlog's signedness an unsigned value past the signed range reads negative.
		assert!(to_json("t", &c, Value::Int(-1)).is_err());
		let small = col("s", "tinyint", "tinyint(3) unsigned");
		assert_eq!(to_json("t", &small, Value::Int(-1)), Ok(Json::from(255)));
		let f = col("f", "float", "float");
		assert_eq!(
			to_json("t", &f, Value::Float(0.1)),
			Ok(serde_json::json!(0.1))
		);
		assert_eq!(
			to_json("t", &f, Value::Double(f64::NAN)),
			Ok(Json::String("NaN".into()))
		);
		let d = col("d", "decimal", "decimal(10,2)");
		assert_eq!(
			to_json("t", &d, Value::Bytes(b"9.50".to_vec())),
			Ok(Json::String("9.50".into()))
		);
	}

	/// The binlog's own forms of what the first copy reads as text.
	#[test]
	fn binlog_forms() {
		let bin = |c: &Column, v: Value| binlog_to_json("t", c, BinlogValue::Value(v), 255);
		let set = col("s", "set", "set('x','y','z')");
		assert_eq!(
			bin(&set, Value::Bytes(vec![0b101])),
			Ok(Json::String("x,z".into()))
		);
		let set = col("s", "set", "set('a','b','c','d','e','f','g','h','i')");
		assert_eq!(
			bin(&set, Value::Bytes(vec![1, 1])),
			Ok(Json::String("a,i".into()))
		);
		let year = col("y", "year", "year");
		assert_eq!(
			bin(&year, Value::Bytes(b"1900".to_vec())),
			Ok(Json::from(0))
		);
		assert_eq!(
			bin(&year, Value::Bytes(b"2026".to_vec())),
			Ok(Json::from(2026))
		);
		let binary = col("b", "binary", "binary(4)");
		assert_eq!(
			bin(&binary, Value::Bytes(vec![1, 2])),
			Ok(Json::String("\\x01020000".into()))
		);
	}

	#[test]
	fn dates_inside_json() {
		// 2015-01-15 23:24:25.000001: ((2015 * 13 + 1) << 5 | 15) << 17 | 23 << 12 | 24 << 6 | 25.
		let whole = ((((2015i64 * 13 + 1) << 5) | 15) << 17) | (23 << 12) | (24 << 6) | 25;
		assert_eq!(
			packed_datetime((whole << 24) | 1),
			"2015-01-15 23:24:25.000001"
		);
		let t = ((12i64 << 12) | (18 << 6) | 19) << 24;
		assert_eq!(packed_time(t), "12:18:19.000000");
		assert_eq!(packed_time(-t), "-12:18:19.000000");
	}

	#[test]
	fn dates_and_times() {
		let date = col("d", "date", "date");
		assert_eq!(
			to_json("t", &date, Value::Date(2026, 12, 20, 0, 0, 0, 0)),
			Ok(Json::String("2026-12-20".into()))
		);
		assert!(
			to_json("orders", &date, Value::Date(0, 0, 0, 0, 0, 0, 0))
				.is_err_and(|m| m.zero && m.text.starts_with("orders.d: a zero date"))
		);
		assert!(to_json("t", &date, Value::Bytes(b"2026-00-01".to_vec())).is_err());
		let dt = col("dt", "datetime", "datetime(6)");
		assert_eq!(
			to_json("t", &dt, Value::Date(2026, 12, 20, 21, 4, 5, 500_000)),
			Ok(Json::String("2026-12-20 21:04:05.5".into()))
		);
		let ts = col("ts", "timestamp", "timestamp");
		assert_eq!(
			to_json("t", &ts, Value::Bytes(b"946684800.25".to_vec())),
			Ok(Json::String("2000-01-01 00:00:00.25+00".into()))
		);
		assert!(to_json("t", &ts, Value::Bytes(b"0".to_vec())).is_err());
		let time = col("tm", "time", "time");
		assert_eq!(
			to_json("t", &time, Value::Time(true, 1, 2, 3, 4, 0)),
			Ok(Json::String("-26:03:04".into()))
		);
	}

	/// Every form a zero date comes in, from a query and from the binlog; one that is zero in part is
	/// never one to read as NULL, and its sentence names it.
	#[test]
	fn wholly_and_partly_zero_dates() {
		let read = |t: &str, v: Value| to_json("orders", &col("d", t, t), v);
		let text = |s: &str| Value::Bytes(s.as_bytes().to_vec());
		for (t, v) in [
			("date", Value::Date(0, 0, 0, 0, 0, 0, 0)),
			("datetime", Value::Date(0, 0, 0, 0, 0, 0, 0)),
			("timestamp", Value::Date(0, 0, 0, 0, 0, 0, 0)),
			("timestamp", Value::Int(0)),
			("timestamp", text("0")),
			("timestamp", text("0.000000")),
			("date", text("0000-00-00")),
			("datetime", text("0000-00-00 00:00:00.000")),
		] {
			assert!(read(t, v.clone()).is_err_and(|m| m.zero), "{t} {v:?}");
		}
		for (t, v, said) in [
			("date", Value::Date(2024, 0, 15, 0, 0, 0, 0), "2024-00-15"),
			("date", Value::Date(2024, 1, 0, 0, 0, 0, 0), "2024-01-00"),
			("date", text("0000-05-01"), "0000-05-01"),
			(
				"datetime",
				Value::Date(0, 0, 0, 12, 0, 0, 0),
				"0000-00-00 12:00:00",
			),
			(
				"datetime",
				text("2024-00-15 00:00:00"),
				"2024-00-15 00:00:00",
			),
		] {
			assert!(
				read(t, v.clone()).is_err_and(|m| !m.zero && m.text.contains(said)),
				"{t} {v:?}"
			);
		}
	}

	#[test]
	fn texts_enums_bits_bytes_json() {
		let e = col("e", "enum", "enum('a','it''s')");
		assert_eq!(e.labels(), vec!["a", "it's"]);
		assert_eq!(
			to_json("t", &e, Value::Int(2)),
			Ok(Json::String("it's".into()))
		);
		assert_eq!(
			to_json("t", &e, Value::Bytes(b"a".to_vec())),
			Ok(Json::String("a".into()))
		);
		let s = col("s", "set", "set('x','y','z')");
		assert_eq!(
			to_json("t", &s, Value::Int(0b101)),
			Ok(Json::String("x,z".into()))
		);
		let b = col("b", "bit", "bit(3)");
		assert_eq!(
			to_json("t", &b, Value::Bytes(vec![0b101])),
			Ok(Json::String("101".into()))
		);
		let blob = col("x", "blob", "blob");
		assert_eq!(
			to_json("t", &blob, Value::Bytes(vec![0xde, 0xad])),
			Ok(Json::String("\\xdead".into()))
		);
		let text = col("v", "varchar", "varchar(10)");
		assert!(to_json("t", &text, Value::Bytes(b"a\0b".to_vec())).is_err());
		let j = col("j", "json", "json");
		assert_eq!(
			to_json("t", &j, Value::Bytes(br#"{"a":1}"#.to_vec())),
			Ok(serde_json::json!({"a": 1}))
		);
		assert_eq!(to_json("t", &text, Value::NULL), Ok(Json::Null));
	}
}
