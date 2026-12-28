//! The character set a MySQL text was written in. The first copy never needs it: MySQL turns every text
//! into the connection's UTF-8. The binlog has a column's own bytes, and with each change the collation
//! they were written with (MySQL 8.0, `binlog_row_metadata`), so they are read by that and not by what
//! the column is today: an `ALTER … CONVERT TO` may lie between the two.

/// What to do with the bytes of a text in the binlog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Charset {
	/// UTF-8 already, or ASCII, which is part of it.
	Utf8,
	Latin1,
	/// The server did not write it.
	Unsaid,
	/// One that is not read here.
	Other,
}

/// By the collation's number in the binlog: MySQL 8.0's and MariaDB's up to 11.4. MariaDB's `nopad` ones are the ordinary
/// number and 1024, and from 2048 on each character set has 256 numbers, UTF-8's two first.
pub fn of_collation(id: u16) -> Charset {
	match id {
		0 => Charset::Unsaid,
		5 | 8 | 15 | 31 | 47 | 48 | 49 | 94 | 1032 | 1071 => Charset::Latin1,
		// ascii; binary, which only a column of bytes has; utf8mb3; utf8mb4.
		11 | 65 | 63 | 33 | 76 | 83 | 192..=215 | 223 | 45 | 46 | 224..=247 | 255..=323 => {
			Charset::Utf8
		}
		// MariaDB's own; the bytes are still checked to be UTF-8.
		576..=578
		| 608..=610
		| 1035
		| 1057
		| 1069
		| 1070
		| 1089
		| 1107
		| 1216
		| 1238
		| 1248
		| 1270 => Charset::Utf8,
		2048..=2559 => Charset::Utf8,
		_ => Charset::Other,
	}
}

/// Whether a column in the character set `name` (`information_schema`) can be carried.
pub fn is_read(name: &str) -> bool {
	matches!(
		name,
		"utf8mb4" | "utf8mb3" | "utf8" | "ascii" | "binary" | "latin1"
	)
}

/// 0x80 to 0x9F of MySQL's latin1, which is Windows-1252. The five bytes Windows leaves out (81, 8D, 8F, 90,
/// 9D) are the control characters of the same number, as MySQL converts them for the first copy.
const HIGH: [char; 32] = [
	'\u{20AC}', '\u{81}', '\u{201A}', '\u{192}', '\u{201E}', '\u{2026}', '\u{2020}', '\u{2021}',
	'\u{2C6}', '\u{2030}', '\u{160}', '\u{2039}', '\u{152}', '\u{8D}', '\u{17D}', '\u{8F}',
	'\u{90}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}', '\u{2022}', '\u{2013}', '\u{2014}',
	'\u{2DC}', '\u{2122}', '\u{161}', '\u{203A}', '\u{153}', '\u{9D}', '\u{17E}', '\u{178}',
];

/// A latin1 text as UTF-8. Every byte is a character, so it never fails.
pub fn latin1_to_utf8(bytes: Vec<u8>) -> Vec<u8> {
	if bytes.is_ascii() {
		return bytes;
	}
	let mut out = String::with_capacity(bytes.len() + bytes.len() / 4);
	out.extend(bytes.iter().map(|&b| match b {
		0x80..=0x9F => HIGH[usize::from(b - 0x80)],
		_ => char::from(b),
	}));
	out.into_bytes()
}

#[cfg(test)]
mod tests;
