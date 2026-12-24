//! How large one row may be. A row is held more than once on its way (as it came, as a change, as it is stored or sent), by
//! the core and by every destination, so one that is too large would end a program for its memory each time it is read: for
//! ever, and with nothing said. It is measured before it is held, and stops its stream with a sentence.

/// The memory this program has: its container's limit. None without one.
pub fn memory() -> Option<u64> {
	std::fs::read_to_string("/sys/fs/cgroup/memory.max")
		.ok()
		.and_then(|s| s.trim().parse().ok())
}

/// What one row may be of each container's memory, as text: 16 MB of the core's 256 MB and of the connectors' 160 (the
/// catalogue's numbers). The two go up together: a project's own Postgres is measured by the core, a MySQL by its connector.
const CORE_SHARE: u64 = 16;
const CONNECTORS_SHARE: u64 = 10;

/// The most bytes one row may be, as text, for the core.
pub fn core_row_most() -> usize {
	// To see what a larger one takes, in a test's build alone.
	if cfg!(debug_assertions)
		&& let Some(mb) = std::env::var("PHEME_TEST_ROW_MB")
			.ok()
			.and_then(|v| v.parse::<usize>().ok())
	{
		return mb << 20;
	}
	memory().map_or(usize::MAX, |m| (m / CORE_SHARE) as usize)
}

/// The same number, for a source in the connectors' container.
pub fn connectors_row_most() -> usize {
	memory().map_or(usize::MAX, |m| (m / CONNECTORS_SHARE) as usize)
}

/// What a row is, as its owner knows it, and as it is held here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Size {
	/// A bytea as it is stored, not as its text, which is twice as long.
	pub owners: u64,
	pub held: u64,
}

const BYTEA: u32 = 17;
const JSON: u32 = 114;
const JSONB: u32 = 3802;

/// What each value inside a JSON document takes beside its own text, once it is read.
const JSON_VALUE: u64 = 72;

impl Size {
	/// A value of `len` bytes of text.
	pub fn add(&mut self, type_oid: u32, len: u64) {
		self.held += len;
		self.owners += if type_oid == BYTEA {
			len.saturating_sub(2) / 2
		} else {
			len
		};
	}

	/// A document's values, which take many times their text when they are many and small.
	pub fn add_values(&mut self, type_oid: u32, text: &str) {
		if type_oid == JSON || type_oid == JSONB {
			let values = text.bytes().filter(|b| matches!(b, b',' | b'[' | b'{'));
			self.held += values.count() as u64 * JSON_VALUE;
		}
	}
}

/// The sentence. `ours`: it runs on our servers, where its memory is not the owner's to change. The two sizes are the
/// owner's: `most` is what is held, told for a row like this one.
pub fn row_too_large(table: &str, size: Size, most: u64, ours: bool) -> String {
	let most = most as u128 * size.owners.max(1) as u128 / size.held.max(1) as u128;
	let (size, most) = (size.owners.div_ceil(1 << 20), (most + (1 << 19)) >> 20);
	if ours {
		format!(
			"A row of {table} takes {size} MB, and the most Pheme can stream is {most} MB. Take the table out of the stream, or write to us."
		)
	} else {
		format!(
			"A row of {table} takes {size} MB, and Pheme can use {most} MB for one row here. Give it more memory and start it again."
		)
	}
}

/// Whether a status detail is that sentence.
pub fn is_too_large(why: &str) -> bool {
	why.starts_with("A row of ")
}

#[cfg(test)]
mod tests {
	use super::*;

	/// Two sentences, one for each place Pheme runs in.
	#[test]
	fn a_row_too_large_is_told_as_where_it_runs_needs() {
		let text = |mb: u64, more: u64| Size {
			owners: (mb << 20) + more,
			held: (mb << 20) + more,
		};
		assert_eq!(
			row_too_large("shop.orders", text(22, 0), 21 << 20, true),
			"A row of shop.orders takes 22 MB, and the most Pheme can stream is 21 MB. Take the table out of the stream, or write to us."
		);
		assert_eq!(
			row_too_large("shop.orders", text(42, 1), 42 << 20, false),
			"A row of shop.orders takes 43 MB, and Pheme can use 42 MB for one row here. Give it more memory and start it again."
		);
	}

	/// A photo of 20 MB is told as 20, against the 8 that fit, never as 40 against 16.
	#[test]
	fn a_bytea_is_told_as_it_is_stored() {
		let mut size = Size::default();
		size.add(BYTEA, 2 + (40 << 20));
		assert_eq!(size.owners, 20 << 20);
		let said = row_too_large("public.photos", size, 16 << 20, true);
		assert!(
			said.contains("takes 20 MB, and the most Pheme can stream is 8 MB."),
			"{said}"
		);
	}

	#[test]
	fn a_document_of_many_values_counts_them() {
		let mut size = Size::default();
		size.add(JSONB, 10);
		size.add_values(JSONB, "[1,2,3,4]");
		assert_eq!((size.owners, size.held), (10, 10 + 4 * JSON_VALUE));
	}
}
