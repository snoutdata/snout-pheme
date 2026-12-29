//! An error in full: its own words and every cause under them.

use std::error::Error;

/// A request's error alone says that it could not be sent; why (refused, reset, no answer in time, no such name)
/// is in its causes.
pub fn in_full(e: &dyn Error) -> String {
	let mut text = e.to_string();
	let mut source = e.source();
	while let Some(cause) = source {
		text.push_str(": ");
		text.push_str(&cause.to_string());
		source = cause.source();
	}
	text
}

#[cfg(test)]
mod tests;
