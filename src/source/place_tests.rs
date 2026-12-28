use super::*;

fn place(lsn: u64) -> Place {
	(serde_json::json!({ "pos": lsn }), format!("{lsn:016X}"))
}

fn at(lsn: u64) -> Position {
	Position::new(lsn, 0)
}

#[test]
fn a_quiet_place_is_saved_at_once_when_everything_is_stored() {
	let mut places = Places::default();
	assert_eq!(places.quiet(place(40), at(20), at(20)), Some(place(40)));
	assert_eq!(places.quiet(place(50), at(20), at(20)), Some(place(50)));
}

/// It stands past the last change, and waits for that change alone.
#[test]
fn a_quiet_place_is_saved_with_the_changes_before_it() {
	let mut places = Places::default();
	assert_eq!(places.quiet(place(40), at(20), at(10)), None);
	assert_eq!(
		places.shipped(at(10)),
		None,
		"the change at 20 is not stored yet"
	);
	assert_eq!(places.shipped(at(20)), Some(place(40)));
	assert_eq!(places.quiet(place(50), at(20), at(20)), Some(place(50)));
}

/// Whatever was left waiting, the next quiet place is saved once everything is stored: nothing keeps it back for good.
#[test]
fn a_place_left_waiting_keeps_no_later_one_back() {
	let mut places = Places::default();
	assert_eq!(places.quiet(place(20), at(20), at(10)), None);
	assert_eq!(places.quiet(place(50), at(20), at(20)), Some(place(50)));
	assert_eq!(
		places.shipped(at(20)),
		None,
		"an older place is not saved over a newer one"
	);
}

/// Two quiet places while the same change waits: the newer one counts, and neither before the change is stored.
#[test]
fn of_two_quiet_places_the_newer_is_saved() {
	let mut places = Places::default();
	assert_eq!(places.quiet(place(40), at(20), at(10)), None);
	assert_eq!(places.quiet(place(50), at(20), at(15)), None);
	assert_eq!(places.shipped(at(15)), None);
	assert_eq!(places.shipped(at(20)), Some(place(50)));
}
