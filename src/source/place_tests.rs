use super::*;

fn place(lsn: u64) -> Place {
	(format!("{{\"pos\":{lsn}}}"), format!("{lsn:016X}"))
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

/// Object storage refuses while a source sends many small pushes: what waits grows with the segments, not with the pushes, and each
/// segment still has the place after its last change.
#[tokio::test]
async fn a_segment_keeps_one_place_however_many_pushes_it_took() {
	let dir = std::env::temp_dir().join(format!("pheme-places-{}", std::process::id()));
	std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).unwrap();
	let log = crate::log::tests::unshipped_log(1 << 30, &dir);
	let mut places = Places::default();
	let mut ends = Vec::new();
	for lsn in 1..=3000 {
		let change = super::tests::change(lsn, 0, 1);
		places
			.append(&log, vec![change], at(lsn), place(lsn + 1_000_000))
			.await
			.unwrap();
		if lsn % 1000 == 0 {
			// Closed, and not stored: nothing answers there.
			assert!(log.flush().await.is_err());
			assert_eq!(log.closed_before(at(lsn + 1)).await, at(lsn), "closed");
			ends.push(lsn);
		}
	}
	assert!(places.0.len() <= 4, "{} places wait", places.0.len());
	// A source started again sends what was not stored once more.
	for lsn in 1..=3000 {
		let change = super::tests::change(lsn, 0, 1);
		places
			.append(&log, vec![change], at(lsn), place(lsn + 1_000_000))
			.await
			.unwrap();
	}
	assert!(places.0.len() <= 4, "{} places wait", places.0.len());
	for lsn in ends {
		assert_eq!(places.shipped(at(lsn)), Some(place(lsn + 1_000_000)));
	}
	assert!(places.0.is_empty());
	let _ = std::fs::remove_dir_all(&dir);
}

/// A push the log refuses leaves the places as they were.
#[tokio::test]
async fn a_refused_push_leaves_no_place() {
	let dir = std::env::temp_dir().join(format!("pheme-refused-{}", std::process::id()));
	std::fs::create_dir_all(&dir).unwrap();
	let log = crate::log::tests::unshipped_log(600, &dir);
	let mut places = Places::default();
	let push = |lsn| vec![super::tests::change(lsn, 0, 1)];
	places
		.append(&log, push(10), at(10), place(11))
		.await
		.unwrap();
	let mut lsn = 20;
	while places
		.append(&log, push(lsn), at(lsn), place(lsn + 1))
		.await
		.is_ok()
	{
		lsn += 10;
	}
	assert!(lsn < 200, "the budget is small");
	assert_eq!(places.shipped(at(1000)), Some(place(lsn - 9)));
	let _ = std::fs::remove_dir_all(&dir);
}
