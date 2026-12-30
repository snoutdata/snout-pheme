use super::*;

fn spot(file: u32, pos: u64) -> Spot {
	Spot {
		file: format!("binlog.{file:06}"),
		pos,
	}
}

/// After a commit at `pos`, with nothing read after it.
fn at(file: u32, pos: u64) -> Reader {
	Reader {
		at: spot(file, pos),
		read_to: pos,
		between: true,
	}
}

/// In the transaction after the commit at `pos`.
fn inside(file: u32, pos: u64) -> Reader {
	Reader {
		read_to: pos + 50,
		between: false,
		..at(file, pos)
	}
}

/// A meeting where the added tables' source has said that it is close.
fn close() -> Meet {
	let meet = Meet::default();
	meet.near();
	meet
}

#[test]
fn it_is_close_only_when_it_gets_to_where_the_main_one_was_within_a_second() {
	let meet = Meet::default();
	assert_eq!(
		meet.added_next(&at(1, 500)),
		Next::ReadOn,
		"the main one does not follow yet"
	);
	assert_eq!(meet.main_next(&at(1, 900)), Next::ReadOn);
	assert_eq!(meet.added_next(&at(1, 500)), Next::ReadOn);
	assert_eq!(meet.added_next(&at(1, 800)), Next::ReadOn);
	assert_eq!(
		meet.added_next(&inside(1, 900)),
		Next::ReadOn,
		"in a transaction"
	);
	assert_eq!(meet.added_next(&at(1, 950)), Next::Near);

	*meet.seen.lock().unwrap() = Some((spot(1, 900), Instant::now() - CLOSE));
	assert_eq!(
		meet.added_next(&at(1, 950)),
		Next::ReadOn,
		"it took a second and more"
	);
	assert_eq!(meet.added_next(&at(1, 950)), Next::ReadOn, "it looks anew");
	assert_eq!(meet.added_next(&at(1, 950)), Next::Near);
}

#[test]
fn the_added_one_is_behind_and_stops_at_the_same_commit() {
	let meet = close();
	assert_eq!(
		meet.main_next(&inside(1, 700)),
		Next::ReadOn,
		"never inside a transaction"
	);
	assert_eq!(meet.main_next(&at(1, 900)), Next::Stand(spot(1, 900)));
	assert_eq!(meet.main_stands(&spot(1, 900)), None);
	assert_eq!(meet.added_next(&at(1, 700)), Next::ReadOn);
	assert_eq!(meet.added_next(&inside(1, 700)), Next::ReadOn);
	assert_eq!(meet.added_next(&at(1, 900)), Next::Stand(spot(1, 900)));
	assert!(meet.added_stands(&spot(1, 900), 7));
	assert_eq!(meet.main_next(&at(1, 900)), Next::Stand(spot(1, 900)));
	assert_eq!(meet.main_stands(&spot(1, 900)), Some(7));
}

#[test]
fn the_added_one_is_ahead_and_the_main_one_reads_on_to_it() {
	let meet = close();
	assert_eq!(meet.main_stands(&spot(1, 900)), None);
	assert_eq!(
		meet.added_next(&inside(1, 900)),
		Next::ReadOn,
		"it has begun the next one"
	);
	assert_eq!(meet.added_next(&at(1, 1200)), Next::Stand(spot(1, 1200)));
	assert!(meet.added_stands(&spot(1, 1200), 7));
	assert_eq!(meet.main_next(&at(1, 900)), Next::ReadOn);
	assert_eq!(meet.main_next(&inside(1, 900)), Next::ReadOn);
	assert_eq!(meet.main_next(&at(1, 1200)), Next::Stand(spot(1, 1200)));
	assert_eq!(meet.main_stands(&spot(1, 1200)), Some(7));
}

/// MySQL restarted: a snapshot's place is after the new file's first events, which are no transactions.
#[test]
fn a_place_with_no_commit_before_it_is_met_by_having_read_up_to_it() {
	let meet = close();
	assert_eq!(meet.main_stands(&spot(1, 900)), None);
	assert!(meet.added_stands(&spot(2, 157), 1));
	let new_file = |read_to| Reader {
		at: spot(2, 4),
		read_to,
		between: true,
	};
	assert_eq!(meet.main_next(&new_file(0)), Next::ReadOn);
	assert_eq!(meet.main_next(&new_file(126)), Next::ReadOn);
	assert_eq!(meet.main_next(&new_file(157)), Next::Stand(spot(2, 157)));
}

/// A compressed transaction is one event that ends where its commit does: read, its changes are still to come.
#[test]
fn having_read_up_to_a_place_is_not_enough_while_a_transaction_is_open() {
	let meet = close();
	assert_eq!(meet.main_stands(&spot(1, 500)), None);
	assert!(meet.added_stands(&spot(1, 900), 1));
	let unpacked = Reader {
		at: spot(1, 500),
		read_to: 900,
		between: false,
	};
	assert_eq!(meet.main_next(&unpacked), Next::ReadOn);
	assert_eq!(meet.main_next(&at(1, 900)), Next::Stand(spot(1, 900)));
}

#[test]
fn a_main_source_that_missed_the_place_parts_and_they_try_later() {
	let meet = close();
	assert_eq!(meet.main_stands(&spot(1, 500)), None);
	assert!(meet.added_stands(&spot(1, 900), 1));
	assert_eq!(meet.main_next(&at(1, 950)), Next::ReadOn);
	assert_eq!(meet.main_stands(&spot(1, 950)), None);
	assert_eq!(*meet.step.borrow(), Step::Apart);
	for _ in 0..3 {
		assert_eq!(meet.added_next(&at(1, 990)), Next::ReadOn, "not at once");
	}
	*meet.not_before.lock().unwrap() = Some(Instant::now());
	assert_eq!(meet.added_next(&at(1, 990)), Next::ReadOn);
	assert_eq!(meet.added_next(&at(1, 990)), Next::Near);
}

#[test]
fn who_leaves_ends_the_meeting_but_not_a_join_under_way() {
	let meet = close();
	meet.main_stands(&spot(1, 500));
	meet.added_left();
	assert_eq!(*meet.step.borrow(), Step::Apart);
	assert!(
		!meet.added_stands(&spot(1, 500), 1),
		"the main one has gone on"
	);

	let meet = close();
	meet.main_stands(&spot(1, 500));
	assert!(meet.added_stands(&spot(1, 500), 1));
	assert_eq!(meet.main_stands(&spot(1, 500)), Some(1));
	meet.added_left();
	assert_eq!(*meet.step.borrow(), Step::Joining);
	meet.main_left();
	assert_eq!(
		*meet.step.borrow(),
		Step::Apart,
		"its next run reads how it ended"
	);

	let meet = close();
	meet.joined();
	meet.main_left();
	assert_eq!(*meet.step.borrow(), Step::Joined);
}

#[tokio::test(start_paused = true)]
async fn the_added_one_hears_how_it_went_and_waits_no_longer_than_it_may() {
	let meet = std::sync::Arc::new(close());
	meet.main_stands(&spot(1, 500));
	assert!(meet.added_stands(&spot(1, 500), 1));
	assert!(!meet.added_waits().await, "nobody came");
	assert_eq!(*meet.step.borrow(), Step::Apart);

	for ends_well in [true, false] {
		let meet = std::sync::Arc::new(close());
		meet.main_stands(&spot(1, 500));
		assert!(meet.added_stands(&spot(1, 500), 1));
		assert_eq!(meet.main_stands(&spot(1, 500)), Some(1));
		let waits = tokio::spawn({
			let meet = meet.clone();
			async move { meet.added_waits().await }
		});
		// Longer than it stands for an answer: a join under way is waited for.
		tokio::time::sleep(STANDS * 2).await;
		assert!(!waits.is_finished());
		if ends_well {
			meet.joined();
		} else {
			meet.part();
		}
		assert_eq!(waits.await.unwrap(), ends_well);
	}
}
