use std::sync::atomic::{AtomicU32, Ordering};

use super::*;

/// How often the core heard of it within `secs`, while `work` ran.
async fn heard<W: Future<Output = ()>>(steps: &Steps, secs: u64, work: W) -> u32 {
	let said = AtomicU32::new(0);
	let tells = steps.clone().tell(|| async {
		said.fetch_add(1, Ordering::Relaxed);
	});
	let both = async {
		tokio::select! {
			() = tells => {}
			() = async { work.await; std::future::pending::<()>().await } => {}
		}
	};
	let _ = tokio::time::timeout(Duration::from_secs(secs), both).await;
	said.load(Ordering::Relaxed)
}

/// A slow destination: each call takes most of the time it has, for an hour.
#[tokio::test(start_paused = true)]
async fn work_that_goes_on_is_told_for_as_long_as_it_lasts() {
	let steps = Steps::default();
	let work = async {
		loop {
			steps.within(Duration::from_secs(125));
			tokio::time::sleep(Duration::from_secs(120)).await;
		}
	};
	assert_eq!(heard(&steps, 3601, work).await, 120);
}

/// The process lives and could tell for ever: it is the step that stands still.
#[tokio::test(start_paused = true)]
async fn work_that_hangs_goes_quiet() {
	let steps = Steps::default();
	let work = async {
		steps.within(Duration::from_secs(65));
		std::future::pending::<()>().await;
	};
	assert_eq!(heard(&steps, 3601, work).await, 2);
}

#[tokio::test(start_paused = true)]
async fn nothing_is_told_without_work() {
	let steps = Steps::default();
	steps.within(Duration::from_secs(600));
	steps.done();
	assert_eq!(heard(&steps, 3601, async {}).await, 0);
}

/// Calls at the same time: the shorter one's limit does not cut the longer one's.
#[tokio::test(start_paused = true)]
async fn of_several_steps_the_longest_counts() {
	let steps = Steps::default();
	steps.within(Duration::from_secs(100));
	steps.within(Duration::from_secs(10));
	tokio::time::advance(Duration::from_secs(50)).await;
	assert!(steps.under_way());
	tokio::time::advance(Duration::from_secs(51)).await;
	assert!(!steps.under_way());
}
