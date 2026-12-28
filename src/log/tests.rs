use super::*;

/// A log that never ships (object storage refusing is the same for the budget: nothing is
/// shipped, so nothing may be evicted).
pub(crate) fn unshipped_log(budget: u64, dir: &std::path::Path) -> Arc<NodeLog> {
	unshipped_log_expecting(budget, dir, Position::ZERO, None)
}

/// The same, opened as a node whose log was stored up to `shipped`, its last change `expect`.
fn unshipped_log_expecting(
	budget: u64,
	dir: &std::path::Path,
	shipped: Position,
	expect: Option<(u64, Option<u32>)>,
) -> Arc<NodeLog> {
	let s3 = crate::s3::S3::new(
		"b".into(),
		"us-west-2".into(),
		Some("http://127.0.0.1:9".into()),
		dir.join("none.json"),
	);
	log_on(s3, budget, dir, shipped, expect)
}

/// A node's log over `s3`, stored up to `shipped`.
fn log_on(
	s3: crate::s3::S3,
	budget: u64,
	dir: &std::path::Path,
	shipped: Position,
	expect: Option<(u64, Option<u32>)>,
) -> Arc<NodeLog> {
	let store = Store::new(s3, "p/".into(), dir.to_path_buf(), budget);
	Arc::new(NodeLog {
		store,
		pipeline: "p_1".into(),
		node: "home".into(),
		inner: Mutex::new(Inner {
			open: Vec::new(),
			open_first: None,
			marks: VecDeque::new(),
			local: BTreeMap::new(),
			local_from: shipped,
			last_appended: shipped,
			shipped,
			floor: Position::ZERO,
			failing_since: None,
			seal_failing: None,
			cache: None,
			expect,
			opened_at: Position::ZERO,
			last_xid: expect.and_then(|(_, xid)| xid),
			last_stored: None,
			told_waiting: None,
		}),
		appended: watch::channel(shipped).0,
		shipping: std::sync::atomic::AtomicBool::new(false),
		shipped: watch::channel(shipped).0,
		stored_bytes: std::sync::atomic::AtomicU64::new(u64::MAX),
	})
}

fn change(lsn: u64) -> Event {
	let mut e: Event = serde_json::from_value(serde_json::json!({
		"id": "x", "node": "home", "lsn": crate::event::lsn_text(lsn), "seq": 0, "xid": 1,
		"commit_time": "2026-12-20T00:00:00.000000Z", "schema": "public", "table": "t", "op": "insert",
		"key": {"id": lsn}, "after": {"id": lsn, "pad": "x".repeat(900)}, "source": "project"
	}))
	.expect("an event");
	e.id = format!("home/{lsn}/0");
	e
}

/// An object storage stand-in: a listing (sorted, `start-after`, `max-keys`) and deletes, every object
/// `days_old` days old unless named in `fresh`.
async fn stand_in(
	keys: &[String],
	days_old: i64,
	fresh: &[String],
) -> (String, Arc<std::sync::Mutex<BTreeMap<String, i64>>>) {
	stand_in_failing(keys, days_old, fresh, None).await
}

/// The stand-in, its `fail_delete`th delete (from 1) answered 500.
async fn stand_in_failing(
	keys: &[String],
	days_old: i64,
	fresh: &[String],
	fail_delete: Option<usize>,
) -> (String, Arc<std::sync::Mutex<BTreeMap<String, i64>>>) {
	use axum::extract::{Path as UrlPath, Query, State};
	type Objects = Arc<std::sync::Mutex<BTreeMap<String, i64>>>;
	let now = now_micros();
	let objects: Objects = Arc::new(std::sync::Mutex::new(
		keys.iter()
			.map(|k| {
				let age = if fresh.contains(k) { 0 } else { days_old };
				(k.clone(), now - age * 86_400 * 1_000_000)
			})
			.collect(),
	));
	async fn list(
		State(o): State<Objects>,
		Query(q): Query<std::collections::HashMap<String, String>>,
	) -> String {
		let prefix = q.get("prefix").cloned().unwrap_or_default();
		let after = q.get("start-after").cloned().unwrap_or_default();
		let max: usize = q
			.get("max-keys")
			.and_then(|m| m.parse().ok())
			.unwrap_or(1000);
		let o = o.lock().expect("the objects");
		let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
		for (k, t) in o
			.iter()
			.filter(|(k, _)| k.starts_with(&prefix) && **k > after)
			.take(max)
		{
			let at = crate::event::rfc3339_micros(*t);
			xml.push_str(&format!(
				"<Contents><Key>{k}</Key><LastModified>{at}</LastModified></Contents>"
			));
		}
		xml + "</ListBucketResult>"
	}
	type Deletes = Arc<std::sync::Mutex<(usize, Option<usize>)>>;
	async fn delete(
		State((o, d)): State<(Objects, Deletes)>,
		UrlPath(key): UrlPath<String>,
	) -> axum::http::StatusCode {
		let mut d = d.lock().expect("the deletes");
		d.0 += 1;
		if Some(d.0) == d.1 {
			return axum::http::StatusCode::INTERNAL_SERVER_ERROR;
		}
		o.lock().expect("the objects").remove(&key);
		axum::http::StatusCode::NO_CONTENT
	}
	async fn list_of(
		State((o, _)): State<(Objects, Deletes)>,
		q: Query<std::collections::HashMap<String, String>>,
	) -> String {
		list(State(o), q).await
	}
	let deletes: Deletes = Arc::new(std::sync::Mutex::new((0, fail_delete)));
	let app = axum::Router::new()
		.route("/b/", axum::routing::get(list_of))
		.route("/b/{*key}", axum::routing::delete(delete))
		.with_state((objects.clone(), deletes));
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("a port");
	let address = format!("http://{}", listener.local_addr().expect("an address"));
	tokio::spawn(async move { axum::serve(listener, app).await });
	(address, objects)
}

// The reader's side: retention that sets the floor and deletes a segment after a read has
// checked the floor, before it lists, must make that read a gap, never the next segment served as if
// nothing were missing.
/// A stand-in serving these objects (list, get), and its address.
async fn object_store(objects: Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>) -> String {
	use axum::extract::{Path as UrlPath, Query, State};
	type Objects = Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>;
	async fn list(
		State(o): State<Objects>,
		Query(q): Query<std::collections::HashMap<String, String>>,
	) -> String {
		let prefix = q.get("prefix").cloned().unwrap_or_default();
		let after = q.get("start-after").cloned().unwrap_or_default();
		let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
		for (k, v) in o
			.lock()
			.expect("the objects")
			.iter()
			.filter(|(k, _)| k.starts_with(&prefix) && **k > after)
		{
			xml.push_str(&format!(
				"<Contents><Key>{k}</Key><LastModified>2026-12-20T00:00:00.000000Z</LastModified><Size>{}</Size></Contents>",
				v.len()
			));
		}
		xml + "</ListBucketResult>"
	}
	async fn get(
		State(o): State<Objects>,
		UrlPath(key): UrlPath<String>,
	) -> Result<Vec<u8>, axum::http::StatusCode> {
		o.lock()
			.expect("the objects")
			.get(&key)
			.cloned()
			.ok_or(axum::http::StatusCode::NOT_FOUND)
	}
	async fn put(
		State(o): State<Objects>,
		UrlPath(key): UrlPath<String>,
		body: axum::body::Bytes,
	) -> axum::http::StatusCode {
		o.lock().expect("the objects").insert(key, body.to_vec());
		axum::http::StatusCode::OK
	}
	let app = axum::Router::new()
		.route("/b/", axum::routing::get(list))
		.route("/b/{*key}", axum::routing::get(get).put(put))
		.with_state(objects);
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("a port");
	let address = format!("http://{}", listener.local_addr().expect("an address"));
	tokio::spawn(async move { axum::serve(listener, app).await });
	address
}

// A segment stored before the first count (stored_bytes not known yet) leaves it unknown, and never overflows
// adding to it (a debug build stopped shipping at the first segment); counted, each one adds its bytes.
#[tokio::test]
async fn storing_before_the_first_count_keeps_it_unknown() {
	let dir = std::env::temp_dir().join(format!("pheme-count-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let objects = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
	let address = object_store(objects.clone()).await;
	let s3 = crate::s3::S3::new(
		"b".into(),
		"us-west-2".into(),
		Some(address),
		dir.join("aws.json"),
	);
	let log = log_on(s3, 1 << 20, &dir, Position::ZERO, None);
	log.append(vec![change(10)]).await.expect("appended");
	log.flush().await.expect("stored");
	assert_eq!(log.stored_bytes(), None);
	let counted = log.count_stored().await.expect("counted");
	log.append(vec![change(20)]).await.expect("appended");
	log.flush().await.expect("stored");
	let segments: u64 = objects
		.lock()
		.expect("the objects")
		.iter()
		.filter(|(k, _)| !k.ends_with(".head"))
		.map(|(_, v)| v.len() as u64)
		.sum();
	assert!(log.stored_bytes().is_some_and(|n| n > counted));
	assert_eq!(log.stored_bytes(), Some(segments));
	let _ = std::fs::remove_dir_all(&dir);
}

// The head: a quiet node restarted with its head written reads on from its local copy (the
// head is beside the node's segments, never listed with them); with its newest segment gone, a read
// before it is a gap, though nothing after it names it.
#[tokio::test]
async fn the_head_finds_the_newest_segment_and_its_loss() {
	let dir = std::env::temp_dir().join(format!("pheme-head-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let p = |lsn| Position::new(lsn, 0);
	let segment = |lsn: u64, previous: Option<u64>| {
		let mut out = Vec::new();
		encode(&change(lsn), &mut out);
		(
			format!(
				"p/p_1/home/{}",
				stored_segment_name(p(lsn - 5), p(lsn + 4), previous.map(p))
			),
			out,
		)
	};
	let head = ("p/p_1/home.head".to_string(), p(29).key().into_bytes());
	for newest_gone in [false, true] {
		let mut objects: BTreeMap<String, Vec<u8>> =
			[segment(15, None), segment(25, Some(19)), head.clone()]
				.into_iter()
				.collect();
		if newest_gone {
			objects.remove(&segment(25, Some(19)).0);
		}
		let address = object_store(Arc::new(std::sync::Mutex::new(objects))).await;
		let s3 = crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(address),
			dir.join("aws.json"),
		);
		let store = Store::new(s3, "p/".into(), dir.clone(), 1 << 20);
		// A quiet node: its slot moved on to 100.
		let log = NodeLog::open_with(store, "p_1", "home", p(100), Position::ZERO, false)
			.await
			.expect("opened");
		assert_eq!(log.inner.lock().await.last_stored, Some(p(29)));
		match (newest_gone, log.read_after(p(29), 10).await) {
			(_, Ok(e)) => assert!(e.is_empty(), "caught up, nothing to read"),
			(_, Err(e)) => panic!("a caught-up read: {e}"),
		}
		match (newest_gone, log.read_after(p(19), 10).await) {
			(false, Ok(e)) => assert_eq!(e.len(), 1, "the change at 25"),
			(true, Err(LogError::Gap(at))) => assert_eq!(at, p(29)),
			(gone, other) => panic!("newest gone {gone}: {other:?}"),
		}
	}
}

// A segment missing from object storage, whatever took it (a bucket rule, a hand, a bug),
// is a gap: the segment after it names its predecessor's last position.
#[tokio::test]
async fn a_missing_segment_is_a_gap() {
	use axum::extract::{Path as UrlPath, Query, State};
	let dir = std::env::temp_dir().join(format!("pheme-missing-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let p = |lsn| Position::new(lsn, 0);
	let segment = |lsn: u64, previous: Option<u64>| {
		let mut out = Vec::new();
		encode(&change(lsn), &mut out);
		(
			format!(
				"p/p_1/home/{}",
				stored_segment_name(p(lsn - 5), p(lsn + 4), previous.map(p))
			),
			out,
		)
	};
	type Objects = Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>;
	// The second segment (20..29) is gone; the third names it as its predecessor.
	let objects: Objects = Arc::new(std::sync::Mutex::new(
		[segment(15, None), segment(35, Some(29))]
			.into_iter()
			.collect(),
	));
	async fn list(
		State(o): State<Objects>,
		Query(q): Query<std::collections::HashMap<String, String>>,
	) -> String {
		let prefix = q.get("prefix").cloned().unwrap_or_default();
		let after = q.get("start-after").cloned().unwrap_or_default();
		let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
		for k in o
			.lock()
			.expect("the objects")
			.keys()
			.filter(|k| k.starts_with(&prefix) && **k > after)
		{
			xml.push_str(&format!(
				"<Contents><Key>{k}</Key><LastModified>2026-12-20T00:00:00.000000Z</LastModified></Contents>"
			));
		}
		xml + "</ListBucketResult>"
	}
	async fn get(
		State(o): State<Objects>,
		UrlPath(key): UrlPath<String>,
	) -> Result<Vec<u8>, axum::http::StatusCode> {
		o.lock()
			.expect("the objects")
			.get(&key)
			.cloned()
			.ok_or(axum::http::StatusCode::NOT_FOUND)
	}
	let app = axum::Router::new()
		.route("/b/", axum::routing::get(list))
		.route("/b/{*key}", axum::routing::get(get))
		.with_state(objects.clone());
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("a port");
	let address = format!("http://{}", listener.local_addr().expect("an address"));
	tokio::spawn(async move { axum::serve(listener, app).await });
	let s3 = crate::s3::S3::new(
		"b".into(),
		"us-west-2".into(),
		Some(address),
		dir.join("aws.json"),
	);
	let log = log_on(s3, 1 << 20, &dir, p(100), None);
	// Read after the first segment: the next one listed names 29 as its predecessor, past 19.
	match log.read_after(p(19), 10).await {
		Err(LogError::Gap(at)) => assert_eq!(at, p(29)),
		other => panic!("served as if nothing were missing: {other:?}"),
	}
	// Old names (no predecessor) stay readable.
	assert_eq!(
		parse_segment_name(&segment(15, None).0),
		Some((p(10), p(19)))
	);
	assert_eq!(
		parse_segment_name(&segment(35, Some(29)).0),
		Some((p(30), p(39)))
	);
	assert_eq!(parse_segment_previous(&segment(15, None).0), None);
}

#[tokio::test]
async fn a_read_racing_retention_is_a_gap() {
	use axum::extract::{Path as UrlPath, Query, State};
	let dir = std::env::temp_dir().join(format!("pheme-race-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let p = |lsn| Position::new(lsn, 0);
	let segment = |lsn: u64| {
		let mut out = Vec::new();
		encode(&change(lsn), &mut out);
		(
			format!("p/p_1/home/{}", segment_name(p(lsn - 5), p(lsn + 4))),
			out,
		)
	};
	type Objects = Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>;
	type Log = Arc<std::sync::OnceLock<Arc<NodeLog>>>;
	let objects: Objects = Arc::new(std::sync::Mutex::new(
		[segment(15), segment(25), segment(35)]
			.into_iter()
			.collect(),
	));
	let log_cell: Log = Arc::new(std::sync::OnceLock::new());
	async fn list(
		State((o, log)): State<(Objects, Log)>,
		Query(q): Query<std::collections::HashMap<String, String>>,
	) -> String {
		// Retention runs now, between the read's floor check and this listing: the floor first, then the
		// oldest segment goes.
		if let Some(log) = log.get() {
			log.inner.try_lock().expect("the log is not locked").floor = Position::new(19, 0);
		}
		let mut o = o.lock().expect("the objects");
		let first = o.keys().next().cloned();
		if let Some(k) = first.filter(|k| k.contains("000000000000000A")) {
			o.remove(&k);
		}
		let prefix = q.get("prefix").cloned().unwrap_or_default();
		let after = q.get("start-after").cloned().unwrap_or_default();
		let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
		for k in o.keys().filter(|k| k.starts_with(&prefix) && **k > after) {
			xml.push_str(&format!(
				"<Contents><Key>{k}</Key><LastModified>2026-12-20T00:00:00.000000Z</LastModified></Contents>"
			));
		}
		xml + "</ListBucketResult>"
	}
	async fn get(
		State((o, _)): State<(Objects, Log)>,
		UrlPath(key): UrlPath<String>,
	) -> Result<Vec<u8>, axum::http::StatusCode> {
		o.lock()
			.expect("the objects")
			.get(&key)
			.cloned()
			.ok_or(axum::http::StatusCode::NOT_FOUND)
	}
	let app = axum::Router::new()
		.route("/b/", axum::routing::get(list))
		.route("/b/{*key}", axum::routing::get(get))
		.with_state((objects.clone(), log_cell.clone()));
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("a port");
	let address = format!("http://{}", listener.local_addr().expect("an address"));
	tokio::spawn(async move { axum::serve(listener, app).await });
	let s3 = crate::s3::S3::new(
		"b".into(),
		"us-west-2".into(),
		Some(address),
		dir.join("aws.json"),
	);
	let log = log_on(s3, 1 << 20, &dir, p(100), None);
	let _ = log_cell.set(log.clone());
	// Read after 12: the change at 15 is in the segment retention deletes meanwhile.
	match log.read_after(p(12), 10).await {
		Err(LogError::Gap(floor)) => assert_eq!(floor, p(19)),
		other => panic!("served as if nothing were missing: {other:?}"),
	}
}

// A delete that fails midway must leave the floor at or past every segment already gone,
// or a destination behind it is served the next segment as if nothing were missing.
#[tokio::test]
async fn retention_records_its_floor_before_a_delete_can_fail() {
	let dir = std::env::temp_dir().join(format!("pheme-retain-fail-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let p = |lsn| Position::new(lsn, 0);
	let names: Vec<String> = [(10, 19), (20, 29), (30, 39), (40, 49)]
		.iter()
		.map(|(f, l)| format!("p/p_1/home/{}", segment_name(p(*f), p(*l))))
		.collect();
	let (address, objects) = stand_in_failing(&names, 10, &names[3..], Some(2)).await;
	let s3 = crate::s3::S3::new(
		"b".into(),
		"us-west-2".into(),
		Some(address),
		dir.join("aws.json"),
	);
	let log = log_on(s3, 1 << 20, &dir, p(100), None);
	assert!(log.retain(7).await.is_err(), "the second delete fails");
	let gone_to = names
		.iter()
		.zip([19, 29, 39, 49])
		.filter(|(n, _)| !objects.lock().expect("the objects").contains_key(*n))
		.map(|(_, l)| l)
		.max();
	assert_eq!(
		gone_to,
		Some(19),
		"the first segment went, the second did not"
	);
	assert!(
		log.floor().await >= p(19),
		"the floor covers the deleted segment"
	);
}

/// A first copy running reads the log from its first snapshot: what it will read stays past retention.
#[tokio::test]
async fn retention_keeps_what_a_running_copy_reads() {
	let dir = std::env::temp_dir().join(format!("pheme-retain-copy-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let p = |lsn| Position::new(lsn, 0);
	let names: Vec<String> = [(10, 19), (20, 29), (30, 39), (40, 49)]
		.iter()
		.map(|(f, l)| format!("p/p_1/home/{}", segment_name(p(*f), p(*l))))
		.collect();
	let (address, objects) = stand_in(&names, 10, &[]).await;
	let s3 = crate::s3::S3::new(
		"b".into(),
		"us-west-2".into(),
		Some(address),
		dir.join("aws.json"),
	);
	let log = log_on(s3, 1 << 20, &dir, p(100), None);
	// The copy's first snapshot at 25: the segment holding 20..29 and every later one stay.
	let floor = log
		.retain_with(7, Some(p(24)), |_| async { Ok(()) })
		.await
		.expect("retention");
	assert_eq!(floor, Some(p(19)));
	let left: Vec<String> = objects
		.lock()
		.expect("the objects")
		.keys()
		.cloned()
		.collect();
	assert_eq!(
		left,
		names[1..].to_vec(),
		"only what the copy will not read goes"
	);
	let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn the_oldest_stored_change_after_a_place_is_the_one_retention_deletes_first() {
	let dir = std::env::temp_dir().join(format!("pheme-next-stored-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let p = |lsn| Position::new(lsn, 0);
	let names: Vec<String> = [(10, 19, None), (20, 29, Some(19)), (30, 39, Some(29))]
		.iter()
		.map(|(f, l, before)| {
			format!(
				"p/p_1/home/{}",
				stored_segment_name(p(*f), p(*l), before.map(p))
			)
		})
		.collect();
	let (address, objects) = stand_in(&names, 5, &names[2..]).await;
	let s3 = crate::s3::S3::new(
		"b".into(),
		"us-west-2".into(),
		Some(address),
		dir.join("aws.json"),
	);
	let log = log_on(s3, 1 << 20, &dir, p(100), None);
	log.inner.lock().await.last_stored = Some(p(39));
	let days = |at: Option<(Position, Option<i64>)>| {
		at.map(|(last, t)| (last, (now_micros() - t.expect("a time")) / 86_400_000_000))
	};
	let next = |at: u64| log.next_stored(p(at));
	assert_eq!(days(next(9).await.expect("listed")), Some((p(19), 5)));
	// In the middle of a segment: that one, not the next; at its end, the next.
	assert_eq!(days(next(24).await.expect("listed")), Some((p(29), 5)));
	assert_eq!(days(next(29).await.expect("listed")), Some((p(39), 0)));
	// Everything stored is behind it, however far the slot is past it: a quiet database.
	assert_eq!(next(39).await.expect("listed"), None);
	assert_eq!(next(70).await.expect("listed"), None);
	assert_eq!(next(100).await.expect("listed"), None);
	// A segment it needs is gone, whether or not the floor says so.
	objects.lock().expect("the objects").remove(&names[1]);
	assert!(matches!(next(24).await, Err(LogError::Gap(_))));
	objects.lock().expect("the objects").clear();
	assert!(matches!(next(35).await, Err(LogError::Gap(_))));
	log.inner.lock().await.floor = p(29);
	assert!(matches!(next(24).await, Err(LogError::Gap(_))));
	let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn what_an_earlier_stream_stored_of_a_node_goes_whole_and_no_other_nodes() {
	let dir = std::env::temp_dir().join(format!("pheme-forget-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let p = |lsn| Position::new(lsn, 0);
	let mut names: Vec<String> = (1..=40)
		.map(|n| format!("p/p_1/home/{}", segment_name(p(n * 10), p(n * 10 + 9))))
		.collect();
	names.push(format!("p/p_1/home2/{}", segment_name(p(10), p(19))));
	names.push(format!("p/p_2/home/{}", segment_name(p(10), p(19))));
	names.push(format!("p2/p_1/home/{}", segment_name(p(10), p(19))));
	let (address, objects) = stand_in(&names, 1, &[]).await;
	let s3 = crate::s3::S3::new(
		"b".into(),
		"us-west-2".into(),
		Some(address),
		dir.join("aws.json"),
	);
	let log = log_on(s3, 1 << 20, &dir, p(0), None);
	let forgot = NodeLog::forget(&log.store, "p_1", "home").await;
	assert_eq!(forgot.expect("deleted"), 40);
	let left: Vec<String> = objects
		.lock()
		.expect("the objects")
		.keys()
		.cloned()
		.collect();
	assert_eq!(left, names[40..].to_vec());
	let again = NodeLog::forget(&log.store, "p_1", "home").await;
	assert_eq!(again.expect("nothing left"), 0);
	let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn retention_never_deletes_the_newest_segment() {
	let dir = std::env::temp_dir().join(format!("pheme-retain-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("a directory");
	std::fs::write(
		dir.join("aws.json"),
		r#"{"accessKeyId":"k","secretAccessKey":"s"}"#,
	)
	.expect("credentials");
	let p = |lsn| Position::new(lsn, 0);
	let names: Vec<String> = [(10, 19), (20, 29), (30, 39)]
		.iter()
		.map(|(f, l)| format!("p/p_1/home/{}", segment_name(p(*f), p(*l))))
		.collect();
	// Every segment past retention, the slot (`shipped`, as an open sets it) past all of them: a quiet node.
	let (address, objects) = stand_in(&names, 10, &[]).await;
	let s3 = |a: &str| {
		crate::s3::S3::new(
			"b".into(),
			"us-west-2".into(),
			Some(a.to_string()),
			dir.join("aws.json"),
		)
	};
	let log = log_on(s3(&address), 1 << 20, &dir, p(100), None);
	assert_eq!(log.retain(7).await.expect("retention"), Some(p(29)));
	let left: Vec<String> = objects
		.lock()
		.expect("the objects")
		.keys()
		.cloned()
		.collect();
	assert_eq!(left, [names[2].clone()], "the newest segment is kept");
	assert_eq!(log.floor().await, p(29));
	// Again: the newest stays, the floor does not move.
	assert_eq!(log.retain(7).await.expect("retention"), None);
	assert_eq!(objects.lock().expect("the objects").len(), 1);
	// A newer segment inside retention: every older one goes.
	let (address, objects) = stand_in(&names, 10, &names[2..]).await;
	let log = log_on(s3(&address), 1 << 20, &dir, p(100), None);
	assert_eq!(log.retain(7).await.expect("retention"), Some(p(29)));
	let left: Vec<String> = objects
		.lock()
		.expect("the objects")
		.keys()
		.cloned()
		.collect();
	assert_eq!(left, [names[2].clone()]);
	let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_node_that_never_had_the_last_stored_transaction_is_stopped_not_read_past() {
	let dir = std::env::temp_dir().join(format!("pheme-diverged-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
	let stored = Position::new(30, 4);
	let log = |expect| unshipped_log_expecting(1 << 20, &dir, stored, expect);
	// The same history: earlier transactions, then the stored one, then newer ones.
	let same = log(Some((30, Some(7))));
	for (lsn, xid) in [(20, 6), (30, 7), (40, 8), (50, 9)] {
		same.begin(lsn, xid).await.expect("the same history");
	}
	// Whatever our filters keep of it: the check is on the transaction, before them.
	same.append(vec![change(40)]).await.expect("newer");
	// Another transaction at its commit lsn.
	let other = log(Some((30, Some(7))));
	other.begin(20, 6).await.expect("earlier");
	assert!(matches!(
		other.begin(30, 9).await,
		Err(LogError::Diverged(30))
	));
	// None at it: the node goes past it.
	let past = log(Some((30, Some(7))));
	assert!(matches!(
		past.begin(35, 9).await,
		Err(LogError::Diverged(30))
	));
	// Nothing stored after the slot's position: nothing to check.
	let fresh = log(None);
	fresh.begin(35, 9).await.expect("no stored tail");
	let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_reconnect_is_checked_as_a_restart_and_a_slot_position_is_not_a_read() {
	let dir = std::env::temp_dir().join(format!("pheme-arm-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
	// Opened where a (synced) slot restarts, nothing stored past it: no change held, nothing to check.
	let log = unshipped_log_expecting(1 << 20, &dir, Position::new(50, u32::MAX), None);
	log.inner.lock().await.opened_at = Position::new(50, u32::MAX);
	assert_eq!(log.holds_changes().await, None);
	log.arm(Position::new(10, 0)).await;
	log.begin(60, 1).await.expect("nothing armed");
	// Changes appended in this process, then a reconnect to a copy whose slot restarts before them.
	let mut e = change(70);
	e.xid = Some(9);
	log.append(vec![e]).await.expect("appended");
	assert_eq!(log.holds_changes().await, Some(Position::new(70, 0)));
	log.arm(Position::new(60, u32::MAX)).await;
	assert!(matches!(
		log.begin(75, 4).await,
		Err(LogError::Diverged(70))
	));
	// The same history: it comes again.
	log.arm(Position::new(60, u32::MAX)).await;
	log.begin(70, 9).await.expect("the same history");
	// A slot past it: nothing to check.
	log.arm(Position::new(70, u32::MAX)).await;
	log.begin(80, 5).await.expect("confirmed past it");
	// A transaction appended in part (a large one flushed in pieces), the connection dropped inside it,
	// the same server again: its BEGIN (the same commit lsn and xid) comes again and clears the check.
	let mut piece = change(90);
	piece.xid = Some(11);
	log.append(vec![piece]).await.expect("a piece");
	log.arm(Position::new(80, u32::MAX)).await;
	log.begin(90, 11)
		.await
		.expect("the same transaction begun again");
	// A brand-new node (or one whose slot the core just made): opened at the slot's start, nothing held.
	let fresh = unshipped_log_expecting(1 << 20, &dir, Position::ZERO, None);
	assert_eq!(fresh.holds_changes().await, None);
	fresh.arm(Position::ZERO).await;
	assert!(fresh.inner.lock().await.expect.is_none());
	let _ = std::fs::remove_dir_all(&dir);
}

/// For another Postgres: whole transactions, whatever was asked for, over sealed and open segments; the one whose
/// rest is to come is left; the one no read can hold comes in parts.
#[tokio::test]
async fn a_transaction_that_fits_is_read_whole() {
	let dir = std::env::temp_dir().join(format!("pheme-whole-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
	let log = unshipped_log(1 << 30, &dir);
	let of = |lsn: u64, seqs: std::ops::Range<u32>, size: usize, more: bool| -> Vec<Event> {
		let mut all: Vec<Event> = seqs
			.map(|seq| {
				let mut e = change(lsn);
				e.id = Event::make_id("home", Position::new(lsn, seq));
				e.seq = seq;
				e.after = Some(serde_json::Map::from_iter([(
					"x".to_string(),
					"y".repeat(size).into(),
				)]));
				e
			})
			.collect();
		all.last_mut().expect("some").more = more;
		all
	};
	let places = |events: &[Event]| -> Vec<(u64, u32)> {
		let at = events.iter().filter_map(Event::position);
		at.map(|p| (p.lsn, p.seq)).collect()
	};
	log.append(of(10, 0..1, 10, false)).await.expect("one");
	log.append(of(20, 0..3, 10, true))
		.await
		.expect("its first piece");
	// One asked for: one given, and not the next, which is not whole yet.
	let (some, waits) = log
		.read_transactions(Position::ZERO, 1)
		.await
		.expect("read");
	assert_eq!((places(&some), waits), (vec![(10, 0)], None));
	let (some, _) = log
		.read_transactions(Position::ZERO, 9)
		.await
		.expect("read");
	assert_eq!(places(&some), vec![(10, 0)]);
	// Nothing but it: nothing yet, and its commit time is known.
	let after = Position::new(10, 0);
	let (some, waits) = log.read_transactions(after, 1).await.expect("read");
	assert!(some.is_empty() && waits.is_some());
	// Its rest, in another segment: all of it, though one was asked for, and nobody waits for the next one.
	log.seal().await.expect("sealed");
	log.append(of(20, 3..40, 10, false))
		.await
		.expect("its rest");
	let (some, waits) = log.read_transactions(after, 1).await.expect("read");
	assert_eq!((some.len(), waits), (40, None));
	// Two transactions, asked for 41 changes: the second whole too.
	log.append(of(30, 0..5, 10, false)).await.expect("another");
	let (some, _) = log.read_transactions(after, 41).await.expect("read");
	assert_eq!(some.len(), 45);
	// One of 3 MB after others is not cut by the room they took: it comes with the next read, whole.
	log.append(of(40, 0..2, 1 << 20, false))
		.await
		.expect("2 MB");
	log.append(of(50, 0..3, 1 << 20, false))
		.await
		.expect("3 MB");
	let (some, _) = log
		.read_transactions(Position::new(30, 4), 100)
		.await
		.expect("read");
	assert_eq!(places(&some), vec![(40, 0), (40, 1)]);
	let (some, _) = log
		.read_transactions(Position::new(40, 1), 1)
		.await
		.expect("read");
	assert_eq!(some.len(), 3);
	// One of 12 MB comes in parts, before its end is there too.
	log.append(of(60, 0..6, 1 << 20, false))
		.await
		.expect("6 MB");
	let after = Position::new(50, 2);
	let (some, _) = log.read_transactions(after, 1).await.expect("read");
	assert!((4..6).contains(&some.len()), "{}", some.len());
	let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn every_change_is_read_once_whatever_is_open_or_sealed() {
	let dir = std::env::temp_dir().join(format!("pheme-marks-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
	let log = unshipped_log(1 << 30, &dir);
	let (mut at, mut read) = (Position::ZERO, Vec::new());
	for lsn in 1..=300u64 {
		let mut e = change(lsn);
		// Every 50th is larger than a read gives: it comes alone.
		let size = if lsn % 50 == 0 { READ_BYTES + 1 } else { 10 };
		let mut row = serde_json::Map::new();
		row.insert("v".into(), "x".repeat(size).into());
		e.after = Some(row);
		log.append(vec![e]).await.expect("room");
		if lsn % 37 == 0 {
			log.seal().await.expect("sealed");
		}
		if lsn % 3 == 0 {
			let some = log.read_after(at, 2).await.expect("read");
			let weight: usize = some.iter().map(Event::weight).sum();
			assert!(some.len() <= 1 || weight < 2 * READ_BYTES + 1000);
			at = some.last().and_then(Event::position).unwrap_or(at);
			read.extend(some.iter().filter_map(|e| e.position().map(|p| p.lsn)));
		}
	}
	loop {
		let some = log.read_after(at, 7).await.expect("read");
		let Some(last) = some.last().and_then(Event::position) else {
			break;
		};
		at = last;
		read.extend(some.iter().filter_map(|e| e.position().map(|p| p.lsn)));
	}
	assert_eq!(read, (1..=300).collect::<Vec<u64>>());
	// Read again from the middle, where no read ended.
	let again = log
		.read_after(Position::new(120, 0), 3)
		.await
		.expect("read");
	let lsns: Vec<u64> = again
		.iter()
		.filter_map(|e| e.position().map(|p| p.lsn))
		.collect();
	assert_eq!(lsns, [121, 122, 123]);
	let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn the_local_log_never_passes_its_budget() {
	let dir = std::env::temp_dir().join(format!("pheme-budget-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
	let budget = 200 * 1024;
	let log = unshipped_log(budget, &dir);
	let mut refused = false;
	for lsn in 1..2_000u64 {
		match log.append(vec![change(lsn)]).await {
			Ok(()) => {}
			Err(LogError::Full(..)) => {
				refused = true;
				break;
			}
			Err(e) => panic!("{e}"),
		}
		if lsn % 50 == 0 {
			let _ = log.seal().await;
			log.evict().await;
		}
		assert!(log.store.held() <= budget);
	}
	assert!(refused, "the budget was never reached");
	let _ = log.seal().await;
	log.evict().await;
	let on_disk: u64 = walk(&dir);
	assert!(
		on_disk <= budget,
		"{on_disk} bytes on disk past a budget of {budget}"
	);
	assert!(matches!(
		log.append(vec![change(9_999)]).await,
		Err(LogError::Full(..))
	));
	let _ = std::fs::remove_dir_all(&dir);
}

/// A log whose segments are in object storage takes changes faster than the clock drops them: room is made as they come.
#[tokio::test]
async fn a_log_that_is_stored_never_refuses() {
	let dir = std::env::temp_dir().join(format!("pheme-room-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(dir.join("log").join("p_1").join("home")).expect("a directory");
	let budget = 200 * 1024;
	let log = unshipped_log(budget, &dir);
	for lsn in 1..5_000u64 {
		log.append(vec![change(lsn)]).await.expect("there is room");
		assert!(log.store.held() <= budget);
		if lsn % 50 == 0 {
			let _ = log.seal().await;
			for s in log.inner.lock().await.local.values_mut() {
				s.shipped = true;
			}
		}
	}
	let _ = std::fs::remove_dir_all(&dir);
}

fn walk(dir: &std::path::Path) -> u64 {
	std::fs::read_dir(dir)
		.map(|it| {
			it.flatten()
				.map(|e| {
					let p = e.path();
					if p.is_dir() {
						walk(&p)
					} else {
						e.metadata().map_or(0, |m| m.len())
					}
				})
				.sum()
		})
		.unwrap_or(0)
}

use crate::event::{Op, Source};

fn event(lsn: u64, seq: u32) -> Event {
	let p = Position::new(lsn, seq);
	Event {
		id: Event::make_id("home", p),
		node: "home".into(),
		lsn: crate::event::lsn_text(lsn),
		seq,
		xid: Some(1),
		commit_time: crate::event::rfc3339_micros(now_micros()),
		schema: "public".into(),
		table: "t".into(),
		op: Op::Insert,
		key: Default::default(),
		before: None,
		after: None,
		unchanged: Vec::new(),
		source: Source::Project,
		marker: None,
		more: false,
	}
}

#[test]
fn records_round_trip_and_are_checked() {
	let mut data = Vec::new();
	encode(&event(10, 0), &mut data);
	encode(&event(10, 1), &mut data);
	let back = decode(&data).unwrap();
	assert_eq!(back.len(), 2);
	assert_eq!(back[1].position(), Some(Position::new(10, 1)));
	let last = data.len() - 1;
	data[last] ^= 1;
	assert!(matches!(decode(&data), Err(LogError::Damaged(_))));
}

#[test]
fn names_sort_by_what_they_hold() {
	let a = segment_name(Position::new(1, 0), Position::new(5, 2));
	let b = segment_name(Position::new(6, 0), Position::new(9, 0));
	assert!(a < b);
	assert_eq!(
		parse_segment_name(&format!("x/p/home/{b}")),
		Some((Position::new(6, 0), Position::new(9, 0)))
	);
	// A listing after position 5/2's key starts with the segment that ENDS there or later.
	let after = Position::new(5, 2).key();
	assert!(a.as_str() > after.as_str());
	let after = Position::new(5, 3).key();
	assert!(a.as_str() < after.as_str() && b.as_str() > after.as_str());
}

#[test]
fn a_remote_read_starts_past_the_segment_that_ends_at_its_place() {
	let a = segment_name(Position::new(1, 0), Position::new(5, 2));
	let b = segment_name(Position::new(6, 0), Position::new(9, 0));
	// `read_remote` lists after `<after>_~`: the segment ending AT `after` sorts before it.
	let start = format!("{}_~", Position::new(5, 2).key());
	assert!(a.as_str() < start.as_str());
	assert!(b.as_str() > start.as_str());
}
