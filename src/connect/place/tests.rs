//! Against a real Postgres at `PHEME_TEST_PLACE_PG` (`host:port`, user postgres, password pw), by
//! `scripts/it-place.sh`; without it they say so and pass. A proxy between cuts the connection at a chosen point.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Map, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::*;
use crate::event::{Op, Source};

fn server() -> Option<String> {
	let server = std::env::var("PHEME_TEST_PLACE_PG").ok();
	if server.is_none() {
		eprintln!("PHEME_TEST_PLACE_PG is not set: not run");
	}
	server
}

fn target(at: &str, source: &str) -> Target {
	let schemas = BTreeMap::from([("shop".to_string(), "public".to_string())]);
	Target::new(
		source,
		&format!("postgres://{at}/postgres"),
		"postgres",
		"pw",
		schemas,
	)
	.unwrap()
}

async fn admin(at: &str, sql: &str) -> Client {
	let (host, port) = at.split_once(':').unwrap();
	let mut c = tokio_postgres::Config::new();
	c.host(host)
		.port(port.parse().unwrap())
		.user("postgres")
		.password("pw")
		.dbname("postgres");
	let (client, connection) = c.connect(tokio_postgres::NoTls).await.unwrap();
	tokio::spawn(connection);
	client.batch_execute(sql).await.unwrap();
	client
}

fn row(id: i64, n: i64) -> Map<String, Value> {
	Map::from_iter([("id".to_string(), json!(id)), ("n".to_string(), json!(n))])
}

/// Enough that a transaction goes in several parts.
const ROWS: i64 = 1200;

/// One source transaction: `n` written to every row, as the place `n`.
fn change(table: &str, n: i64) -> SourceEvents {
	let events = (1..=ROWS)
		.map(|id| Event {
			id: format!("src:t/{n:016X}/{id}"),
			node: "src:t".into(),
			lsn: format!("{n:016X}"),
			seq: id as u32,
			xid: None,
			commit_time: "2026-12-23T00:00:00.000000Z".into(),
			schema: "shop".into(),
			table: table.into(),
			op: Op::Update,
			key: Map::from_iter([("id".to_string(), json!(id))]),
			before: None,
			after: Some(row(id, n)),
			unchanged: Vec::new(),
			source: Source::Outside,
			marker: None,
		})
		.collect();
	SourceEvents {
		position: json!({ "n": n }),
		lsn: format!("{n:016X}"),
		events,
	}
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Cut {
	/// Before the k-th message of the client's after the transaction began.
	Before(usize),
	/// The commit is not passed on.
	CommitUnsent,
	/// The commit is passed on, its answer is not.
	CommitUnanswered,
	/// The commit is answered, then the connection is cut.
	After,
}

/// A proxy whose FIRST connection is cut as said; later ones pass.
async fn proxy(to: String, cut: Cut) -> (String, Arc<AtomicUsize>) {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let at = listener.local_addr().unwrap().to_string();
	let cuts = Arc::new(AtomicUsize::new(0));
	let counted = cuts.clone();
	tokio::spawn(async move {
		let mut first = true;
		while let Ok((client, _)) = listener.accept().await {
			let server = TcpStream::connect(&to).await.unwrap();
			let cut = std::mem::take(&mut first).then_some(cut);
			let cuts = counted.clone();
			tokio::spawn(async move { pass(client, server, cut, cuts).await });
		}
	});
	(at, cuts)
}

async fn pass(client: TcpStream, server: TcpStream, cut: Option<Cut>, cuts: Arc<AtomicUsize>) {
	let (mut from_client, mut to_client) = client.into_split();
	let (mut from_server, mut to_server) = server.into_split();
	let back = tokio::spawn(async move {
		let _ = tokio::io::copy(&mut from_server, &mut to_client).await;
	});
	let has = |bytes: &[u8], word: &[u8]| bytes.windows(word.len()).any(|w| w == word);
	let mut buf = vec![0; 65536];
	let (mut begun, mut sent, mut committed) = (false, 0, false);
	while let Ok(n) = from_client.read(&mut buf).await {
		if n == 0 {
			break;
		}
		let said = &buf[..n];
		if let Some(cut) = cut {
			let commit = begun && has(said, b"COMMIT");
			if committed && cut == Cut::After {
				cuts.fetch_add(1, Ordering::SeqCst);
				break;
			}
			if (cut == Cut::Before(sent) && begun) || (commit && cut == Cut::CommitUnsent) {
				cuts.fetch_add(1, Ordering::SeqCst);
				break;
			}
			if commit && cut == Cut::CommitUnanswered {
				// The answer cannot pass: that way is closed before the commit is sent.
				back.abort();
				let _ = to_server.write_all(said).await;
				cuts.fetch_add(1, Ordering::SeqCst);
				// The server gets to read it before the connection ends.
				tokio::time::sleep(Duration::from_millis(200)).await;
				break;
			}
			committed |= commit;
			begun |= has(said, b"START TRANSACTION") || has(said, b"BEGIN");
			sent += usize::from(begun);
		}
		if to_server.write_all(said).await.is_err() {
			break;
		}
	}
	back.abort();
}

/// Rows and place agree, always; and what the target says after a cut is what it has.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_leaves_rows_and_place_together() {
	let Some(at) = server() else { return };
	let db = admin(
		&at,
		"create table if not exists cut_rows (id bigint primary key, n bigint); truncate cut_rows",
	)
	.await;
	let mut all: Vec<Cut> = (1..=4).map(Cut::Before).collect();
	all.extend([Cut::CommitUnsent, Cut::CommitUnanswered, Cut::After]);
	let (mut kept, mut dropped) = (0, 0);
	for (i, cut) in all.into_iter().enumerate() {
		let source = format!("cut-{i}");
		db.batch_execute(&format!(
			"truncate cut_rows; do $$ begin delete from pheme_agent.place where source = '{source}'; exception when others then null; end $$"
		))
		.await
		.unwrap();
		let through = proxy(at.clone(), Cut::Before(usize::MAX)).await.0;
		let t = target(&through, &source);
		t.open()
			.await
			.unwrap()
			.apply(&change("cut_rows", 1))
			.await
			.unwrap();
		let (through, cuts) = proxy(at.clone(), cut).await;
		let t = Target {
			host: "127.0.0.1".into(),
			port: through.rsplit(':').next().unwrap().parse().unwrap(),
			holder: t.holder.clone(),
			..target(&through, &source)
		};
		let mut door = t.open().await.unwrap();
		let answered = door.apply(&change("cut_rows", 2)).await;
		if cut == Cut::After {
			assert!(answered.is_ok());
			assert!(door.position().await.is_err(), "{cut:?}");
		} else {
			assert!(
				matches!(answered, Err(PlaceError::Lost(_))),
				"{cut:?}: {answered:?}"
			);
			assert!(
				door.apply(&change("cut_rows", 2)).await.is_err(),
				"a broken door was used"
			);
		}
		assert_eq!(cuts.load(Ordering::SeqCst), 1, "{cut:?} did not happen");
		let mut door = t.open().await.unwrap();
		let place = door.at.position.clone().unwrap()["n"].as_i64().unwrap();
		let rows: Vec<i64> = db
			.query("select n from cut_rows order by id", &[])
			.await
			.unwrap()
			.iter()
			.map(|r| r.get(0))
			.collect();
		assert_eq!(rows, vec![place; ROWS as usize], "{cut:?}");
		let expected = if matches!(cut, Cut::CommitUnanswered | Cut::After) {
			2
		} else {
			1
		};
		assert_eq!(place, expected, "{cut:?}");
		if place == 2 {
			kept += 1
		} else {
			dropped += 1
		}
		// It goes on from there.
		door.apply(&change("cut_rows", place + 1)).await.unwrap();
	}
	eprintln!("cuts: {dropped} left the transaction out, {kept} kept it whole");
}

/// A second program writes nothing while the first is there; after it took over, the first writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn one_writer() {
	let Some(at) = server() else { return };
	let db = admin(
		&at,
		"create table if not exists held_rows (id bigint primary key, n bigint); truncate held_rows",
	)
	.await;
	let (first, second) = (target(&at, "held"), target(&at, "held"));
	let _ = first.open().await;
	db.batch_execute("delete from pheme_agent.place where source = 'held'")
		.await
		.unwrap();
	let mut door = first.open().await.unwrap();
	door.apply(&change("held_rows", 1)).await.unwrap();
	assert!(matches!(second.open().await, Err(PlaceError::Held(_))));
	// The first may open again at once: its connection broke, not its program.
	let mut door = first.open().await.unwrap();
	door.position().await.unwrap();
	db.batch_execute(
		"update pheme_agent.place set held_until = now() - interval '1 s' where source = 'held'",
	)
	.await
	.unwrap();
	let mut taken = second.open().await.unwrap();
	taken.apply(&change("held_rows", 2)).await.unwrap();
	assert!(matches!(
		door.apply(&change("held_rows", 9)).await,
		Err(PlaceError::Displaced(_))
	));
	assert!(matches!(first.open().await, Err(PlaceError::Held(_))));
	let n: i64 = db
		.query_one("select max(n) from held_rows", &[])
		.await
		.unwrap()
		.get(0);
	assert_eq!(n, 2);
}

/// A row the target refuses takes the whole transaction and the place with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_row_keeps_the_place() {
	let Some(at) = server() else { return };
	let db = admin(
		&at,
		"create table if not exists bad_rows (id bigint primary key, n bigint check (n < 5)); truncate bad_rows",
	)
	.await;
	let t = target(&at, "bad");
	let _ = t.open().await;
	db.batch_execute("delete from pheme_agent.place where source = 'bad'")
		.await
		.unwrap();
	let mut door = t.open().await.unwrap();
	door.apply(&change("bad_rows", 1)).await.unwrap();
	let mut bad = change("bad_rows", 2);
	bad.events[2].after = Some(row(3, 7));
	assert!(
		door.apply(&bad)
			.await
			.is_err_and(|e| e.to_string().contains("violates check constraint"))
	);
	let door = t.open().await.unwrap();
	assert_eq!(door.at.position, Some(json!({ "n": 1 })));
	let total: i64 = db
		.query_one("select sum(n)::bigint from bad_rows", &[])
		.await
		.unwrap()
		.get(0);
	assert_eq!(total, ROWS);
}

/// Only a table the saved place calls its own, and only while its first copy is not done.
#[test]
fn what_may_be_emptied() {
	let named = |t: &str| vec![(t.to_string(), format!("public.{t}"))];
	let copying = json!({ "copying": true, "tied": ["parent", "child"] });
	assert!(ours(Some(&copying), &named("child")));
	assert!(!ours(Some(&copying), &named("other")));
	assert!(!ours(
		Some(&json!({ "tied": ["parent", "child"] })),
		&named("child")
	));
	assert!(!ours(Some(&json!({ "copying": true })), &named("child")));
	assert!(!ours(None, &named("child")));
}
