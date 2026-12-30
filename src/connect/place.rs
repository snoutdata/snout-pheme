//! A source's place kept in the target database itself:
//! started from a settings file (`settings.rs`), Pheme has no core and no stored log. Each source
//! transaction's rows and the place after them are one transaction there: both are kept, or neither.
//!
//! - **One writer.** The source's row in `pheme.place` names its holder, until when, and an
//!   `epoch` that every opening raises. A second program finds it held and is refused; one that takes over
//!   after the first went silent raises the epoch, and whatever the first still sends changes no row.
//! - **The first statement of every transaction** moves the place `where epoch` is this door's, and
//!   its row stays locked until the commit. So when a commit's answer is lost, the next opening
//!   waits for that transaction to end, one way or the other, and then reads the place it left.
//! - **A transaction too large to hold** (`begin_large`) is written as it is read, into one open transaction
//!   here, and moves the place last: its commit too is refused when another has raised the epoch. The place's
//!   row is free meanwhile, so a second connection renews the hold and says how far it is.
//! - **After any error the door is broken**: the source opens another and reads on from the place it gives.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use serde_json::Value;
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Statement};

use crate::api_types::{SourceEvents, SourcePosition};
use crate::connect::cluster::{Taken, dial, said, statements_of, target_lacks, target_table};
use crate::connect::foreign::{self, Foreign, ForeignKey, Rule, same_keys};
use crate::connect::quote_ident;
use crate::event::{Event, Op};

/// Its own schema in the target. The core's, in a project that has change streams, is `snout_pheme`.
pub const SCHEMA: &str = "pheme";
/// How long a holder that says nothing keeps the place. The source speaks at least every 5 seconds.
const LEASE_SECS: f64 = 60.0;
/// The target ends a transaction whose program went away without closing, so the place is not locked for good.
const BEGIN_SQL: &str = "START TRANSACTION; set local idle_in_transaction_session_timeout = '30s'";
/// What someone who runs it from a settings file does for a new first copy.
pub const PLACE_COPY_AGAIN: &str = "stop this program, empty its tables in the project, delete this source's row in \
	pheme.place and start it again for a new first copy";

const MOVE_SQL: &str = "update pheme.place set position = $3, lsn = $4, updated_at = now(), \
	held_until = clock_timestamp() + make_interval(secs => $5) where source = $1 and epoch = $2";
/// The foreign keys from or to a schema's tables ($1), a table of another schema by both its names. One that is not
/// enforced does nothing; one that sets only some of its columns is a rule MySQL has not.
const KEYS_SQL: &str = "select c.conname::text, \
	case when cn.nspname = $1 then ct.relname::text else cn.nspname || '.' || ct.relname end, \
	case when pn.nspname = $1 then pt.relname::text else pn.nspname || '.' || pt.relname end, \
	case when to_jsonb(c) -> 'confdelsetcols' <> 'null'::jsonb then 'some' else c.confdeltype::text end, c.confupdtype::text, \
	array(select a.attname::text from unnest(c.conkey) with ordinality u(n, i) join pg_catalog.pg_attribute a on a.attrelid = c.conrelid and a.attnum = u.n order by u.i), \
	array(select a.attname::text from unnest(c.confkey) with ordinality u(n, i) join pg_catalog.pg_attribute a on a.attrelid = c.confrelid and a.attnum = u.n order by u.i) \
	from pg_catalog.pg_constraint c join pg_catalog.pg_class ct on ct.oid = c.conrelid join pg_catalog.pg_namespace cn on cn.oid = ct.relnamespace \
	join pg_catalog.pg_class pt on pt.oid = c.confrelid join pg_catalog.pg_namespace pn on pn.oid = pt.relnamespace \
	where c.contype = 'f' and c.conparentid = 0 and coalesce((to_jsonb(c) ->> 'conenforced')::boolean, true) and $1 in (cn.nspname, pn.nspname)";
/// Statements sent before the first answer is waited for: this many changes, or this many bytes of them.
const PIPELINE: usize = 5000;
const PIPELINE_BYTES: usize = 4 * 1024 * 1024;
/// How often the hold is renewed while a large transaction is written.
const RENEW_EVERY: Duration = Duration::from_secs(5);
/// A large transaction begun this often from one place, and never ended, is told to the owner.
const BEGUN_OFTEN: i32 = 3;
/// Statements kept ready on a connection: a few a table.
pub const PREPARED_MOST: usize = 2000;
const OPEN_WITHIN: Duration = Duration::from_secs(90);
const ANSWER_WITHIN: Duration = Duration::from_secs(30);
/// Docker kills what has not ended 10 seconds after it was asked to.
const LETS_GO_WITHIN: Duration = Duration::from_secs(5);

/// What the target needs once; the login may make it, or the owner does.
pub fn setup_sql() -> String {
	format!("create schema if not exists pheme; {TABLE_SQL}")
}

const TABLE_SQL: &str = "create table if not exists pheme.place (source text primary key, holder text not null, \
	epoch bigint not null, held_until timestamptz not null, position jsonb, lsn text, state text, detail text, \
	updated_at timestamptz not null default now())";

/// Why the target did not do what was asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaceError {
	/// Unreachable, or a statement failed: open again, and go on from the place it gives.
	Lost(String),
	/// Another program holds this source's place.
	Held(String),
	/// This program held it, and another has taken it since: this one must not go on.
	Displaced(String),
	/// It needs a person (the login may not make the place's table).
	Stopped(String),
}

impl std::fmt::Display for PlaceError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let (PlaceError::Lost(s)
		| PlaceError::Held(s)
		| PlaceError::Displaced(s)
		| PlaceError::Stopped(s)) = self;
		f.write_str(s)
	}
}

fn lost(e: &tokio_postgres::Error) -> PlaceError {
	PlaceError::Lost(format!("the target: {}", said(e)))
}

/// The target database, and which source's place this program holds there.
#[derive(Clone)]
pub struct Target {
	config: tokio_postgres::Config,
	host: String,
	port: u16,
	schema_map: BTreeMap<String, String>,
	source: String,
	/// This run of the program: what it held itself it may take again at once.
	holder: String,
}

impl Target {
	/// `url` as the cluster destination's: one host by name, no login in it. TLS always.
	pub fn new(
		source: &str,
		url: &str,
		username: &str,
		password: &str,
		schema_map: BTreeMap<String, String>,
	) -> Result<Target, String> {
		let mut config: tokio_postgres::Config = url
			.parse()
			.map_err(|e| format!("destination.target_url_public: {e}"))?;
		let host = match config.get_hosts() {
			[tokio_postgres::config::Host::Tcp(host)] => host.clone(),
			_ => {
				return Err(
					"destination.target_url_public: one host by name or address".to_string()
				);
			}
		};
		if !config.get_hostaddrs().is_empty() {
			return Err("destination.target_url_public: no hostaddr".to_string());
		}
		let port = match config.get_ports() {
			[] => 5432,
			[port] => *port,
			_ => return Err("destination.target_url_public: one port".to_string()),
		};
		config
			.user(username)
			.password(password)
			.application_name("snout-pheme")
			.connect_timeout(Duration::from_secs(15))
			.ssl_mode(ssl_mode());
		let mut run = [0u8; 16];
		getrandom::fill(&mut run).map_err(|e| format!("random bytes: {e}"))?;
		Ok(Target {
			config,
			host,
			port,
			schema_map,
			source: source.to_string(),
			holder: hex::encode(run),
		})
	}

	/// The same database, for another source of this program's.
	pub fn named(&self, source: &str) -> Target {
		Target {
			source: source.to_string(),
			..self.clone()
		}
	}

	/// Take the source's place, or be told who has it.
	pub async fn open(&self) -> Result<Door, PlaceError> {
		tokio::time::timeout(OPEN_WITHIN, self.take())
			.await
			.map_err(|_| PlaceError::Lost("the target did not answer in 90 seconds".to_string()))?
	}

	/// How it goes, for whoever looks at the project: on a connection of its own, and only while this
	/// program is the holder. Read it with `select * from pheme.place`.
	pub async fn say(&self, state: &str, detail: Option<&str>) -> Result<(), PlaceError> {
		let said = async {
			let client = dial(&self.config, &self.host, self.port)
				.await
				.map_err(PlaceError::Lost)?;
			client
				.execute(
					"update pheme.place set state = $3, detail = $4, updated_at = now() where source = $1 and holder = $2",
					&[&self.source, &self.holder, &state, &detail],
				)
				.await
				.map_err(|e| lost(&e))
				.map(|_| ())
		};
		tokio::time::timeout(ANSWER_WITHIN, said)
			.await
			.map_err(|_| PlaceError::Lost("the target did not answer in 30 seconds".to_string()))?
	}

	/// This run ends, and holds no place any more: the next one need not wait until its hold runs out. A transaction it was
	/// writing is waited for, by its place's row, or never moves the place.
	pub async fn let_go(&self) -> Result<(), PlaceError> {
		let gone = async {
			let client = dial(&self.config, &self.host, self.port)
				.await
				.map_err(PlaceError::Lost)?;
			client
				.execute(
					"update pheme.place set held_until = clock_timestamp() where holder = $1",
					&[&self.holder],
				)
				.await
				.map_err(|e| lost(&e))
				.map(|_| ())
		};
		tokio::time::timeout(LETS_GO_WITHIN, gone)
			.await
			.map_err(|_| PlaceError::Lost("the target did not answer in 5 seconds".to_string()))?
	}

	/// A second connection, for what is said while the door's own is inside a transaction.
	async fn beside(&self) -> Result<Client, PlaceError> {
		let opened = dial(&self.config, &self.host, self.port);
		tokio::time::timeout(ANSWER_WITHIN, opened)
			.await
			.map_err(|_| PlaceError::Lost("the target did not answer in 30 seconds".to_string()))?
			.map_err(PlaceError::Lost)
	}

	async fn take(&self) -> Result<Door, PlaceError> {
		let client = dial(&self.config, &self.host, self.port)
			.await
			.map_err(|e| {
				PlaceError::Lost(format!("connecting to {}:{}: {e}", self.host, self.port))
			})?;
		let take = "insert into pheme.place as p (source, holder, epoch, held_until) \
			values ($1, $2, 1, clock_timestamp() + make_interval(secs => $3)) \
			on conflict (source) do update set holder = excluded.holder, epoch = p.epoch + 1, \
			held_until = clock_timestamp() + make_interval(secs => $3) \
			where p.holder = excluded.holder or p.held_until < clock_timestamp() \
			returning epoch, position, lsn";
		let mut made = false;
		let row = loop {
			match client
				.query_opt(take, &[&self.source, &self.holder, &LEASE_SECS])
				.await
			{
				Ok(row) => break row,
				Err(e)
					if !made
						&& matches!(
							e.code(),
							Some(&SqlState::UNDEFINED_TABLE | &SqlState::INVALID_SCHEMA_NAME)
						) =>
				{
					made = true;
					// Asked first: Postgres wants the right to make a schema even for one that is there.
					let there: bool = client
						.query_one("select to_regnamespace('pheme') is not null", &[])
						.await
						.map_err(|e| lost(&e))?
						.get(0);
					let setup = if there { TABLE_SQL } else { &setup_sql() };
					client
						.batch_execute(setup)
						.await
						.map_err(|e| match e.code() {
							Some(&SqlState::INSUFFICIENT_PRIVILEGE) => {
								PlaceError::Stopped(format!(
									"this login may not make the table that keeps the place ({}). Run this once as the owner and grant it to the login: {}",
									said(&e),
									setup_sql()
								))
							}
							_ => lost(&e),
						})?;
				}
				Err(e) => return Err(lost(&e)),
			}
		};
		let Some(row) = row else {
			return Err(PlaceError::Held(format!(
				"another program is copying the source {} into this database, so this one writes nothing. \
				 It goes on by itself once the other has been silent for {LEASE_SECS} seconds",
				self.source
			)));
		};
		Ok(Door {
			client,
			target: self.clone(),
			large: None,
			schema_map: self.schema_map.clone(),
			source: self.source.clone(),
			epoch: row.get(0),
			at: SourcePosition {
				position: row.get(1),
				lsn: row.get(2),
			},
			broken: false,
			prepared: HashMap::new(),
			ties: Ties::default(),
		})
	}
}

/// TLS, always. A debug build's local test may have a Postgres without it; the image is a release
/// build, where this line does not exist.
fn ssl_mode() -> SslMode {
	#[cfg(debug_assertions)]
	if std::env::var_os("PHEME_TEST_NO_TLS").is_some() {
		return SslMode::Disable;
	}
	SslMode::Require
}

/// The place, held: one connection, until its first error.
pub struct Door {
	client: Client,
	target: Target,
	large: Option<Large>,
	schema_map: BTreeMap<String, String>,
	source: String,
	epoch: i64,
	at: SourcePosition,
	broken: bool,
	prepared: HashMap<String, Statement>,
	ties: Ties,
}

/// A transaction of the source's being written in parts, uncommitted until its last one.
struct Large {
	changes: Arc<AtomicU64>,
	/// Another program has the place: this transaction could not be committed.
	taken: Arc<AtomicBool>,
	renews: tokio::task::JoinHandle<()>,
	/// A change that has the target change more rows by its foreign keys was among them.
	passed_on: bool,
}

impl Drop for Large {
	fn drop(&mut self) {
		self.renews.abort();
	}
}

/// What the owner reads while one is written.
fn large_said(changes: u64, begun: i32) -> String {
	let far = format!(
		"writing one large transaction, {changes} changes so far. The project shows all of them at once, when the last one is written"
	);
	if begun < BEGUN_OFTEN {
		return far;
	}
	format!(
		"{far}. This is try {begun}: each one before it was cut off and had to start over. It needs this program and its connections to the \
		 source and to the project to last until the end. See in this program's log what ended the last try"
	)
}

/// A lease that is not renewed, for the test of a second program that takes over: a debug build's alone.
#[cfg(debug_assertions)]
fn not_renewed() -> bool {
	std::env::var_os("PHEME_TEST_NO_RENEWAL").is_some()
}

#[cfg(not(debug_assertions))]
fn not_renewed() -> bool {
	false
}

/// The hold renewed, and the owner told how far it is, until the large transaction ends. A renewal that fails is
/// tried again on another connection: whoever takes the place after a minute of that is noticed at the end.
async fn renew(
	target: Target,
	beside: Client,
	epoch: i64,
	(own, begun): (i32, i32),
	changes: Arc<AtomicU64>,
	taken: Arc<AtomicBool>,
) {
	let mut beside = Some(beside);
	loop {
		tokio::time::sleep(RENEW_EVERY).await;
		if not_renewed() {
			continue;
		}
		let client = match beside.take() {
			Some(client) => client,
			None => match target.beside().await {
				Ok(client) => client,
				Err(_) => continue,
			},
		};
		let said = large_said(changes.load(Ordering::Relaxed), begun);
		let waits: String = ". It waits now for another connection to the project that holds some of the same rows, and goes on when that one ends".to_string();
		let who: [&(dyn ToSql + Sync); 6] =
			[&target.source, &epoch, &LEASE_SECS, &said, &own, &waits];
		let asked = client.execute(
			"update pheme.place set held_until = clock_timestamp() + make_interval(secs => $3), state = 'live', updated_at = now(), \
			 detail = $4 || case when exists (select from pg_catalog.pg_locks where pid = $5 and not granted) then $6 else '' end \
			 where source = $1 and epoch = $2",
			&who,
		);
		match tokio::time::timeout(ANSWER_WITHIN, asked).await {
			Ok(Ok(0)) => {
				taken.store(true, Ordering::Relaxed);
				return;
			}
			Ok(Ok(_)) => beside = Some(client),
			Ok(Err(_)) | Err(_) => {}
		}
	}
}

/// What the target's foreign keys ask of this door.
#[derive(Clone, Default)]
struct Ties {
	schema: String,
	tables: Vec<String>,
	/// The keys that change rows by themselves, as they were found.
	keys: Vec<ForeignKey>,
	/// The copied tables any key points to.
	referenced: BTreeSet<String>,
}

impl Ties {
	/// Whether the target changes more rows with this one.
	fn passes_on(&self, e: &Event) -> bool {
		matches!(e.op, Op::Update | Op::Delete) && self.keys.iter().any(|k| k.parent == e.table)
	}
}

/// The foreign keys of the project's schema.
async fn keys_in(client: &Client, schema: &str) -> Result<Vec<ForeignKey>, PlaceError> {
	let of: [&(dyn ToSql + Sync); 1] = [&schema];
	let asked = client.query(KEYS_SQL, &of);
	let rows = tokio::time::timeout(ANSWER_WITHIN, asked)
		.await
		.map_err(|_| PlaceError::Lost("the target did not answer in 30 seconds".to_string()))?
		.map_err(|e| lost(&e))?;
	Ok(rows
		.iter()
		.map(|row| {
			let (delete, update): (String, String) = (row.get(3), row.get(4));
			let (own, theirs): (Vec<String>, Vec<String>) = (row.get(5), row.get(6));
			ForeignKey {
				name: row.get(0),
				child: row.get(1),
				parent: row.get(2),
				columns: own.into_iter().zip(theirs).collect(),
				on_delete: Rule::of(&delete),
				on_update: Rule::of(&update),
			}
		})
		.collect())
}

impl Door {
	/// The source's foreign keys (`source`) against the target's, and what follows from them.
	pub async fn tie(
		&mut self,
		database: &str,
		tables: &[String],
		source: &[ForeignKey],
		copying: bool,
	) -> Result<Foreign, PlaceError> {
		let schema = self.schema(database);
		let there = keys_in(&self.client, &schema).await?;
		let known = foreign::check(tables, source, &there, &schema, copying)
			.map_err(PlaceError::Stopped)?;
		self.ties = Ties {
			schema,
			tables: tables.to_vec(),
			keys: known.keys.clone(),
			referenced: there
				.into_iter()
				.map(|k| k.parent)
				.filter(|p| tables.contains(p))
				.collect(),
		};
		Ok(known)
	}

	/// The place as this door last heard it, without asking.
	pub fn last(&self) -> Option<Value> {
		self.at.position.clone()
	}

	/// This door in the place of one that broke.
	pub fn follows(&mut self, broken: &Door) {
		self.ties = broken.ties.clone();
	}

	/// The target's schema for a source's database.
	pub fn schema(&self, database: &str) -> String {
		self.schema_map
			.get(database)
			.cloned()
			.unwrap_or_else(|| database.to_string())
	}

	/// Which of these tables, by their full names, have rows.
	async fn filled(&self, tables: &[(String, String)]) -> Result<Vec<String>, PlaceError> {
		let mut out = Vec::new();
		for (table, whole) in tables {
			let sql = format!("select exists (select from {whole})");
			let row = self
				.client
				.query_one(&sql, &[])
				.await
				.map_err(|e| lost(&e))?;
			if row.get(0) {
				out.push(table.clone());
			}
		}
		Ok(out)
	}

	/// The start of a first copy whose tables foreign keys tie to each other, in one transaction: `new` are found empty,
	/// `again` are emptied, and the place says whose they are. The one place where this program removes rows it was not told to by
	/// MySQL, so what may be emptied is read there: the saved place's own tables, while it says their copy is not done.
	/// Never `cascade`: Postgres refuses when a table not named here points to one of them.
	/// `added`: these tables join a copy that runs, whatever ties them.
	pub async fn claim(
		&mut self,
		database: &str,
		body: &SourceEvents,
		new: &[String],
		again: &[String],
		added: bool,
	) -> Result<(), PlaceError> {
		self.usable()?;
		let schema = self.schema(database);
		let whole = |tables: &[String]| -> Vec<(String, String)> {
			let name = |t: &String| format!("{}.{}", quote_ident(&schema), quote_ident(t));
			tables.iter().map(|t| (t.clone(), name(t))).collect()
		};
		let joined = |tables: &[(String, String)]| {
			let names: Vec<&str> = tables.iter().map(|(_, whole)| whole.as_str()).collect();
			names.join(", ")
		};
		let (new, again) = (whole(new), whole(again));
		self.client
			.batch_execute(BEGIN_SQL)
			.await
			.map_err(|e| lost(&e))?;
		let saved: Option<Value> = self
			.client
			.query_opt(
				"select position from pheme.place where source = $1 and epoch = $2 for update",
				&[&self.source, &self.epoch],
			)
			.await
			.map_err(|e| lost(&e))?
			.ok_or_else(|| displaced(&self.source))?
			.get(0);
		if !new.is_empty() {
			// Nobody writes to them between the look and the note.
			self.client
				.batch_execute(&format!(
					"lock table {} in share row exclusive mode",
					joined(&new)
				))
				.await
				.map_err(|e| lost(&e))?;
			let names: Vec<&String> = new.iter().map(|(t, _)| t).collect();
			let other = self
				.client
				.query_opt(
					"select source from pheme.place where source <> $1 and position -> 'route' ->> 'schema' = $2 \
					 and (position -> 'tied' ?| $3::text[] or $4 and position -> 'tables' ?| $3::text[]) limit 1",
					&[&self.source, &schema, &names, &added],
				)
				.await
				.map_err(|e| lost(&e))?;
			if let Some(other) = other {
				let other: String = other.get(0);
				return Err(PlaceError::Stopped(format!(
					"the source {other} copies into these tables already. One source writes a table; take them out of one of the two"
				)));
			}
			let filled = self.filled(&new).await?;
			if !filled.is_empty() && added {
				return Err(PlaceError::Stopped(format!(
					"{} already {} rows in the project, and a table that is added to a running copy has to be empty: which of those rows MySQL still has is not known. \
					 Nothing was changed, and the other tables go on. Empty it there, and start this program again",
					filled.join(", "),
					if filled.len() == 1 { "has" } else { "have" }
				)));
			}
			if !filled.is_empty() {
				return Err(PlaceError::Stopped(format!(
					"{} already {} rows in the project. Foreign keys tie it to other tables of this copy, and such tables have to be empty before their first copy. Nothing was changed. Empty them there if their rows may go, and start this program again",
					filled.join(", "),
					if filled.len() == 1 { "has" } else { "have" }
				)));
			}
		}
		if !self.filled(&again).await?.is_empty() {
			if !ours(saved.as_ref(), &again) {
				return Err(PlaceError::Stopped(
					"the saved place does not say that these tables' first copy is unfinished, so they are not emptied. Tell SnoutData"
						.to_string(),
				));
			}
			self.client
				.batch_execute(&format!("truncate {}", joined(&again)))
				.await
				.map_err(|e| match e.code() {
					Some(&SqlState::FEATURE_NOT_SUPPORTED | &SqlState::INSUFFICIENT_PRIVILEGE) => {
						let names: Vec<&str> = again.iter().map(|(t, _)| t.as_str()).collect();
						PlaceError::Stopped(format!(
							"the first copy of {} did not end and has to start over, and Postgres does not let this program empty them ({}). Empty them in the project, and start this program again",
							names.join(", "),
							said(&e)
						))
					}
					_ => lost(&e),
				})?;
		}
		let moved = self
			.client
			.execute(
				MOVE_SQL,
				&[
					&self.source,
					&self.epoch,
					&body.position,
					&body.lsn,
					&LEASE_SECS,
				],
			)
			.await
			.map_err(|e| lost(&e))?;
		if moved != 1 {
			return Err(displaced(&self.source));
		}
		dies_at("checked");
		self.client
			.batch_execute("COMMIT")
			.await
			.map_err(|e| lost(&e))?;
		dies_at("claimed");
		self.at = SourcePosition {
			position: Some(body.position.clone()),
			lsn: Some(body.lsn.clone()),
		};
		self.broken = false;
		Ok(())
	}

	/// The place the target has. Also how the holder says it is still there.
	pub async fn position(&mut self) -> Result<SourcePosition, PlaceError> {
		if self.large.is_some() {
			// The hold is renewed beside it; this keeps the open transaction from being taken for a forgotten one.
			let asked = self.client.simple_query("select 1");
			tokio::time::timeout(ANSWER_WITHIN, asked)
				.await
				.map_err(|_| {
					PlaceError::Lost("the target did not answer in 30 seconds".to_string())
				})?
				.map_err(|e| lost(&e))?;
			return Ok(self.at.clone());
		}
		self.usable()?;
		let who: [&(dyn ToSql + Sync); 3] = [&self.source, &self.epoch, &LEASE_SECS];
		let asked = self.client.query_opt(
			"update pheme.place set held_until = clock_timestamp() + make_interval(secs => $3) \
			 where source = $1 and epoch = $2 returning position, lsn",
			&who,
		);
		let row = tokio::time::timeout(ANSWER_WITHIN, asked)
			.await
			.map_err(|_| PlaceError::Lost("the target did not answer in 30 seconds".to_string()))?
			.map_err(|e| lost(&e))?
			.ok_or_else(|| displaced(&self.source))?;
		self.at = SourcePosition {
			position: row.get(0),
			lsn: row.get(1),
		};
		self.broken = false;
		Ok(self.at.clone())
	}

	/// These changes and the place after them, in one transaction.
	pub async fn apply(&mut self, body: &SourceEvents) -> Result<(), PlaceError> {
		self.usable()?;
		self.forward(body)?;
		self.client
			.batch_execute(BEGIN_SQL)
			.await
			.map_err(|e| lost(&e))?;
		self.write(&body.events, Some(body)).await?;
		if body.events.iter().any(|e| self.ties.passes_on(e)) {
			self.keys_as_they_were().await?;
		}
		self.commit(body).await
	}

	/// The start of a source's transaction that is too large to hold: its changes follow with `more`, and `end` commits them
	/// with the place. The answer is how often one was begun from this place.
	pub async fn begin_large(&mut self) -> Result<i32, PlaceError> {
		self.usable()?;
		self.client
			.batch_execute(BEGIN_SQL)
			.await
			.map_err(|e| lost(&e))?;
		let own: i32 = self
			.client
			.query_one("select pg_backend_pid()", &[])
			.await
			.map_err(|e| lost(&e))?
			.get(0);
		let beside = self.target.beside().await?;
		// Counted in the place itself: a program that was killed has forgotten it. The next place has no count.
		let who: [&(dyn ToSql + Sync); 3] = [&self.source, &self.epoch, &LEASE_SECS];
		let counted = beside.query_opt(
			"update pheme.place set position = jsonb_set(position, '{begun}', to_jsonb(coalesce((position ->> 'begun')::int, 0) + 1)), \
			 held_until = clock_timestamp() + make_interval(secs => $3) where source = $1 and epoch = $2 returning (position ->> 'begun')::int",
			&who,
		);
		let begun: i32 = tokio::time::timeout(ANSWER_WITHIN, counted)
			.await
			.map_err(|_| PlaceError::Lost("the target did not answer in 30 seconds".to_string()))?
			.map_err(|e| lost(&e))?
			.ok_or_else(|| displaced(&self.source))?
			.get::<_, Option<i32>>(0)
			.unwrap_or(1);
		let changes = Arc::new(AtomicU64::new(0));
		let taken = Arc::new(AtomicBool::new(false));
		let renews = tokio::spawn(renew(
			self.target.clone(),
			beside,
			self.epoch,
			(own, begun),
			changes.clone(),
			taken.clone(),
		));
		self.large = Some(Large {
			changes,
			taken,
			renews,
			passed_on: false,
		});
		Ok(begun)
	}

	pub fn in_large(&self) -> bool {
		self.large.is_some()
	}

	/// More changes of the large transaction, in its order.
	pub async fn more(&mut self, events: &[Event]) -> Result<(), PlaceError> {
		let passed_on = events.iter().any(|e| self.ties.passes_on(e));
		let Some(large) = &mut self.large else {
			return Err(PlaceError::Lost("no large transaction is open".to_string()));
		};
		if large.taken.load(Ordering::Relaxed) {
			return Err(displaced(&self.source));
		}
		large.passed_on |= passed_on;
		self.write(events, None).await?;
		if let Some(large) = &self.large {
			large
				.changes
				.fetch_add(events.len() as u64, Ordering::Relaxed);
		}
		Ok(())
	}

	/// The large transaction's end: the place moves with it, if it is still this door's.
	pub async fn end(&mut self, body: &SourceEvents) -> Result<(), PlaceError> {
		self.more(&body.events).await?;
		self.forward(body)?;
		let Some(mut large) = self.large.take() else {
			return Err(PlaceError::Lost("no large transaction is open".to_string()));
		};
		if large.passed_on {
			self.keys_as_they_were().await?;
		}
		// It ends first: its renewal and the move are of the same row.
		large.renews.abort();
		let _ = (&mut large.renews).await;
		dies_at("large");
		self.write(&[], Some(body)).await?;
		self.commit(body).await?;
		dies_at("large done");
		Ok(())
	}

	/// The place only goes forward.
	fn forward(&self, body: &SourceEvents) -> Result<(), PlaceError> {
		if self.at.lsn.as_ref().is_some_and(|at| body.lsn < *at) {
			// Read again, the place says the same: another try would end here too.
			return Err(PlaceError::Stopped(format!(
				"the source went back: it sent {} when the project already had {}, so nothing was written. This is a fault of Pheme's, not of \
				 your data. Tell SnoutData",
				body.lsn,
				self.at.lsn.as_deref().unwrap_or("")
			)));
		}
		Ok(())
	}

	/// Changes into the open transaction, and with `place` the move to it before them: its row is locked, and found to
	/// be ours, before any other row is written. Only a part of them is ever made into statements at once.
	async fn write(
		&mut self,
		events: &[Event],
		mut place: Option<&SourceEvents>,
	) -> Result<(), PlaceError> {
		let mut rest = events;
		while !rest.is_empty() || place.is_some() {
			let mut bytes = 0;
			let fit = rest
				.iter()
				.take(PIPELINE)
				.take_while(|e| {
					let first = bytes == 0;
					bytes += e.weight();
					first || bytes <= PIPELINE_BYTES
				})
				.count();
			let (part, after) = rest.split_at(fit);
			rest = after;
			let mut made: Vec<(&Event, String, Option<Taken<'_>>)> = Vec::with_capacity(part.len());
			for e in part {
				let referenced = self.ties.referenced.contains(&e.table);
				let of_it = statements_of(&target_table(&self.schema_map, e), e, referenced)
					.map_err(|r| PlaceError::Lost(r.text))?;
				made.extend(of_it.into_iter().map(|(sql, row)| (e, sql, row)));
			}
			// Each statement prepared once a connection: after that a transaction is three trips to the target, and one
			// more for every further part (this program may be far from it).
			if self.prepared.len() >= PREPARED_MOST {
				self.prepared.clear();
			}
			for sql in std::iter::once(MOVE_SQL).chain(made.iter().map(|(_, sql, _)| sql.as_str()))
			{
				if !self.prepared.contains_key(sql) {
					let ready = self.client.prepare(sql).await.map_err(|e| lost(&e))?;
					self.prepared.insert(sql.to_string(), ready);
				}
			}
			let moves = place.take();
			let to: Option<[&(dyn ToSql + Sync); 5]> = moves.map(|body| {
				[
					&self.source as &(dyn ToSql + Sync),
					&self.epoch,
					&body.position,
					&body.lsn,
					&LEASE_SECS,
				]
			});
			let params: Vec<Vec<&(dyn ToSql + Sync)>> = made
				.iter()
				.map(|(_, _, row)| row.iter().map(|r| r as &(dyn ToSql + Sync)).collect())
				.collect();
			let mut calls: Vec<Call<'_, Result<u64, tokio_postgres::Error>>> =
				Vec::with_capacity(made.len() + 1);
			if let Some(to) = &to {
				calls.push(Box::pin(self.client.execute(&self.prepared[MOVE_SQL], to)));
			}
			for ((_, sql, _), params) in made.iter().zip(&params) {
				calls.push(Box::pin(self.client.execute(&self.prepared[sql], params)));
			}
			let answers = in_order(calls).await;
			for (i, answer) in answers.into_iter().enumerate() {
				let of = if to.is_some() {
					i.checked_sub(1)
				} else {
					Some(i)
				};
				match (of, answer) {
					(None, Ok(1)) | (Some(_), Ok(_)) => {}
					(None, Ok(_)) => return Err(displaced(&self.source)),
					(None, Err(e)) => return Err(lost(&e)),
					(Some(i), Err(e)) => return Err(self.refused(made[i].0, &e)),
				}
			}
		}
		Ok(())
	}

	/// Asked after the rows were changed: from then on their tables' keys cannot be altered before the commit.
	async fn keys_as_they_were(&self) -> Result<(), PlaceError> {
		let mut now = keys_in(&self.client, &self.ties.schema).await?;
		now.retain(|k| {
			k.acts() && self.ties.tables.contains(&k.child) && self.ties.tables.contains(&k.parent)
		});
		if same_keys(&now, &self.ties.keys) {
			return Ok(());
		}
		Err(PlaceError::Stopped(
			"the foreign keys between the project's tables are not the ones this copy began with, so they would not make the changes MySQL makes. Nothing more was written. Make them as they were, and start this program again"
				.to_string(),
		))
	}

	/// `COMMIT` of a transaction that failed is answered `ROLLBACK`, and as a success: every answer was read before.
	async fn commit(&mut self, body: &SourceEvents) -> Result<(), PlaceError> {
		self.client
			.batch_execute("COMMIT")
			.await
			.map_err(|e| lost(&e))?;
		self.at = SourcePosition {
			position: Some(body.position.clone()),
			lsn: Some(body.lsn.clone()),
		};
		self.broken = false;
		Ok(())
	}

	/// The target's words for a row it would not take, or what its table lacks.
	fn refused(&self, event: &Event, e: &tokio_postgres::Error) -> PlaceError {
		let schema = self.schema_map.get(&event.schema).unwrap_or(&event.schema);
		let table = format!("{schema}.{}", event.table);
		let column = e.as_db_error().and_then(|db| db.column());
		let sqlstate = e.code().map_or("", SqlState::code);
		if event.op == Op::Truncate && e.code() == Some(&SqlState::FEATURE_NOT_SUPPORTED) {
			return PlaceError::Stopped(format!(
				"{table} was emptied in MySQL (TRUNCATE) while other tables' foreign keys point to it, which Postgres does not allow ({}). The copy cannot go on from here: {PLACE_COPY_AGAIN}",
				said(e)
			));
		}
		PlaceError::Lost(
			target_lacks(&table, event, sqlstate, column)
				.unwrap_or_else(|| format!("writing a row of {table}: {}", said(e))),
		)
	}

	/// Until a call is done, the door is of no more use.
	fn usable(&mut self) -> Result<(), PlaceError> {
		if std::mem::replace(&mut self.broken, true) {
			return Err(PlaceError::Lost(
				"the target's connection broke".to_string(),
			));
		}
		Ok(())
	}
}

/// Whether a source's place says that its first copy is not done.
pub fn is_copying(saved: &Value) -> bool {
	saved.get("copying") == Some(&Value::Bool(true))
}

/// Whether a saved place says that every one of these tables is of its own first copy, and that this copy is not done.
fn ours(saved: Option<&Value>, tables: &[(String, String)]) -> bool {
	let Some(saved) = saved else {
		return false;
	};
	let tied = saved.get("tied").and_then(Value::as_array);
	is_copying(saved)
		&& tied.is_some_and(|tied| tables.iter().all(|(t, _)| tied.iter().any(|x| x == t)))
}

/// A kill at a chosen point, for the tests: a debug build's alone.
#[cfg(debug_assertions)]
pub fn dies_at(point: &str) {
	if std::env::var("PHEME_TEST_DIE").is_ok_and(|at| at == point) {
		eprintln!("killed at: {point}");
		std::process::abort();
	}
}

#[cfg(not(debug_assertions))]
pub fn dies_at(_point: &str) {}

pub type Call<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Calls sent one behind the other without waiting, answered in the same order. Each is sent when it is first
/// polled, so all are polled once, first to last, before any is waited for; then each in its turn.
pub async fn in_order<'a, T>(mut calls: Vec<Call<'a, T>>) -> Vec<T> {
	let mut early: Vec<Option<T>> = Vec::with_capacity(calls.len());
	std::future::poll_fn(|cx| {
		for call in &mut calls {
			early.push(match call.as_mut().poll(cx) {
				Poll::Ready(said) => Some(said),
				Poll::Pending => None,
			});
		}
		Poll::Ready(())
	})
	.await;
	let mut answers = Vec::with_capacity(calls.len());
	for (call, early) in calls.into_iter().zip(early) {
		answers.push(match early {
			Some(said) => said,
			None => call.await,
		});
	}
	answers
}

fn displaced(source: &str) -> PlaceError {
	PlaceError::Displaced(format!(
		"another program has taken over the source {source} in this database, so this one stops"
	))
}

mod join;
pub mod look;

#[cfg(test)]
mod tests;
