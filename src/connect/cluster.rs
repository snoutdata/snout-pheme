//! The cluster destination: a Postgres connection to
//! `target_url` through the router, with the secret's login. Each source transaction (the same node
//! and LSN) is applied in one transaction: `insert … on conflict (key) do update` for `insert`,
//! `update` and `read`, `delete … where key` for `delete` and for the old key of an update that changed
//! it, `truncate` for `truncate` and for `copy_start` (the table's rows follow). Idempotent by key, so a repeat ends right.
//!
//! Values travel as the event's JSON and Postgres turns them into the target's types itself
//! (`json_populate_record`), so this file knows no type.
//!
//! The target's host is resolved and checked at each connection (`address.rs`), as every customer
//! destination's, and the connection goes to the address checked (`hostaddr`), the name kept for TLS.
//! The default target, the project's own `<ref>.db.snoutdata.com`, is the router's public address, so
//! it needs no exception.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};
use tokio_postgres::{Client, Statement};

use crate::api_types::ConnectorSpec;
use crate::connect::address;
use crate::connect::api::CoreClient;
use crate::connect::deliver::{Cause, Destination, Progress, Refusal};
use crate::connect::order::{empties, key_changed};
use crate::connect::place::{Call, PREPARED_MOST, in_order};
use crate::connect::steps::Steps;
use crate::connect::{parse, quote_ident};
use crate::event::{Event, Op, Source};
use crate::lease::HOLDS;
use crate::positions::quote_literal;
use crate::turns::Turns;

#[derive(Debug, Deserialize)]
struct Settings {
	target_url_public: String,
	/// Source schema to target schema; a schema not listed keeps its name.
	#[serde(default)]
	schema_map: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Secret {
	username: String,
	password: String,
}

pub struct Cluster {
	/// One host and no `hostaddr`: the address is added at each connection.
	config: tokio_postgres::Config,
	host: String,
	port: u16,
	/// For messages: the URL without its query (`address::shown`).
	target: String,
	schema_map: BTreeMap<String, String>,
	client: Option<Client>,
	core: CoreClient,
	id: String,
	/// The target's clock, read before the core last said that the batch is this connector's, and when that was here.
	clock: Option<(String, Instant)>,
	/// The connection's own task: its buffers are gone when it has ended.
	connection: Option<tokio::task::JoinHandle<()>>,
	/// Statements kept ready on this connection.
	prepared: HashMap<String, Statement>,
	progress: Progress,
}

impl Cluster {
	pub fn new(spec: &ConnectorSpec, core: CoreClient) -> Result<Cluster, String> {
		let settings: Settings = parse("cluster settings", &spec.settings)?;
		let secret: Secret = parse("cluster secret", &spec.secret)?;
		let mut config: tokio_postgres::Config = settings
			.target_url_public
			.parse()
			.map_err(|e| format!("cluster target_url_public: {e}"))?;
		let host = match config.get_hosts() {
			[tokio_postgres::config::Host::Tcp(host)] => host.clone(),
			_ => return Err("cluster target_url_public: one host by name or address".to_string()),
		};
		if !config.get_hostaddrs().is_empty() {
			return Err("cluster target_url_public: no hostaddr".to_string());
		}
		let port = match config.get_ports() {
			[] => 5432,
			[port] => *port,
			_ => return Err("cluster target_url_public: one port".to_string()),
		};
		config
			.user(&secret.username)
			.password(&secret.password)
			.application_name("snout-pheme");
		Ok(Cluster {
			core,
			id: spec.id.clone(),
			clock: None,
			config,
			host,
			port,
			target: address::shown(&settings.target_url_public),
			schema_map: settings.schema_map,
			client: None,
			connection: None,
			prepared: HashMap::new(),
			progress: Progress::default(),
		})
	}

	async fn client(&mut self) -> Result<&mut Client, Refusal> {
		if self.client.as_ref().is_none_or(Client::is_closed) {
			let (client, connection) = dialed(&self.config, &self.host, self.port)
				.await
				.map_err(|e| Refusal::outage(format!("connecting to {}: {e}", self.target)))?;
			self.client = Some(client);
			self.connection = Some(connection);
			self.prepared.clear();
		}
		self.client
			.as_mut()
			.ok_or_else(|| Refusal::outage("no connection".to_string()))
	}

	/// From when, by the target's clock, the time runs in which this may be committed. Past a third of it the clock is read
	/// again, and the core asked again.
	async fn until(&mut self, batch_id: &str) -> Result<Until, Refusal> {
		// To see the fault that this is for.
		if cfg!(debug_assertions) && std::env::var_os("PHEME_TEST_NO_LEASE").is_some() {
			return Ok(Until("infinity".into()));
		}
		let old = |clock: &(String, Instant)| clock.1.elapsed() > HOLDS / 3;
		if self.clock.as_ref().is_none_or(old) {
			self.clock = None;
			let read = Instant::now();
			let row = self
				.client()
				.await?
				.query_one("select clock_timestamp()::text", &[])
				.await;
			let row = row.map_err(|e| {
				self.client = None;
				Refusal::outage(format!("reading the target's clock: {}", said(&e)))
			})?;
			match self.core.still(&self.id, batch_id).await {
				Ok(()) => self.clock = Some((row.get(0), read)),
				Err(e) => {
					return Err(Refusal::outage(format!(
						"asking whether the batch is still to be written: {e}"
					)));
				}
			}
		}
		let clock = self.clock.as_ref().map(|c| c.0.clone());
		Ok(Until(clock.unwrap_or_default()))
	}

	/// Whether the target took all of these in one transaction.
	async fn together(&mut self, batch_id: &str, events: &[Event]) -> Result<bool, Refusal> {
		let mut made: Vec<Written<'_>> = Vec::new();
		for e in events {
			// One by one, the refused one is known.
			let Ok(some) = statements(&self.table(e), e) else {
				return Ok(false);
			};
			made.extend(some);
		}
		let bytes = events.iter().map(Event::weight).sum();
		self.progress.steps.within(Turns::time(bytes));
		self.client().await?;
		let until = self.until(batch_id).await?;
		held_for_a_test(&made).await;
		let Some(client) = &self.client else {
			return Ok(false);
		};
		match apply_together(client, bytes, &mut self.prepared, &made, &until).await {
			Ok(()) => Ok(true),
			Err(e) => {
				tracing::info!(target = %self.target, error = %said(&e), "the batch was not taken as one; its transactions go one by one");
				self.client = None;
				Ok(false)
			}
		}
	}

	/// For a message: as a person writes it.
	fn shown_table(&self, e: &Event) -> String {
		let schema = self.schema_map.get(&e.schema).unwrap_or(&e.schema);
		format!("{schema}.{}", e.table)
	}

	fn table(&self, e: &Event) -> String {
		target_table(&self.schema_map, e)
	}
}

/// A connection to the target: its host resolved and checked now, the connection to the address
/// checked, the certificate verified for the name.
pub async fn dial(
	config: &tokio_postgres::Config,
	host: &str,
	port: u16,
) -> Result<Client, String> {
	Ok(dialed(config, host, port).await?.0)
}

/// The same, with the task that carries the connection.
async fn dialed(
	config: &tokio_postgres::Config,
	host: &str,
	port: u16,
) -> Result<(Client, tokio::task::JoinHandle<()>), String> {
	#[cfg_attr(not(debug_assertions), allow(unused_mut))]
	let mut roots = rustls::RootCertStore {
		roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
	};
	// The local test's router has a certificate from an authority made there. Debug builds only: the image is a
	// release build, where this does not exist.
	#[cfg(debug_assertions)]
	if let Some(pem) = std::env::var_os("PHEME_TEST_TARGET_CA") {
		use rustls::pki_types::{CertificateDer, pem::PemObject};
		for cert in CertificateDer::pem_file_iter(pem).map_err(|e| e.to_string())? {
			roots
				.add(cert.map_err(|e| e.to_string())?)
				.map_err(|e| e.to_string())?;
		}
	}
	let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
		rustls::crypto::ring::default_provider(),
	))
	.with_safe_default_protocol_versions()
	.map_err(|e| e.to_string())?
	.with_root_certificates(roots)
	.with_no_client_auth();
	let addr = address::resolve(host, port).await?;
	let mut config = config.clone();
	config.hostaddr(addr.ip());
	let (client, connection) = config
		.connect(tokio_postgres_rustls::MakeRustlsConnect::new(tls))
		.await
		.map_err(|e| said(&e))?;
	let connection = tokio::spawn(async move {
		if let Err(e) = connection.await {
			tracing::warn!(error = %e, "the target's connection ended");
		}
	});
	Ok((client, connection))
}

impl Destination for Cluster {
	fn steps(&self) -> Steps {
		self.progress.steps.clone()
	}

	fn given_up(&mut self) {
		self.client = None;
	}

	/// A connection keeps buffers as large as the most it has carried, until its task has ended. One whose target does not
	/// answer would still try to send them: it is ended.
	async fn let_go(&mut self) {
		self.client = None;
		if let Some(mut connection) = self.connection.take()
			&& tokio::time::timeout(CLOSES, &mut connection).await.is_err()
		{
			connection.abort();
			let _ = connection.await;
		}
	}

	async fn deliver(&mut self, batch_id: &str, events: &[Event]) -> Result<(), Refusal> {
		self.progress.begin(batch_id);
		let pending = self.progress.pending(events);
		let pending: Cow<'_, [Event]> = if pending.len() == events.len() {
			Cow::Borrowed(events)
		} else {
			pending.into_iter().cloned().collect()
		};
		// The whole batch as one transaction, its statements sent without waiting for each: few trips, however far the target
		// is. When it is refused, nothing of it is there, and its transactions go one by one, so the refused one is known.
		if !pending.is_empty() && self.together(batch_id, &pending).await? {
			for e in pending.iter() {
				self.progress.mark(&e.id);
			}
			return Ok(());
		}
		for transaction in transactions(&pending) {
			let mut made: Vec<Written<'_>> = Vec::new();
			// Whose statement each one is.
			let mut of: Vec<&Event> = Vec::new();
			let ids = || transaction.iter().map(|e| e.id.clone()).collect::<Vec<_>>();
			for e in transaction {
				let some = statements(&self.table(e), e).map_err(|refusal| Refusal {
					events: ids(),
					..refusal
				})?;
				made.extend(some);
				of.resize(made.len(), e);
			}
			let bytes = transaction.iter().map(Event::weight).sum();
			self.progress.steps.within(Turns::time(bytes));
			let until = self.until(batch_id).await?;
			let client = self.client().await?;
			let result = apply(client, bytes, &made, &until).await;
			if let Err((at, e)) = result {
				self.client = None;
				self.clock = None;
				if at.is_none() && e.code() == Some(&SqlState::DIVISION_BY_ZERO) {
					return Err(Refusal::outage(format!(
						"writing a transaction took longer than the {} s it has",
						HOLDS.as_secs()
					)));
				}
				if let Some(event) = at.and_then(|i| of.get(i))
					&& let Some(text) = target_lacks(
						&self.shown_table(event),
						event,
						e.code().map_or("", SqlState::code),
						e.as_db_error().and_then(|db| db.column()),
					) {
					return Err(Refusal::outage(text));
				}
				let first = transaction.first().map(|e| e.id.as_str()).unwrap_or("");
				let refused = at
					.and_then(|i| of.get(i))
					.map(|e| format!(", refused at {} of {}", e.id, self.shown_table(e)))
					.unwrap_or_default();
				return Err(Refusal {
					text: format!("applying the transaction of {first}{refused}: {}", said(&e)),
					cause: cause(e.code().map(SqlState::code)),
					events: ids(),
				});
			}
			for e in transaction {
				self.progress.mark(&e.id);
			}
		}
		Ok(())
	}
}

/// How long a connection has to end by itself.
const CLOSES: Duration = Duration::from_secs(1);

/// The target's name for an event's table.
pub fn target_table(schema_map: &BTreeMap<String, String>, e: &Event) -> String {
	let schema = schema_map.get(&e.schema).unwrap_or(&e.schema);
	format!("{}.{}", quote_ident(schema), quote_ident(&e.table))
}

/// The database's own words, where the driver's say only "db error".
pub fn said(e: &tokio_postgres::Error) -> String {
	if let Some(db) = e.as_db_error() {
		return db.to_string();
	}
	// What is behind it: "error performing TLS handshake" alone does not say which certificate was wrong.
	let mut text = e.to_string();
	let mut cause = std::error::Error::source(e);
	while let Some(c) = cause {
		let more = c.to_string();
		if !text.contains(&more) {
			text.push_str(": ");
			text.push_str(&more);
		}
		cause = c.source();
	}
	text
}

/// What an SQLSTATE is about: a value the target's types or constraints will not take (classes 22 and
/// 23) is about the row; a missing table, a login, a connection are the target's own state.
fn cause(sqlstate: Option<&str>) -> Cause {
	match sqlstate.and_then(|s| s.get(..2)) {
		Some("22" | "23") => Cause::Event,
		_ => Cause::Outage,
	}
}

/// What the target table needs before it can take the event, where the target's words do not say what to
/// do about it: the table is changed, not the row, so nothing is set aside for it.
pub fn target_lacks(
	table: &str,
	e: &Event,
	sqlstate: &str,
	column: Option<&str>,
) -> Option<String> {
	match sqlstate {
		// No unique index for the `on conflict`.
		"42P10" => Some(format!(
			"{table} needs a primary key or a unique key on ({}), the columns that tell its rows apart at the source. Add it there; its changes wait until then",
			e.key.keys().cloned().collect::<Vec<_>>().join(", ")
		)),
		// An outside source's NULL: MySQL's own, or a zero date read as one.
		"23502" if e.source == Source::Outside => Some(format!(
			"{table}.{} is NOT NULL, and a row from the source has no value for it (NULL there, or a zero date read as NULL). Let the column be NULL here; its changes wait until then",
			column.unwrap_or("(a column)")
		)),
		_ => None,
	}
}

/// The row a statement takes as `$1` (json): the event's own where it can be, since it may be of many megabytes.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Taken<'e>(Cow<'e, Map<String, Value>>);

/// A statement and the row it takes.
pub type Written<'e> = (String, Option<Taken<'e>>);

impl ToSql for Taken<'_> {
	fn to_sql(
		&self,
		ty: &Type,
		out: &mut bytes::BytesMut,
	) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
		// Its size at once: a buffer that grows holds the old one beside the new.
		out.reserve(crate::event::json_len(&*self.0)? + 16);
		tokio_postgres::types::Json(&*self.0).to_sql(ty, out)
	}

	fn accepts(ty: &Type) -> bool {
		<tokio_postgres::types::Json<&Map<String, Value>> as ToSql>::accepts(ty)
	}

	to_sql_checked!();
}

/// How a transaction of about this many bytes begins. A connector that is killed while its network is away leaves its
/// transaction open at the target, which holds the rows' locks and is not told: the next connector would wait behind it
/// for as long as the target keeps a dead connection (two hours, as systems come). So the target ends it after a minute of
/// silence, and a second more for every 125 KB: one that is alive and slow, in the middle of a large row, stays. Where the
/// target's system notices a dead connection itself, it is sooner.
fn begin_sql(bytes: usize) -> String {
	format!(
		"START TRANSACTION; set local tcp_keepalives_idle = 10; set local tcp_keepalives_interval = 10; \
		 set local tcp_keepalives_count = 3; set local idle_in_transaction_session_timeout = '{}s'",
		60 + bytes / 125_000
	)
}

/// All of the statements or none; an error has the place of the statement it is of, if it is one's.
async fn apply(
	client: &Client,
	bytes: usize,
	statements: &[Written<'_>],
	until: &Until,
) -> Result<(), (Option<usize>, tokio_postgres::Error)> {
	client
		.batch_execute(&begin_sql(bytes))
		.await
		.map_err(|e| (None, e))?;
	for (i, (sql, row)) in statements.iter().enumerate() {
		match row {
			Some(row) => client.execute(sql.as_str(), &[row]).await,
			None => client.execute(sql.as_str(), &[]).await,
		}
		.map_err(|e| (Some(i), e))?;
	}
	// Every answer was read before: a transaction that failed does not get here.
	commit(client, until).await.map_err(|e| (None, e))
}

async fn apply_together(
	client: &Client,
	bytes: usize,
	prepared: &mut HashMap<String, Statement>,
	statements: &[Written<'_>],
	until: &Until,
) -> Result<(), tokio_postgres::Error> {
	if prepared.len() >= PREPARED_MOST {
		prepared.clear();
	}
	for (sql, _) in statements {
		if !prepared.contains_key(sql) {
			let ready = client.prepare(sql).await?;
			prepared.insert(sql.clone(), ready);
		}
	}
	client.batch_execute(&begin_sql(bytes)).await?;
	let params: Vec<Vec<&(dyn ToSql + Sync)>> = statements
		.iter()
		.map(|(_, row)| row.iter().map(|r| r as &(dyn ToSql + Sync)).collect())
		.collect();
	let mut calls: Vec<Call<'_, Result<u64, tokio_postgres::Error>>> =
		Vec::with_capacity(statements.len());
	for ((sql, _), params) in statements.iter().zip(&params) {
		calls.push(Box::pin(client.execute(&prepared[sql], params)));
	}
	for answer in in_order(calls).await {
		answer?;
	}
	commit(client, until).await
}

/// The target's clock when the batch was this connector's.
struct Until(String);

/// COMMIT, if the target's clock says that it is still time; both leave in one piece, so a process that stands still between
/// them has sent neither or both.
async fn commit(client: &Client, until: &Until) -> Result<(), tokio_postgres::Error> {
	let look = format!(
		"select (1 / (clock_timestamp() < {}::timestamptz + interval '{} s')::int)::text",
		quote_literal(&until.0),
		HOLDS.as_secs()
	);
	let (looked, done) =
		futures_util::future::join(client.simple_query(&look), client.batch_execute("COMMIT"))
			.await;
	// A COMMIT after a refusal is answered well too, and has written nothing.
	looked?;
	done
}

/// The tests stop a connector just before it writes to the table that the file names.
#[cfg(debug_assertions)]
async fn held_for_a_test(made: &[Written<'_>]) {
	let held = || {
		std::env::var_os("PHEME_TEST_HOLD")
			.and_then(|file| std::fs::read_to_string(file).ok())
			.is_some_and(|table| !table.is_empty() && made.iter().any(|m| m.0.contains(&table)))
	};
	while held() {
		tokio::time::sleep(std::time::Duration::from_millis(50)).await;
	}
}

#[cfg(not(debug_assertions))]
async fn held_for_a_test(_: &[Written<'_>]) {}

/// The events cut into source transactions: consecutive runs of the same node and LSN.
pub fn transactions(events: &[Event]) -> Vec<&[Event]> {
	let mut out = Vec::new();
	let mut start = 0;
	for i in 1..=events.len() {
		let ends = i == events.len()
			|| events[i].node != events[start].node
			|| events[i].lsn != events[start].lsn;
		if ends {
			out.push(&events[start..i]);
			start = i;
		}
	}
	out
}

/// The statements for one event, in order: one, and before it, when an update gave the row another
/// key, those that take the row out from under its old one.
pub fn statements<'e>(table: &str, e: &'e Event) -> Result<Vec<Written<'e>>, Refusal> {
	statements_of(table, e, false)
}

/// `referenced`: other tables' foreign keys point to this one, so a row given another key is moved to it. Deleted and
/// written again, it would take the rows that point to it along.
pub fn statements_of<'e>(
	table: &str,
	e: &'e Event,
	referenced: bool,
) -> Result<Vec<Written<'e>>, Refusal> {
	let last = statement(table, e)?;
	let Some(before) = e.before.as_ref().filter(|_| key_changed(e)) else {
		return Ok(vec![last]);
	};
	let old: Map<String, Value> = e
		.key
		.iter()
		.map(|(k, new)| (k.clone(), before.get(k).unwrap_or(new).clone()))
		.collect();
	let mut out = Vec::new();
	// A large value that did not change is not in the event: the row keeps it by being moved. When
	// the new key is there already (a repeat), it has the value.
	if referenced || !e.unchanged.is_empty() {
		let keys: Vec<String> = e.key.keys().map(|k| quote_ident(k)).collect();
		let each = |f: &dyn Fn(&String) -> String, with: &str| {
			keys.iter().map(f).collect::<Vec<_>>().join(with)
		};
		out.push((
			format!(
				"update {table} as t set {} from json_populate_record(null::{table}, $1::json->'new') as n, \
				 json_populate_record(null::{table}, $1::json->'old') as o where {} and not exists \
				 (select from {table} as x where {})",
				each(&|k| format!("{k} = n.{k}"), ", "),
				each(&|k| format!("t.{k} = o.{k}"), " and "),
				each(&|k| format!("x.{k} = n.{k}"), " and "),
			),
			Some(Taken(Cow::Owned(Map::from_iter([
				("new".to_string(), Value::Object(e.key.clone())),
				("old".to_string(), Value::Object(old.clone())),
			])))),
		));
	}
	out.push(delete(table, Cow::Owned(old)));
	out.push(last);
	Ok(out)
}

/// The row with this key goes.
fn delete<'e>(table: &str, key: Cow<'e, Map<String, Value>>) -> Written<'e> {
	let condition: Vec<String> = key
		.keys()
		.map(|k| quote_ident(k))
		.map(|k| format!("t.{k} = r.{k}"))
		.collect();
	let sql = format!(
		"delete from {table} as t using json_populate_record(null::{table}, $1::json) as r where {}",
		condition.join(" and ")
	);
	(sql, Some(Taken(key)))
}

/// The statement for one event, and the row it takes as `$1` (json).
pub fn statement<'e>(table: &str, e: &'e Event) -> Result<Written<'e>, Refusal> {
	if empties(e.op) {
		return Ok((format!("truncate {table}"), None));
	}
	if e.key.is_empty() {
		return Err(Refusal::event(format!(
			"{}.{} has no key; event {} cannot be applied by key",
			e.schema, e.table, e.id
		)));
	}
	let keys: Vec<String> = e.key.keys().map(|k| quote_ident(k)).collect();
	match e.op {
		Op::Insert | Op::Update | Op::Read => {
			let mut row = e.after.as_ref().map(Cow::Borrowed).ok_or_else(|| {
				Refusal::event(format!(
					"event {} has no row (a keys-only connector cannot feed a cluster)",
					e.id
				))
			})?;
			for (k, v) in &e.key {
				if !row.contains_key(k) {
					row.to_mut().insert(k.clone(), v.clone());
				}
			}
			let columns: Vec<String> = row.keys().map(|c| quote_ident(c)).collect();
			let updates: Vec<String> = columns
				.iter()
				.filter(|c| !keys.contains(c))
				.map(|c| format!("{c} = excluded.{c}"))
				.collect();
			let on_conflict = if updates.is_empty() {
				"do nothing".to_string()
			} else {
				format!("do update set {}", updates.join(", "))
			};
			let list = columns.join(", ");
			let sql = format!(
				"insert into {table} ({list}) select {list} from json_populate_record(null::{table}, $1::json) \
				 on conflict ({}) {on_conflict}",
				keys.join(", ")
			);
			Ok((sql, Some(Taken(row))))
		}
		Op::Delete => Ok(delete(table, Cow::Borrowed(&e.key))),
		// Never passed over: what it asks of the target is not known.
		_ => Err(Refusal::outage(format!(
			"event {} is a {:?}, which this connector cannot apply",
			e.id, e.op
		))),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn event(lsn: &str, seq: u32, op: Op) -> Event {
		let mut key = Map::new();
		key.insert("id".into(), 42.into());
		let mut after = key.clone();
		after.insert("total".into(), 9.5.into());
		Event {
			id: format!("home/{lsn}/{seq}"),
			node: "home".into(),
			lsn: lsn.into(),
			seq,
			xid: None,
			commit_time: "2026-12-20T00:00:00.000000Z".into(),
			schema: "public".into(),
			table: "orders".into(),
			op,
			key,
			before: None,
			after: Some(after),
			unchanged: Vec::new(),
			source: Source::Project,
			marker: None,
			more: false,
		}
	}

	#[test]
	fn one_transaction_per_node_and_lsn() {
		let events = vec![
			event("0/1", 0, Op::Insert),
			event("0/1", 1, Op::Update),
			event("0/2", 0, Op::Delete),
		];
		let split = transactions(&events);
		assert_eq!(
			split.iter().map(|t| t.len()).collect::<Vec<_>>(),
			vec![2, 1]
		);
		assert!(transactions(&[]).is_empty());
	}

	/// 20: the row under its old key goes, in the same transaction.
	#[test]
	fn a_key_change_takes_the_old_row_out() {
		let table = r#""public"."orders""#;
		let mut e = event("0/1", 0, Op::Update);
		let mut before = Map::new();
		before.insert("id".into(), 41.into());
		before.insert("total".into(), Value::Null);
		e.before = Some(before);
		let made = statements(table, &e).unwrap_or_default();
		assert_eq!(made.len(), 2);
		assert!(made[0].0.starts_with("delete from \"public\".\"orders\""));
		assert_eq!(
			serde_json::to_value(&made[0].1).unwrap_or_default(),
			serde_json::json!({"id": 41})
		);
		assert!(made[1].0.starts_with("insert into"));
		// The same key: one statement, as before.
		e.before = e.after.clone();
		assert_eq!(statements(table, &e).unwrap_or_default().len(), 1);
		// A large value that did not change is not in the event: the row is moved, not made again.
		let mut before = Map::new();
		before.insert("id".into(), 41.into());
		e.before = Some(before);
		e.unchanged = vec!["note".into()];
		let made = statements(table, &e).unwrap_or_default();
		assert_eq!(made.len(), 3);
		assert!(made[0].0.starts_with("update \"public\".\"orders\""));
	}

	/// A copy's start empties the table, where it stands in its transaction.
	#[test]
	fn a_copys_start_truncates() {
		let mut start = event("0/1", 0, Op::CopyStart);
		start.key = Map::new();
		start.after = None;
		assert_eq!(
			statements("t", &start).unwrap_or_default(),
			vec![("truncate t".to_string(), None)]
		);
		let events = [start, event("0/1", 1, Op::Read)];
		assert_eq!(transactions(&events).len(), 1);
	}

	#[test]
	fn what_a_database_error_is_about() {
		for code in ["22003", "22P02", "23502", "23505"] {
			assert_eq!(cause(Some(code)), Cause::Event, "{code}");
		}
		for code in [
			None,
			Some("08006"),
			Some("42P01"),
			Some("28P01"),
			Some("57P01"),
			Some("40001"),
			Some("53300"),
		] {
			assert_eq!(cause(code), Cause::Outage, "{code:?}");
		}
	}

	#[test]
	fn upsert_and_delete_by_key() {
		let table = r#""public"."orders""#;
		let changed = event("0/1", 0, Op::Update);
		let (sql, row) = statement(table, &changed).unwrap_or_default();
		assert_eq!(
			sql,
			"insert into \"public\".\"orders\" (\"id\", \"total\") select \"id\", \"total\" from \
			 json_populate_record(null::\"public\".\"orders\", $1::json) on conflict (\"id\") do update set \
			 \"total\" = excluded.\"total\""
		);
		assert_eq!(row.map(|r| r.0["total"].clone()), Some(9.5.into()));
		let gone = event("0/1", 1, Op::Delete);
		let (sql, row) = statement(table, &gone).unwrap_or_default();
		assert!(sql.starts_with("delete from \"public\".\"orders\" as t using"));
		assert!(sql.ends_with("where t.\"id\" = r.\"id\""));
		assert_eq!(row.map(|r| r.0.len()), Some(1));
		let (sql, _) = statement(table, &event("0/1", 2, Op::Truncate)).unwrap_or_default();
		assert_eq!(sql, "truncate \"public\".\"orders\"");
		assert_eq!(quote_ident(r#"we"ird"#), r#""we""ird""#);
	}

	#[test]
	fn what_the_target_table_lacks_is_said() {
		let mut e = event("0/1", 0, Op::Insert);
		let key = target_lacks("public.orders", &e, "42P10", None).unwrap_or_default();
		assert!(
			key.starts_with("public.orders needs a primary key or a unique key on (id)"),
			"{key}"
		);
		// A project's own NULL is the row's, as before; an outside source's, the target column's.
		assert_eq!(target_lacks("public.orders", &e, "23502", Some("d")), None);
		e.source = Source::Outside;
		let null = target_lacks("public.orders", &e, "23502", Some("d")).unwrap_or_default();
		assert!(null.starts_with("public.orders.d is NOT NULL"), "{null}");
		assert_eq!(target_lacks("public.orders", &e, "23505", None), None);
	}
}
