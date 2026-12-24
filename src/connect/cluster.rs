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

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{Map, Value};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use crate::api_types::ConnectorSpec;
use crate::connect::address;
use crate::connect::deliver::{Cause, Destination, Progress, Refusal};
use crate::connect::order::{empties, key_changed};
use crate::connect::{parse, quote_ident};
use crate::event::{Event, Op, Source};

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
	progress: Progress,
}

impl Cluster {
	pub fn new(spec: &ConnectorSpec) -> Result<Cluster, String> {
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
			config,
			host,
			port,
			target: address::shown(&settings.target_url_public),
			schema_map: settings.schema_map,
			client: None,
			progress: Progress::default(),
		})
	}

	async fn client(&mut self) -> Result<&mut Client, Refusal> {
		if self.client.as_ref().is_none_or(Client::is_closed) {
			let client = dial(&self.config, &self.host, self.port)
				.await
				.map_err(|e| Refusal::outage(format!("connecting to {}: {e}", self.target)))?;
			self.client = Some(client);
		}
		self.client
			.as_mut()
			.ok_or_else(|| Refusal::outage("no connection".to_string()))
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
	tokio::spawn(async move {
		if let Err(e) = connection.await {
			tracing::warn!(error = %e, "the target's connection ended");
		}
	});
	Ok(client)
}

impl Destination for Cluster {
	async fn deliver(&mut self, batch_id: &str, events: &[Event]) -> Result<(), Refusal> {
		self.progress.begin(batch_id);
		let pending: Vec<Event> = self.progress.pending(events).into_iter().cloned().collect();
		for transaction in transactions(&pending) {
			let mut made: Vec<(String, Option<Value>)> = Vec::new();
			// Whose statement each one is.
			let mut of: Vec<&Event> = Vec::new();
			for e in transaction {
				made.extend(statements(&self.table(e), e)?);
				of.resize(made.len(), e);
			}
			let client = self.client().await?;
			let result = apply(client, &made).await;
			if let Err((at, e)) = result {
				self.client = None;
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
				return Err(Refusal {
					text: format!("applying the transaction of {first}: {}", said(&e)),
					cause: cause(e.code().map(SqlState::code)),
				});
			}
			for e in transaction {
				self.progress.mark(&e.id);
			}
		}
		Ok(())
	}
}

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

/// All of the statements or none; an error has the place of the statement it is of, if it is one's.
async fn apply(
	client: &mut Client,
	statements: &[(String, Option<Value>)],
) -> Result<(), (Option<usize>, tokio_postgres::Error)> {
	let tx = client.transaction().await.map_err(|e| (None, e))?;
	for (i, (sql, row)) in statements.iter().enumerate() {
		match row {
			Some(row) => tx.execute(sql.as_str(), &[row]).await,
			None => tx.execute(sql.as_str(), &[]).await,
		}
		.map_err(|e| (Some(i), e))?;
	}
	tx.commit().await.map_err(|e| (None, e))
}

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
pub fn statements(table: &str, e: &Event) -> Result<Vec<(String, Option<Value>)>, Refusal> {
	statements_of(table, e, false)
}

/// `referenced`: other tables' foreign keys point to this one, so a row given another key is moved to it. Deleted and
/// written again, it would take the rows that point to it along.
pub fn statements_of(
	table: &str,
	e: &Event,
	referenced: bool,
) -> Result<Vec<(String, Option<Value>)>, Refusal> {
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
			Some(serde_json::json!({ "new": e.key, "old": old })),
		));
	}
	let delete = Event {
		op: Op::Delete,
		key: old,
		..e.clone()
	};
	out.push(statement(table, &delete)?);
	out.push(last);
	Ok(out)
}

/// The statement for one event, and the row it takes as `$1` (json).
pub fn statement(table: &str, e: &Event) -> Result<(String, Option<Value>), Refusal> {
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
			let mut row: Map<String, Value> = e.after.clone().ok_or_else(|| {
				Refusal::event(format!(
					"event {} has no row (a keys-only connector cannot feed a cluster)",
					e.id
				))
			})?;
			for (k, v) in &e.key {
				row.entry(k.clone()).or_insert_with(|| v.clone());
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
			Ok((sql, Some(Value::Object(row))))
		}
		Op::Delete => {
			let condition: Vec<String> = keys.iter().map(|k| format!("t.{k} = r.{k}")).collect();
			let sql = format!(
				"delete from {table} as t using json_populate_record(null::{table}, $1::json) as r where {}",
				condition.join(" and ")
			);
			Ok((sql, Some(Value::Object(e.key.clone()))))
		}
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
		assert_eq!(made[0].1, Some(serde_json::json!({"id": 41})));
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
		let (sql, row) = statement(table, &event("0/1", 0, Op::Update)).unwrap_or_default();
		assert_eq!(
			sql,
			"insert into \"public\".\"orders\" (\"id\", \"total\") select \"id\", \"total\" from \
			 json_populate_record(null::\"public\".\"orders\", $1::json) on conflict (\"id\") do update set \
			 \"total\" = excluded.\"total\""
		);
		assert_eq!(row.map(|r| r["total"].clone()), Some(9.5.into()));
		let (sql, row) = statement(table, &event("0/1", 1, Op::Delete)).unwrap_or_default();
		assert!(sql.starts_with("delete from \"public\".\"orders\" as t using"));
		assert!(sql.ends_with("where t.\"id\" = r.\"id\""));
		assert_eq!(row.map(|r| r.as_object().map(|o| o.len())), Some(Some(1)));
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
