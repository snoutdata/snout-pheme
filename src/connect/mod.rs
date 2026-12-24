//! The connectors.
//!
//! `snout-pheme-connect` is a supervisor (`supervisor.rs`) and one child process per connector
//! (`child.rs`), each given only its own settings and secret on STDIN. Every child speaks to the core
//! through one client (`api.rs`).
//!
//! | Part | File |
//! |---|---|
//! | a destination's address: public only, checked when it connects | `address.rs` |
//! | the shared delivery loop every destination runs, the `Destination` trait | `deliver.rs` |
//! | HTTP webhook, SQS, RabbitMQ, a cluster (Postgres through the router) | `webhook.rs`, `sqs.rs`, `rabbitmq.rs`, `cluster.rs` |
//! | what may be sent at the same time, and what is a barrier | `order.rs` |
//! | MySQL source: the first copy and the binlog, its statements, its values | `mysql.rs`, `mysql_statement.rs`, `mysql_value.rs` |
//! | the program for a customer's own network: its settings, its one private address | `agent.rs` |
//! | where a source's changes go and its place comes from: the core, or the target itself | `home.rs` |
//! | foreign keys that change rows by themselves: the source's against the target's | `foreign.rs` |
//! | a source's place kept in the target, with the rows (no core, no stored log) | `place.rs` |
//! | a source's one connection to the core | `source_link.rs` |

pub mod address;
pub mod agent;
pub mod api;
pub mod child;
pub mod cluster;
pub mod deliver;
pub mod foreign;
pub mod home;
pub mod mysql;
pub mod mysql_statement;
pub mod mysql_value;
pub mod order;
pub mod place;
pub mod rabbitmq;
pub mod source_link;
pub mod sqs;
pub mod supervisor;
pub mod webhook;

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

/// A connector's `settings` or `secret` read into the struct its kind expects.
pub fn parse<T: DeserializeOwned>(what: &str, map: &Map<String, Value>) -> Result<T, String> {
	serde_json::from_value(Value::Object(map.clone())).map_err(|e| format!("{what}: {e}"))
}

pub use crate::positions::quote_ident;
