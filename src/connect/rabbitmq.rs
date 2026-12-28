//! The RabbitMQ destination: AMQP 0-9-1 with publisher
//! confirms, persistent messages, `message_id` = the event id, the routing key from the template
//! (`{schema}.{table}`). A batch is delivered once the broker confirms every message. It goes in waves
//! (`order.rs`), each confirmed before the next: a broker may refuse one message and take the ones
//! after it, and a change must not pass an earlier one of its row when the refused one goes again.
//!
//! Messages are published `mandatory`: one the broker cannot route to any queue comes back, and that
//! is a refusal, not a message lost.
//!
//! The broker's host is resolved and checked when it connects (`address.rs`), and the connection goes
//! to the address checked, the name kept for TLS.

use std::time::Duration;

use lapin::options::{BasicPublishOptions, ConfirmSelectOptions};
use lapin::publisher_confirm::Confirmation;
use lapin::tcp::{TLSConfig, TcpStream};
use lapin::uri::{AMQPScheme, AMQPUri};
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties};
use serde::Deserialize;

use crate::api_types::ConnectorSpec;
use crate::connect::address;
use crate::connect::deliver::{Cause, Destination, Progress, Refusal};
use crate::connect::order::{fitting_id, op_name, waves};
use crate::connect::parse;
use crate::connect::steps::Steps;
use crate::event::Event;

#[derive(Debug, Deserialize)]
struct Settings {
	url_public: String,
	#[serde(default)]
	exchange: String,
	#[serde(default = "default_routing_key")]
	routing_key: String,
}

fn default_routing_key() -> String {
	"{schema}.{table}".to_string()
}

#[derive(Deserialize)]
struct Secret {
	#[serde(default)]
	username: Option<String>,
	#[serde(default)]
	password: Option<String>,
	#[serde(default)]
	uri: Option<String>,
}

pub struct RabbitMq {
	/// The URI with the login in it: never logged.
	uri: AMQPUri,
	/// For messages: the URI without the login or query (`address::shown`).
	url_public: String,
	exchange: String,
	routing_key: String,
	open: Option<(Connection, Channel)>,
	progress: Progress,
}

impl RabbitMq {
	pub fn new(spec: &ConnectorSpec) -> Result<RabbitMq, String> {
		let settings: Settings = parse("rabbitmq settings", &spec.settings)?;
		let secret: Secret = parse("rabbitmq secret", &spec.secret)?;
		let uri = match secret.uri {
			Some(uri) => uri,
			None => {
				let mut url = reqwest::Url::parse(&settings.url_public)
					.map_err(|e| format!("rabbitmq url_public: {e}"))?;
				url.set_username(secret.username.as_deref().unwrap_or(""))
					.and_then(|()| url.set_password(secret.password.as_deref()))
					.map_err(|()| "rabbitmq url_public cannot carry a login".to_string())?;
				url.to_string()
			}
		};
		// Its error could quote the URI, login included: said without it.
		let uri: AMQPUri = uri
			.parse()
			.map_err(|_| "the RabbitMQ URI does not parse".to_string())?;
		Ok(RabbitMq {
			uri,
			url_public: address::shown(&settings.url_public),
			exchange: settings.exchange,
			routing_key: settings.routing_key,
			open: None,
			progress: Progress::default(),
		})
	}

	/// The channel, connected and in confirm mode.
	async fn channel(&mut self) -> Result<Channel, Refusal> {
		if let Some((connection, channel)) = &self.open
			&& connection.status().connected()
			&& channel.status().connected()
		{
			return Ok(channel.clone());
		}
		self.open = None;
		let failed =
			|e: lapin::Error| Refusal::outage(format!("connecting to {}: {e}", self.url_public));
		let host = self.uri.authority.host.clone();
		let addr = address::resolve(&host, self.uri.authority.port)
			.await
			.map_err(Refusal::outage)?;
		let tls = self.uri.scheme == AMQPScheme::AMQPS;
		let timeout = self.uri.query.connection_timeout;
		// As lapin's own connector, but to the address checked; its error type is lapin's.
		#[allow(clippy::result_large_err)]
		let connect = Box::new(move |_: &AMQPUri| {
			let stream = match timeout {
				Some(ms) => TcpStream::connect_timeout(addr, Duration::from_millis(ms)),
				None => TcpStream::connect(addr),
			}?;
			let stream = if tls {
				stream.into_tls(&host, TLSConfig::default())?
			} else {
				stream
			};
			stream.set_nonblocking(true)?;
			Ok(stream)
		});
		let connection =
			Connection::connector(self.uri.clone(), connect, ConnectionProperties::default())
				.await
				.map_err(failed)?;
		let channel = connection.create_channel().await.map_err(failed)?;
		channel
			.confirm_select(ConfirmSelectOptions::default())
			.await
			.map_err(failed)?;
		self.open = Some((connection, channel.clone()));
		Ok(channel)
	}
}

impl Destination for RabbitMq {
	fn steps(&self) -> Steps {
		self.progress.steps.clone()
	}

	async fn deliver(&mut self, batch_id: &str, events: &[Event]) -> Result<(), Refusal> {
		self.progress.begin(batch_id);
		for wave in waves(events) {
			let pending: Vec<&Event> = wave
				.into_iter()
				.filter(|e| !self.progress.has(&e.id))
				.collect();
			for some in self.progress.together(pending) {
				if let Err(refusal) = self.publish(&some).await {
					// What is still unconfirmed on this channel is never waited for: it goes again.
					self.open = None;
					return Err(refusal);
				}
			}
		}
		Ok(())
	}

	fn given_up(&mut self) {
		self.open = None;
	}

	// A message too large closes the channel for those beside it, in the same words.
	fn one_by_one(&mut self, events: &[String]) -> bool {
		self.progress.one_by_one(events)
	}
}

impl RabbitMq {
	/// Publish these events and wait for each one's confirm; the confirmed ones are marked.
	async fn publish(&mut self, events: &[&Event]) -> Result<(), Refusal> {
		self.progress.steps.within(ANSWERS_WITHIN);
		let channel = self.channel().await?;
		let mut confirms = Vec::with_capacity(events.len());
		let mut refused = None;
		for e in events {
			self.progress.steps.within(ANSWERS_WITHIN);
			let body = serde_json::to_vec(e).map_err(|err| Refusal::event(err.to_string()))?;
			let key = routing_key(&self.routing_key, e);
			if key.len() > MAX_SHORT {
				let refusal = Refusal::event(format!(
					"event {}: the routing key is {} bytes, more than AMQP's {MAX_SHORT}",
					e.id,
					key.len()
				));
				refused = Some(refusal.of(vec![e.id.clone()]));
				break;
			}
			let properties = BasicProperties::default()
				.with_delivery_mode(2)
				.with_content_type("application/json".into())
				.with_message_id(fitting_id(&e.id, MAX_SHORT).into());
			let options = BasicPublishOptions {
				mandatory: true,
				..BasicPublishOptions::default()
			};
			match channel
				.basic_publish(&self.exchange, &key, options, &body, properties)
				.await
			{
				Ok(confirm) => confirms.push((e, key, confirm)),
				Err(err) => {
					refused = Some(self.failed("publishing to", &err).of(vec![e.id.clone()]));
					break;
				}
			}
		}
		for (e, key, confirm) in confirms {
			self.progress.steps.within(ANSWERS_WITHIN);
			let refusal = match confirm.await {
				Ok(Confirmation::Ack(None)) => {
					self.progress.mark(&e.id);
					continue;
				}
				// The broker answered about this message: nothing takes its routing key.
				Ok(Confirmation::Ack(Some(_))) => Refusal::event(format!(
					"no queue is bound to exchange \"{}\" for routing key \"{key}\"",
					self.exchange
				)),
				// A queue at its limit, or the broker's own trouble.
				Ok(Confirmation::Nack(_)) => {
					Refusal::outage(format!("the broker refused event {}", e.id))
				}
				Ok(Confirmation::NotRequested) => {
					Refusal::outage("the broker's channel is not in confirm mode")
				}
				Err(err) => self.failed("waiting for the confirm of", &err),
			};
			let refusal = refusal.of(vec![e.id.clone()]);
			match refused.as_mut() {
				// Each one that is about its event is told, with the words of the first.
				Some(first) if first.cause == refusal.cause => first.events.extend(refusal.events),
				Some(first) if first.cause == Cause::Event => {}
				_ => refused = Some(refusal),
			}
		}
		refused.map_or(Ok(()), Err)
	}

	/// A channel error: about the message only when the broker says so (a message past its size limit
	/// closes the channel with 406).
	fn failed(&self, doing: &str, e: &lapin::Error) -> Refusal {
		let text = format!("{doing} {}: {e}", self.url_public);
		if too_large(&e.to_string()) {
			Refusal::event(text)
		} else {
			Refusal::outage(text)
		}
	}
}

/// The longest AMQP short string (a message id, a routing key), in bytes.
const MAX_SHORT: usize = 255;
/// A broker that takes longer for one message has stopped taking them (its memory or its disk is full): its connector goes quiet.
const ANSWERS_WITHIN: Duration = Duration::from_secs(60);

fn too_large(error: &str) -> bool {
	error.contains("PRECONDITION") && error.contains("larger than")
}

/// The template with `{schema}`, `{table}` and `{op}` filled in.
pub fn routing_key(template: &str, e: &Event) -> String {
	template
		.replace("{schema}", &e.schema)
		.replace("{table}", &e.table)
		.replace("{op}", &op_name(e.op))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::event::{Op, Source};

	#[test]
	fn routing_key_template() {
		let e = Event {
			id: "home/0000000000000001/0".into(),
			node: "home".into(),
			lsn: "0/1".into(),
			seq: 0,
			xid: None,
			commit_time: "2026-12-20T00:00:00.000000Z".into(),
			schema: "public".into(),
			table: "orders".into(),
			op: Op::Delete,
			key: Default::default(),
			before: None,
			after: None,
			unchanged: Vec::new(),
			source: Source::Project,
			marker: None,
			more: false,
		};
		assert_eq!(routing_key("{schema}.{table}", &e), "public.orders");
		assert_eq!(routing_key("cdc.{table}.{op}", &e), "cdc.orders.delete");
		let start = Event {
			op: Op::CopyStart,
			..e.clone()
		};
		assert_eq!(
			routing_key("cdc.{table}.{op}", &start),
			"cdc.orders.copy_start"
		);
		assert_eq!(routing_key("fixed", &e), "fixed");
	}
}
