//! A logical replication connection: the part of the Postgres wire protocol tokio-postgres does
//! not speak (a `replication=database` session, `START_REPLICATION`, and the CopyBoth stream
//! that follows).
//!
//! Small on purpose: connect and authenticate (SCRAM-SHA-256, MD5 or cleartext, as the server
//! asks), run a simple query and read its rows as text, start streaming, then read XLogData and
//! keepalives and send standby status updates. Everything is decoded with `postgres-protocol`,
//! the same codec tokio-postgres uses, so no byte layout is re-derived here except the four
//! replication sub-messages the protocol documentation defines:
//!
//! | CopyData starting | Direction | Body |
//! |---|---|---|
//! | `w` XLogData | server | start LSN u64, end LSN u64, send time i64, then the plugin's message |
//! | `k` keepalive | server | end LSN u64, send time i64, reply requested u8 |
//! | `r` standby status | client | written, flushed, applied LSN u64 each, time i64, reply u8 |

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, BytesMut};
use fallible_iterator::FallibleIterator;
use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use postgres_protocol::message::backend::{ErrorFields, Message};
use postgres_protocol::message::frontend;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, thiserror::Error)]
pub enum ReplicationError {
	#[error("connecting: {0}")]
	Io(#[from] std::io::Error),
	#[error("{0}")]
	Protocol(String),
	/// An ErrorResponse, with its SQLSTATE.
	#[error("{code}: {message}")]
	Server { code: String, message: String },
}

fn protocol(what: &str) -> ReplicationError {
	ReplicationError::Protocol(what.to_string())
}

/// Microseconds since 2000-01-01, the protocol's clock.
fn pg_now() -> i64 {
	const PG_EPOCH_OFFSET_SECS: u64 = 946_684_800;
	let now = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or(Duration::ZERO);
	(now.as_micros() as i64) - (PG_EPOCH_OFFSET_SECS as i64) * 1_000_000
}

/// Where to connect, and as whom.
#[derive(Debug, Clone)]
pub struct Target {
	pub host: String,
	pub port: u16,
	pub user: String,
	pub password: String,
	pub database: String,
	pub application_name: String,
}

/// An event from the stream.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
	/// A message from the output plugin, ending at `end_lsn`.
	Data {
		start_lsn: u64,
		end_lsn: u64,
		data: bytes::Bytes,
	},
	/// A row's message of more than `Connection::most` bytes, read past and never held.
	Large { row: Large },
	/// The server's heartbeat. When `reply` is set it wants a status update now.
	Keepalive { end_lsn: u64, reply: bool },
}

enum Backend {
	Message(Message),
	CopyBoth,
	Large(Skip),
}

/// What is known of a message that was read past.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Large {
	/// `I`, `U` or `D` for a row's; any other has nothing below.
	pub kind: u8,
	pub relation: u32,
	/// The length of each value of each tuple it has, by column; none for a null and one that was not sent.
	pub tuples: Vec<Vec<Option<u32>>>,
	pub bytes: u64,
}

/// A large message being read past, as its bytes come: only the lengths in it are kept.
#[derive(Debug, Default)]
struct Skip {
	/// Of the message, still to come.
	left: usize,
	/// Of the value being passed.
	value: usize,
	at: Step,
	columns: usize,
	row: Large,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Step {
	#[default]
	Head,
	Tuple,
	Count,
	Column,
	Length,
	/// Not a row's, or its end.
	Rest,
}

impl Skip {
	/// Takes what it can of `read`. True once the whole message went by.
	fn feed(&mut self, read: &mut BytesMut) -> bool {
		loop {
			if self.left == 0 {
				return true;
			}
			if self.value > 0 || self.at == Step::Rest {
				let n = if self.at == Step::Rest {
					self.left
				} else {
					self.value.min(self.left)
				}
				.min(read.len());
				if n == 0 {
					return false;
				}
				read.advance(n);
				self.left -= n;
				self.value = self.value.saturating_sub(n);
				continue;
			}
			// The head: `w`, three numbers, the kind and the relation.
			let need = match self.at {
				Step::Head => 30,
				Step::Tuple | Step::Column => 1,
				Step::Count => 2,
				Step::Length => 4,
				Step::Rest => 0,
			};
			if self.left < need {
				self.at = Step::Rest;
				continue;
			}
			if read.len() < need {
				return false;
			}
			let mut some = read.split_to(need);
			self.left -= need;
			self.at = match self.at {
				Step::Head => {
					let xlog = some.get_u8() == b'w';
					some.advance(24);
					self.row.kind = some.get_u8();
					self.row.relation = some.get_u32();
					if xlog && matches!(self.row.kind, b'I' | b'U' | b'D') {
						Step::Tuple
					} else {
						self.row.kind = 0;
						Step::Rest
					}
				}
				Step::Tuple => Step::Count,
				Step::Count => {
					self.columns = some.get_i16().max(0) as usize;
					self.row.tuples.push(Vec::new());
					if self.columns == 0 {
						Step::Tuple
					} else {
						Step::Column
					}
				}
				Step::Column => match some.get_u8() {
					b't' | b'b' => Step::Length,
					_ => self.column(None),
				},
				Step::Length => {
					let n = some.get_i32().max(0) as u32;
					self.value = n as usize;
					self.column(Some(n))
				}
				Step::Rest => Step::Rest,
			};
		}
	}

	fn column(&mut self, length: Option<u32>) -> Step {
		self.columns -= 1;
		if let Some(tuple) = self.row.tuples.last_mut() {
			tuple.push(length);
		}
		if self.columns == 0 {
			Step::Tuple
		} else {
			Step::Column
		}
	}
}

pub struct Connection {
	stream: TcpStream,
	read: BytesMut,
	write: BytesMut,
	/// A stream's message larger than this is read past (`Event::Large`).
	most: usize,
	skip: Option<Skip>,
}

fn server_error(fields: ErrorFields<'_>) -> ReplicationError {
	let mut code = String::new();
	let mut message = String::new();
	let mut fields = fields;
	while let Ok(Some(field)) = fields.next() {
		match field.type_() {
			b'C' => code = String::from_utf8_lossy(field.value_bytes()).into_owned(),
			b'M' => message = String::from_utf8_lossy(field.value_bytes()).into_owned(),
			_ => {}
		}
	}
	ReplicationError::Server { code, message }
}

impl Connection {
	/// Connect, authenticate, and wait until the server is ready for a query.
	pub async fn connect(target: &Target) -> Result<Connection, ReplicationError> {
		let stream = TcpStream::connect((target.host.as_str(), target.port)).await?;
		stream.set_nodelay(true)?;
		let mut conn = Connection {
			stream,
			read: BytesMut::with_capacity(64 * 1024),
			write: BytesMut::new(),
			most: usize::MAX,
			skip: None,
		};
		let params = [
			("user", target.user.as_str()),
			("database", target.database.as_str()),
			("replication", "database"),
			("application_name", target.application_name.as_str()),
		];
		frontend::startup_message(params.iter().copied(), &mut conn.write)
			.map_err(|e| protocol(&e.to_string()))?;
		conn.flush().await?;
		conn.authenticate(target).await?;
		Ok(conn)
	}

	/// From now on no message larger than this is held.
	pub fn at_most(&mut self, bytes: usize) {
		self.most = bytes;
	}

	async fn flush(&mut self) -> Result<(), ReplicationError> {
		self.stream.write_all(&self.write).await?;
		self.write.clear();
		Ok(())
	}

	/// The next backend message, reading as much as it takes.
	async fn message(&mut self) -> Result<Message, ReplicationError> {
		match self.backend().await? {
			Backend::Message(m) => Ok(m),
			Backend::CopyBoth => Err(protocol("an unexpected CopyBothResponse")),
			Backend::Large(_) => Err(protocol("an unexpected message of a stream")),
		}
	}

	/// The next backend message, or CopyBothResponse ('W'), which postgres-protocol does not
	/// decode (it is only ever sent to a replication session).
	async fn backend(&mut self) -> Result<Backend, ReplicationError> {
		loop {
			// What was read of it is kept here, so that a wait given up (`select!`) goes on where it was.
			if let Some(mut skip) = self.skip.take() {
				if skip.feed(&mut self.read) {
					return Ok(Backend::Large(skip));
				}
				self.skip = Some(skip);
			} else if self.read.len() >= 5 && self.read[0] == b'd' && self.length() - 4 > self.most
			{
				let left = self.length() - 4;
				self.read.advance(5);
				self.skip = Some(Skip {
					left,
					row: Large {
						bytes: left as u64,
						..Large::default()
					},
					..Skip::default()
				});
				continue;
			} else if self.read.len() >= 5 && self.read[0] == b'W' {
				let len =
					u32::from_be_bytes([self.read[1], self.read[2], self.read[3], self.read[4]])
						as usize;
				if self.read.len() > len {
					let _ = self.read.split_to(len + 1);
					return Ok(Backend::CopyBoth);
				}
			} else if let Some(m) =
				Message::parse(&mut self.read).map_err(|e| protocol(&e.to_string()))?
			{
				return Ok(Backend::Message(m));
			}
			// Room for all of it at once: a buffer that grows holds the old one beside the new.
			if self.skip.is_none() && self.read.len() >= 5 {
				let whole = self.length() + 1;
				self.read.reserve(whole.saturating_sub(self.read.len()));
			}
			if self.stream.read_buf(&mut self.read).await? == 0 {
				return Err(protocol("the server closed the connection"));
			}
		}
	}

	/// The length the next message says it has, itself included.
	fn length(&self) -> usize {
		let n = u32::from_be_bytes([self.read[1], self.read[2], self.read[3], self.read[4]]);
		n.max(4) as usize
	}

	async fn authenticate(&mut self, target: &Target) -> Result<(), ReplicationError> {
		loop {
			match self.message().await? {
				Message::AuthenticationOk => {}
				Message::AuthenticationCleartextPassword => {
					frontend::password_message(target.password.as_bytes(), &mut self.write)
						.map_err(|e| protocol(&e.to_string()))?;
					self.flush().await?;
				}
				Message::AuthenticationMd5Password(body) => {
					let hash = postgres_protocol::authentication::md5_hash(
						target.user.as_bytes(),
						target.password.as_bytes(),
						body.salt(),
					);
					frontend::password_message(hash.as_bytes(), &mut self.write)
						.map_err(|e| protocol(&e.to_string()))?;
					self.flush().await?;
				}
				Message::AuthenticationSasl(body) => {
					let mut mechanisms = body.mechanisms();
					let mut scram = false;
					while let Some(m) = mechanisms.next().map_err(|e| protocol(&e.to_string()))? {
						scram |= m == SCRAM_SHA_256;
					}
					if !scram {
						return Err(protocol(
							"the server offers no SASL mechanism this client speaks",
						));
					}
					let mut state =
						ScramSha256::new(target.password.as_bytes(), ChannelBinding::unsupported());
					frontend::sasl_initial_response(
						SCRAM_SHA_256,
						state.message(),
						&mut self.write,
					)
					.map_err(|e| protocol(&e.to_string()))?;
					self.flush().await?;
					let body = match self.message().await? {
						Message::AuthenticationSaslContinue(body) => body,
						Message::ErrorResponse(body) => return Err(server_error(body.fields())),
						_ => return Err(protocol("expected SASL continue")),
					};
					state
						.update(body.data())
						.map_err(|e| protocol(&e.to_string()))?;
					frontend::sasl_response(state.message(), &mut self.write)
						.map_err(|e| protocol(&e.to_string()))?;
					self.flush().await?;
					// A wrong password is an ErrorResponse here, and it used to be reported as
					// "expected SASL final", which named the protocol rather than the problem.
					let body = match self.message().await? {
						Message::AuthenticationSaslFinal(body) => body,
						Message::ErrorResponse(body) => return Err(server_error(body.fields())),
						_ => return Err(protocol("expected SASL final")),
					};
					state
						.finish(body.data())
						.map_err(|e| protocol(&e.to_string()))?;
				}
				Message::ErrorResponse(body) => return Err(server_error(body.fields())),
				Message::ReadyForQuery(_) => return Ok(()),
				_ => {}
			}
		}
	}

	/// A simple query; each row's columns as text. Replication commands answer this way too.
	pub async fn simple_query(
		&mut self,
		sql: &str,
	) -> Result<Vec<Vec<Option<String>>>, ReplicationError> {
		frontend::query(sql, &mut self.write).map_err(|e| protocol(&e.to_string()))?;
		self.flush().await?;
		let mut rows = Vec::new();
		let mut failure = None;
		loop {
			match self.message().await? {
				Message::DataRow(row) => {
					let mut out = Vec::new();
					let buffer = row.buffer();
					let mut ranges = row.ranges();
					while let Some(range) = ranges.next().map_err(|e| protocol(&e.to_string()))? {
						out.push(range.map(|r| String::from_utf8_lossy(&buffer[r]).into_owned()));
					}
					rows.push(out);
				}
				Message::ErrorResponse(body) => failure = Some(server_error(body.fields())),
				Message::ReadyForQuery(_) => break,
				_ => {}
			}
		}
		match failure {
			Some(e) => Err(e),
			None => Ok(rows),
		}
	}

	/// Send `START_REPLICATION ...` and wait for the stream to open.
	pub async fn start(&mut self, command: &str) -> Result<(), ReplicationError> {
		frontend::query(command, &mut self.write).map_err(|e| protocol(&e.to_string()))?;
		self.flush().await?;
		loop {
			match self.backend().await? {
				Backend::CopyBoth => return Ok(()),
				Backend::Message(Message::ErrorResponse(body)) => {
					let e = server_error(body.fields());
					// The server follows an error with ReadyForQuery; drain it so the
					// connection stays usable for another command.
					while !matches!(self.message().await?, Message::ReadyForQuery(_)) {}
					return Err(e);
				}
				_ => {}
			}
		}
	}

	/// The next event from an open stream.
	pub async fn next(&mut self) -> Result<Event, ReplicationError> {
		loop {
			let message = match self.backend().await? {
				Backend::Message(message) => message,
				Backend::Large(skip) => {
					return Ok(Event::Large { row: skip.row });
				}
				Backend::CopyBoth => return Err(protocol("an unexpected CopyBothResponse")),
			};
			match message {
				Message::CopyData(body) => {
					let mut data = body.into_bytes();
					if data.is_empty() {
						continue;
					}
					match data.get_u8() {
						b'w' if data.len() >= 24 => {
							let start_lsn = data.get_u64();
							let end_lsn = data.get_u64();
							let _sent = data.get_i64();
							return Ok(Event::Data {
								start_lsn,
								end_lsn,
								data,
							});
						}
						b'k' if data.len() >= 17 => {
							let end_lsn = data.get_u64();
							let _sent = data.get_i64();
							let reply = data.get_u8() == 1;
							return Ok(Event::Keepalive { end_lsn, reply });
						}
						_ => continue,
					}
				}
				Message::ErrorResponse(body) => return Err(server_error(body.fields())),
				Message::CopyDone => {
					return Err(protocol("the server ended the replication stream"));
				}
				_ => {}
			}
		}
	}

	/// Tell the server everything up to `lsn` is done with, so it can recycle the WAL.
	pub async fn ack(&mut self, lsn: u64) -> Result<(), ReplicationError> {
		let mut body = BytesMut::with_capacity(34);
		body.put_u8(b'r');
		body.put_u64(lsn);
		body.put_u64(lsn);
		body.put_u64(lsn);
		body.put_i64(pg_now());
		body.put_u8(0);
		// CopyData: 'd', length (including itself), body.
		self.write.put_u8(b'd');
		self.write.put_i32(4 + body.len() as i32);
		self.write.extend_from_slice(&body);
		self.flush().await
	}
}

/// `0/16B3748` as a number.
pub fn parse_lsn(text: &str) -> Option<u64> {
	let (hi, lo) = text.split_once('/')?;
	Some((u64::from_str_radix(hi, 16).ok()? << 32) | u64::from_str_radix(lo, 16).ok()?)
}

/// A number as `0/16B3748`.
pub fn format_lsn(lsn: u64) -> String {
	format!("{:X}/{:X}", lsn >> 32, lsn & 0xffff_ffff)
}

#[cfg(test)]
mod tests {
	/// Read past in pieces of any size, an update's lengths are known and nothing after it is touched.
	#[test]
	fn a_large_row_is_read_past_whatever_comes_at_once() {
		let mut body = BytesMut::new();
		body.put_u8(b'w');
		body.put_u64(1);
		body.put_u64(77);
		body.put_i64(3);
		body.put_u8(b'U');
		body.put_u32(4242);
		for (tag, long) in [(b'O', 9), (b'N', 5000)] {
			body.put_u8(tag);
			body.put_i16(4);
			body.put_u8(b't');
			body.put_i32(long);
			body.put_bytes(b'x', long as usize);
			body.put_slice(b"nu");
			body.put_u8(b't');
			body.put_i32(0);
		}
		let whole = body.len();
		body.put_slice(b"next");
		for chunk in [1, 2, 3, 7, 30, 4096, 1 << 20] {
			let mut skip = Skip {
				left: whole,
				..Skip::default()
			};
			let (mut read, mut from) = (BytesMut::new(), 0);
			while !skip.feed(&mut read) {
				let to = (from + chunk).min(body.len());
				assert!(from < to, "it wants more than there is, {chunk} at a time");
				read.extend_from_slice(&body[from..to]);
				from = to;
			}
			assert_eq!((skip.row.kind, skip.row.relation), (b'U', 4242));
			assert_eq!(
				skip.row.tuples,
				vec![
					vec![Some(9), None, None, Some(0)],
					vec![Some(5000), None, None, Some(0)]
				]
			);
			read.extend_from_slice(&body[from..]);
			assert_eq!(&read[..], b"next");
		}
	}

	use super::*;

	#[test]
	fn lsn_round_trips() {
		assert_eq!(parse_lsn("0/16B3748"), Some(0x16B3748));
		assert_eq!(parse_lsn("1/0"), Some(1 << 32));
		assert_eq!(format_lsn(0x1_0000_00FF), "1/FF");
		assert_eq!(parse_lsn("nonsense"), None);
	}
}
