//! The binlog, from the place on, for as long as it lasts.

use super::meet::{LOOKS, Next, Reader, Spot};
use super::*;

/// Committed transactions on their way to the project, in order, and the place after the last of them.
pub(super) struct Waiting {
	events: Vec<Event>,
	bytes: usize,
	to: Option<(BinlogPosition, u64)>,
	since: Instant,
}

impl Default for Waiting {
	fn default() -> Waiting {
		Waiting {
			events: Vec::new(),
			bytes: 0,
			to: None,
			since: Instant::now(),
		}
	}
}

/// A compressed transaction that is too large to unpack, and where it begins.
pub(super) struct TooLarge {
	file: String,
	pos: u64,
	unpacked: u64,
}

/// What a compressed transaction may take unpacked: a quarter of this program's memory, or 1 GB where it has no limit.
pub(super) fn unpacks_most() -> u64 {
	const MOST: u64 = 1 << 30;
	std::fs::read_to_string("/sys/fs/cgroup/memory.max")
		.ok()
		.and_then(|s| s.trim().parse::<u64>().ok())
		.map_or(MOST, |limit| (limit / 4).min(MOST))
}

/// What one row may take in the binlog: a sixth of the memory, since it is held as it came, as read and as sent on, and by
/// the destinations beside this source. A larger one would end this program each time it is read.
pub(super) fn row_most(unpacks: u64) -> u64 {
	if unpacks >= 1 << 30 {
		u64::MAX
	} else {
		unpacks * 2 / 3
	}
}

/// The first such transaction soon after `start`. Looked for as each reading begins: one met further on ends this program
/// when its memory does, and is found here by the next start. MySQL that does not answer this is read as before.
pub(super) async fn compressed_ahead(
	conn: &mut Conn,
	start: &BinlogPosition,
	most: u64,
) -> Option<TooLarge> {
	let sql = format!(
		"show binlog events in '{}' from {} limit 5000",
		start.file.replace('\'', "''"),
		start.pos
	);
	let rows: Vec<Row> = conn.query(sql).await.ok()?;
	rows.iter().find_map(|row| {
		let (pos, kind, info): (u64, String, String) = (
			row.get_opt(1)?.ok()?,
			row.get_opt(2)?.ok()?,
			row.get_opt(5)?.ok()?,
		);
		if kind != "Transaction_payload" {
			return None;
		}
		let unpacked = unpacked_size(&info)?;
		(unpacked > most).then(|| TooLarge {
			file: start.file.clone(),
			pos,
			unpacked,
		})
	})
}

/// `compression='ZSTD', decompressed_size=3185 bytes`
pub(super) fn unpacked_size(info: &str) -> Option<u64> {
	let (_, size) = info.split_once("decompressed_size=")?;
	size.split(|c: char| !c.is_ascii_digit())
		.next()?
		.parse()
		.ok()
}

/// An event type this build does not know: MariaDB's own that carry no change, and those the server
/// marks as safe to ignore, are; anything else may be a change (MariaDB's compressed rows).
pub(super) fn check_unknown(raw: u8, flags: u16) -> Result<(), Stop> {
	const IGNORABLE: u16 = 0x80;
	if (160..=164).contains(&raw) || flags & IGNORABLE != 0 {
		return Ok(());
	}
	let why = if (165..=171).contains(&raw) {
		"MariaDB's binlog is compressed; set log_bin_compress = OFF".to_string()
	} else {
		format!("the binlog holds an event Pheme does not know (type {raw})")
	};
	Err(Stop::Stopped(format!("{why}. {COPY_AGAIN}")))
}

/// Every column of the row in the event, or the session that wrote it had its own `binlog_row_image`.
pub(super) fn check_whole(name: &str, rows: &RowsEventData<'_>) -> Result<(), Stop> {
	let columns = rows.num_columns() as usize;
	let whole = [rows.columns_before_image(), rows.columns_after_image()]
		.into_iter()
		.flatten()
		.all(|image| image.count_ones() >= columns);
	if whole {
		Ok(())
	} else {
		Err(Stop::Stopped(format!(
			"a change to {name} was written without all its columns (a session with its own binlog_row_image). {COPY_AGAIN}"
		)))
	}
}

/// The binlog's own word for a row's columns against the ones Pheme reads it with: how many, their
/// types, and their names when the server writes them (`binlog_row_metadata = FULL`).
pub(super) fn check_table_map(
	name: &str,
	table: &Table,
	map: &TableMapEvent<'_>,
) -> Result<(), String> {
	let types: Vec<Option<ColumnType>> = (0..map.columns_count() as usize)
		.map(|i| map.get_column_type(i).ok().flatten())
		.collect();
	let names: Vec<String> = OptionalMetaExtractor::new(map.iter_optional_meta())
		.map(|m| {
			m.iter_column_name()
				.filter_map(|n| n.ok().map(|n| n.name().into_owned()))
				.collect()
		})
		.unwrap_or_default();
	check_columns(name, table, &types, &names)
}

pub(super) fn check_columns(
	name: &str,
	table: &Table,
	types: &[Option<ColumnType>],
	names: &[String],
) -> Result<(), String> {
	let differ = |what: String| {
		Err(format!(
			"a change to {name} was written when the table had other columns than Pheme knows ({what}). {COPY_AGAIN}"
		))
	};
	if types.len() != table.columns.len() {
		return differ(format!(
			"{} then, {} known",
			types.len(),
			table.columns.len()
		));
	}
	for (i, column) in table.columns.iter().enumerate() {
		if !types[i].is_some_and(|t| written_as(&column.data_type, t)) {
			return differ(format!(
				"{} is {}, written as {:?}",
				column.name, column.data_type, types[i]
			));
		}
		if names.get(i).is_some_and(|n| *n != column.name) {
			return differ(format!("{} then, {} known", names[i], column.name));
		}
	}
	Ok(())
}

/// Whether the binlog writes a column of this `data_type` as `t`.
pub(super) fn written_as(data_type: &str, t: ColumnType) -> bool {
	use ColumnType::*;
	match data_type {
		"tinyint" => t == MYSQL_TYPE_TINY,
		"smallint" => t == MYSQL_TYPE_SHORT,
		"mediumint" => t == MYSQL_TYPE_INT24,
		"int" | "integer" => t == MYSQL_TYPE_LONG,
		"bigint" => t == MYSQL_TYPE_LONGLONG,
		"float" => t == MYSQL_TYPE_FLOAT,
		"double" | "real" => t == MYSQL_TYPE_DOUBLE,
		"decimal" | "numeric" => t == MYSQL_TYPE_NEWDECIMAL,
		"year" => t == MYSQL_TYPE_YEAR,
		"date" => matches!(t, MYSQL_TYPE_DATE | MYSQL_TYPE_NEWDATE),
		"datetime" => matches!(t, MYSQL_TYPE_DATETIME | MYSQL_TYPE_DATETIME2),
		"timestamp" => matches!(t, MYSQL_TYPE_TIMESTAMP | MYSQL_TYPE_TIMESTAMP2),
		"time" => matches!(t, MYSQL_TYPE_TIME | MYSQL_TYPE_TIME2),
		"bit" => t == MYSQL_TYPE_BIT,
		"json" => t == MYSQL_TYPE_JSON,
		"enum" => t == MYSQL_TYPE_ENUM,
		"set" => t == MYSQL_TYPE_SET,
		"char" | "binary" => t == MYSQL_TYPE_STRING,
		"varchar" | "varbinary" => matches!(t, MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING),
		"tinytext" | "text" | "mediumtext" | "longtext" | "tinyblob" | "blob" | "mediumblob"
		| "longblob" => matches!(
			t,
			MYSQL_TYPE_BLOB | MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_MEDIUM_BLOB | MYSQL_TYPE_LONG_BLOB
		),
		"vector" => t == MYSQL_TYPE_VECTOR,
		"geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
		| "multipolygon" | "geometrycollection" | "geomcollection" => t == MYSQL_TYPE_GEOMETRY,
		_ => false,
	}
}

impl MySqlSource {
	/// The binlog from `start`, for as long as it lasts. What is committed and not sent yet goes before a stop:
	/// nobody reads it again after one.
	/// `saved_lsn`: the one the place was saved with when this run began.
	pub(super) async fn follow(
		&mut self,
		link: &mut Link,
		start: BinlogPosition,
		saved_lsn: u64,
	) -> Result<Ended, Stop> {
		let mut waiting = Waiting::default();
		let ended = self.follow_on(link, start, saved_lsn, &mut waiting).await;
		if let Err(Stop::Stopped(_)) = &ended
			&& let Some((to, lsn)) = waiting.to.take()
		{
			self.push(link, (&to, lsn), (&to, lsn), waiting.events)
				.await?;
		}
		ended
	}

	pub(super) async fn follow_on(
		&mut self,
		link: &mut Link,
		start: BinlogPosition,
		saved_lsn: u64,
		waiting: &mut Waiting,
	) -> Result<Ended, Stop> {
		let mut conn = self.connect().await?;
		conn.query_drop(format!("set @master_heartbeat_period = {HEARTBEAT_NANOS}"))
			.await?;
		// MariaDB sends its own events only to a reader that says it knows them.
		let request = BinlogStreamRequest::new(self.settings.server_id)
			.with_filename(start.file.as_bytes())
			.with_pos(start.pos);
		// The library unpacks a compressed transaction whole before it is seen here.
		let unpacks = unpacks_most();
		// On our servers the core and the other connectors hold it too: their limit is this one's.
		let row_most = if link.in_pieces() {
			row_most(unpacks).min(limit::connectors_row_most() as u64)
		} else {
			row_most(unpacks)
		};
		let mut too_large = compressed_ahead(&mut conn, &start, unpacks).await;
		let mut stream = conn.get_binlog_stream(request).await?;
		// The highest place sent (a copy's rows are a little past its position).
		let mut above = begins_at(&start, saved_lsn);
		let mut sent = BinlogPosition {
			copy_try: 0,
			copying: false,
			server: self.server.clone(),
			begun: 0,
			..start
		};
		let mut sent_lsn = above;
		let mut here = sent.clone();
		let mut first_file = true;
		// Where the next event begins.
		let mut read_to = 0;
		let mut sent_at = Instant::now();
		let mut asked_at = Instant::now();
		let mut heard_at = Instant::now();
		let mut noted_at = Instant::now();
		let mut pending: Vec<Event> = Vec::new();
		let mut pending_bytes = 0;
		// Of the transaction whose first changes are in the project already, uncommitted: what it changed first.
		let mut large: Option<String> = None;
		// The zero dates read as NULL in `pending`; the place counts them when it moves past them.
		let mut nulled = Counts::new();
		// Of the transaction being read: its rows events so far, the place of the first, when it was committed as far as is
		// known before its end, and whether it is the one `here.part` is of.
		let mut rows_events: u64 = 0;
		let mut first_rows: Option<u64> = None;
		let mut committed_at: Option<i64> = None;
		let mut in_part = false;
		// Inside a transaction, no statement ends at a place to go on from.
		let mut open = false;
		let mut xa = false;
		// The end of the compressed transaction being read: the events in it have no place of their own.
		let mut payload_end: Option<u32> = None;
		loop {
			if asked_at.elapsed() >= ASK_CORE_EVERY {
				// The core that took the last changes is still there, or they are sent again.
				link.position().await?;
				asked_at = Instant::now();
			}
			if noted_at.elapsed() >= ASK_CORE_EVERY {
				let note = nulled_said(&sent.nulled);
				if note != self.note {
					self.note = note;
					self.live().await;
				}
				noted_at = Instant::now();
				if self.added.is_idle() {
					let mut conn = self.connect().await?;
					self.next_added(&mut conn).await?;
				}
				self.tidy(link).await?;
			}
			let meet = self.meets();
			if let Some(meet) = &meet {
				let now = Reader {
					at: Spot {
						file: here.file.clone(),
						pos: here.pos,
					},
					read_to,
					between: !first_file
						&& here.file_time.is_some()
						&& !open && payload_end.is_none()
						&& pending.is_empty()
						&& large.is_none() && here.part.is_none()
						&& here
							.tied_from
							.is_none_or(|from| here.lsn().is_some_and(|at| at > from)),
				};
				let next = match &self.joins {
					Some(_) => meet.added_next(&now),
					None => meet.main_next(&now),
				};
				match next {
					Next::ReadOn => {}
					Next::Near => {
						// Asked again: a key may have come since the copy began.
						let mut conn = self.connect().await?;
						self.apart(link, &mut conn).await?;
						meet.near();
					}
					Next::Stand(spot) => {
						here.pos = spot.pos;
						above = above.max(here.numbered()?);
						self.send_waiting(link, waiting, &mut sent, &mut sent_lsn)
							.await?;
						self.push(link, (&sent, sent_lsn), (&here, above), Vec::new())
							.await?;
						sent = here.clone();
						sent_lsn = above;
						if self.stand(link, meet, &spot).await? {
							return Ok(Ended::Joined);
						}
						sent_at = Instant::now();
						asked_at = Instant::now();
						heard_at = Instant::now();
						continue;
					}
				}
			}
			// Transactions already here go together, where the place is kept with the rows: the first quiet moment sends them.
			if too_large
				.as_ref()
				.is_some_and(|l| l.file == here.file && l.pos <= read_to)
				&& let Some(l) = too_large.take()
			{
				return Err(Stop::Stopped(format!(
					"the next transaction in the binlog is compressed and takes {} MB unpacked, all at once, and this program may use {} MB for that. Give it more memory and start it again. Set binlog_transaction_compression to OFF in MySQL, so that the next large one is written in parts",
					l.unpacked >> 20,
					unpacks >> 20
				)));
			}
			let quiet = if waiting.to.is_some() {
				GATHER_QUIET
			} else if meet.is_some() {
				LOOKS
			} else {
				ASK_CORE_EVERY
			};
			let next = tokio::time::timeout(quiet, stream.next()).await;
			if waiting.to.is_some()
				&& (next.is_err()
					|| waiting.events.len() >= GATHER_EVENTS
					|| waiting.bytes >= HOLD_BYTES
					|| waiting.since.elapsed() >= GATHER_FOR)
			{
				self.send_waiting(link, waiting, &mut sent, &mut sent_lsn)
					.await?;
				sent_at = Instant::now();
				asked_at = Instant::now();
			}
			let Ok(next) = next else {
				if heard_at.elapsed() > HEARTBEAT_TIMEOUT {
					return Err(Stop::Retry(
						"no word from MySQL's binlog for 90 seconds".to_string(),
					));
				}
				continue;
			};
			heard_at = Instant::now();
			let Some(event) = next else {
				return Ok(Ended::Stream);
			};
			let event = event?;
			let header = event.header();
			if header.log_pos() > 0 {
				read_to = u64::from(header.log_pos());
			}
			if let Err(unknown) = header.event_type() {
				check_unknown(unknown.0, header.flags_raw())?;
				// MariaDB begins a transaction with its GTID alone.
				if unknown.0 == 162 {
					open = true;
					rows_events = 0;
					first_rows = None;
					committed_at = None;
				}
				continue;
			}
			let data = event
				.read_data()
				.map_err(|e| Stop::Retry(format!("reading a binlog event: {e}")))?;
			let mut commit = false;
			match data {
				Some(EventData::RotateEvent(rotate)) => {
					let name = rotate.name().into_owned();
					if name != here.file {
						read_to = 0;
						here.pos = rotate.position();
						here.file = name;
						here.file_time = None;
					}
					continue;
				}
				Some(EventData::FormatDescriptionEvent(_)) => {
					let time = header.timestamp();
					if first_file
						&& here.file == sent.file
						&& sent.file_time.is_some_and(|before| before != time)
					{
						return Err(Stop::Stopped(format!(
							"{} is not the binlog file this source was reading: the server began its binlog again. {COPY_AGAIN}",
							here.file
						)));
					}
					here.file_time = Some(time);
					if std::mem::take(&mut first_file)
						&& here.file == sent.file
						&& sent.file_time.is_none()
					{
						// A first copy's place has no time yet: given it now, not at the next change, or a
						// binlog begun again meanwhile would be read on from there.
						sent.file_time = Some(time);
						dies_at("following");
						self.save(link, &sent, sent_lsn).await?;
						dies_at("followed");
					}
					continue;
				}
				Some(EventData::TransactionPayloadEvent(payload)) => {
					// The stream reads the transaction out of it next, and takes one it cannot unpack
					// for an empty one: unpacked here first, so that is a stop.
					let whole = payload
						.decompressed()
						.and_then(|mut r| std::io::copy(&mut r, &mut std::io::sink()));
					if !whole.is_ok_and(|n| n > 0 && n == payload.uncompressed_size()) {
						return Err(Stop::Retry(
							"a compressed transaction in the binlog does not unpack".to_string(),
						));
					}
					payload_end = Some(header.log_pos());
				}
				Some(EventData::IncidentEvent(incident)) => {
					return Err(Stop::Stopped(format!(
						"MySQL says its binlog lost changes ({}). {COPY_AGAIN}",
						incident.message()
					)));
				}
				Some(
					EventData::BeginLoadQueryEvent(_)
					| EventData::ExecuteLoadQueryEvent(_)
					| EventData::LoadEvent(_)
					| EventData::NewLoadEvent(_)
					| EventData::PreGaWriteRowsEvent(_)
					| EventData::PreGaUpdateRowsEvent(_)
					| EventData::PreGaDeleteRowsEvent(_),
				) => {
					return Err(Stop::Stopped(format!(
						"the binlog holds a change that is not written as rows (a LOAD DATA in statement form). {COPY_AGAIN}"
					)));
				}
				Some(EventData::XaPrepareLogEvent(_)) => {
					xa = false;
					open = false;
				}
				Some(EventData::GtidEvent(gtid)) => {
					committed_at = i64::try_from(gtid.immediate_commit_timestamp())
						.ok()
						.filter(|t| *t > 0);
				}
				Some(EventData::AnonymousGtidEvent(gtid)) => {
					committed_at = i64::try_from(gtid.0.immediate_commit_timestamp())
						.ok()
						.filter(|t| *t > 0);
				}
				Some(EventData::XidEvent(_)) => commit = true,
				Some(EventData::QueryEvent(query)) => {
					let statement = mysql_statement::read(
						&query.query(),
						&query.schema(),
						&self.settings.database,
						&|schema, table| self.listed(schema, table),
					);
					match statement {
						Statement::Begin => {
							if large.is_some() {
								return Err(Stop::Retry(
									"a transaction in the binlog has no end".to_string(),
								));
							}
							pending.clear();
							pending_bytes = 0;
							nulled.clear();
							rows_events = 0;
							first_rows = None;
							open = true;
							xa = false;
						}
						Statement::Commit => commit = true,
						Statement::Rollback => {
							if let Some(table) =
								large.as_ref().or(pending.first().map(|e| &e.table))
							{
								return Err(Stop::Stopped(format!(
									"a transaction with changes to {} was rolled back in the binlog (it mixes InnoDB with a table that cannot roll back). {COPY_AGAIN}",
									table
								)));
							}
						}
						Statement::XaStart => {
							rows_events = 0;
							first_rows = None;
							open = true;
							xa = true;
						}
						Statement::Other => commit = !open,
						Statement::Truncate(table)
							if here.has(&table, place_of(&here, header.log_pos())?) =>
						{
							commit = true;
						}
						Statement::Truncate(table) => {
							let t = here_table(&here, &table)?;
							pending.push(self.event(&table, Op::Truncate, t, None, None));
							commit = true;
						}
						Statement::Breaks(why) => {
							return Err(Stop::Stopped(format!("{why}. {COPY_AGAIN}")));
						}
						Statement::Alters(tables, change) => {
							let mut conn = self.connect().await?;
							let place = place_of(&here, header.log_pos())?;
							for table in tables {
								if here.has(&table, place) {
									continue;
								}
								if here
									.tables
									.get(&table)
									.is_some_and(|t| t.misread(&change, place))
								{
									return Err(Stop::Stopped(format!(
										"{table} was altered more than once while this source was behind, so the columns of the changes between are not known. {COPY_AGAIN}"
									)));
								}
								let new = self
									.load_table(&mut conn, &table, here.tables.get(&table))
									.await?;
								let (file, pos) = binlog_end(&mut conn).await?;
								let until = BinlogPosition {
									file,
									pos,
									..BinlogPosition::default()
								}
								.numbered()?;
								let new = match here.tables.get(&table) {
									Some(was) => was.altered(&change, new, place, until),
									None => new,
								};
								here.tables.insert(table, new);
							}
							if !link.in_pieces()
								&& !same_keys(
									&self.acting_keys(&mut conn, &here.tables).await?,
									&here.keys,
								) {
								return Err(Stop::Stopped(keys_changed()));
							}
							commit = true;
						}
					}
				}
				Some(EventData::RowsEvent(rows)) => {
					let at = match first_rows {
						Some(at) => at,
						None => {
							let at = place_of(&here, payload_end.unwrap_or(header.log_pos()))?;
							in_part = here.part.as_ref().is_some_and(|p| p.lsn == at);
							*first_rows.insert(at)
						}
					};
					if in_part
						&& here
							.part
							.as_ref()
							.is_some_and(|p| rows_events < p.rows_events)
					{
						rows_events += 1;
						continue;
					}
					rows_events += 1;
					let Some(tme) = stream.get_tme(rows.table_id()) else {
						// The dummy that only ends a statement has no rows.
						if rows.rows_data().is_empty() {
							continue;
						}
						return Err(Stop::Retry(
							"rows in the binlog without the table they are of".to_string(),
						));
					};
					let Some(name) = self.listed(&tme.database_name(), &tme.table_name()) else {
						continue;
					};
					if here.has(
						&name,
						place_of(&here, payload_end.unwrap_or(header.log_pos()))?,
					) {
						continue;
					}
					if xa {
						return Err(Stop::Stopped(format!(
							"{name} was changed in an XA transaction: MySQL writes its rows to the binlog before it is committed, so Pheme cannot tell whether they happened. {COPY_AGAIN}"
						)));
					}
					let size = u64::from(header.event_size());
					if size > row_most {
						return Err(Stop::Stopped(limit::row_too_large(
							&name,
							limit::Size {
								owners: size,
								held: size,
							},
							row_most,
							link.in_pieces(),
						)));
					}
					if pending_bytes >= HOLD_PART_BYTES && link.in_pieces() {
						// Before the rows that follow them, which are of a listed table, so that the transaction's last part always
						// has changes: the place after it is saved with those, and its end is told by them.
						let mut events = std::mem::take(&mut pending);
						if let Some(last) = events.last_mut() {
							last.more = true;
						}
						pending_bytes = 0;
						let time = rfc3339_micros(
							committed_at
								.unwrap_or_else(|| i64::from(header.timestamp()) * 1_000_000),
						);
						let next = number(&mut events, &self.node, at, here.part.as_ref(), &time);
						for (column, n) in std::mem::take(&mut nulled) {
							*here.nulled.entry(column).or_default() += n;
						}
						if large.is_none() {
							tracing::info!(connector = %self.id, "a transaction too large to hold: stored as it is read");
							large = events.first().map(|e| e.table.clone());
						}
						here.part = Some(Part {
							lsn: at,
							seq: next,
							// Without this one.
							rows_events: rows_events - 1,
						});
						in_part = true;
						self.push(link, (&sent, sent_lsn), (&here, above), events)
							.await?;
						dies_at("large part");
						sent = here.clone();
						sent_lsn = above;
						sent_at = Instant::now();
						asked_at = Instant::now();
					}
					let table = here_table(&here, &name)?;
					check_table_map(&name, table, tme).map_err(Stop::Stopped)?;
					check_whole(&name, &rows)?;
					let op =
						match rows {
							RowsEventData::WriteRowsEvent(_)
							| RowsEventData::WriteRowsEventV1(_) => Op::Insert,
							RowsEventData::DeleteRowsEvent(_)
							| RowsEventData::DeleteRowsEventV1(_) => Op::Delete,
							_ => Op::Update,
						};
					let unchecked = keys_unchecked(&rows);
					for row in rows.rows(tme) {
						let (before, after) =
							row.map_err(|e| Stop::Retry(format!("reading a row of {name}: {e}")))?;
						// What the row was is not counted: it was when it was written.
						let before = before
							.map(|r| self.binlog_row(&name, table, r, &mut Counts::new()))
							.transpose()?;
						let after = after
							.map(|r| self.binlog_row(&name, table, r, &mut nulled))
							.transpose()?;
						if unchecked {
							left_behind(&here.keys, &name, before.as_ref(), after.as_ref())?;
						}
						let event = self.event(&name, op, table, before, after);
						pending_bytes += event.weight();
						pending.push(event);
					}
					let place = place_of(&here, payload_end.unwrap_or(header.log_pos()))?;
					if let Some(ahead) = here
						.tables
						.get_mut(&name)
						.and_then(|t| t.ahead.as_mut())
						.filter(|a| place <= a.until)
					{
						ahead.read = Some(ahead.until);
					}
					if pending_bytes >= HOLD_BYTES && !link.in_pieces() {
						if large.is_none() && waiting.to.is_some() {
							// What was committed before it goes before it.
							self.send_waiting(link, waiting, &mut sent, &mut sent_lsn)
								.await?;
						}
						if let Link::Place(door) = &mut *link {
							if large.is_none() {
								let begun = door.begin_large().await.map_err(LinkError::from)?;
								tracing::info!(connector = %self.id, begun, "a transaction too large to hold: written as it is read");
								large = Some(name.clone());
							}
							door.more(&pending).await.map_err(LinkError::from)?;
							dies_at("large part");
						}
						pending.clear();
						pending_bytes = 0;
					}
				}
				_ => {}
			}
			if commit {
				open = false;
				here.pos = u64::from(payload_end.take().unwrap_or(header.log_pos()));
				let lsn = here.numbered()?;
				if lsn <= above {
					return Err(Stop::Stopped(went_back(&here, lsn, above)));
				}
				// The rest of a transaction stored in parts is at the place its parts have.
				let part = here.part.take();
				if part.is_some() && !std::mem::take(&mut in_part) {
					return Err(Stop::Stopped(format!(
						"the transaction this source had stored a part of is not in the binlog any more. {COPY_AGAIN}"
					)));
				}
				let at = part.as_ref().map_or(lsn, |p| p.lsn);
				let began_at = committed_at.take().filter(|_| part.is_some());
				rows_events = 0;
				first_rows = None;
				let mut events = std::mem::take(&mut pending);
				let bytes = std::mem::take(&mut pending_bytes);
				for (column, n) in std::mem::take(&mut nulled) {
					*here.nulled.entry(column).or_default() += n;
				}
				let time = began_at.unwrap_or_else(|| i64::from(header.timestamp()) * 1_000_000);
				number(
					&mut events,
					&self.node,
					at,
					part.as_ref(),
					&rfc3339_micros(time),
				);
				if large.take().is_some()
					&& let Link::Place(door) = &mut *link
				{
					let body = SourceEvents {
						position: serde_json::to_value(&here)
							.map_err(|e| Stop::Retry(e.to_string()))?,
						lsn: format!("{lsn:016X}"),
						events,
					};
					door.end(&body).await.map_err(LinkError::from)?;
					self.live().await;
					sent = here.clone();
					sent_lsn = lsn;
					sent_at = Instant::now();
					asked_at = Instant::now();
				} else if !link.in_pieces() && !events.is_empty() {
					if waiting.to.is_none() {
						waiting.since = Instant::now();
					}
					waiting.events.append(&mut events);
					waiting.bytes += bytes;
					waiting.to = Some((here.clone(), lsn));
				} else if waiting.to.is_none()
					&& (!events.is_empty() || sent_at.elapsed() >= POSITION_EVERY)
				{
					self.push(link, (&sent, sent_lsn), (&here, lsn), events)
						.await?;
					sent = here.clone();
					sent_lsn = lsn;
					sent_at = Instant::now();
					asked_at = Instant::now();
				}
				above = lsn;
			}
		}
	}

	/// The committed transactions held back, to the project, and the place after them.
	pub(super) async fn send_waiting(
		&self,
		link: &mut Link,
		waiting: &mut Waiting,
		sent: &mut BinlogPosition,
		sent_lsn: &mut u64,
	) -> Result<(), Stop> {
		let Some((to, lsn)) = waiting.to.take() else {
			return Ok(());
		};
		waiting.bytes = 0;
		let events = std::mem::take(&mut waiting.events);
		dies_at("change");
		self.push(link, (&*sent, *sent_lsn), (&to, lsn), events)
			.await?;
		dies_at("changed");
		*sent = to;
		*sent_lsn = lsn;
		Ok(())
	}

	/// An event without its place (`stamp` gives it one).
	pub(super) fn event(
		&self,
		name: &str,
		op: Op,
		table: &Table,
		before: Option<Map<String, Json>>,
		after: Option<Map<String, Json>>,
	) -> Event {
		let row = after.as_ref().or(before.as_ref());
		let key: Map<String, Json> = table
			.key
			.iter()
			.map(|&i| {
				let column = &table.columns[i].name;
				(
					column.clone(),
					row.and_then(|r| r.get(column))
						.cloned()
						.unwrap_or(Json::Null),
				)
			})
			.collect();
		// The target is written by key: of what the row was, only the key it had is asked for (`statements_of`).
		let before = before.map(|mut row| {
			if matches!(self.home, Home::Place(_)) {
				row.retain(|column, _| key.contains_key(column));
			}
			row
		});
		Event {
			id: String::new(),
			node: self.node.clone(),
			lsn: String::new(),
			seq: 0,
			xid: None,
			commit_time: String::new(),
			schema: self.settings.database.clone(),
			table: name.to_string(),
			op,
			key: if op == Op::Truncate { Map::new() } else { key },
			before,
			after,
			unchanged: Vec::new(),
			source: Source::Outside,
			marker: None,
			more: false,
		}
	}
}
