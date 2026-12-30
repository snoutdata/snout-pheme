//! The first copy: every table read from one snapshot, page by page, with the binlog's place at that moment.

use super::*;

impl MySqlSource {
	/// The first copy; the binlog position to follow from. `unfinished` is an interrupted one's.
	pub(super) async fn first_copy(
		&mut self,
		link: &mut Link,
		mut copy: Conn,
		unfinished: Option<BinlogPosition>,
		foreign: Foreign,
	) -> Result<BinlogPosition, Stop> {
		let db = quote(&self.settings.database);
		let names: Vec<String> = self
			.settings
			.tables
			.iter()
			.map(|t| format!("{db}.{}", quote(t)))
			.collect();
		self.steps.within(STEP_WITHIN);
		let mut lock = self.connect().await?;
		if let Err(e) = lock
			.query_drop(format!("flush tables {} with read lock", names.join(", ")))
			.await
		{
			tracing::info!(connector = %self.id, error = %e, "FLUSH TABLES WITH READ LOCK refused; LOCK TABLES instead");
			let reads: Vec<String> = names.iter().map(|n| format!("{n} read")).collect();
			lock.query_drop(format!("lock tables {}", reads.join(", ")))
				.await?;
		}
		copy.query_drop(format!(
			"set session time_zone = '+00:00', session sql_mode = '', session net_write_timeout = {COPY_WAITS_SECS}"
		))
		.await?;
		// Under the lock no table changes: these are the snapshot's columns and the position's.
		let known = unfinished.as_ref().map(|p| p.tables.clone());
		let tables = self
			.load_tables(&mut copy, &known.unwrap_or_default())
			.await?;
		let keeps = !link.in_pieces();
		if keeps && !same_keys(&self.acting_keys(&mut copy, &tables).await?, &foreign.keys) {
			return Err(Stop::Retry(
				"the tables' foreign keys changed as the copy began".to_string(),
			));
		}
		copy.query_drop("set session transaction isolation level repeatable read")
			.await?;
		copy.query_drop("start transaction with consistent snapshot, read only")
			.await?;
		let (file, pos) = binlog_end(&mut lock).await?;
		lock.query_drop("unlock tables").await?;
		drop(lock);

		// The tied tables are copied whole from this snapshot, or were by an earlier try: with rows of two moments, a change
		// read again would have a parent take its children along, or point to one that is gone.
		let was_tied: Vec<String> = unfinished.as_ref().map_or(Vec::new(), |p| p.tied.clone());
		let new: Vec<String> = match &unfinished {
			// Beside running tables every added one begins empty: nobody knows of rows that are there already whether MySQL
			// still has them.
			None if self.joins.is_some() => tables.keys().cloned().collect(),
			_ => foreign
				.tied
				.iter()
				.filter(|t| !was_tied.contains(t))
				.cloned()
				.collect(),
		};
		let snapshot = BinlogPosition {
			file: file.clone(),
			pos,
			..BinlogPosition::default()
		}
		.numbered()?;
		let tied_from = (!foreign.tied.is_empty()).then_some(snapshot);

		// An interrupted copy keeps its first position and that place's columns.
		let mut at = match unfinished {
			// Kept with the rows, and the tables are as they were: this try goes on where the last one was.
			Some(p)
				if keeps
					&& p.tables == tables
					&& p.tied == foreign.tied
					&& same_keys(&p.keys, &foreign.keys)
					&& p.copied
						.as_ref()
						.is_some_and(|c| !p.tied.contains(&c.table)) =>
			{
				BinlogPosition {
					server: self.server.clone(),
					..p
				}
			}
			Some(p) => {
				let mut then = resume(
					BinlogPosition {
						copying: true,
						..p.clone()
					},
					tables.clone(),
				)?
				.tables;
				// The tied ones are followed from this snapshot, so with its columns.
				for name in &foreign.tied {
					then.insert(name.clone(), tables[name].clone());
				}
				BinlogPosition {
					copy_try: p.copy_try + u32::from(!keeps),
					route: self.route(link),
					keys: foreign.keys.clone(),
					tied: foreign.tied.clone(),
					tied_from,
					server: self.server.clone(),
					nulled: Counts::new(),
					copied: None,
					tables: then,
					..p
				}
			}
			None => BinlogPosition {
				file,
				pos,
				copying: true,
				copy_try: 1,
				server: self.server.clone(),
				file_time: None,
				tables: tables.clone(),
				nulled: Counts::new(),
				copied: None,
				route: self.route(link),
				keys: foreign.keys.clone(),
				tied: foreign.tied.clone(),
				tied_from,
				begun: 0,
				part: None,
				joins: self.joins.as_ref().map(|j| j.main.clone()),
			},
		};
		if at.copy_try > COPY_TRIES {
			return Err(Stop::Stopped(format!(
				"the first copy was interrupted {COPY_TRIES} times. Remove this source and add it again for a new one"
			)));
		}
		let base = at.numbered()?;
		let lsn = at.copy_lsn().unwrap_or(base);
		tracing::info!(connector = %self.id, file = %at.file, pos = at.pos, copy_try = at.copy_try, after_rows = at.copied.as_ref().map_or(0, |c| c.rows), "first copy");
		// Before any row: whatever happens to this copy, the next one starts where the binlog is
		// followed from now, and at a place of its own.
		// Below its rows, so the core takes none of them for a repeat; kept with the rows there is one place.
		let before = if keeps { lsn } else { lsn - 1 };
		// Those of the last try that are still copied: every row in them is that try's, since they were empty before it.
		let again: Vec<String> = was_tied
			.into_iter()
			.filter(|t| tables.contains_key(t))
			.collect();
		match &mut *link {
			Link::Place(door) if at.copied.is_none() && !(new.is_empty() && again.is_empty()) => {
				if !foreign.tied.is_empty() {
					tracing::info!(connector = %self.id, tables = foreign.tied.join(", "),
						"write nothing into these tables of the project until this program says the first copy is done. Foreign keys tie them to each other, so they are copied first and as one: if this program stops before all of them are copied, they are emptied and copied again. The other tables go on where they were");
				}
				if !again.is_empty() {
					tracing::warn!(connector = %self.id, tables = again.join(", "), "the copy of these tables did not end, so they start over");
				}
				let body = SourceEvents {
					position: serde_json::to_value(&at).map_err(|e| Stop::Retry(e.to_string()))?,
					lsn: format!("{before:016X}"),
					events: Vec::new(),
				};
				door.claim(
					&self.settings.database,
					&body,
					&new,
					&again,
					self.joins.is_some(),
				)
				.await
				.map_err(LinkError::from)?;
			}
			_ => self.save(link, &at, before).await?,
		}
		self.well(true).await;
		let commit_time = rfc3339_micros(now_micros());
		let mut seq: u32 = 0;
		// A page is sent once the next one is read, so the last page carries the finished position.
		let mut held: Option<Page> = None;
		let mut nulled = at.nulled.clone();
		let from_row = at.copied.clone();
		let mut rows_done = from_row.as_ref().map_or(0, |c| c.rows);
		// The tied ones first, parents before their children; then the others by name.
		let order: Vec<&String> = foreign
			.tied
			.iter()
			.chain(tables.keys().filter(|t| !foreign.tied.contains(t)))
			.collect();
		let begun = from_row
			.as_ref()
			.and_then(|c| order.iter().position(|t| **t == c.table));
		for (nth, name) in order.into_iter().enumerate() {
			let table = &tables[name];
			let resumed = match &from_row {
				Some(_) if begun.is_some_and(|b| nth < b) => continue,
				Some(c) if *name == c.table => Some(
					c.key
						.iter()
						.map(KeyPart::value)
						.collect::<Option<Vec<Value>>>()
						.ok_or_else(|| {
							Stop::Stopped(format!(
								"the place of the first copy in {name} does not read. {COPY_AGAIN}"
							))
						})?,
				),
				_ => None,
			};
			// The key once more behind the columns, as the next page is asked for by it.
			let list: Vec<String> = table
				.columns
				.iter()
				.filter(|c| !c.skipped)
				.map(|c| quote(&c.name))
				.chain(page_key(table).0)
				.collect();
			let read = list.len() - table.key.len();
			let ordered: Vec<String> = table.key_names().into_iter().map(quote).collect();
			let whole = format!("{db}.{}", quote(name));
			let from = format!("select {} from {whole}", list.join(", "));
			let order = format!("order by {} limit {PAGE}", ordered.join(", "));
			let mut last = resumed.clone();
			let mut sent: u64 = 0;
			let mut skipped = false;
			loop {
				self.steps.within(STEP_WITHIN);
				// Read row by row, and sent on whenever enough is held: rows may be of any size.
				let mut rows = match &last {
					None => copy.exec_iter(format!("{from} {order}"), ()).await?,
					Some(key) => {
						let (after, values) = after_key(table, key);
						copy.exec_iter(format!("{from} where {after} {order}"), values)
							.await?
					}
				};
				let mut count = 0;
				loop {
					let mut page = Vec::new();
					let mut bytes = 0;
					let mut ended = false;
					while bytes < HOLD_BYTES {
						let Some(row) = rows.next().await? else {
							ended = true;
							break;
						};
						count += 1;
						let mut values = row.unwrap();
						last = Some(values.split_off(read));
						if !skipped && passed_over(name, sent) {
							skipped = true;
							continue;
						}
						let full = self.table_row(name, table, values, &mut nulled)?;
						let mut e = self.event(name, Op::Read, table, None, Some(full));
						stamp(&mut e, &self.node, Position::new(lsn, seq), &commit_time);
						seq = seq.checked_add(1).ok_or_else(|| {
							Stop::Stopped("the tables have more than 4 billion rows".to_string())
						})?;
						sent += 1;
						bytes += e.weight();
						page.push(e);
					}
					if !page.is_empty() {
						rows_done += page.len() as u64;
						let copied = last
							.as_ref()
							.filter(|_| keeps)
							.and_then(|key| key.iter().map(KeyPart::of).collect::<Option<Vec<_>>>())
							.map(|key| Copied {
								table: name.clone(),
								key,
								rows: rows_done,
							});
						let next = Page {
							events: page,
							copied,
							nulled: nulled.clone(),
						};
						if let Some(page) = held.replace(next) {
							if keeps {
								at.copied = page.copied;
								at.nulled = page.nulled;
							}
							self.push_copied(link, (&at, lsn), (&at, lsn), page.events)
								.await?;
							dies_at("page");
							if at
								.copied
								.as_ref()
								.is_some_and(|c| !foreign.tied.contains(&c.table))
							{
								dies_at(if from_row.is_some() {
									"resumed"
								} else {
									"free page"
								});
							}
						}
					}
					if ended {
						break;
					}
				}
				drop(rows);
				if count < PAGE {
					break;
				}
			}
			// The same snapshot's own count: a page that passed over a row must never be called a copy.
			let (after, values) = match &resumed {
				None => (String::new(), Vec::new()),
				Some(key) => {
					let (after, values) = after_key(table, key);
					(format!(" where {after}"), values)
				}
			};
			let there: Option<u64> = copy
				.exec_first(format!("select count(*) from {whole}{after}"), values)
				.await?;
			check_count(name, sent, there.unwrap_or(0))?;
		}
		dies_at("last page");
		let copying = at.clone();
		at.copying = false;
		at.copy_try = 0;
		at.copied = None;
		at.nulled = nulled;
		match held {
			None => self.save(link, &at, before).await?,
			Some(page) => {
				self.push_copied(link, (&copying, lsn), (&at, lsn), page.events)
					.await?;
			}
		}
		dies_at("done");
		copy.query_drop("commit").await?;
		tracing::info!(connector = %self.id, rows = rows_done, "first copy done");
		// Followed from the position itself; every change after it is past the copied rows.
		Ok(BinlogPosition {
			copy_try: copying.copy_try,
			..at
		})
	}

	/// A page of the first copy. Where the place is kept with the rows, a project that went away is waited for with the
	/// snapshot still open: the same rows go again, and no table starts over.
	pub(super) async fn push_copied(
		&self,
		link: &mut Link,
		from: (&BinlogPosition, u64),
		to: (&BinlogPosition, u64),
		events: Vec<Event>,
	) -> Result<(), Stop> {
		if link.in_pieces() {
			return self.push(link, from, to, events).await;
		}
		let began = Instant::now();
		let mut attempts = 0;
		// The place before this page, as last answered: the connection may be gone already.
		let before = match &*link {
			Link::Place(door) => door.last(),
			Link::Core(_) => None,
		};
		let after = serde_json::to_value(to.0).map_err(|e| Stop::Retry(e.to_string()))?;
		let body = SourceEvents {
			position: after.clone(),
			lsn: format!("{:016X}", to.1),
			events,
		};
		let mut why = match self.told(link, &body).await {
			Err(Stop::Retry(why)) if before.is_some() => why,
			ended => return ended,
		};
		loop {
			attempts += 1;
			if began.elapsed() > HOLD_COPY {
				return Err(Stop::Retry(why));
			}
			tracing::warn!(connector = %self.id, attempts, error = %why, "the project did not take a page of the first copy; it goes again");
			let said = Some(why.clone());
			self.home
				.report(&self.id, ChildState::Retrying, said, attempts)
				.await;
			tokio::time::sleep(Backoff::STANDARD.after(attempts)).await;
			let opened = match self.home.link(&self.id).await {
				Ok(mut next) => next.position().await.map(|p| (next, p.position)),
				Err(e) => Err(e),
			};
			let (mut next, place) = match opened.map_err(Stop::from) {
				Ok(opened) => opened,
				Err(Stop::Retry(e)) => {
					why = e;
					continue;
				}
				Err(stop) => return Err(stop),
			};
			// Another program had it in between: from the start, by what it left.
			if place != before && place.as_ref() != Some(&after) {
				return Err(Stop::Retry(why));
			}
			if let (Link::Place(broken), Link::Place(next)) = (&*link, &mut next) {
				next.follows(broken);
			}
			*link = next;
			match self.told(link, &body).await {
				Err(Stop::Retry(e)) => why = e,
				ended => {
					self.well(is_copying(&body.position)).await;
					return ended;
				}
			}
		}
	}
}
