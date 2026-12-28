//! `snout-pheme check <settings.json>`: everything that would stop a copy, all at once, on both sides, before
//! one is started. It takes no lock, saves no place, copies and changes nothing. What it finds at the source
//! is found by the same code a run is stopped by (`look_at`, `binlog_problems`, `foreign::look`).

use super::rights::may_lock;
use super::*;
use crate::connect::fit::{Found, Ours, fit};
use crate::connect::quote_ident;

/// MySQL's "access denied; you need … for this operation".
const NOT_ALLOWED: u16 = 1227;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Checked {
	pub database: String,
	/// The tables whose columns were read. None read is never a pass.
	pub tables: usize,
	pub asked: usize,
	pub found: Found,
}

impl Checked {
	pub fn passed(&self) -> bool {
		self.tables > 0 && self.tables == self.asked && self.found.problems.is_empty()
	}

	pub fn text(&self) -> String {
		let mut out = String::new();
		for p in &self.found.problems {
			out.push_str(&format!("PROBLEM   {p}\n"));
		}
		for n in &self.found.notes {
			out.push_str(&format!("MAY STOP  {n}\n"));
		}
		let end = match (self.passed(), self.tables) {
			(true, _) => "The copy can start",
			(false, 0) => "No table was looked at, so this says nothing about the copy",
			(false, _) => "The copy would stop",
		};
		out.push_str(&format!(
			"Looked at {} of {} tables of {}: {} problems, {} things that may stop it later. {end}.\n\
			 Nothing was copied or changed. Not looked at: the rows themselves (a zero date, a number too large), and whether another session would hold up the short lock a first copy begins with.\n",
			self.tables, self.asked, self.database, self.found.problems.len(), self.found.notes.len()
		));
		out
	}
}

impl MySqlSource {
	/// Everything that is in the way of this source, or why it could not be looked at.
	pub async fn check(&mut self) -> Result<Checked, String> {
		let Home::Place(target) = self.home.clone() else {
			return Err("only a source from a settings file is checked this way".to_string());
		};
		let look = target
			.look()
			.await
			.map_err(|e| format!("the project: {e}"))?;
		let checked = self.check_with(&target, &look).await;
		look.done().await;
		checked.map_err(|stop| match stop {
			Stop::Retry(why) | Stop::Stopped(why) => why,
		})
	}

	async fn check_with(
		&mut self,
		target: &Target,
		look: &crate::connect::place::look::Look,
	) -> Result<Checked, Stop> {
		let project = |e| Stop::from(LinkError::from(e));
		let mut conn = self.connect().await.map_err(|stop| match stop {
			Stop::Retry(why) | Stop::Stopped(why) => Stop::Retry(format!("MySQL: {why}")),
		})?;
		let database = self.settings.database.clone();
		let names = self.settings.tables.clone();
		let mut found = Found::default();
		match binlog_problems(&mut conn, &database).await {
			Ok(problems) => found.problems.extend(problems),
			Err(Stop::Retry(why) | Stop::Stopped(why)) => {
				found.problems.push(format!("MySQL's binlog: {why}"))
			}
		}
		if let Err(mysql_async::Error::Server(e)) =
			conn.query_drop("show binlog events limit 1").await
			&& e.code == NOT_ALLOWED
		{
			found.problems.push(format!(
				"the login {0} may not read MySQL's binlog. Run there: grant replication slave, replication client on *.* to '{0}'@'%'",
				self.secret.username
			));
		}
		self.fold = folds(&mut conn).await?;

		let schema = target.schema_of(&database);
		let begun = target.begun(look).await.map_err(project)?;
		found.problems.extend(begun.problem);
		if begun.copying && !may_lock(&mut conn, &database).await? {
			found.problems.push(format!(
				"the login {0} may not lock the tables of {database}, which the first copy does for a moment. Run there: grant select, lock tables on {1}.* to '{0}'@'%'",
				self.secret.username, quote(&database)
			));
		}
		let theirs = look.tables(&schema, &names).await.map_err(project)?;
		let mut tables = BTreeMap::new();
		let mut samples = Vec::new();
		let mut read = 0;
		for name in &names {
			let seen = self.look_at(&mut conn, name, None).await?;
			found.problems.extend(seen.problems);
			if seen.columns.is_empty() {
				continue;
			}
			read += 1;
			let (key, unique) = seen.key.unwrap_or_default();
			let ours = Ours {
				key: key.iter().map(|&i| seen.columns[i].name.clone()).collect(),
				columns: seen.columns.clone(),
				nullable: seen.nullable,
				skip: self.skip_of(name).to_vec(),
			};
			let whole = format!("{}.{}", quote_ident(&schema), quote_ident(name));
			let (more, values) = fit(
				name,
				&whole,
				&ours,
				theirs.get(name),
				&look.login,
				begun.copying,
			);
			found.problems.extend(more.problems);
			found.notes.extend(more.notes);
			samples.extend(values);
			tables.insert(
				name.clone(),
				Table {
					columns: seen.columns,
					key,
					unique,
					ahead: None,
				},
			);
		}
		for s in look.refused(&samples).await.map_err(project)? {
			let list = if s.ordinary {
				&mut found.problems
			} else {
				&mut found.notes
			};
			list.push(s.refused.clone());
		}

		let source = self.every_acting_key(&mut conn, &tables).await?;
		found.problems.extend(self.keys_left_out(&source));
		let there = look.keys(&schema).await.map_err(project)?;
		let (foreign, problems) = foreign::look(&names, &source, &there, &schema, begun.copying);
		found.problems.extend(problems);
		if !begun.known {
			let seen: Vec<String> = foreign
				.tied
				.into_iter()
				.filter(|t| theirs.get(t).is_some_and(|t| t.writes))
				.collect();
			for t in look.filled(&schema, &seen).await.map_err(project)? {
				found.problems.push(format!(
					"{t}: it has rows in the project already. Foreign keys tie it to other tables of this copy, and such tables have to be empty before their first copy. Empty it there if its rows may go"
				));
			}
		}
		Ok(Checked {
			database,
			tables: read,
			asked: names.len(),
			found,
		})
	}
}

#[cfg(test)]
mod tests;
