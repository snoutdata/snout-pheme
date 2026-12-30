//! Foreign keys that change rows by themselves (`ON DELETE CASCADE`, `SET NULL`, and on update), for
//! a source started from a settings file (`settings.rs`). MySQL writes the parent's change to its binlog and not the children's, so the target
//! has to make the same change by itself: it must have the same key with the same rules. What does not match is
//! refused before a row is copied, with the statement that would make it match.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::connect::quote_ident;

/// What a parent's change does to its children.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rule {
	/// `RESTRICT` or `NO ACTION`: nothing.
	Stay,
	Cascade,
	SetNull,
	Other,
}

impl Rule {
	/// MySQL's word for it, or the letter of Postgres's catalog.
	pub fn of(word: &str) -> Rule {
		match word {
			"RESTRICT" | "NO ACTION" | "a" | "r" => Rule::Stay,
			"CASCADE" | "c" => Rule::Cascade,
			"SET NULL" | "n" => Rule::SetNull,
			_ => Rule::Other,
		}
	}

	fn sql(self) -> &'static str {
		match self {
			Rule::Stay => "no action",
			Rule::Cascade => "cascade",
			Rule::SetNull => "set null",
			Rule::Other => "set default",
		}
	}
}

/// One key, its tables by the source's names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignKey {
	pub name: String,
	pub child: String,
	pub parent: String,
	/// The child's column and the parent's, each pair.
	pub columns: BTreeSet<(String, String)>,
	pub on_delete: Rule,
	pub on_update: Rule,
}

impl ForeignKey {
	pub fn acts(&self) -> bool {
		self.on_delete != Rule::Stay || self.on_update != Rule::Stay
	}

	/// By what it does, whatever its name.
	pub fn same(&self, other: &ForeignKey) -> bool {
		self.child == other.child
			&& self.parent == other.parent
			&& self.columns == other.columns
			&& self.on_delete == other.on_delete
			&& self.on_update == other.on_update
	}

	/// The statement that makes it, in the target's schema.
	fn sql(&self, schema: &str) -> String {
		let list = |of: fn(&(String, String)) -> &String| {
			let names: Vec<String> = self.columns.iter().map(|c| quote_ident(of(c))).collect();
			names.join(", ")
		};
		let schema = quote_ident(schema);
		format!(
			"alter table {schema}.{} add foreign key ({}) references {schema}.{} ({}) on delete {} on update {}",
			quote_ident(&self.child),
			list(|c| &c.0),
			quote_ident(&self.parent),
			list(|c| &c.1),
			self.on_delete.sql(),
			self.on_update.sql()
		)
	}
}

/// The same keys, in any order. One that is there twice changes the same rows as once.
pub fn same_keys(a: &[ForeignKey], b: &[ForeignKey]) -> bool {
	let within = |a: &[ForeignKey], b: &[ForeignKey]| a.iter().all(|x| b.iter().any(|y| x.same(y)));
	within(a, b) && within(b, a)
}

/// What the copy has to know of the keys between its tables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Foreign {
	/// The source's keys that change rows by themselves.
	pub keys: Vec<ForeignKey>,
	/// The tables the project's keys tie to each other, each after the ones it points to. They are right only
	/// together, as of one moment: they are copied from one snapshot, or again.
	pub tied: Vec<String>,
}

/// The source's keys against the target's, or why this copy cannot be right. `copying`: rows are still to be copied.
pub fn check(
	tables: &[String],
	source: &[ForeignKey],
	target: &[ForeignKey],
	schema: &str,
	copying: bool,
) -> Result<Foreign, String> {
	let (known, problems) = look(tables, source, target, schema, copying);
	match problems.into_iter().next() {
		Some(first) => Err(first),
		None => Ok(known),
	}
}

/// The same, with every reason there is.
pub fn look(
	tables: &[String],
	source: &[ForeignKey],
	target: &[ForeignKey],
	schema: &str,
	copying: bool,
) -> (Foreign, Vec<String>) {
	let mut problems = Vec::new();
	let copied = |t: &String| tables.contains(t);
	let acting: Vec<&ForeignKey> = source.iter().filter(|k| k.acts()).collect();
	for key in &acting {
		let ForeignKey {
			name,
			child,
			parent,
			..
		} = key;
		let why =
			"MySQL changes its rows with their parent's and does not write that to the binlog";
		if !copied(parent) {
			problems.push(format!(
				"{child} has the foreign key {name} to {parent}: {why}, so {parent} has to be copied too. Add {parent} to the tables, or take {child} out, and start this program again"
			));
			continue;
		}
		if child == parent {
			problems.push(format!(
				"{child} has the foreign key {name} to itself: {why}, and this program cannot copy such a table yet. Take {child} out, and start this program again"
			));
			continue;
		}
		if !target.iter().any(|t| t.same(key)) {
			problems.push(format!(
				"{child} has the foreign key {name} to {parent}: {why}. The project's tables need the same key, to make the same changes by themselves. Start this program again once this has run in the project: {}",
				key.sql(schema)
			));
			continue;
		}
	}
	// One the source has not would change rows the source kept.
	for key in target
		.iter()
		.filter(|k| k.acts() && copied(&k.child) && copied(&k.parent))
		.filter(|k| {
			// With no equal of the source's key on the same columns, that it has another rule was told above.
			let on = |s: &ForeignKey| {
				s.child == k.child && s.parent == k.parent && s.columns == k.columns
			};
			let missed = |s: &ForeignKey| !target.iter().any(|t| t.same(s));
			!acting.iter().any(|s| s.same(k) || (on(s) && missed(s)))
		}) {
		problems.push(format!(
			"in the project, {} has the foreign key {} to {} (on delete {}, on update {}), which MySQL's table has not: it would change rows that MySQL keeps. Make the two the same, and start this program again",
			key.child,
			key.name,
			key.parent,
			key.on_delete.sql(),
			key.on_update.sql()
		));
	}
	let between: Vec<&ForeignKey> = target
		.iter()
		.filter(|k| copied(&k.child) && copied(&k.parent))
		.collect();
	for own in between.iter().filter(|k| copying && k.child == k.parent) {
		problems.push(format!(
			"in the project, {} has the foreign key {} to itself, so its rows cannot be copied in the order of their key. Drop it there, start this program again, and add it once the first copy is done",
			own.child, own.name
		));
	}
	let ties: Vec<String> = tables
		.iter()
		.filter(|t| {
			between
				.iter()
				.any(|k| k.child != k.parent && (k.child == **t || k.parent == **t))
		})
		.cloned()
		.collect();
	let tied = match parents_first(&ties, &between) {
		Some(order) => order,
		None if copying => {
			problems.push(
				"the foreign keys between the project's tables go round in a circle, so no table can be copied before the ones it points to. Drop one that changes no rows there, start this program again, and add it once the first copy is done; or take one of the tables out"
					.to_string(),
			);
			ties
		}
		None => ties,
	};
	let keys = acting.into_iter().cloned().collect();
	(Foreign { keys, tied }, problems)
}

/// Of a source's keys that change rows by themselves, those between an added table (`own`) and another of the copy, each said
/// as the reason why that table cannot be added to the copy `main`.
pub fn acts_across(
	main: &str,
	own: &[String],
	others: &[String],
	source: &[ForeignKey],
) -> Vec<String> {
	let keys = across(own, others, source).into_iter().filter(|k| k.acts());
	keys.map(|key| {
	let added = if own.contains(&key.child) {
		&key.child
	} else {
		&key.parent
	};
	format!(
		"{} has the foreign key {} to {}: MySQL changes its rows with their parent's and does not write that to the binlog, so the two have to be \
		 copied together from the beginning. {added} cannot be added to a copy that runs. Take it out of the tables, or make a new first copy of them \
		 all: stop this program, empty them all in the project, delete the row {main} in pheme.place and start it again. Until then the other tables go on",
		key.child, key.name, key.parent
	)
	})
	.collect()
}

/// The keys between a table of `own` and one of `others`.
pub fn across<'a>(
	own: &[String],
	others: &[String],
	keys: &'a [ForeignKey],
) -> Vec<&'a ForeignKey> {
	let between = |a: &String, b: &String| own.contains(a) && others.contains(b);
	keys.iter()
		.filter(|k| between(&k.child, &k.parent) || between(&k.parent, &k.child))
		.collect()
}

/// What to do about such a key in the project. `whole`: the key as Postgres writes it down.
pub fn tied_across(key: &ForeignKey, schema: &str, whole: &str) -> String {
	let (table, name) = (
		format!("{}.{}", quote_ident(schema), quote_ident(&key.child)),
		quote_ident(&key.name),
	);
	let whole = whole.trim_end().trim_end_matches("NOT VALID").trim_end();
	format!(
		"in the project, {} has the foreign key {} to {}. Until an added table has caught up with the others, it is at another moment than they are, \
		 so a row could be refused for a parent that is on its way. Drop the key now: alter table {table} drop constraint {name}; then start this \
		 program again. Once the table is live, add it back: alter table {table} add constraint {name} {whole} not valid; and then: \
		 alter table {table} validate constraint {name}. The other tables go on",
		key.child, key.name, key.parent
	)
}

/// The tables by name, but each after its parents; `None` for a circle.
fn parents_first(tables: &[String], keys: &[&ForeignKey]) -> Option<Vec<String>> {
	let mut waits: BTreeMap<&String, BTreeSet<&String>> =
		tables.iter().map(|t| (t, BTreeSet::new())).collect();
	for key in keys.iter().filter(|k| k.child != k.parent) {
		waits.get_mut(&key.child)?.insert(&key.parent);
	}
	let mut order: Vec<String> = Vec::new();
	while !waits.is_empty() {
		let next = *waits
			.iter()
			.find(|(_, parents)| parents.iter().all(|p| order.contains(p)))?
			.0;
		waits.remove(next);
		order.push(next.clone());
	}
	Some(order)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_key_between_an_added_table_and_a_running_one() {
		let (own, others) = (names(&["lines"]), names(&["orders", "users"]));
		let quiet = key("lines", "orders", "RESTRICT", "NO ACTION");
		let within = key("orders", "users", "CASCADE", "NO ACTION");
		assert_eq!(
			acts_across("shop", &own, &others, &[quiet.clone(), within.clone()]),
			Vec::<String>::new()
		);
		for acts in [
			key("lines", "orders", "CASCADE", "a"),
			key("orders", "lines", "a", "SET NULL"),
		] {
			let said = acts_across("shop", &own, &others, &[within.clone(), acts]).remove(0);
			assert!(
				said.contains("lines cannot be added to a copy that runs"),
				"{said}"
			);
			assert!(
				said.contains("delete the row shop in pheme.place"),
				"{said}"
			);
		}

		let there = [within, quiet.clone()];
		assert_eq!(across(&own, &others, &there), [&quiet]);
		let whole = "FOREIGN KEY (p) REFERENCES public.orders(id) DEFERRABLE NOT VALID";
		let said = tied_across(&quiet, "public", whole);
		for statement in [
			"alter table \"public\".\"lines\" drop constraint \"lines_fk\";",
			"alter table \"public\".\"lines\" add constraint \"lines_fk\" FOREIGN KEY (p) REFERENCES public.orders(id) DEFERRABLE not valid;",
			"alter table \"public\".\"lines\" validate constraint \"lines_fk\".",
		] {
			assert!(said.contains(statement), "{said}");
		}
	}

	fn key(child: &str, parent: &str, on_delete: &str, on_update: &str) -> ForeignKey {
		ForeignKey {
			name: format!("{child}_fk"),
			child: child.into(),
			parent: parent.into(),
			columns: BTreeSet::from([("p".to_string(), "id".to_string())]),
			on_delete: Rule::of(on_delete),
			on_update: Rule::of(on_update),
		}
	}

	fn names(list: &[&str]) -> Vec<String> {
		list.iter().map(|t| t.to_string()).collect()
	}

	#[test]
	fn the_same_key_on_both_sides() {
		let tables = names(&["a_child", "b_parent", "c"]);
		let source = [key("a_child", "b_parent", "CASCADE", "RESTRICT")];
		let known = check(
			&tables,
			&source,
			&[key("a_child", "b_parent", "c", "a")],
			"public",
			true,
		)
		.unwrap();
		assert_eq!(known.tied, names(&["b_parent", "a_child"]));
		assert!(same_keys(&known.keys, &source));
		// None there, or with another rule: refused, with the statement that makes it.
		for target in [vec![], vec![key("a_child", "b_parent", "n", "a")]] {
			let why = check(&tables, &source, &target, "public", true).unwrap_err();
			assert!(
				why.ends_with(
					r#"alter table "public"."a_child" add foreign key ("p") references "public"."b_parent" ("id") on delete cascade on update no action"#
				),
				"{why}"
			);
		}
	}

	#[test]
	fn what_cannot_be_right_is_refused() {
		let refused = |tables: &[&str], source: &[ForeignKey], target: &[ForeignKey]| {
			check(&names(tables), source, target, "public", true).unwrap_err()
		};
		let child = key("child", "parent", "SET NULL", "CASCADE");
		assert!(
			refused(&["child"], std::slice::from_ref(&child), &[])
				.contains("parent has to be copied too")
		);
		let own = key("t", "t", "CASCADE", "RESTRICT");
		assert!(
			refused(
				&["t"],
				std::slice::from_ref(&own),
				std::slice::from_ref(&own)
			)
			.contains("to itself")
		);
		// The target's alone.
		let alone = refused(
			&["child", "parent"],
			&[],
			&[key("child", "parent", "c", "a")],
		);
		assert!(alone.contains("would change rows that MySQL keeps"));
		let round = [
			key("a", "b", "CASCADE", "RESTRICT"),
			key("b", "a", "CASCADE", "RESTRICT"),
		];
		assert!(refused(&["a", "b"], &round, &round).contains("in a circle"));
	}

	/// The project's own second key on the same column does more than MySQL does, though the first is right.
	#[test]
	fn a_second_key_on_the_same_column_is_refused() {
		let tables = names(&["items", "orders"]);
		let source = [key("items", "orders", "CASCADE", "NO ACTION")];
		let second = key("items", "orders", "SET NULL", "NO ACTION");
		for copying in [true, false] {
			let both = [source[0].clone(), second.clone()];
			let (_, problems) = look(&tables, &source, &both, "public", copying);
			assert_eq!(problems.len(), 1, "{problems:?}");
			assert!(problems[0].contains("would change rows that MySQL keeps"));
		}
		// Alone, it is the one key with another rule: told once, by what has to be run.
		let (_, problems) = look(&tables, &source, &[second], "public", true);
		assert_eq!(problems.len(), 1, "{problems:?}");
		assert!(problems[0].contains("need the same key"));
	}

	/// The same key twice changes the same rows as once, on either side.
	#[test]
	fn the_same_key_twice_is_as_good_as_once() {
		let one = [key("items", "orders", "CASCADE", "NO ACTION")];
		let twice = [one[0].clone(), one[0].clone()];
		let other = [key("items", "orders", "SET NULL", "NO ACTION")];
		let more = [one[0].clone(), other[0].clone()];
		assert!(same_keys(&twice, &one) && same_keys(&one, &twice));
		for (a, b) in [
			(&one[..], &other[..]),
			(&one, &more),
			(&more, &one),
			(&one, &[]),
			(&[], &one),
		] {
			assert!(!same_keys(a, b), "{a:?} {b:?}");
		}
		assert!(
			look(&names(&["items", "orders"]), &one, &twice, "public", true)
				.1
				.is_empty()
		);
	}

	#[test]
	fn keys_that_do_nothing_tie_only_in_the_project() {
		let tables = names(&["a", "b", "c"]);
		let plain = [key("a", "b", "RESTRICT", "NO ACTION")];
		let there = check(&tables, &plain, &[], "public", true).unwrap();
		assert_eq!(there, Foreign::default());
		let here = check(&tables, &[], &plain, "public", true).unwrap();
		assert!(here.keys.is_empty());
		assert_eq!(here.tied, names(&["b", "a"]));
		// To itself: in the way of the copy only.
		let own = [key("a", "a", "a", "a")];
		assert!(check(&tables, &own, &own, "public", true).is_err());
		assert!(check(&tables, &own, &own, "public", false).is_ok());
	}
}
