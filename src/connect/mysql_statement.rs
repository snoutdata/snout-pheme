//! What a statement in MySQL's binlog means for the tables a source reads. Row changes come as row
//! events; a statement is a transaction's edge, DDL, or a change to a table that no row event tells
//! of, which the source must never pass over in silence.

/// What one statement does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Statement {
	Begin,
	Commit,
	Rollback,
	/// `XA START`: the rows that follow are not committed when the group ends.
	XaStart,
	/// Nothing to a listed table.
	Other,
	/// This listed table was emptied.
	Truncate(String),
	/// These listed tables' columns may have changed, and how, when the statement is one that is read whole.
	Alters(Vec<String>, Change),
	/// A listed table's rows changed, or went, with no row event: the sentence that says how.
	Breaks(String),
}

/// What a statement does to its table's columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
	/// Nothing: indexes, keys and constraints alone.
	Keys,
	/// Exactly these.
	Columns(Vec<Step>),
	/// Anything else: only the table itself says what it is now.
	Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
	Add(String, Where),
	Drop(String),
	Rename(String, String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Where {
	Last,
	First,
	After(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
	/// A bare word: a keyword or a name.
	Word(String),
	/// A quoted name (or, under ANSI_QUOTES or not, anything in double quotes).
	Name(String),
	Mark(char),
}

impl Token {
	fn is(&self, word: &str) -> bool {
		matches!(self, Token::Word(w) if w.eq_ignore_ascii_case(word))
	}

	fn name(&self) -> Option<&str> {
		match self {
			Token::Word(w) | Token::Name(w) => Some(w),
			Token::Mark(_) => None,
		}
	}
}

/// The statement's words, names and marks, without its comments and its string values. What a
/// `/*! … */` holds MySQL runs, so it is read.
fn tokens(sql: &str) -> Vec<Token> {
	let mut out = Vec::new();
	let mut chars = sql.chars().peekable();
	let mut executable = false;
	while let Some(c) = chars.next() {
		match c {
			'/' if chars.peek() == Some(&'*') => {
				chars.next();
				// MariaDB has `/*M!` too.
				if chars.peek() == Some(&'M') {
					chars.next();
				}
				if chars.peek() == Some(&'!') {
					chars.next();
					while chars.next_if(char::is_ascii_digit).is_some() {}
					executable = true;
					continue;
				}
				let mut last = ' ';
				for c in chars.by_ref() {
					if last == '*' && c == '/' {
						break;
					}
					last = c;
				}
			}
			'*' if executable && chars.peek() == Some(&'/') => {
				chars.next();
				executable = false;
			}
			'#' => while chars.next_if(|c| *c != '\n').is_some() {},
			'-' if chars.peek() == Some(&'-') => {
				chars.next();
				// `--` is a comment only before white space or the end.
				if chars.peek().is_none_or(|c| c.is_whitespace()) {
					while chars.next_if(|c| *c != '\n').is_some() {}
				} else {
					out.extend([Token::Mark('-'), Token::Mark('-')]);
				}
			}
			'`' | '"' | '\'' => {
				let mut text = String::new();
				while let Some(q) = chars.next() {
					if q == c {
						if chars.next_if_eq(&c).is_none() {
							break;
						}
					} else if q == '\\' && c != '`' {
						text.extend(chars.next());
						continue;
					}
					text.push(q);
				}
				if c != '\'' {
					out.push(Token::Name(text));
				}
			}
			c if c.is_alphanumeric() || c == '_' || c == '$' || c == '@' => {
				let mut word = String::from(c);
				while let Some(c) =
					chars.next_if(|c| c.is_alphanumeric() || *c == '_' || *c == '$' || *c == '@')
				{
					word.push(c);
				}
				out.push(Token::Word(word));
			}
			c if c.is_whitespace() => {}
			c => out.push(Token::Mark(c)),
		}
	}
	out
}

/// Every listed table these tokens name, `t` or `schema.t`, once each.
fn named(
	tokens: &[Token],
	default_schema: &str,
	listed: &dyn Fn(&str, &str) -> Option<String>,
) -> Vec<String> {
	let mut out: Vec<String> = Vec::new();
	for (i, token) in tokens.iter().enumerate() {
		let Some(name) = token.name() else {
			continue;
		};
		let schema = if i >= 2 && tokens[i - 1] == Token::Mark('.') {
			tokens[i - 2].name()
		} else {
			Some(default_schema)
		};
		if let Some(table) = schema.and_then(|s| listed(s, name))
			&& !out.contains(&table)
		{
			out.push(table);
		}
	}
	out
}

/// The name at `i`, `t` or `schema.t`, as a listed table, and where the tokens after it begin.
fn target(
	tokens: &[Token],
	i: usize,
	default_schema: &str,
	listed: &dyn Fn(&str, &str) -> Option<String>,
) -> Option<(String, usize)> {
	let first = tokens.get(i)?.name()?;
	if tokens.get(i + 1) == Some(&Token::Mark('.')) {
		return Some((listed(first, tokens.get(i + 2)?.name()?)?, i + 3));
	}
	Some((listed(default_schema, first)?, i + 1))
}

/// The one table a statement alters and what it does to its columns, when every part of it is known.
fn change_of(
	tokens: &[Token],
	default_schema: &str,
	listed: &dyn Fn(&str, &str) -> Option<String>,
) -> Option<(String, Change)> {
	let word = |i: usize, w: &str| tokens.get(i).is_some_and(|t| t.is(w));
	let index = tokens.iter().take(4).any(|t| t.is("index"));
	if (word(0, "create") || word(0, "drop")) && index {
		let on = tokens.iter().position(|t| t.is("on"))?;
		let (table, _) = target(tokens, on + 1, default_schema, listed)?;
		return Some((table, Change::Keys));
	}
	if !(word(0, "alter") && word(1, "table")) {
		return None;
	}
	let (table, rest) = target(tokens, 2, default_schema, listed)?;
	// A partition clause may follow the last part with no comma.
	if tokens[rest..].iter().any(|t| t.is("partition")) {
		return None;
	}
	let mut depth = 0;
	let parts = tokens[rest..].split(|t| {
		match t {
			Token::Mark('(') => depth += 1,
			Token::Mark(')') => depth -= 1,
			_ => {}
		}
		depth == 0 && matches!(t, Token::Mark(',' | ';'))
	});
	let mut steps = Vec::new();
	for part in parts.filter(|p| !p.is_empty()) {
		steps.extend(step_of(part)?);
	}
	Some((
		table,
		if steps.is_empty() {
			Change::Keys
		} else {
			Change::Columns(steps)
		},
	))
}

/// One part of an ALTER TABLE: None when it is not known, no step when it leaves the columns alone.
fn step_of(part: &[Token]) -> Option<Option<Step>> {
	const KEYS: [&str; 9] = [
		"index",
		"key",
		"unique",
		"primary",
		"fulltext",
		"spatial",
		"constraint",
		"foreign",
		"check",
	];
	let second = part.get(1)?;
	let is_key = KEYS.iter().any(|k| second.is(k));
	let (verb, column) = (&part[0], second.is("column"));
	// The column's name and what follows it, with or without the word COLUMN.
	let named = &part[if column { 2 } else { 1 }..];
	let name = || {
		named
			.first()
			.filter(|t| !t.is("if"))
			.and_then(Token::name)
			.map(str::to_string)
	};
	if verb.is("algorithm") || verb.is("lock") {
		return Some(None);
	}
	if is_key && (verb.is("add") || verb.is("drop") || verb.is("rename")) {
		return Some(None);
	}
	if verb.is("alter") && second.is("index") {
		return Some(None);
	}
	if verb.is("add") {
		let name = name()?;
		let place = match named {
			[_, .., after, y] if after.is("after") => Where::After(y.name()?.to_string()),
			[_, .., last] if last.is("first") => Where::First,
			[_, _, ..] => Where::Last,
			_ => return None,
		};
		return Some(Some(Step::Add(name, place)));
	}
	if verb.is("drop") {
		let name = name()?;
		// RESTRICT and CASCADE may follow, and mean nothing.
		return (named.len() <= 2).then_some(Some(Step::Drop(name)));
	}
	if verb.is("rename") && column {
		let [_, to, new] = named else {
			return None;
		};
		return to
			.is("to")
			.then(|| Some(Some(Step::Rename(name()?, new.name()?.to_string()))))?;
	}
	None
}

/// What a statement makes, changes or drops: the first of these words in it, whatever stands before (`or replace`, a definer).
const KINDS: [&str; 12] = [
	"table",
	"index",
	"view",
	"trigger",
	"procedure",
	"function",
	"event",
	"database",
	"schema",
	"user",
	"role",
	"server",
];

/// Whether it only names the listed tables: rights on them, their statistics, something made beside them. Their columns and
/// rows stay, and what a trigger or a procedure does later is in the binlog as rows.
fn only_names(
	tokens: &[Token],
	default_schema: &str,
	listed: &dyn Fn(&str, &str) -> Option<String>,
) -> bool {
	let first = |words: &[&str]| {
		tokens
			.first()
			.is_some_and(|t| words.iter().any(|w| t.is(w)))
	};
	if first(&["grant", "revoke"]) {
		return true;
	}
	// MariaDB's `analyze update …` does the update.
	if first(&["analyze", "optimize"]) {
		return tokens
			.iter()
			.skip(1)
			.take(2)
			.any(|t| t.is("table") || t.is("tables"));
	}
	if !first(&["create", "alter", "drop"]) {
		return false;
	}
	let Some(at) = tokens.iter().position(|t| KINDS.iter().any(|k| t.is(k))) else {
		return false;
	};
	if ["view", "trigger", "procedure", "function", "event"]
		.iter()
		.any(|k| tokens[at].is(k))
	{
		return true;
	}
	// Another table, which this one is copied into or pointed to by. One that is given a listed name was told before.
	let mut of = at + 1;
	while ["if", "not", "exists"]
		.iter()
		.any(|w| tokens.get(of).is_some_and(|t| t.is(w)))
	{
		of += 1;
	}
	tokens[at].is("table")
		&& tokens.get(of).is_some_and(|t| t.name().is_some())
		&& target(tokens, of, default_schema, listed).is_none()
}

/// Read one statement; `listed` gives a table the source reads its name, from a schema and a table.
pub fn read(
	sql: &str,
	default_schema: &str,
	database: &str,
	listed: &dyn Fn(&str, &str) -> Option<String>,
) -> Statement {
	let tokens = tokens(sql);
	let Some(first) = tokens.first() else {
		return Statement::Other;
	};
	let at = |i: usize, word: &str| tokens.get(i).is_some_and(|t| t.is(word));
	let has = |word: &str| tokens.iter().any(|t| t.is(word));
	if first.is("begin") {
		return Statement::Begin;
	}
	if first.is("commit") {
		return Statement::Commit;
	}
	if first.is("rollback") {
		return Statement::Rollback;
	}
	if first.is("savepoint") || first.is("release") {
		return Statement::Other;
	}
	if first.is("xa") {
		return if at(1, "start") || at(1, "begin") {
			Statement::XaStart
		} else {
			Statement::Other
		};
	}
	if first.is("drop") && (at(1, "database") || at(1, "schema")) {
		let gone = tokens
			.last()
			.and_then(Token::name)
			.is_some_and(|n| n.eq_ignore_ascii_case(database));
		return if gone {
			Statement::Breaks(format!("the database {database} was dropped"))
		} else {
			Statement::Other
		};
	}
	// What an insert writes to is named before its values, an update's before its SET.
	let target = if first.is("insert") || first.is("replace") {
		tokens.iter().position(|t| {
			*t == Token::Mark('(')
				|| t.is("values")
				|| t.is("value")
				|| t.is("select")
				|| t.is("set")
		})
	} else if first.is("update") {
		tokens.iter().position(|t| t.is("set"))
	} else {
		None
	};
	let tables = named(
		&tokens[..target.unwrap_or(tokens.len())],
		default_schema,
		listed,
	);
	let Some(table) = tables.first().cloned() else {
		return Statement::Other;
	};
	if first.is("truncate") {
		return Statement::Truncate(table);
	}
	if [
		"insert", "update", "delete", "replace", "load", "with", "call",
	]
	.iter()
	.any(|w| first.is(w))
	{
		return Statement::Breaks(format!(
			"a change to {table} was written to the binlog as a statement, not as rows (a session with its own binlog_format)"
		));
	}
	if first.is("drop") && (at(1, "table") || at(1, "tables")) {
		return Statement::Breaks(format!("{table} was dropped"));
	}
	if first.is("rename") {
		return Statement::Breaks(format!(
			"{table} was renamed, or another table took its name"
		));
	}
	if first.is("create") && at(1, "or") && at(2, "replace") && at(3, "table") {
		return Statement::Breaks(format!("{table} was made again"));
	}
	if first.is("alter") && (at(1, "table") || at(2, "table")) {
		let renamed = tokens
			.windows(2)
			.any(|w| w[0].is("rename") && !["column", "index", "key"].iter().any(|k| w[1].is(k)));
		if renamed {
			return Statement::Breaks(format!(
				"{table} was renamed, or another table took its name"
			));
		}
		let partition = ["exchange", "drop", "truncate"].iter().any(|w| {
			tokens
				.windows(2)
				.any(|t| t[0].is(w) && t[1].is("partition"))
		});
		if partition || ((has("discard") || has("import")) && has("tablespace")) {
			return Statement::Breaks(format!(
				"rows of {table} came or went with a partition or a tablespace, which the binlog does not list"
			));
		}
	}
	if only_names(&tokens, default_schema, listed) {
		return Statement::Other;
	}
	match change_of(&tokens, default_schema, listed) {
		Some((table, change)) => Statement::Alters(vec![table], change),
		None => Statement::Alters(tables, Change::Unknown),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn listed(schema: &str, table: &str) -> Option<String> {
		(schema == "shop" && ["orders", "we`ird"].contains(&table)).then(|| table.to_string())
	}

	fn of(sql: &str) -> Statement {
		read(sql, "shop", "shop", &listed)
	}

	#[test]
	fn a_truncate_however_it_is_written() {
		for sql in [
			"TRUNCATE orders",
			"truncate table `shop`.`orders`;",
			"/* from the nightly job */ TRUNCATE TABLE orders",
			"-- nightly\nTRUNCATE orders",
			"# nightly\ntruncate/**/table/* x */shop . orders",
			"/*!40000 TRUNCATE TABLE orders */",
		] {
			assert_eq!(of(sql), Statement::Truncate("orders".into()), "{sql}");
		}
		assert_eq!(
			of("truncate `we``ird`"),
			Statement::Truncate("we`ird".into())
		);
		assert_eq!(of("truncate other.orders"), Statement::Other);
		assert_eq!(of("truncate items"), Statement::Other);
		assert_eq!(
			read("truncate orders", "other", "shop", &listed),
			Statement::Other
		);
	}

	#[test]
	fn what_no_row_event_tells_breaks() {
		for sql in [
			"DROP TABLE `orders` /* generated by server */",
			"drop table if exists items, shop.orders",
			"drop database shop",
			"RENAME TABLE orders TO orders_old, orders_new TO orders",
			"rename table orders_new to orders",
			"alter table orders rename to o2",
			"alter table orders rename o2",
			"alter table orders_new rename as orders",
			"alter table orders drop partition p1",
			"alter table orders truncate partition p1",
			"alter table items exchange partition p1 with table orders",
			"alter table orders import tablespace",
			"insert into orders values (1)",
			"update orders set n = 1",
			"/* x */ delete from orders",
		] {
			assert!(
				matches!(of(sql), Statement::Breaks(_)),
				"{sql}: {:?}",
				of(sql)
			);
		}
	}

	#[test]
	fn what_an_alter_does_to_the_columns() {
		let add = |n: &str, w: Where| Step::Add(n.into(), w);
		let change = |sql: &str| match of(sql) {
			Statement::Alters(tables, change) if tables == ["orders"] => change,
			other => panic!("{sql}: {other:?}"),
		};
		for sql in [
			"create index i on orders (n)",
			"create unique index `orders` using btree on shop.orders (n) algorithm=inplace lock=none",
			"drop index i on orders",
			"alter table orders add primary key (a, b)",
			"alter table orders rename index a to b, drop index c, algorithm=inplace",
			"alter table orders add constraint u unique (a), drop primary key, alter index i invisible",
			"alter table orders add constraint f foreign key (a) references items (id) on delete cascade",
			"alter table orders add foreign key (a) references items (id), drop foreign key g;",
		] {
			assert_eq!(change(sql), Change::Keys, "{sql}");
		}
		for (sql, steps) in [
			(
				"ALTER TABLE `shop`.`orders` ADD COLUMN `n` decimal(10,2) DEFAULT '1,2' COMMENT 'a, first', ADD INDEX i (n, a), ADD m enum('a','b') AFTER `n`",
				vec![add("n", Where::Last), add("m", Where::After("n".into()))],
			),
			(
				"alter table orders add n int not null first",
				vec![add("n", Where::First)],
			),
			(
				"alter table orders add n int default 1 comment \"first\"",
				vec![add("n", Where::Last)],
			),
			(
				"alter table orders drop a, drop column `b`, rename column c to `d`",
				vec![
					Step::Drop("a".into()),
					Step::Drop("b".into()),
					Step::Rename("c".into(), "d".into()),
				],
			),
		] {
			assert_eq!(change(sql), Change::Columns(steps), "{sql}");
		}
		for sql in [
			"alter table orders modify n bigint",
			"alter table orders change a b int",
			"alter table orders add column (a int, b int)",
			"alter table orders add column if not exists a int",
			"alter table orders drop column if exists a",
			"alter table orders add a int, convert to character set utf8mb4",
			"alter table orders add a int after b partition by hash (a)",
			"alter table orders alter column a set default 1",
			"alter table orders engine=innodb",
		] {
			assert_eq!(change(sql), Change::Unknown, "{sql}");
		}
	}

	#[test]
	fn what_leaves_the_rows_alone() {
		for sql in [
			"alter table orders add column n int comment 'drop partition, rename to x'",
			"alter table orders rename column a to b",
			"alter table orders rename index a to b",
			"create index i on orders (n)",
			"create unique index i on orders (n)",
			"drop index i on orders",
			"drop index `i` on `shop`.`orders` algorithm=inplace",
			"alter table orders drop index i, add unique key j (n)",
		] {
			assert!(
				matches!(of(sql), Statement::Alters(t, c) if t == ["orders"] && c != Change::Unknown),
				"{sql}: {:?}",
				of(sql)
			);
		}
		for sql in [
			"create table items (id int)",
			"drop table items",
			"drop database other",
			"insert into items select * from orders",
			"insert into items values ('orders')",
			"SAVEPOINT `a`",
			// These name the table and leave it as it is. Taken for changes of it, two of them with rows between, read late,
			// asked for a new first copy.
			"grant select on shop.orders to 'less'@'%'",
			"REVOKE SELECT (`id`) ON `shop`.`orders` FROM `less`@`%`",
			"analyze table orders",
			"optimize no_write_to_binlog table items, orders",
			"create or replace algorithm=merge definer=`table`@`%` sql security definer view seen as select a from orders",
			"CREATE DEFINER=`root`@`%` TRIGGER t BEFORE INSERT ON orders FOR EACH ROW set new.a = 1",
			"create definer=root@localhost procedure p() begin alter table orders add column z int; end",
			"alter table items add column orders int",
			"create view v as select * from orders",
			"create table copied like orders",
			"create table if not exists copied as select * from shop.orders",
			"alter table items add foreign key (o) references orders (id)",
			"XA COMMIT X'31',X'',1",
			"",
		] {
			assert_eq!(of(sql), Statement::Other, "{sql}");
		}
		// And these do not leave it: they are read as before.
		for sql in [
			"alter table orders add column view int",
			"alter table orders engine = innodb",
			"create table if not exists orders (id int)",
			"alter table orders partition by hash (id) partitions 4",
			"repair table orders",
		] {
			assert!(
				matches!(of(sql), Statement::Alters(t, _) if t == ["orders"]),
				"{sql}: {:?}",
				of(sql)
			);
		}
		// They look like the harmless ones: run from a comment, the copied name the one that is made, or a column named so.
		for sql in [
			"/*!50000 ALTER TABLE orders drop column a */",
			"/*!50000 alter */ table `shop`.`orders` drop column a",
			"/*+ no_merge() */ alter table orders drop column a",
			"/* grant */ alter table orders drop column a",
			"create table orders like items",
			"create table `shop`.`orders` as select * from items",
			"alter table orders add column grant int",
			"alter table orders drop column view, add column `trigger` int",
			"create index view on orders (n)",
			"drop index trigger on `shop`.`orders`",
			"analyze update orders set n = 1",
		] {
			let read = of(sql);
			assert!(!matches!(read, Statement::Other), "{sql}: {read:?}");
		}
		for sql in [
			"rename table items to orders",
			"rename table `items` to `shop`.`orders`",
			"drop table items, orders",
			"drop table if exists items, `shop`.`orders`",
			"create or replace table orders like items",
			"alter table items add column view int, rename to `orders`",
		] {
			assert!(
				matches!(of(sql), Statement::Breaks(_)),
				"{sql}: {:?}",
				of(sql)
			);
		}
		assert_eq!(of("truncate orders"), Statement::Truncate("orders".into()));
		assert_eq!(
			of("TRUNCATE TABLE `shop`.`orders`"),
			Statement::Truncate("orders".into())
		);
		// A server that does not tell upper from lower case: `listed` does the comparing, and both ways hold.
		let folds = |schema: &str, table: &str| {
			(schema.eq_ignore_ascii_case("shop") && table.eq_ignore_ascii_case("orders"))
				.then(|| "orders".to_string())
		};
		let of = |sql: &str| read(sql, "shop", "shop", &folds);
		for sql in [
			"ALTER TABLE ORDERS DROP COLUMN a",
			"alter table `Shop`.`Orders` drop column a",
			"create table Orders like items",
		] {
			assert!(
				matches!(of(sql), Statement::Alters(t, _) if t == ["orders"]),
				"{sql}: {:?}",
				of(sql)
			);
		}
		assert!(matches!(
			of("rename table items to `SHOP`.`ORDERS`"),
			Statement::Breaks(_)
		));
		assert_eq!(of("GRANT SELECT ON `Shop`.`Orders` TO a"), Statement::Other);
		let of = |sql: &str| read(sql, "shop", "shop", &listed);
		for sql in [
			"alter table items rename to orders",
			"alter table items exchange partition p with table orders",
		] {
			assert!(
				matches!(of(sql), Statement::Breaks(_)),
				"{sql}: {:?}",
				of(sql)
			);
		}
		assert_eq!(of("BEGIN"), Statement::Begin);
		assert_eq!(of("COMMIT"), Statement::Commit);
		assert_eq!(of("ROLLBACK"), Statement::Rollback);
		assert_eq!(of("XA START X'31',X'',1"), Statement::XaStart);
	}
}
