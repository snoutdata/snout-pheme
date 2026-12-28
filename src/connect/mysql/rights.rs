//! What the login may do at the source, asked of MySQL itself: roles, wildcards and partial revokes are its business.

use super::*;

/// Its "access denied to database", which a login without LOCK TABLES there gets for every name.
const NO_RIGHT_THERE: u16 = 1044;
/// SELECT refused for a table, and for one of its columns.
const NOT_READ: [u16; 2] = [1142, 1143];
/// Nobody's table: MySQL looks at the right to lock before it looks for the table, so asking for this one answers and locks none.
const NOT_A_TABLE: &str = "pheme check: no such table";

/// Whether the login may take the lock a first copy begins with. None is taken.
pub async fn may_lock(conn: &mut Conn, database: &str) -> Result<bool, Stop> {
	let ask = format!(
		"lock tables {}.{} read",
		quote(database),
		quote(NOT_A_TABLE)
	);
	match conn.query_drop(ask).await {
		Err(mysql_async::Error::Server(e)) => Ok(e.code != NO_RIGHT_THERE),
		Err(e) => Err(e.into()),
		Ok(()) => {
			conn.query_drop("unlock tables").await?;
			Ok(true)
		}
	}
}

/// Whether it may read the whole table: MySQL does not even show it the columns it may not read.
pub async fn may_read(conn: &mut Conn, database: &str, name: &str) -> Result<bool, Stop> {
	let ask = format!("select * from {}.{} limit 0", quote(database), quote(name));
	match conn.query_drop(ask).await {
		Err(mysql_async::Error::Server(e)) if NOT_READ.contains(&e.code) => Ok(false),
		other => Ok(other.map(|()| true)?),
	}
}

#[cfg(test)]
mod tests;
