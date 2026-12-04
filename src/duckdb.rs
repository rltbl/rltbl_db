//! Driver using duckdb

use async_trait::async_trait;
use indexmap::IndexMap;
use std::fmt;

use crate::{
    AnyTransaction, Connection, Error, Pool, Query, Row, Rows, Syntax, Value, sqlite::SqliteSyntax,
};

use duckdb::DuckdbConnectionManager;

// DatabaseError implementations (TODO):

// ...

///////////////////////////////////////////////////////////////////////////////
// DuckDbPool
///////////////////////////////////////////////////////////////////////////////

/// Represents a deadpool-sqlite database connection pool.
pub struct DuckDbPool {
    pub pool: r2d2::Pool<DuckdbConnectionManager>,
    syntax: SqliteSyntax,
}

impl fmt::Debug for DuckDbPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DuckDbPool syntax: {:?}", self.syntax)
    }
}

// Query is implemented for DuckDbPool (mainly) as a wrapper around our implementation of
// Query for DuckDbConnection (below).
#[async_trait]
impl Query for DuckDbPool {
    /// Implements [Query::syntax()].
    fn syntax(&self) -> &dyn Syntax {
        &self.syntax
    }

    /// Implements [Query::execute_batch()].
    async fn execute_batch(&self, sql: &str) -> Result<(), Error> {
        let connection = self.pool.get().unwrap();
        connection.execute_batch(sql).unwrap();
        Ok(())
    }

    /// Implements [Query::query()].
    async fn query(&self, sql: &str, _params: &[Value]) -> Result<Rows, Error> {
        let connection = self.pool.get().unwrap();
        // TODO: Convert params to duckdb params and duckdb rows to Rows:

        let mut stmt = connection.prepare(sql).unwrap();
        //let mut column_names = IndexMap::<usize, String>::new();
        //for (i, column_name) in stmt.column_names().iter().enumerate() {
        //    column_names.insert(i, column_name.to_string());
        //}
        let column_count = stmt.column_count();
        let mapped_rows = stmt
            .query_map([], |row| {
                let mut mapped_row = Row::new();
                for i in 0..column_count {
                    // TODO: Allow for different non-string types.
                    let mapped_value: String = row.get(i).unwrap_or_default();
                    mapped_row
                        .map
                        .insert(format!("column{i}"), mapped_value.into());
                }
                Ok(mapped_row)
            })
            .unwrap();

        let mut rows_to_return = vec![];
        for row_result in mapped_rows {
            rows_to_return.push(row_result.unwrap());
        }

        Ok(Rows {
            rows: rows_to_return,
        })
    }

    /// Implements [Query::can_copy_in()]. Returns true if the given filename ends
    /// (case-insensitively) with '.csv'.
    fn can_copy_in(&self, _filename: &str) -> bool {
        todo!()
    }

    /// Implements [Query::copy_in()]
    async fn copy_in(&self, _table: &str, _filename: &str) -> Result<(), Error> {
        todo!()
    }

    /// Implements [Query::drop_table()].
    async fn drop_table(&self, _table: &str) -> Result<(), Error> {
        todo!()
    }

    /// Implements [Query::drop_view()]
    async fn drop_view(&self, _view: &str) -> Result<(), Error> {
        todo!()
    }
}

// TODO:
#[async_trait]
impl Pool for DuckDbPool {
    /// Implements [Pool::connection()].
    async fn connection(&self) -> Result<Box<dyn Connection>, Error> {
        todo!()
        /*
        let connection = self.pool.get().await?;
        let connection = DuckDbConnection {
            connection,
            syntax: self.syntax,
        };
        Ok(Box::new(connection))
         */
    }
}

impl DuckDbPool {
    /// Connect to the database at the given URL using rusqlite.
    pub async fn connect(url: &str) -> Result<Self, Error> {
        let manager = match url {
            ":memory:" => DuckdbConnectionManager::memory().unwrap(),
            anything_else => DuckdbConnectionManager::file(anything_else).unwrap(),
        };
        Ok(Self {
            syntax: SqliteSyntax,
            pool: r2d2::Pool::new(manager).unwrap(),
        })
    }
}

///////////////////////////////////////////////////////////////////////////////
// DuckDbConnection (TODO).
///////////////////////////////////////////////////////////////////////////////

/// Represents a SQLite connection.
#[derive(Debug)]
pub struct DuckDbConnection {
    // pub connection: duckdb::Object,
    syntax: SqliteSyntax,
}

#[async_trait]
impl Query for DuckDbConnection {
    /// Implements [Query::syntax()]
    fn syntax(&self) -> &dyn Syntax {
        &self.syntax
    }

    /// Implements [Query::execute_batch()]
    async fn execute_batch(&self, _sql: &str) -> Result<(), Error> {
        todo!()
    }

    /// Implements [Query::query()]
    async fn query(&self, _sql: &str, _params: &[Value]) -> Result<Rows, Error> {
        todo!()
    }

    /// Implements [Query::can_copy_in()]
    fn can_copy_in(&self, _filename: &str) -> bool {
        todo!()
    }

    /// Implements [Query::copy_in()]
    async fn copy_in(&self, _table: &str, _filename: &str) -> Result<(), Error> {
        todo!()
    }

    /// Implements [Query::drop_table()]
    async fn drop_table(&self, _table: &str) -> Result<(), Error> {
        todo!()
    }

    /// Implements [Query::drop_view()]
    async fn drop_view(&self, _view: &str) -> Result<(), Error> {
        todo!()
    }
}

#[async_trait]
impl Connection for DuckDbConnection {
    /// Implements [Connection::transaction()]
    async fn transaction(self: Box<DuckDbConnection>) -> Result<AnyTransaction, Error> {
        todo!()
    }
}

///////////////////////////////////////////////////////////////////////////////
// Free functions (TODO)
///////////////////////////////////////////////////////////////////////////////

///////////////////////////////////////////////////////////////////////////////
// Tests
///////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod test {
    use crate::{Query, Rows, Value, duckdb::DuckDbPool, row};

    #[tokio::test]
    async fn test_basic_query() {
        let pool = DuckDbPool::connect(":memory:").await.unwrap();
        let syntax = pool.syntax();
        let _pp = syntax.param_prefix();

        pool.execute_batch(
            "DROP TABLE IF EXISTS test_table_basic;\
             CREATE TABLE test_table_basic ( column0 TEXT, column1 TEXT )",
        )
        .await
        .unwrap();

        let _ = pool
            .query("INSERT INTO test_table_basic VALUES ('foo', 'bar')", &[])
            .await
            .unwrap();

        let rows = pool
            .query("SELECT * FROM test_table_basic", &[])
            .await
            .unwrap();

        assert_eq!(
            rows,
            Rows {
                rows: vec![row! {
                    "column0" => Value::from("foo"),
                    "column1" => Value::from("bar"),
                },],
            }
        );
    }
}
