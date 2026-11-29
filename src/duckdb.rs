//! Driver using duckdb

use async_trait::async_trait;
// use deadpool_sqlite::{
//     self, Config, Hook, HookError, Runtime,
//     rusqlite::{
//         self, Statement,
//         fallible_iterator::FallibleIterator,
//         functions::FunctionFlags,
//         types::{Null, ValueRef},
//         vtab::csvtab,
//     },
// };
use regex::Regex;
use rust_decimal::Decimal;
use std::{env, str::from_utf8, sync::Arc};

use crate::{
    AnyTransaction, Connection, Error, JsonValue, Pool, Query, Row, Rows, Syntax, Value,
    error::DatabaseError, sql_parse::validate_table_name, sqlite::SqliteSyntax,
};

// DatabaseError implementations:

// impl From<deadpool_sqlite::rusqlite::Error> for DatabaseError {
//     fn from(err: deadpool_sqlite::rusqlite::Error) -> DatabaseError {
//         DatabaseError::Error(err.to_string())
//     }
// }
//
// impl From<deadpool_sqlite::BuildError> for DatabaseError {
//     fn from(err: deadpool_sqlite::BuildError) -> DatabaseError {
//         DatabaseError::BuildError(err.to_string())
//     }
// }
//
// impl From<deadpool_sqlite::CreatePoolError> for DatabaseError {
//     fn from(err: deadpool_sqlite::CreatePoolError) -> DatabaseError {
//         DatabaseError::CreatePoolError(err.to_string())
//     }
// }
//
// impl From<deadpool_sqlite::PoolError> for DatabaseError {
//     fn from(err: deadpool_sqlite::PoolError) -> DatabaseError {
//         DatabaseError::PoolError(err.to_string())
//     }
// }
//
// impl From<deadpool_sqlite::InteractError> for DatabaseError {
//     fn from(err: deadpool_sqlite::InteractError) -> DatabaseError {
//         DatabaseError::InteractError(err.to_string())
//     }
// }

///////////////////////////////////////////////////////////////////////////////
// DuckDbPool
///////////////////////////////////////////////////////////////////////////////

/// Represents a deadpool-sqlite database connection pool.
#[derive(Debug)]
pub struct DuckDbPool {
    pub pool: duckdb::Connection,
    syntax: SqliteSyntax,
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
        let connection = self.pool.get().await?;
        let connection = DuckDbConnection {
            connection,
            syntax: self.syntax,
        };
        connection.execute_batch(sql).await?;
        Ok(())
    }

    /// Implements [Query::query()].
    async fn query(&self, sql: &str, params: &[Value]) -> Result<Rows, Error> {
        let connection = self.pool.get().await?;
        let connection = DuckDbConnection {
            connection,
            syntax: self.syntax,
        };
        Ok(connection.query(sql, params).await?)
    }

    /// Implements [Query::can_copy_in()]. Returns true if the given filename ends
    /// (case-insensitively) with '.csv'.
    fn can_copy_in(&self, filename: &str) -> bool {
        todo!()
    }

    /// Implements [Query::copy_in()]
    async fn copy_in(&self, table: &str, filename: &str) -> Result<(), Error> {
        let connection = self.pool.get().await?;
        let connection = DuckDbConnection {
            connection,
            syntax: self.syntax,
        };
        Ok(connection.copy_in(table, filename).await?)
    }

    /// Implements [Query::drop_table()].
    async fn drop_table(&self, table: &str) -> Result<(), Error> {
        let connection = self.pool.get().await?;
        let connection = DuckDbConnection {
            connection,
            syntax: self.syntax,
        };
        Ok(connection.drop_table(table).await?)
    }

    /// Implements [Query::drop_view()]
    async fn drop_view(&self, view: &str) -> Result<(), Error> {
        let connection = self.pool.get().await?;
        let connection = DuckDbConnection {
            connection,
            syntax: self.syntax,
        };
        Ok(connection.drop_view(view).await?)
    }
}

#[async_trait]
impl Pool for DuckDbPool {
    /// Implements [Pool::connection()].
    async fn connection(&self) -> Result<Box<dyn Connection>, Error> {
        let connection = self.pool.get().await?;
        let connection = DuckDbConnection {
            connection,
            syntax: self.syntax,
        };
        Ok(Box::new(connection))
    }
}

impl DuckDbPool {
    /// Connect to the database at the given URL using rusqlite.
    pub async fn connect(url: &str) -> Result<Self, Error> {
        let pool = match url {
            ":memory:" => duckdb::Connection::open_in_memory().unwrap(),
            _ => todo!(),
        };
        Ok(Self {
            syntax: SqliteSyntax,
            pool,
        })
    }
}

///////////////////////////////////////////////////////////////////////////////
// DuckDbConnection
///////////////////////////////////////////////////////////////////////////////

/// Represents a SQLite connection.
#[derive(Debug)]
pub struct DuckDbConnection {
    pub connection: duckdb::Connection,
    syntax: SqliteSyntax,
}

#[async_trait]
impl Query for DuckDbConnection {
    /// Implements [Query::syntax()]
    fn syntax(&self) -> &dyn Syntax {
        &self.syntax
    }

    /// Implements [Query::execute_batch()]
    async fn execute_batch(&self, sql: &str) -> Result<(), Error> {
        let sql_string = sql.to_string();
        self.connection.execute_batch(&sql_string).unwrap();
        Ok(())
    }

    /// Implements [Query::query()]
    async fn query(&self, sql: &str, params: &[Value]) -> Result<Rows, Error> {
        todo!()
    }

    /// Implements [Query::can_copy_in()]
    fn can_copy_in(&self, filename: &str) -> bool {
        todo!()
    }

    /// Implements [Query::copy_in()]
    async fn copy_in(&self, table: &str, filename: &str) -> Result<(), Error> {
        todo!()
    }

    /// Implements [Query::drop_table()]
    async fn drop_table(&self, table: &str) -> Result<(), Error> {
        todo!()
    }

    /// Implements [Query::drop_view()]
    async fn drop_view(&self, view: &str) -> Result<(), Error> {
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
// Free functions
///////////////////////////////////////////////////////////////////////////////
