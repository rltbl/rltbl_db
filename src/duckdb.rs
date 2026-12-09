//! Driver using duckdb

use crate::{
    AnyTransaction, Connection, Error, Pool, Query, Row, Rows, Syntax, Value, error::DatabaseError,
    postgres::PostgresSyntax, sql_parse::validate_table_name,
};

use async_trait::async_trait;
use duckdb::{
    DuckdbConnectionManager,
    types::{FromSql, FromSqlResult, ToSql, ToSqlOutput, Value as DuckdbValue, ValueRef},
};
use rust_decimal::Decimal;
use std::{error::Error as _, fmt, str::from_utf8};

// DatabaseError implementations:

impl From<r2d2::Error> for DatabaseError {
    fn from(err: r2d2::Error) -> DatabaseError {
        DatabaseError::PoolError(format!(
            "r2d2 Error: '{}', source: '{:?}'",
            err,
            err.source()
        ))
    }
}

impl From<duckdb::Error> for DatabaseError {
    fn from(err: duckdb::Error) -> DatabaseError {
        DatabaseError::Error(format!(
            "duckdb Error: '{}', source: '{:?}'",
            err,
            err.source()
        ))
    }
}

// ToSql and FromSql implementations for Value

impl ToSql for Value {
    fn to_sql(&self) -> Result<ToSqlOutput<'_>, duckdb::Error> {
        let value = match self {
            Value::Null => DuckdbValue::Null,
            Value::Boolean(value) => DuckdbValue::TinyInt(if *value { 1 } else { 0 }),
            Value::SmallInteger(value) => DuckdbValue::SmallInt(*value),
            Value::Integer(value) => DuckdbValue::Int(*value),
            Value::BigInteger(value) => DuckdbValue::BigInt(*value),
            Value::Real(value) => DuckdbValue::Float(*value),
            Value::BigReal(value) => DuckdbValue::Double(*value),
            Value::Numeric(value) => DuckdbValue::Decimal((*value).into()),
            Value::Text(value) => DuckdbValue::Text(value.to_string()),
            Value::Json(value) => DuckdbValue::Text(value.to_string()),
            Value::Other(type_name, bytes, string_opt) => {
                return Err(duckdb::Error::ToSqlConversionFailure(Box::new(
                    Error::ValueError(format!(
                        "Not supported for Duckdb: \
                         Value::Other({type_name}, {bytes:?}, {string_opt:?})"
                    )),
                )));
            }
        };
        Ok(ToSqlOutput::Owned(value))
    }
}

impl FromSql for Value {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Value> {
        let value = match value {
            ValueRef::Null => Value::Null,
            ValueRef::Boolean(value) => Value::Boolean(value),
            ValueRef::TinyInt(value) => Value::from(value),
            ValueRef::SmallInt(value) => Value::SmallInteger(value),
            ValueRef::Int(value) => Value::Integer(value),
            ValueRef::BigInt(value) => Value::BigInteger(value),
            ValueRef::HugeInt(value) => Value::from(value),
            ValueRef::UHugeInt(value) => Value::from(value),
            ValueRef::UTinyInt(value) => Value::from(value),
            ValueRef::USmallInt(value) => Value::from(value),
            ValueRef::UInt(value) => Value::from(value),
            ValueRef::UBigInt(value) => Value::from(value),
            ValueRef::Float(value) => Value::Real(value),
            ValueRef::Double(value) => Value::BigReal(value),
            // WARN: This downcasts a Duckdb Decimal to a 64 bit Number.
            ValueRef::Decimal(value) => {
                let value: Decimal = value
                    .try_into()
                    .map_err(|err| duckdb::types::FromSqlError::Other(Box::new(err)))?;
                let string_value = value.normalize().to_string();
                if let Ok(number) = string_value.parse::<u64>() {
                    Value::from(number)
                } else if let Ok(number) = string_value.parse::<i64>() {
                    Value::from(number)
                } else if let Ok(number) = string_value.parse::<f64>() {
                    Value::from(number)
                } else {
                    return FromSqlResult::Err(duckdb::types::FromSqlError::Other(Box::new(
                        Error::ValueError(format!("Not a u64, i64, or f64: {value:?}")),
                    )));
                }
            }
            ValueRef::Text(value) => {
                let value = from_utf8(value)
                    .map_err(|err| duckdb::types::FromSqlError::Other(Box::new(err)))?;
                Value::Text(value.to_string())
            }
            _ => {
                return FromSqlResult::Err(duckdb::types::FromSqlError::Other(Box::new(
                    Error::ValueError(format!("Value type not supported: {value:?}")),
                )));
            }
        };
        FromSqlResult::Ok(value)
    }
}

///////////////////////////////////////////////////////////////////////////////
// DuckdbPool
///////////////////////////////////////////////////////////////////////////////

/// Represents a deadpool-sqlite database connection pool.
pub struct DuckdbPool {
    pub pool: r2d2::Pool<DuckdbConnectionManager>,
    syntax: PostgresSyntax,
}

impl fmt::Debug for DuckdbPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DuckdbPool syntax: {:?}", self.syntax)
    }
}

// Query is implemented for DuckdbPool (mainly) as a wrapper around our implementation of
// Query for DuckdbConnection (below).
#[async_trait]
impl Query for DuckdbPool {
    /// Implements [Query::syntax()].
    fn syntax(&self) -> &dyn Syntax {
        &self.syntax
    }

    /// Implements [Query::execute_batch()].
    async fn execute_batch(&self, sql: &str) -> Result<(), Error> {
        let connection = self.pool.get()?;
        connection.execute_batch(sql)?;
        Ok(())
    }

    /// Implements [Query::query()].
    async fn query(&self, sql: &str, params: &[Value]) -> Result<Rows, Error> {
        let connection = self.pool.get()?;
        let mut stmt = connection.prepare(sql)?;
        let column_count = stmt.column_count();
        // println!("COLUMN COUNT IS {column_count} FOR SQL: {sql}");
        let params = duckdb::params_from_iter(params.iter());
        //println!("PARAMS: {params:?}");
        let row_results = stmt.query_map(params, |row| {
            let mut result_row = Row::new();
            for i in 0..column_count {
                let value = row.get_ref(i)?;
                let value = Value::column_result(value)?;
                result_row.map.insert(format!("{i}"), value);
            }
            Ok(result_row)
        })?;

        let mut rows = vec![];
        for row_result in row_results {
            rows.push(row_result?);
        }

        // TODO: Try to think of a better solution.
        // It's annoying, but the column names need to be collected last, because of rust's rules
        // around the order of mutable and immutable borrows. Maybe there is a better way.
        let mut column_names = vec![];
        for column_name in stmt.column_names() {
            column_names.push(column_name.to_string());
        }
        for row in &mut rows {
            for (i, column_name) in column_names.iter().enumerate() {
                row.map.replace_index(i, column_name.to_string()).map_err(
                    |(other_index, key)| {
                        DatabaseError::Error(format!(
                            "Key: {key} already exists at index: {other_index}."
                        ))
                    },
                )?;
            }
        }

        Ok(Rows { rows })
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
    async fn drop_table(&self, table: &str) -> Result<(), Error> {
        let table = validate_table_name(table)?;

        // Drop the table:
        self.execute(&format!(r#"DROP TABLE IF EXISTS "{table}""#), &[])
            .await?;

        Ok(())
    }

    /// Implements [Query::drop_view()]
    async fn drop_view(&self, _view: &str) -> Result<(), Error> {
        todo!()
    }
}

// TODO:
#[async_trait]
impl Pool for DuckdbPool {
    /// Implements [Pool::connection()].
    async fn connection(&self) -> Result<Box<dyn Connection>, Error> {
        todo!()
        /*
        let connection = self.pool.get().await?;
        let connection = DuckdbConnection {
            connection,
            syntax: self.syntax,
        };
        Ok(Box::new(connection))
         */
    }
}

impl DuckdbPool {
    /// Connect to the database at the given URL using rusqlite.
    pub async fn connect(url: &str) -> Result<Self, Error> {
        let manager = match url {
            ":memory:" => DuckdbConnectionManager::memory()?,
            anything_else => DuckdbConnectionManager::file(anything_else)?,
        };
        Ok(Self {
            syntax: PostgresSyntax,
            pool: r2d2::Pool::new(manager)?,
        })
    }
}

///////////////////////////////////////////////////////////////////////////////
// DuckdbConnection (TODO).
///////////////////////////////////////////////////////////////////////////////

/// Represents a SQLite connection.
#[derive(Debug)]
pub struct DuckdbConnection {
    // pub connection: duckdb::Object,
    syntax: PostgresSyntax,
}

#[async_trait]
impl Query for DuckdbConnection {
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
impl Connection for DuckdbConnection {
    /// Implements [Connection::transaction()]
    async fn transaction(self: Box<DuckdbConnection>) -> Result<AnyTransaction, Error> {
        todo!()
    }
}

///////////////////////////////////////////////////////////////////////////////
// Free functions (TODO)
///////////////////////////////////////////////////////////////////////////////
