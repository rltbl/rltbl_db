//! Driver using duckdb

use crate::{
    AnyTransaction, Connection, Error, Pool, Query, Row, Rows, Syntax, Value,
    duckdb_syntax::DuckdbSyntax, error::DatabaseError, sql_parse::validate_table_name,
};

use async_trait::async_trait;
use deadpool::managed::{
    BuildError, CreatePoolError, Manager, Metrics, Object, Pool as Deadpool, PoolBuilder,
    PoolConfig, PoolError, RecycleResult,
};
use deadpool_runtime::Runtime;
use deadpool_sync::{SyncGuard, SyncWrapper};
use duckdb::types::{FromSql, FromSqlResult, ToSql, ToSqlOutput, Value as DuckdbValue, ValueRef};
use rust_decimal::Decimal;
use std::{error::Error as _, fmt, path::PathBuf, str::from_utf8, sync::PoisonError};

// DatabaseError implementations

impl From<duckdb::Error> for DatabaseError {
    fn from(err: duckdb::Error) -> DatabaseError {
        DatabaseError::Error(format!(
            "duckdb::Error: '{}', source: '{:?}'",
            err,
            err.source()
        ))
    }
}

impl From<CreatePoolError<!>> for DatabaseError {
    fn from(err: CreatePoolError<!>) -> DatabaseError {
        DatabaseError::Error(format!(
            "CreatePoolError: '{}', source: '{:?}'",
            err,
            err.source()
        ))
    }
}

impl<T> From<PoisonError<T>> for DatabaseError {
    fn from(err: PoisonError<T>) -> Self {
        DatabaseError::Error(err.to_string())
    }
}

impl From<PoolError<duckdb::Error>> for DatabaseError {
    fn from(err: PoolError<duckdb::Error>) -> DatabaseError {
        DatabaseError::Error(format!(
            "PoolError: '{}', source: '{:?}'",
            err,
            err.source()
        ))
    }
}

impl From<BuildError> for DatabaseError {
    fn from(err: BuildError) -> DatabaseError {
        DatabaseError::Error(format!(
            "PoolError: '{}', source: '{:?}'",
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
// DuckdbConfig
///////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Default)]
pub struct DuckdbConfig {
    /// Path to database file.
    pub path: PathBuf,

    /// Pool configuration.
    pub pool: Option<PoolConfig>,
}

impl DuckdbConfig {
    /// Create a new [DuckdbConfig] with the given `path` of a Duckdb database file.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            pool: None,
        }
    }

    pub fn create_pool(
        &self,
        runtime: Runtime,
    ) -> Result<Deadpool<DuckdbConnectionManager>, Error> {
        self.builder(runtime)
            .build()
            .map_err(CreatePoolError::Build)
            .map_err(|err| Error::DatabaseError(err.into()))
    }

    pub fn builder(&self, runtime: Runtime) -> PoolBuilder<DuckdbConnectionManager> {
        let manager = DuckdbConnectionManager::from_config(self, runtime);
        Deadpool::builder(manager)
            .config(self.get_pool_config())
            .runtime(runtime)
    }

    #[must_use]
    pub fn get_pool_config(&self) -> PoolConfig {
        self.pool.unwrap_or_default()
    }
}

///////////////////////////////////////////////////////////////////////////////
// DuckdbConnectionManager
///////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct DuckdbConnectionManager {
    config: DuckdbConfig,
    runtime: Runtime,
}

impl Manager for DuckdbConnectionManager {
    type Type = SyncWrapper<duckdb::Connection>;
    type Error = duckdb::Error;

    async fn create(&self) -> Result<Self::Type, Self::Error> {
        let path = self.config.path.clone();
        if *path == *":memory:" {
            SyncWrapper::new(self.runtime, move || duckdb::Connection::open_in_memory()).await
        } else {
            SyncWrapper::new(self.runtime, move || duckdb::Connection::open(path)).await
        }
    }

    async fn recycle(&self, _: &mut Self::Type, _: &Metrics) -> RecycleResult<Self::Error> {
        Ok(())
    }
}

impl DuckdbConnectionManager {
    #[must_use]
    pub fn from_config(config: &DuckdbConfig, runtime: Runtime) -> Self {
        Self {
            config: config.clone(),
            runtime,
        }
    }
}

type DuckdbPooledConnectionManager = Deadpool<DuckdbConnectionManager>;

///////////////////////////////////////////////////////////////////////////////
// DuckdbPool
///////////////////////////////////////////////////////////////////////////////

/// Represents a deadpool-sqlite database connection pool.
pub struct DuckdbPool {
    pool: DuckdbPooledConnectionManager,
    syntax: DuckdbSyntax,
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
        let connection = self.connection().await?;
        connection.execute_batch(sql).await?;
        Ok(())
    }

    /// Implements [Query::query()].
    async fn query(&self, sql: &str, params: &[Value]) -> Result<Rows, Error> {
        let connection = self.connection().await?;
        let rows = connection.query(sql, params).await?;
        Ok(rows)
    }

    /// Implements [Query::can_copy_in()]. Returns true if the given filename ends
    /// (case-insensitively) with '.csv'.
    fn can_copy_in(&self, _filename: &str) -> bool {
        false
    }

    /// Implements [Query::copy_in()]
    async fn copy_in(&self, _table: &str, _filename: &str) -> Result<(), Error> {
        unimplemented!()
    }

    /// Implements [Query::drop_table()].
    async fn drop_table(&self, table: &str) -> Result<(), Error> {
        let connection = self.connection().await?;
        connection.drop_table(table).await
    }

    /// Implements [Query::drop_view()]
    async fn drop_view(&self, view: &str) -> Result<(), Error> {
        let connection = self.connection().await?;
        connection.drop_view(view).await
    }
}

#[async_trait]
impl Pool for DuckdbPool {
    /// Implements [Pool::connection()].
    async fn connection(&self) -> Result<Box<dyn Connection>, Error> {
        let connection = self.pool.get().await?;
        let connection = DuckdbConnection {
            connection,
            syntax: self.syntax,
        };
        Ok(Box::new(connection))
    }
}

impl DuckdbPool {
    /// Connect to the database at the given URL using rusqlite.
    pub async fn connect(url: &str) -> Result<Self, Error> {
        let mgr = DuckdbConnectionManager {
            config: DuckdbConfig::new(url),
            runtime: Runtime::Tokio1,
        };
        let pool = DuckdbPooledConnectionManager::builder(mgr).build()?;
        if url == ":memory:" {
            pool.resize(1);
        }
        Ok(Self {
            syntax: DuckdbSyntax,
            pool,
        })
    }
}

///////////////////////////////////////////////////////////////////////////////
// DuckdbConnection
///////////////////////////////////////////////////////////////////////////////

/// Represents a SQLite connection.
#[derive(Debug)]
pub struct DuckdbConnection {
    pub connection: Object<DuckdbConnectionManager>,
    syntax: DuckdbSyntax,
}

#[async_trait]
impl Query for DuckdbConnection {
    /// Implements [Query::syntax()]
    fn syntax(&self) -> &dyn Syntax {
        &self.syntax
    }

    /// Implements [Query::execute_batch()]
    async fn execute_batch(&self, sql: &str) -> Result<(), Error> {
        self.connection
            .lock()
            .and_then(move |connection: SyncGuard<'_, duckdb::Connection>| {
                connection.execute_batch(sql).unwrap();
                Ok(())
            })
            .map_err(|err| DatabaseError::Error(err.to_string()))?;
        Ok(())
    }

    /// Implements [Query::query()]
    async fn query(&self, sql: &str, params: &[Value]) -> Result<Rows, Error> {
        let rows = self
            .connection
            .lock()
            .and_then(move |connection: SyncGuard<'_, duckdb::Connection>| {
                // First get the results of the query as an iterator:
                let mut stmt = connection.prepare(sql).unwrap();
                let params = duckdb::params_from_iter(params.iter());
                let row_results = stmt
                    .query_map(params, |row| {
                        let mut row_result = Row::new();
                        // Note that we can't always trust `stmt.column_count()` because that
                        // function reports the wrong number of columns for certain statements such
                        // as
                        // UPDATE ... RETURNING
                        // and perhaps others. So we just get as many values as we can find at this
                        // step, and we trust that the call to `stmt.column_names()` below returns
                        // all of the columns, which it seems to do for all of the statements
                        // we've tested so far.
                        let mut i = 0;
                        while let Ok(value) = row.get_ref(i) {
                            row_result
                                .map
                                .insert(format!("{i}"), Value::column_result(value)?);
                            i += 1;
                        }
                        Ok(row_result)
                    })
                    .unwrap();

                // It's annoying, but the column names need can only be collected after the
                // statement
                // has been fully executed, which doesn't happen until after all of the calls
                // to "?" below.
                let mut rows = vec![];
                for row_result in row_results {
                    rows.push(row_result.unwrap());
                }
                let mut column_names = vec![];
                for column_name in stmt.column_names() {
                    column_names.push(column_name);
                }
                for row in &mut rows {
                    for (i, column_name) in column_names.iter().enumerate() {
                        // Above, we inserted each value into the map using the numeric
                        // identifier i. Here, we first remove that entry from the map, and
                        // then re-insert its value (without cloning or copying it) using the
                        // column name as its new key.
                        match row.map.shift_remove(&i.to_string()) {
                            Some(value) => {
                                if let Some(_) = row.map.insert(column_name.to_string(), value) {
                                    // This should be impossible by construction, but we return
                                    // an error just in case that assumption is somehow wrong.
                                    //
                                    // return Err(Error::DataError(format!(
                                    panic!("Column name {column_name} already exists in row.");
                                    // )));
                                }
                            }
                            None => {
                                //return Err(Error::DataError(format!("No key: {i} to remove.")));
                                panic!("No key: {i} to remove.");
                            }
                        };
                    }
                    if row.map.len() != column_names.len() {
                        //return Err(Error::DataError(format!(
                        panic!(
                            "Mismatch between row length and column length: {} != {}",
                            row.map.len(),
                            column_names.len()
                        );
                        //)));
                    }
                }
                Ok(Rows { rows })
            })
            .map_err(|err| DatabaseError::Error(err.to_string()))?;
        Ok(rows)
    }

    /// Implements [Query::can_copy_in()]
    fn can_copy_in(&self, _filename: &str) -> bool {
        false
    }

    /// Implements [Query::copy_in()]
    async fn copy_in(&self, _table: &str, _filename: &str) -> Result<(), Error> {
        unimplemented!()
    }

    /// Implements [Query::drop_table()]
    async fn drop_table(&self, table: &str) -> Result<(), Error> {
        let table = validate_table_name(table)?;

        self.execute(&format!(r#"DROP TABLE IF EXISTS "{table}" CASCADE"#), &[])
            .await?;
        Ok(())
    }

    /// Implements [Query::drop_view()]
    async fn drop_view(&self, view: &str) -> Result<(), Error> {
        let view = validate_table_name(view)?;

        // Drop the view:
        self.execute(&format!(r#"DROP VIEW IF EXISTS "{view}" CASCADE"#), &[])
            .await?;
        Ok(())
    }
}

#[async_trait]
impl Connection for DuckdbConnection {
    /// Implements [Connection::transaction()]
    async fn transaction(self: Box<DuckdbConnection>) -> Result<AnyTransaction, Error> {
        AnyTransaction::begin(self).await
    }
}
