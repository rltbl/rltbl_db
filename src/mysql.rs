//! Driver using mysql

use crate::{
    AnyTransaction, Connection, Error, Pool, Query, Row, Rows, Syntax, Value, error::DatabaseError,
    mysql_syntax::MysqlSyntax, sql_parse::validate_table_name,
};

use async_trait::async_trait;
use deadpool::managed::{
    BuildError, CreatePoolError, Manager, Metrics, Object, Pool as Deadpool, PoolBuilder,
    PoolConfig, PoolError, RecycleResult,
};
use deadpool_runtime::Runtime;
use deadpool_sync::{SyncGuard, SyncWrapper};
use rust_decimal::Decimal;
use std::{error::Error as _, fmt, path::PathBuf, str::from_utf8, sync::PoisonError};

// DatabaseError implementations

impl From<CreatePoolError<!>> for DatabaseError {
    fn from(err: CreatePoolError<!>) -> DatabaseError {
        DatabaseError::Error(format!(
            "CreatePoolError: '{}', source: '{:?}'",
            err,
            err.source()
        ))
    }
}

///////////////////////////////////////////////////////////////////////////////
// MysqlConfig
///////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Default)]
pub struct MysqlConfig {
    /// Path to database file.
    pub path: PathBuf,

    /// Pool configuration.
    pub pool: Option<PoolConfig>,
}

impl MysqlConfig {
    /// Create a new [MysqlConfig] with the given `path` of a Mysql database.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            pool: None,
        }
    }

    pub fn create_pool(&self, runtime: Runtime) -> Result<Deadpool<MysqlConnectionManager>, Error> {
        Ok(self
            .builder(runtime)
            .build()
            .map_err(CreatePoolError::Build)
            .map_err(|err: CreatePoolError<!>| DatabaseError::Error(err.to_string()))?)
    }

    pub fn builder(&self, runtime: Runtime) -> PoolBuilder<MysqlConnectionManager> {
        let manager = MysqlConnectionManager::from_config(self, runtime);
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
// MysqlConnectionManager
///////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct MysqlConnectionManager {
    config: MysqlConfig,
    runtime: Runtime,
}

impl Manager for MysqlConnectionManager {
    // TODO: replace these:
    type Type = SyncWrapper<usize>;
    type Error = Error;

    async fn create(&self) -> Result<Self::Type, Self::Error> {
        todo!()
    }

    async fn recycle(&self, _: &mut Self::Type, _: &Metrics) -> RecycleResult<Self::Error> {
        Ok(())
    }
}

impl MysqlConnectionManager {
    #[must_use]
    pub fn from_config(config: &MysqlConfig, runtime: Runtime) -> Self {
        Self {
            config: config.clone(),
            runtime,
        }
    }
}

type MysqlPooledConnectionManager = Deadpool<MysqlConnectionManager>;

///////////////////////////////////////////////////////////////////////////////
// MysqlPool
///////////////////////////////////////////////////////////////////////////////

/// Represents a deadpool-sqlite database connection pool.
pub struct MysqlPool {
    pool: MysqlPooledConnectionManager,
    syntax: MysqlSyntax,
}

impl fmt::Debug for MysqlPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MysqlPool syntax: {:?}", self.syntax)
    }
}
