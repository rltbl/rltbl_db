//! MySQL Syntax

use indexmap::IndexMap;

use crate::{Column, Error, Syntax, Value, ValueType, values};

/// TODO: Add docstring.
pub static MAX_PARAMS_MYSQL: usize = 32766;

/// The identifying name of [this syntax](MysqlSyntax).
pub static MYSQL_SYNTAX_NAME: &str = "mysql_syntax";

// It is convenient to implement Copy and also cheap because this is a unit struct.
#[derive(Copy, Clone, Debug)]
pub struct MysqlSyntax;

impl Syntax for MysqlSyntax {
    /// Implements [Syntax::name()]. Returns [MYSQL_SYNTAX_NAME].
    fn name(&self) -> &str {
        MYSQL_SYNTAX_NAME
    }

    /// Implements [Syntax::param_prefix()].
    fn param_prefix(&self) -> &str {
        todo!()
    }

    /// Implements [Syntax::sql_type()].
    fn sql_type(&self, name: &str) -> Result<ValueType, Error> {
        todo!()
    }

    /// Implements [Syntax::columns_sql()].
    fn columns_sql(&self, table: &str) -> (String, [Value; 1]) {
        todo!()
    }

    /// Implements [Syntax::primary_keys_sql()].
    fn primary_keys_sql(&self, table: &str) -> (String, [Value; 1]) {
        todo!()
    }

    /// Implements [Syntax::get_epoch_time_sql()].
    fn get_epoch_time_sql(&self) -> &str {
        todo!()
    }

    /// Implements [Syntax::which_are_tables_sql()].
    fn which_are_tables_sql(&self, objects: &[&str]) -> (String, Vec<Value>) {
        todo!()
    }

    /// Implements [Syntax::which_are_views_sql()].
    fn which_are_views_sql(&self, objects: &[&str]) -> (String, Vec<Value>) {
        todo!()
    }

    /// Implements [Syntax::create_table_sql()].
    fn create_table_sql(
        &self,
        table: &str,
        columns: &IndexMap<String, Column>,
    ) -> Result<String, Error> {
        todo!()
    }

    /// Implements [Syntax::view_sql_sql()].
    fn view_sql_sql(&self, view: &str) -> (String, [Value; 1]) {
        todo!()
    }

    /// Implements [Syntax::wrap_trigger_content].
    fn wrap_trigger_content(
        &self,
        table: &str,
        trigger_basename: &str,
        trigger_content: &str,
    ) -> Result<Vec<String>, Error> {
        todo!()
    }
}
