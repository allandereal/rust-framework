//! A connection to a [`DataSource`](crate::db::source::DataSource), which speaks SQLite's dialect.

use std::sync::Arc;

use futures_util::stream::BoxStream;

use crate::db::Value;
use crate::db::source::{DataSource, Plan, Request, Rows};

use super::sqlite::{SqliteRow, encode_cells};
use super::{DatabaseError, DriverResult, DriverRow, LastInsertId};

pub(crate) struct SourceConn {
    source: Arc<dyn DataSource>,
    closed: bool,
}

impl SourceConn {
    pub(crate) fn new(source: Arc<dyn DataSource>) -> Self {
        Self { source, closed: false }
    }

    pub(crate) const fn is_closed(&self) -> bool {
        self.closed
    }

    pub(crate) fn close(&mut self) {
        self.closed = true;
    }

    pub(crate) async fn query(
        &self,
        sql: &str,
        params: &[Value<'static>],
        precision: u8,
        plan: Option<&Plan>,
        in_transaction: bool,
    ) -> Result<Vec<SqliteRow>, DatabaseError> {
        let params = encode_cells(params, precision)?;
        let rows = self
            .source
            .query(Request {
                sql,
                params: &params,
                plan,
                in_transaction,
            })
            .await?;
        Ok(into_rows(rows))
    }

    pub(crate) async fn execute(
        &self,
        sql: &str,
        params: &[Value<'static>],
        precision: u8,
        plan: Option<&Plan>,
        in_transaction: bool,
    ) -> Result<DriverResult, DatabaseError> {
        let params = encode_cells(params, precision)?;
        let affected = self
            .source
            .execute(Request {
                sql,
                params: &params,
                plan,
                in_transaction,
            })
            .await?;
        Ok(DriverResult {
            rows_affected: affected.rows,
            last_insert_id: affected.last_insert_id.map(LastInsertId::Signed),
        })
    }

    pub(crate) async fn column_names(&self, sql: &str) -> Result<Vec<String>, DatabaseError> {
        // Selecting no row still names the columns.
        let wrapped = format!("select * from ({sql}) limit 0");
        let rows = self
            .source
            .query(Request {
                sql: &wrapped,
                params: &[],
                plan: None,
                in_transaction: false,
            })
            .await?;
        Ok(rows.columns)
    }

    pub(crate) async fn stream<'a>(
        &'a self,
        sql: &'a str,
        params: &'a [Value<'static>],
        precision: u8,
        in_transaction: bool,
    ) -> Result<BoxStream<'a, Result<DriverRow, DatabaseError>>, DatabaseError> {
        let rows = self.query(sql, params, precision, None, in_transaction).await?;
        Ok(Box::pin(futures_util::stream::iter(
            rows.into_iter().map(|row| Ok(DriverRow::Sqlite(row))),
        )))
    }
}

fn into_rows(rows: Rows) -> Vec<SqliteRow> {
    let columns: Arc<[String]> = rows.columns.into();
    rows.rows
        .into_iter()
        .map(|cells| SqliteRow::from_cells(Arc::clone(&columns), cells))
        .collect()
}
