//! Connections backed by a [`DataSource`]: a REST API, files, or anything else that isn't a SQL
//! database, but that queries and models should read and write like one.
//!
//! A source registers a URL scheme with [`register`]. A connection whose URL uses that scheme
//! compiles its queries as SQLite SQL and hands each one to the source, with a [`Plan`]: the query
//! as structured data, when the query builder or a model built it. A source can answer from the plan,
//! as with an API's list and show endpoints, and run the SQL itself, as on a local SQLite copy of the
//! rows, for what the plan can't describe.
//!
//! ```ignore
//! laravel::db::source::register("apidb+https", |url| Ok(Arc::new(MyApi::new(url)?)));
//! // DB_URL=apidb+https://api.example.com/v1
//! ```

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use futures_util::future::BoxFuture;

use super::builder::compile::{Conflict, Returning, Statement};
use super::builder::{Aggregate as AggregateKind, Direction, Select};
use super::builder::{
    Case, ColumnName, Condition, ConditionKind, Escape, Expr, ExprKind, List, Operator, Order, Selection, SourceKind,
    Target, Values,
};
use super::{DatabaseError, Value};

/// A value as SQLite stores it: what a source receives as a binding and returns in a row.
#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    /// SQL `null`.
    Null,
    /// An integer, which is also how booleans are stored.
    Integer(i64),
    /// A boolean, in a [`Plan`]'s values. Bindings and rows have booleans as integers.
    Boolean(bool),
    /// A floating-point number.
    Real(f64),
    /// Text, which is also how dates, times, decimals, UUIDs, and JSON are stored.
    Text(String),
    /// Bytes.
    Blob(Vec<u8>),
}

/// The rows a query returns: the column names and, per row, a cell per column.
#[derive(Clone, Debug, Default)]
pub struct Rows {
    /// The names of the columns, in order.
    pub columns: Vec<String>,
    /// The rows, each with a cell per column.
    pub rows: Vec<Vec<Cell>>,
}

/// What a statement changed.
#[derive(Clone, Copy, Debug, Default)]
pub struct Affected {
    /// How many rows it changed.
    pub rows: u64,
    /// The key of the row an insert created, when it has an integer key.
    pub last_insert_id: Option<i64>,
}

/// One statement for a source to run.
#[derive(Debug)]
pub struct Request<'a> {
    /// The statement as SQLite SQL, with `?` placeholders.
    pub sql: &'a str,
    /// The values of the placeholders, in order.
    pub params: &'a [Cell],
    /// The statement as structured data, when the query builder or a model built it. Raw SQL,
    /// migrations, and transaction statements have none.
    pub plan: Option<&'a Plan>,
    /// Whether the statement runs in a transaction.
    pub in_transaction: bool,
}

/// A data source that a database connection reads and writes.
pub trait DataSource: Send + Sync + 'static {
    /// Run a statement that returns rows: a select, or a write with `returning`.
    fn query<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Result<Rows, DatabaseError>>;

    /// Run a statement that returns no rows, such as an insert without `returning`, a schema
    /// change, or a transaction's `BEGIN`, `COMMIT`, `ROLLBACK`, or savepoint.
    fn execute<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Result<Affected, DatabaseError>>;
}

type Opener = Arc<dyn Fn(&str) -> crate::Result<Arc<dyn DataSource>> + Send + Sync>;

#[derive(Default)]
struct Registry {
    openers: HashMap<String, Opener>,
    opened: HashMap<String, Arc<dyn DataSource>>,
}

static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(Mutex::default);

/// Make connections whose URL uses `scheme`, as in `scheme://...`, use the source `open` returns for
/// the URL. Each URL opens once, and its connections share the source.
pub fn register(
    scheme: impl Into<String>,
    open: impl Fn(&str) -> crate::Result<Arc<dyn DataSource>> + Send + Sync + 'static,
) {
    let mut registry = REGISTRY.lock().unwrap_or_else(PoisonError::into_inner);
    let scheme = scheme.into();
    registry.opened.retain(|url, _| scheme_of(url) != Some(scheme.as_str()));
    registry.openers.insert(scheme, Arc::new(open));
}

/// Use `source` for connections whose URL is exactly `url`, such as `rows:` or `files:main`.
pub fn register_url(url: impl Into<String>, source: Arc<dyn DataSource>) {
    let mut registry = REGISTRY.lock().unwrap_or_else(PoisonError::into_inner);
    registry.opened.insert(url.into(), source);
}

fn scheme_of(url: &str) -> Option<&str> {
    url.split_once(':').map(|(scheme, _)| scheme)
}

/// Whether a source handles `url`.
pub(crate) fn handles(url: &str) -> bool {
    let registry = REGISTRY.lock().unwrap_or_else(PoisonError::into_inner);
    registry.opened.contains_key(url) || scheme_of(url).is_some_and(|scheme| registry.openers.contains_key(scheme))
}

/// The source for `url`, opening it the first time.
pub(crate) fn open(url: &str) -> crate::Result<Arc<dyn DataSource>> {
    let opener = {
        let registry = REGISTRY.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(source) = registry.opened.get(url) {
            return Ok(Arc::clone(source));
        }
        scheme_of(url).and_then(|scheme| registry.openers.get(scheme).cloned())
    };
    let Some(opener) = opener else {
        return Err(crate::error::fail("no data source handles this database URL"));
    };
    let source = opener(url)?;
    let mut registry = REGISTRY.lock().unwrap_or_else(PoisonError::into_inner);
    Ok(Arc::clone(registry.opened.entry(url.to_owned()).or_insert(source)))
}

/// An opened source, which [`DriverOptions`](super::driver::options::DriverOptions) carries.
#[derive(Clone)]
pub(crate) struct Opened {
    pub(crate) source: Arc<dyn DataSource>,
}

impl fmt::Debug for Opened {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Opened").finish_non_exhaustive()
    }
}

/// A statement as structured data.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Plan {
    /// A select, or an aggregate such as a count.
    Select(Query),
    /// Whether a select finds any row.
    Exists(Query),
    /// An insert of one or more rows.
    Insert(Insert),
    /// An update of the rows a query finds.
    Update {
        /// The rows to update.
        query: Query,
        /// The new values. A [`Cell`] is `None` when the value is an expression, such as
        /// `votes + 1`, which only the SQL describes.
        values: Vec<(String, Option<Cell>)>,
        /// Whether the update returns the updated rows.
        returning: bool,
    },
    /// A delete of the rows a query finds.
    Delete(Query),
    /// A delete of every row of a table.
    Truncate {
        /// The table.
        table: String,
    },
}

/// An insert.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Insert {
    /// The table.
    pub table: String,
    /// The rows, each a column and value per column. A value is `None` when it's an expression.
    pub rows: Vec<Vec<(String, Option<Cell>)>>,
    /// What happens to a row that's already there.
    pub conflict: OnConflict,
    /// Whether the insert returns the rows it created.
    pub returning: bool,
}

/// What an insert does with a row whose key or unique column is taken.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnConflict {
    /// Fail.
    Fail,
    /// Skip the row.
    Ignore,
    /// Update the row found by these columns.
    Update(Vec<String>),
}

/// A query on one table.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Query {
    /// The table.
    pub table: String,
    /// The table's alias, as in `users as u`.
    pub alias: Option<String>,
    /// The columns it selects, each with the name it's returned under, as in `user_id as owner`.
    /// Empty means every column.
    pub columns: Vec<(String, String)>,
    /// The conditions every row meets.
    pub filter: Vec<Filter>,
    /// How the rows are ordered.
    pub orders: Vec<(String, Direction)>,
    /// How many rows it returns at most.
    pub limit: Option<u64>,
    /// How many rows it skips.
    pub offset: Option<u64>,
    /// The aggregate it computes, such as `count(*)`, instead of rows.
    pub aggregate: Option<Aggregate>,
    /// Whether the query does something the plan doesn't describe, such as a join, a grouping,
    /// a distinct select, or a selected expression. Then only the SQL describes it, and the plan's
    /// table and filter only narrow the rows it reads.
    pub complex: bool,
}

/// An aggregate a query computes.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Aggregate {
    /// `count`, `sum`, `avg`, `min`, or `max`.
    pub function: String,
    /// The column, or `None` for `count(*)`.
    pub column: Option<String>,
    /// Whether it aggregates distinct values.
    pub distinct: bool,
}

/// A comparison operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compare {
    /// `=`
    Eq,
    /// `<>`
    Ne,
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
}

/// A condition on a column. A column is named without its table, unless it's another table's,
/// as a join's: `posts.title`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Filter {
    /// `column <op> value`.
    Compare {
        /// The column.
        column: String,
        /// The operator.
        op: Compare,
        /// The value.
        value: Cell,
    },
    /// `column in (values)`.
    In {
        /// The column.
        column: String,
        /// The values.
        values: Vec<Cell>,
    },
    /// `column is null`.
    Null {
        /// The column.
        column: String,
    },
    /// `column like pattern`, where `%` matches any text and `_` any one character.
    Like {
        /// The column.
        column: String,
        /// The pattern.
        pattern: String,
        /// Whether upper and lower case differ.
        case_sensitive: bool,
        /// The character that makes the next `%`, `_`, or itself literal, as in `50\%`.
        escape: Option<char>,
    },
    /// `column between low and high`.
    Between {
        /// The column.
        column: String,
        /// The lowest value.
        low: Cell,
        /// The highest value.
        high: Cell,
    },
    /// Every condition holds. Empty is true.
    All(Vec<Filter>),
    /// At least one condition holds. Empty is false.
    Any(Vec<Filter>),
    /// The condition doesn't hold.
    Not(Box<Filter>),
    /// A condition only the SQL describes, such as raw SQL, a subquery, or a JSON path.
    Raw,
}

impl Filter {
    /// Whether the condition, or one inside it, is [`Raw`](Self::Raw).
    #[must_use]
    pub fn is_raw(&self) -> bool {
        match self {
            Self::Raw => true,
            Self::All(list) | Self::Any(list) => list.iter().any(Self::is_raw),
            Self::Not(inner) => inner.is_raw(),
            _ => false,
        }
    }
}

/// Describe `statement` as a [`Plan`], encoding values as SQLite does with `precision`.
pub(crate) fn plan(statement: &Statement<'_>, precision: u8) -> Option<Plan> {
    let planner = Planner {
        precision,
        own: Vec::new(),
    };
    Some(match statement {
        Statement::Select(select) => Plan::Select(planner.query(select)?),
        Statement::Exists(select) => Plan::Exists(planner.query(select)?),
        Statement::Insert {
            table,
            rows,
            conflict,
            returning,
        } => Plan::Insert(Insert {
            table: table_name(&table.0)?,
            rows: rows.iter().map(|values| planner.values(values)).collect(),
            conflict: match conflict {
                Conflict::Fail => OnConflict::Fail,
                Conflict::Ignore => OnConflict::Ignore,
                Conflict::Update { unique_by, .. } => {
                    OnConflict::Update(unique_by.iter().filter_map(column_name).collect())
                }
            },
            returning: !matches!(returning, Returning::Nothing),
        }),
        Statement::InsertSelect { .. } => return None,
        Statement::Update {
            query,
            values,
            returning,
        } => Plan::Update {
            query: planner.query(query)?,
            values: planner.values(values),
            returning: *returning,
        },
        Statement::Delete(select) => Plan::Delete(planner.query(select)?),
        Statement::Truncate(source) => Plan::Truncate {
            table: table_name(&source.0)?,
        },
    })
}

fn table_name(source: &SourceKind) -> Option<String> {
    match source {
        SourceKind::Table { name, .. } => Some(match &name.schema {
            Some(schema) => format!("{schema}.{}", name.name),
            None => name.name.clone(),
        }),
        _ => None,
    }
}

fn column_name(expr: &Expr) -> Option<String> {
    match &expr.0 {
        ExprKind::Column(column) => match &column.name {
            ColumnName::Named(name) => Some(name.clone()),
            ColumnName::Star => None,
        },
        _ => None,
    }
}

#[derive(Default)]
struct Planner {
    precision: u8,
    /// The names that qualify the query's own table's columns: its name and alias.
    own: Vec<String>,
}

impl Planner {
    /// A column's name, with its table when that's not the query's own.
    fn column(&self, expr: &Expr) -> Option<String> {
        let ExprKind::Column(column) = &expr.0 else {
            return None;
        };
        let ColumnName::Named(name) = &column.name else {
            return None;
        };
        match column.qualifiers.last() {
            Some(table) if !self.own.contains(table) => Some(format!("{table}.{name}")),
            _ => Some(name.clone()),
        }
    }

    fn cell(&self, value: &Value<'static>) -> Option<Cell> {
        if let Value::Boolean(Some(b)) = value {
            return Some(Cell::Boolean(*b));
        }
        super::driver::sqlite::encode_cell(value, self.precision).ok()
    }

    fn value(&self, expr: &Expr) -> Option<Cell> {
        match &expr.0 {
            ExprKind::Value(value) => self.cell(value),
            ExprKind::Null => Some(Cell::Null),
            _ => None,
        }
    }

    fn values(&self, values: &Values) -> Vec<(String, Option<Cell>)> {
        values
            .0
            .iter()
            .map(|(target, expr)| {
                let (name, json) = match target {
                    Target::Column(column) => (column.named().unwrap_or("*").to_owned(), false),
                    Target::Json(path) => (path.column.named().unwrap_or("*").to_owned(), true),
                };
                (name, if json { None } else { self.value(expr) })
            })
            .collect()
    }

    fn query(&self, select: &Select) -> Option<Query> {
        let table = table_name(&select.from.0)?;
        let alias = match &select.from.0 {
            SourceKind::Table { alias, .. } => alias.clone(),
            _ => None,
        };
        let planner = Planner {
            precision: self.precision,
            own: [Some(table.clone()), alias.clone()].into_iter().flatten().collect(),
        };
        let mut query = planner.query_of(select, table, alias);
        if select.columns.iter().any(|selection| matches!(&selection.expr.0, ExprKind::Column(c) if c.qualifiers.last().is_some_and(|q| !planner.own.contains(q)))) {
            query.complex = true;
        }
        Some(query)
    }

    fn query_of(&self, select: &Select, table: String, alias: Option<String>) -> Query {
        let mut query = Query {
            table,
            alias,
            limit: select.limit,
            offset: select.offset,
            complex: select.distinct
                || !select.joins.is_empty()
                || !select.group_by.is_empty()
                || !select.having.is_empty(),
            ..Query::default()
        };
        self.columns(&select.columns, &mut query);
        query.filter = select.filter.iter().map(|condition| self.filter(condition)).collect();
        for order in &select.order_by {
            match self.order(order) {
                Some(order) => query.orders.push(order),
                None => query.complex = true,
            }
        }

        query
    }

    fn columns(&self, columns: &[Selection], query: &mut Query) {
        if let [selection] = columns
            && let ExprKind::Aggregate(kind, inner) = &selection.expr.0
        {
            let column = column_name(inner);
            if column.is_none() && !matches!(&inner.0, ExprKind::Column(c) if c.name == ColumnName::Star) {
                query.complex = true;
            }
            query.aggregate = Some(Aggregate {
                function: kind.name().to_owned(),
                column,
                distinct: matches!(kind, AggregateKind::CountDistinct),
            });
            return;
        }
        for selection in columns {
            match &selection.expr.0 {
                ExprKind::Column(column) if column.name == ColumnName::Star => {
                    if !column.qualifiers.is_empty() && columns.len() == 1 {
                        continue;
                    }
                    query.complex = true;
                }
                ExprKind::Column(column) => {
                    let name = column.named().unwrap_or_default().to_owned();
                    let output = selection.alias.clone().unwrap_or_else(|| name.clone());
                    query.columns.push((name, output));
                }
                _ => query.complex = true,
            }
        }
    }

    fn order(&self, order: &Order) -> Option<(String, Direction)> {
        Some((self.column(&order.expr)?, order.direction))
    }

    fn filter(&self, condition: &Condition) -> Filter {
        self.describe(condition).unwrap_or(Filter::Raw)
    }

    fn describe(&self, condition: &Condition) -> Option<Filter> {
        Some(match &condition.0 {
            ConditionKind::All(list) => Filter::All(list.iter().map(|c| self.filter(c)).collect()),
            ConditionKind::Any(list) => Filter::Any(list.iter().map(|c| self.filter(c)).collect()),
            ConditionKind::Not(inner) => Filter::Not(Box::new(self.filter(inner))),
            ConditionKind::Typed(inner, _) => return self.describe(inner),
            ConditionKind::Compare(left, op, right) => {
                let (column, op, value) = match (self.column(left), self.column(right)) {
                    (Some(column), None) => (column, *op, self.value(right)?),
                    (None, Some(column)) => (column, flip(*op), self.value(left)?),
                    _ => return None,
                };
                if value == Cell::Null {
                    return None;
                }
                Filter::Compare {
                    column,
                    op: compare(op),
                    value,
                }
            }
            ConditionKind::In(expr, List::Items(items)) => Filter::In {
                column: self.column(expr)?,
                values: items.iter().map(|item| self.value(item)).collect::<Option<_>>()?,
            },
            ConditionKind::Null(expr) => Filter::Null {
                column: self.column(expr)?,
            },
            ConditionKind::Between(expr, low, high) => Filter::Between {
                column: self.column(expr)?,
                low: self.value(low)?,
                high: self.value(high)?,
            },
            ConditionKind::Like(expr, pattern, escape, case) => Filter::Like {
                column: self.column(expr)?,
                pattern: match self.value(pattern)? {
                    Cell::Text(text) => text,
                    _ => return None,
                },
                case_sensitive: *case == Case::Sensitive,
                // SQLite's `like` has no escape character unless the query names one.
                escape: matches!(escape, Escape::Backslash).then_some('\\'),
            },
            _ => return None,
        })
    }
}

const fn flip(op: Operator) -> Operator {
    match op {
        Operator::Lt => Operator::Gt,
        Operator::Le => Operator::Ge,
        Operator::Gt => Operator::Lt,
        Operator::Ge => Operator::Le,
        other => other,
    }
}

const fn compare(op: Operator) -> Compare {
    match op {
        Operator::Eq => Compare::Eq,
        Operator::Ne => Compare::Ne,
        Operator::Lt => Compare::Lt,
        Operator::Le => Compare::Le,
        Operator::Gt => Compare::Gt,
        Operator::Ge => Compare::Ge,
    }
}
