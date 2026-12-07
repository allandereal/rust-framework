use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use laravel::Application;
use laravel::config::database::ConnectionConfig;
use laravel::db::source::{self, Affected, Cell, Compare, DataSource, Filter, OnConflict, Plan, Request, Rows};
use laravel::db::{self, DatabaseError, Direction, ErrorKind, ServerError, col};

fn create() -> Application {
    Application::configure().create()
}

/// A statement a source received: its SQL, parameters, and plan.
type Received = (String, Vec<Cell>, Option<Plan>);

/// A source that records what it receives, and answers with fixed rows.
#[derive(Default)]
struct Recorder {
    received: Mutex<Vec<Received>>,
    rows: Mutex<Rows>,
    fail: Mutex<Option<ErrorKind>>,
}

impl Recorder {
    fn record(&self, request: &Request<'_>) -> Result<(), DatabaseError> {
        self.received
            .lock()
            .unwrap()
            .push((request.sql.to_owned(), request.params.to_vec(), request.plan.cloned()));
        match self.fail.lock().unwrap().take() {
            Some(kind) => Err(DatabaseError::Database(ServerError::new("the source refused", kind))),
            None => Ok(()),
        }
    }

    fn take(&self) -> Vec<Received> {
        std::mem::take(&mut self.received.lock().unwrap())
    }

    fn last_plan(&self) -> Plan {
        self.take().pop().and_then(|(_, _, plan)| plan).expect("a plan")
    }
}

impl DataSource for Recorder {
    fn query<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Result<Rows, DatabaseError>> {
        Box::pin(async move {
            self.record(&request)?;
            Ok(self.rows.lock().unwrap().clone())
        })
    }

    fn execute<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Result<Affected, DatabaseError>> {
        Box::pin(async move {
            self.record(&request)?;
            Ok(Affected {
                rows: 2,
                last_insert_id: Some(7),
            })
        })
    }
}

fn connect(name: &str) -> Arc<Recorder> {
    let recorder = Arc::new(Recorder::default());
    let url = format!("recorder:{name}");
    source::register_url(url.clone(), recorder.clone());
    db::manager().add_connection(name, ConnectionConfig::new(url));
    recorder
}

fn query_of(plan: Plan) -> source::Query {
    match plan {
        Plan::Select(query) | Plan::Exists(query) | Plan::Delete(query) => query,
        Plan::Update { query, .. } => query,
        other => panic!("not a query: {other:?}"),
    }
}

#[laravel::test(app = create)]
async fn a_source_receives_the_sql_and_the_plan_and_returns_rows() -> laravel::Result<()> {
    let recorder = connect("records");
    *recorder.rows.lock().unwrap() = Rows {
        columns: vec!["id".into(), "title".into(), "published".into()],
        rows: vec![vec![Cell::Integer(1), Cell::Text("Hello".into()), Cell::Integer(1)]],
    };

    #[derive(db::FromRow)]
    struct Post {
        id: i64,
        title: String,
        published: bool,
    }
    let posts: Vec<Post> = db::connection("records")?
        .table("posts")
        .select(["id", "title", "published"])
        .filter(col("status").eq("published") & col("votes").ge(3))
        .order_by(col("created_at").desc())
        .limit(10)
        .offset(20)
        .get()
        .await?;
    assert_eq!(posts.len(), 1);
    assert_eq!(
        (posts[0].id, posts[0].title.as_str(), posts[0].published),
        (1, "Hello", true)
    );

    let (sql, params, plan) = recorder.take().pop().unwrap();
    assert!(
        sql.starts_with("select `id`, `title`, `published` from `posts` where"),
        "{sql}"
    );
    assert_eq!(params, [Cell::Text("published".into()), Cell::Integer(3)]);
    let query = query_of(plan.unwrap());
    assert_eq!(query.table, "posts");
    assert_eq!(
        query.columns,
        [("id", "id"), ("title", "title"), ("published", "published")].map(|(a, b)| (a.to_owned(), b.to_owned()))
    );
    assert_eq!(
        query.filter,
        [Filter::All(vec![
            Filter::Compare {
                column: "status".into(),
                op: Compare::Eq,
                value: Cell::Text("published".into()),
            },
            Filter::Compare {
                column: "votes".into(),
                op: Compare::Ge,
                value: Cell::Integer(3),
            },
        ])]
    );
    assert_eq!(query.orders, [("created_at".to_owned(), Direction::Desc)]);
    assert_eq!((query.limit, query.offset, query.complex), (Some(10), Some(20), false));
    Ok(())
}

#[laravel::test(app = create)]
async fn conditions_and_aggregates_are_described() -> laravel::Result<()> {
    let recorder = connect("described");
    *recorder.rows.lock().unwrap() = Rows {
        columns: vec!["aggregate".into()],
        rows: vec![vec![Cell::Integer(4)]],
    };
    let connection = db::connection("described")?;

    let count = connection
        .table("posts")
        .filter(col("id").is_in([1, 2]))
        .filter(col("deleted_at").is_null())
        .filter(col("title").contains("50%"))
        .filter(col("votes").between(1, 5))
        .count()
        .await?;
    assert_eq!(count, 4);
    let query = query_of(recorder.last_plan());
    let aggregate = query.aggregate.clone().expect("an aggregate");
    assert_eq!(
        (aggregate.function.as_str(), aggregate.column, aggregate.distinct),
        ("count", None, false)
    );
    assert_eq!(
        query.filter,
        [
            Filter::In {
                column: "id".into(),
                values: vec![Cell::Integer(1), Cell::Integer(2)],
            },
            Filter::Null {
                column: "deleted_at".into(),
            },
            Filter::Like {
                column: "title".into(),
                pattern: "%50\\%%".into(),
                case_sensitive: false,
                escape: Some('\\'),
            },
            Filter::Between {
                column: "votes".into(),
                low: Cell::Integer(1),
                high: Cell::Integer(5),
            },
        ]
    );

    connection
        .table("posts")
        .filter(col("votes").gt(1) | col("deleted_at").is_not_null())
        .filter(db::raw!("length(title) > 3"))
        .count()
        .await?;
    let query = query_of(recorder.last_plan());
    assert!(matches!(&query.filter[0], Filter::Any(list) if matches!(list[1], Filter::Not(_))));
    assert_eq!(query.filter[1], Filter::Raw);
    assert!(query.filter[1].is_raw());
    Ok(())
}

#[laravel::test(app = create)]
async fn joins_are_complex_and_name_their_tables() -> laravel::Result<()> {
    let recorder = connect("joined");
    #[derive(db::FromRow)]
    #[allow(dead_code)]
    struct Joined {
        title: String,
        name: String,
    }
    db::connection("joined")?
        .table("posts")
        .join("users", col("users.id").eq(col("posts.user_id")))
        .select(["posts.title", "users.name"])
        .filter(col("users.active").eq(true))
        .filter(col("posts.votes").gt(1))
        .get::<Joined>()
        .await?;
    let query = query_of(recorder.last_plan());
    assert!(query.complex);
    assert_eq!(
        query.filter,
        [
            Filter::Compare {
                column: "users.active".into(),
                op: Compare::Eq,
                value: Cell::Boolean(true),
            },
            Filter::Compare {
                column: "votes".into(),
                op: Compare::Gt,
                value: Cell::Integer(1),
            },
        ]
    );
    Ok(())
}

#[laravel::test(app = create)]
async fn writes_describe_their_values() -> laravel::Result<()> {
    let recorder = connect("writes");
    let connection = db::connection("writes")?;
    *recorder.rows.lock().unwrap() = Rows {
        columns: vec!["id".into()],
        rows: vec![vec![Cell::Integer(7)]],
    };

    let id = connection
        .table("posts")
        .insert_get_id(db::values! { "title": "Hi", "published": true }, "id")
        .await?;
    assert_eq!(id, 7);
    let Plan::Insert(insert) = recorder.last_plan() else {
        panic!("an insert")
    };
    assert_eq!(insert.table, "posts");
    assert_eq!(
        insert.rows,
        [vec![
            ("title".to_owned(), Some(Cell::Text("Hi".into()))),
            ("published".to_owned(), Some(Cell::Boolean(true))),
        ]]
    );
    assert_eq!(insert.conflict, OnConflict::Fail);

    let changed = connection
        .table("posts")
        .filter(col("id").eq(3))
        .increment("votes", 1)
        .await?;
    assert_eq!(changed, 2);
    let Plan::Update { query, values, .. } = recorder.last_plan() else {
        panic!("an update")
    };
    assert_eq!(query.table, "posts");
    assert_eq!(values, [("votes".to_owned(), None)]);

    connection.table("posts").filter(col("id").eq(3)).delete().await?;
    assert!(matches!(recorder.last_plan(), Plan::Delete(_)));
    Ok(())
}

#[laravel::test(app = create)]
async fn raw_sql_and_transactions_have_no_plan() -> laravel::Result<()> {
    let recorder = connect("raw");
    let connection = db::connection("raw")?;

    connection.query("select 1").select().await?;
    connection
        .transaction(async |tx| {
            tx.query("update posts set votes = 0").statement().await?;
            Ok(())
        })
        .await?;
    let received: Vec<(String, bool)> = recorder
        .take()
        .into_iter()
        .map(|(sql, _, plan)| (sql, plan.is_some()))
        .collect();
    assert_eq!(
        received,
        [
            ("select 1".to_owned(), false),
            ("BEGIN".to_owned(), false),
            ("update posts set votes = 0".to_owned(), false),
            ("COMMIT".to_owned(), false),
        ]
    );
    Ok(())
}

#[laravel::test(app = create)]
async fn a_sources_errors_keep_their_kind() -> laravel::Result<()> {
    let recorder = connect("failing");
    *recorder.fail.lock().unwrap() = Some(ErrorKind::UniqueViolation);

    let error = db::connection("failing")?
        .table("users")
        .insert(db::values! { "email": "taken@example.com" })
        .await
        .unwrap_err();
    assert!(db::is_unique_violation(&error), "{error}");
    Ok(())
}
