//! Database, schema, migration, model, pagination, and search integration tests.

mod support;

#[cfg(feature = "database-sqlite")]
mod database;
#[cfg(feature = "database-sqlite")]
mod database_joining;
#[cfg(feature = "database-sqlite")]
mod database_management;
#[cfg(feature = "database-sqlite")]
mod database_neutral;
#[cfg(feature = "database-sqlite")]
mod database_options;
#[cfg(feature = "database-sqlite")]
mod database_queries;
#[cfg(feature = "database-sqlite")]
mod database_query_aggregates;
#[cfg(feature = "database-sqlite")]
mod database_query_builder;
#[cfg(feature = "database-sqlite")]
mod database_schema;
#[cfg(feature = "database-sqlite")]
mod database_sources;
#[cfg(feature = "database-sqlite")]
mod database_writes;
#[cfg(feature = "database-sqlite")]
mod migrations;
#[cfg(feature = "database-sqlite")]
mod model_columns;
#[cfg(feature = "database-sqlite")]
mod model_databases;
#[cfg(feature = "database-sqlite")]
mod model_factories;
#[cfg(feature = "database-sqlite")]
mod model_filters;
#[cfg(feature = "database-sqlite")]
mod model_lifecycle;
#[cfg(feature = "database-sqlite")]
mod model_morphs;
#[cfg(feature = "database-sqlite")]
mod model_queries;
#[cfg(feature = "database-sqlite")]
mod model_relations;
#[cfg(feature = "database-sqlite")]
mod model_through;
#[cfg(feature = "database-sqlite")]
mod models;
#[cfg(feature = "database-sqlite")]
mod pagination;
#[cfg(all(feature = "database-sqlite", feature = "database-postgres"))]
#[path = "fixtures/postgres_proxy.rs"]
mod postgres_proxy;
#[cfg(feature = "database-sqlite")]
mod refresh_database;
#[cfg(feature = "database-sqlite")]
mod schema_dump;
#[cfg(all(feature = "search", feature = "database-sqlite"))]
mod search;
#[cfg(all(feature = "search", feature = "database-sqlite"))]
mod search_engines;
#[cfg(all(feature = "search", feature = "database-sqlite"))]
mod search_semantic;
#[cfg(feature = "database-sqlite")]
mod seeders;
#[cfg(feature = "database-sqlite")]
mod testing_database;
