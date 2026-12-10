//! Helpers shared by the `COPY ... TO (FORMAT AVRO)` tests.

use std::path::PathBuf;

use duckdb_neo::{
    Result,
    connection::Connection,
    environment::{Environment, StorageLocation},
};

/// An in-memory database with the `avro` copy function registered.
pub fn connect() -> Result<Connection> {
    let conn = Environment::new()?
        .open(StorageLocation::InMemory)?
        .connect()?;
    avro_core::copy::copy_function().register(&conn)?;
    Ok(conn)
}

/// An empty directory for the files of the test `name`, named after the test binary so that binaries running in
/// parallel do not share it.
pub fn test_dir(name: &str) -> PathBuf {
    let binary = env!("CARGO_CRATE_NAME");
    let dir = std::env::temp_dir().join(format!("avro_{binary}_{}_{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}
