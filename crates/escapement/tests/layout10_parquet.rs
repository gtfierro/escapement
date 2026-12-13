//! A packaging check for the DuckDB actually linked into the Rust binary.
//! The file is written and reopened without access to installed extensions.

use duckdb::{Config, Connection};
use tempfile::tempdir;

/// A cached extension or an implicit network install would mask a missing
/// bundled codec. Set both switches before initializing either database.
#[test]
fn bundled_parquet_round_trip_without_extension_loading() -> Result<(), Box<dyn std::error::Error>>
{
    let extensions = tempdir()?;
    let data = tempdir()?;
    let path = data.path().join("stream's data.parquet");
    let file = path.to_str().unwrap();
    let open = || {
        let config = Config::default()
            .with("extension_directory", extensions.path().to_str().unwrap())?
            .with("autoinstall_known_extensions", "false")?
            .with("autoload_known_extensions", "false")?;
        Connection::open_in_memory_with_flags(config)
    };
    open()?.execute(
        "COPY (SELECT * FROM (VALUES
           (7::INTEGER, -1::BIGINT, 1.25::DOUBLE, NULL::VARCHAR, 1::BIGINT),
           (7, 0, NULL, 'hot', 2)
         ) AS rows(stream, event_time, value, text, since) ORDER BY stream, event_time)
         TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
        [file],
    )?;

    let db = open()?;
    let footer = db.query_row(
        "SELECT row_group_id, row_group_num_rows, compression
         FROM parquet_metadata(?) WHERE path_in_schema = 'stream'",
        [file],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        },
    )?;
    assert_eq!(footer, (0, 2, "ZSTD".into()));
    let mut query = db.prepare(
        "SELECT stream, event_time, value, text, since FROM read_parquet(?, file_row_number=true)
         ORDER BY file_row_number",
    )?;
    let readings = query
        .query_map([file], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<f64>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?
        .collect::<duckdb::Result<Vec<_>>>()?;
    assert_eq!(
        readings,
        [
            (7, -1, Some(1.25), None, 1),
            (7, 0, None, Some("hot".into()), 2)
        ]
    );
    Ok(())
}
