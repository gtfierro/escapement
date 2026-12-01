//! Load the store's Benicia fixture, then time the bindings in Python.
//!
//! escapement-engine-bench [--duckdb] [--postgres URL]
//!                         [--python PATH] [--streams N] [--days N]
//!
//! The Python environment must contain escapement, Polars and PyArrow.
//! The PostgreSQL run uses psql to analyze and remove its own schema.

#![forbid(unsafe_code)]

#[allow(dead_code)]
mod fixture;
use escapement::store::{Options, open};
use fixture::{Shape, T0, load, show};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

struct Scratch(PathBuf);

impl Scratch {
    fn new(id: &str) -> Result<Self> {
        let path = std::env::temp_dir().join(id);
        std::fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("remove {}: {error}", self.0.display());
        }
    }
}

struct BenchmarkDb<'a> {
    target: &'a str,
    schema: Option<&'a str>,
}

impl BenchmarkDb<'_> {
    fn sql(&self, sql: &str) -> Result<()> {
        let status = Command::new("psql")
            .args([
                "-X",
                "--dbname",
                self.target,
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                sql,
            ])
            .status()?;
        if !status.success() {
            return Err(format!("psql exited with {status}").into());
        }
        Ok(())
    }

    fn run(&self, python: &Path, directory: &Path, shape: Shape) -> Result<()> {
        let options = Options {
            schema: self.schema.map(str::to_owned),
            ..Options::default()
        };
        let store = open(self.target, &options)?;
        let elapsed = load(&*store, &shape)?;
        drop(store);
        println!("fixture loaded in {}", show(elapsed));

        if let Some(schema) = self.schema {
            self.sql(&format!(
                "ANALYZE \"{schema}\".readings; ANALYZE \"{schema}\".history;"
            ))?;
        }
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../python/bench.py");
        let status = Command::new(python)
            .arg(script)
            .args([
                "--target",
                self.target,
                "--schema",
                self.schema.unwrap_or(""),
            ])
            .arg("--directory")
            .arg(directory)
            .args([
                "--streams",
                &shape.streams.to_string(),
                "--start",
                &T0.to_string(),
                "--end",
                &shape.end().to_string(),
            ])
            .status()?;
        if !status.success() {
            return Err(format!("Python benchmark exited with {status}").into());
        }
        Ok(())
    }
}

impl Drop for BenchmarkDb<'_> {
    fn drop(&mut self) {
        if let Some(schema) = self.schema
            && let Err(error) = self.sql(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
        {
            eprintln!("remove benchmark schema {schema}: {error}");
        }
    }
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mut shape = Shape::default();
    let mut python = PathBuf::from("python");
    let mut postgres = None;
    let mut duck = false;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--duckdb") => duck = true,
            Some("--postgres") => {
                postgres = Some(
                    args.next()
                        .ok_or("missing PostgreSQL URL")?
                        .into_string()
                        .map_err(|_| "PostgreSQL URL must be UTF-8")?,
                );
            }
            Some("--python") => python = args.next().ok_or("missing Python executable")?.into(),
            Some("--streams") => shape.streams = number(&mut args, "streams")?,
            Some("--days") => shape.days = number(&mut args, "days")?,
            _ => return Err(format!("unknown option {}", arg.to_string_lossy()).into()),
        }
    }
    if shape.streams == 0 || !(1..=365).contains(&shape.days) {
        return Err("the fixture needs streams and 1 to 365 days".into());
    }
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let id = format!("escapement_bench_{}_{now}", std::process::id());
    let scratch = Scratch::new(&id)?;
    if duck || postgres.is_none() {
        println!("DuckDB");
        let target = scratch.0.join("fixture.duckdb");
        let db = BenchmarkDb {
            target: target.to_str().ok_or("temporary directory must be UTF-8")?,
            schema: None,
        };
        db.run(&python, &scratch.0, shape)?;
    }
    if let Some(url) = postgres {
        println!("PostgreSQL");
        let db = BenchmarkDb {
            target: &url,
            schema: Some(&id),
        };
        db.run(&python, &scratch.0, shape)?;
    }
    Ok(())
}

fn number<T: std::str::FromStr>(
    args: &mut impl Iterator<Item = std::ffi::OsString>,
    field: &str,
) -> Result<T> {
    args.next()
        .and_then(|arg| arg.to_str()?.parse().ok())
        .ok_or_else(|| format!("expected a number for {field}").into())
}
