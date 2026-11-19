use super::*;
use ::postgres::{
    Client, NoTls, Row, Transaction,
    binary_copy::{BinaryCopyInWriter, BinaryCopyOutIter},
    fallible_iterator::FallibleIterator,
    types::{ToSql, Type},
};
use std::cell::RefCell;

// PostgreSQL has no unsigned integers, so epochs, sequences, revisions and
// qualities are BIGINT, checked on the way in and out. Unlike DuckDB it needs
// indexes to read the feed by cursor and history by key, and it reclaims
// deleted `pending` rows by vacuum. Sorted text columns collate as "C", so
// rows come back in the byte order DuckDB uses, not the database locale's.

/// Advisory lock class held by the owning engine, with the key derived from
/// the database and schema.
const LOCK_CLASS: i32 = 0x4553_4341; // "ESCA"

type Params<'a> = Vec<&'a (dyn ToSql + Sync)>;

fn int(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| invalid("value exceeds PostgreSQL BIGINT"))
}

fn uint<T: TryFrom<i64>>(value: i64) -> Result<T> {
    T::try_from(value).map_err(|_| invalid("PostgreSQL value out of range"))
}

/// Decodes stream, event_time, sample, value, text, quality, revision from `first`.
fn reading_at(row: &Row, first: usize) -> Result<Reading> {
    Ok(Reading {
        key: Key {
            stream: row.try_get(first)?,
            time: row.try_get(first + 1)?,
            sample: row.try_get(first + 2)?,
        },
        data: Value {
            value: scalar(row.try_get(first + 3)?, row.try_get(first + 4)?)?,
            quality: uint(row.try_get(first + 5)?)?,
        },
        revision: uint(row.try_get(first + 6)?)?,
    })
}

/// Records each digest, rejecting a different earlier one.
fn ensure_immutable(tx: &mut Transaction<'_>, immutables: &[Immutable]) -> Result<()> {
    for immutable in immutables {
        let key = &immutable.key;
        let columns = ["id", "version"][..key.len()]
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{c}=${}", i + 1))
            .collect::<Vec<_>>()
            .join(" AND ");
        let params: Params<'_> = key.iter().map(|k| k as &(dyn ToSql + Sync)).collect();
        let existing = tx.query_opt(
            &format!("SELECT digest FROM {} WHERE {columns}", immutable.table),
            &params,
        )?;
        match existing {
            Some(row) if row.try_get::<_, &str>(0)? != immutable.digest => {
                return Err(invalid(immutable.message));
            }
            Some(_) => {}
            None => {
                let values = (1..=key.len() + 1)
                    .map(|i| format!("${i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let mut params = params;
                params.push(&immutable.digest);
                tx.execute(
                    &format!("INSERT INTO {} VALUES ({values})", immutable.table),
                    &params,
                )?;
            }
        }
    }
    Ok(())
}

pub(super) struct Postgres {
    // Readers take &self; the store lock already serializes every call.
    client: RefCell<Client>,
}

impl Postgres {
    /// Connects and takes the session advisory lock that makes this engine
    /// the database's single writer. Tables live in the connection's current
    /// schema; set `options=-csearch_path=...` in the URL to choose another.
    pub fn open(url: &str) -> Result<Self> {
        let mut client = Client::connect(url, NoTls)?;
        let row = client.query_one(
            "SELECT current_schema() IS NOT NULL, pg_try_advisory_lock($1,
                 hashtext(current_database() || '.' || coalesce(current_schema(), '')))",
            &[&LOCK_CLASS],
        )?;
        if !row.try_get::<_, bool>(0)? {
            return Err(invalid("search_path names no existing schema"));
        }
        if !row.try_get::<_, bool>(1)? {
            return Err(invalid(
                "database already owned or lock unavailable: another engine holds its advisory lock",
            ));
        }
        Ok(Self {
            client: RefCell::new(client),
        })
    }
}

impl Backend for Postgres {
    fn state(&mut self) -> Result<State> {
        let client = self.client.get_mut();
        client.batch_execute(&format!(
            r#"CREATE TABLE IF NOT EXISTS state (
                singleton INTEGER PRIMARY KEY, schema_version INTEGER NOT NULL,
                epoch BIGINT NOT NULL, applied BIGINT NOT NULL, next_seq BIGINT NOT NULL,
                retry_generation BIGINT NOT NULL);
            INSERT INTO state SELECT 1, {SCHEMA_VERSION}, 0, 0, 1, 0
                WHERE NOT EXISTS (SELECT 1 FROM state);
            CREATE TABLE IF NOT EXISTS retries_0 (seq BIGINT NOT NULL, source TEXT NOT NULL,
                request_id TEXT NOT NULL, digest BYTEA NOT NULL);
            CREATE TABLE IF NOT EXISTS retries_1 (LIKE retries_0);
            -- Payloads are deleted once applied.
            CREATE TABLE IF NOT EXISTS pending (seq BIGINT PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS stream_kinds (stream TEXT PRIMARY KEY, kind TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS plans (id TEXT PRIMARY KEY, digest TEXT NOT NULL);
            -- Provenance, by epoch: the applied frontier, every activated plan,
            -- and each operator that invoked its function. Append-only.
            CREATE TABLE IF NOT EXISTS epochs (epoch BIGINT PRIMARY KEY, applied BIGINT NOT NULL);
            CREATE INDEX IF NOT EXISTS epochs_applied ON epochs (applied);
            CREATE TABLE IF NOT EXISTS activations (epoch BIGINT PRIMARY KEY, plan TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS operator_failures (epoch BIGINT PRIMARY KEY, failures TEXT NOT NULL);
            UPDATE state SET schema_version={SCHEMA_VERSION} WHERE schema_version=8;
            CREATE TABLE IF NOT EXISTS executions (
                epoch BIGINT NOT NULL, operator TEXT COLLATE "C" NOT NULL, version TEXT NOT NULL,
                groups BIGINT NOT NULL, changed_rows BIGINT NOT NULL);
            CREATE INDEX IF NOT EXISTS executions_epoch ON executions (epoch);
            CREATE TABLE IF NOT EXISTS definitions (id TEXT, version TEXT, digest TEXT NOT NULL,
                PRIMARY KEY (id, version));
            -- The primary key serves cursor reads; changes_key serves history by key.
            CREATE TABLE IF NOT EXISTS changes (
                epoch BIGINT NOT NULL, ordinal BIGINT NOT NULL, weight SMALLINT NOT NULL,
                stream TEXT COLLATE "C" NOT NULL, event_time BIGINT NOT NULL, sample BIGINT NOT NULL,
                -- A reading is a number or text: exactly one of value and text is set.
                value DOUBLE PRECISION, text TEXT, quality BIGINT NOT NULL, revision BIGINT NOT NULL,
                PRIMARY KEY (epoch, ordinal));
            CREATE INDEX IF NOT EXISTS changes_key ON changes (stream, event_time, sample, epoch, ordinal);
            -- Each version of a reading is current from since_epoch until until_epoch
            -- (exclusive; NULL while current): the key's next change ends it.
            CREATE OR REPLACE VIEW versions AS
            SELECT stream, event_time, sample, value, text, quality, revision, since_epoch,
                until_epoch
            FROM (SELECT changes.*, epoch AS since_epoch, lead(epoch) OVER (
                    PARTITION BY stream, event_time, sample ORDER BY epoch, ordinal) AS until_epoch
                  FROM changes) history
            WHERE weight = 1;
            CREATE OR REPLACE VIEW readings AS
            SELECT stream, event_time, sample, value, text, quality, revision, since_epoch
            FROM versions WHERE until_epoch IS NULL;"#
        ))?;
        let row = client.query_one(
            "SELECT schema_version, epoch, applied, next_seq, retry_generation
             FROM state WHERE singleton=1",
            &[],
        )?;
        Ok(State {
            schema_version: uint(row.try_get::<_, i32>(0)?.into())?,
            epoch: uint(row.try_get(1)?)?,
            applied: uint(row.try_get(2)?)?,
            next_seq: uint(row.try_get(3)?)?,
            retry_generation: uint(row.try_get(4)?)?,
        })
    }

    fn retries(&self, table: u64) -> Result<Vec<RetryRow>> {
        let rows = self.client.borrow_mut().query(
            &format!("SELECT source, request_id, seq, digest FROM retries_{table}"),
            &[],
        )?;
        rows.iter()
            .map(|r| {
                Ok((
                    r.try_get(0)?,
                    r.try_get(1)?,
                    uint(r.try_get(2)?)?,
                    r.try_get(3)?,
                ))
            })
            .collect()
    }

    fn kinds(&self) -> Result<Vec<(String, String)>> {
        let rows = self
            .client
            .borrow_mut()
            .query("SELECT stream, kind FROM stream_kinds", &[])?;
        rows.iter()
            .map(|r| Ok((r.try_get(0)?, r.try_get(1)?)))
            .collect()
    }

    fn plan(&self, epoch: u64) -> Result<Option<String>> {
        let row = self.client.borrow_mut().query_opt(
            "SELECT plan FROM activations WHERE epoch<=$1 ORDER BY epoch DESC LIMIT 1",
            &[&int(epoch)?],
        )?;
        Ok(row.map(|r| r.try_get(0)).transpose()?)
    }

    fn failures(&self, epoch: u64) -> Result<Option<String>> {
        let row = self.client.borrow_mut().query_opt(
            "SELECT failures FROM operator_failures WHERE epoch<=$1 ORDER BY epoch DESC LIMIT 1",
            &[&int(epoch)?],
        )?;
        Ok(row.map(|r| r.try_get(0)).transpose()?)
    }

    fn replay(&self) -> Result<Streams> {
        let mut client = self.client.borrow_mut();
        let mut feed = Replay::default();
        for row in client.query("SELECT stream, count(*) FROM changes GROUP BY stream", &[])? {
            feed.reserve(row.try_get(0)?, uint(row.try_get(1)?)?);
        }
        // Binary COPY streams the feed without materializing all of history.
        let reader = client.copy_out(
            "COPY (SELECT epoch, ordinal, weight, stream, event_time, sample, value, text,
                      quality, revision FROM changes ORDER BY epoch, ordinal) TO STDOUT BINARY",
        )?;
        let types = [
            Type::INT8,
            Type::INT8,
            Type::INT2,
            Type::TEXT,
            Type::INT8,
            Type::INT8,
            Type::FLOAT8,
            Type::TEXT,
            Type::INT8,
            Type::INT8,
        ];
        let mut rows = BinaryCopyOutIter::new(reader, &types);
        while let Some(row) = rows.next()? {
            let (epoch, ordinal) = (uint(row.try_get(0)?)?, uint(row.try_get(1)?)?);
            if !feed.advance(epoch, ordinal) {
                return Err(invalid("change feed has duplicate positions"));
            }
            let present = (row.try_get::<i16>(2)? > 0)
                .then(|| -> Result<_> {
                    Ok(model::Row {
                        data: Value {
                            value: scalar(row.try_get(6)?, row.try_get(7)?)?,
                            quality: uint(row.try_get(8)?)?,
                        },
                        revision: uint(row.try_get(9)?)?,
                    })
                })
                .transpose()?;
            let slot = (row.try_get(4)?, row.try_get(5)?);
            feed.rows(row.try_get(3)?)?.push((slot, present));
        }
        Ok(feed.finish())
    }

    fn check(&mut self, immutables: &[Immutable]) -> Result<()> {
        // Dropping the transaction rolls back the definitions it recorded.
        ensure_immutable(&mut self.client.get_mut().transaction()?, immutables)
    }

    fn admit(&mut self, admissions: &[Admission<'_>]) -> Result<()> {
        let mut tx = self.client.get_mut().transaction()?;
        let pending = tx.prepare("INSERT INTO pending VALUES ($1, $2)")?;
        for admission in admissions {
            ensure_immutable(&mut tx, &admission.immutables)?;
            for (stream, kind) in &admission.kinds {
                tx.execute("INSERT INTO stream_kinds VALUES ($1, $2)", &[stream, kind])?;
            }
            let generation = admission.generation;
            if admission.rotated {
                tx.batch_execute(&format!("TRUNCATE retries_{}", generation % 2))?;
                tx.execute(
                    "UPDATE state SET retry_generation=$1 WHERE singleton=1",
                    &[&int(generation)?],
                )?;
            }
            let sequence = int(admission.sequence)?;
            tx.execute(
                &format!(
                    "INSERT INTO retries_{} VALUES ($1, $2, $3, $4)",
                    generation % 2
                ),
                &[
                    &sequence,
                    &admission.source,
                    &admission.request_id,
                    &&admission.hash[..],
                ],
            )?;
            tx.execute(&pending, &[&sequence, &admission.payload])?;
        }
        let last = admissions.last().expect("admissions are nonempty");
        tx.execute(
            "UPDATE state SET next_seq=$1 WHERE singleton=1",
            &[&(int(last.sequence)? + 1)],
        )?;
        tx.commit()?;
        Ok(())
    }

    fn pending(&self, after: u64, rows: usize) -> Result<Vec<(u64, String)>> {
        let rows = self.client.borrow_mut().query(
            "SELECT seq, payload FROM pending WHERE seq>$1 ORDER BY seq LIMIT $2",
            &[&int(after)?, &limit(rows)],
        )?;
        rows.iter()
            .map(|r| Ok((uint(r.try_get(0)?)?, r.try_get(1)?)))
            .collect()
    }

    fn last_activation(&self, after: u64) -> Result<Option<u64>> {
        // Payloads are internally tagged JSON, so the tag comes first.
        let row = self.client.borrow_mut().query_one(
            "SELECT max(seq) FROM pending WHERE seq>$1 AND payload LIKE '{\"kind\":\"activate\"%'",
            &[&int(after)?],
        )?;
        row.try_get::<_, Option<i64>>(0)?.map(uint).transpose()
    }

    fn publish(
        &mut self,
        publication: &Publication<'_>,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut tx = self.client.get_mut().transaction()?;
        // Rows are written in bulk: a statement per row dominated epoch time.
        let writer = tx.copy_in(
            "COPY changes (epoch, ordinal, weight, stream, event_time, sample, value, text,
                 quality, revision) FROM STDIN BINARY",
        )?;
        let mut log = BinaryCopyInWriter::new(
            writer,
            &[
                Type::INT8,
                Type::INT8,
                Type::INT2,
                Type::TEXT,
                Type::INT8,
                Type::INT8,
                Type::FLOAT8,
                Type::TEXT,
                Type::INT8,
                Type::INT8,
            ],
        );
        for change in publication.changes {
            let row = &change.row;
            log.write(&[
                &int(change.epoch)?,
                &int(change.ordinal)?,
                &i16::from(change.weight),
                &row.key.stream,
                &row.key.time,
                &row.key.sample,
                &row.data.value.number(),
                &row.data.value.text(),
                &i64::from(row.data.quality),
                &int(row.revision)?,
            ])?;
        }
        log.finish()?;
        let (epoch, applied) = (int(publication.epoch)?, int(publication.applied)?);
        tx.execute("DELETE FROM pending WHERE seq<=$1", &[&applied])?;
        tx.execute("INSERT INTO epochs VALUES ($1, $2)", &[&epoch, &applied])?;
        if let Some(failures) = &publication.failures {
            tx.execute(
                "INSERT INTO operator_failures VALUES ($1, $2)",
                &[&epoch, failures],
            )?;
        }
        if let Some(plan) = &publication.activated {
            tx.execute("INSERT INTO activations VALUES ($1, $2)", &[&epoch, plan])?;
        }
        if !publication.executions.is_empty() {
            let insert = tx.prepare("INSERT INTO executions VALUES ($1, $2, $3, $4, $5)")?;
            for execution in &publication.executions {
                tx.execute(
                    &insert,
                    &[
                        &epoch,
                        &execution.operator,
                        &execution.version,
                        &int(execution.groups as u64)?,
                        &int(execution.changed_rows as u64)?,
                    ],
                )?;
            }
        }
        tx.execute(
            "UPDATE state SET epoch=$1, applied=$2 WHERE singleton=1",
            &[&epoch, &applied],
        )?;
        before_commit()?;
        tx.commit()?;
        Ok(())
    }

    fn changes(&self, epoch: u64, ordinal: u64, rows: usize) -> Result<Vec<Change>> {
        let rows = self.client.borrow_mut().query(
            "SELECT epoch, ordinal, weight, stream, event_time, sample, value, text, quality,
                revision FROM changes WHERE (epoch, ordinal) > ($1, $2)
             ORDER BY epoch, ordinal LIMIT $3",
            &[&int(epoch)?, &int(ordinal)?, &limit(rows)],
        )?;
        rows.iter()
            .map(|row| {
                Ok(Change {
                    epoch: uint(row.try_get(0)?)?,
                    ordinal: uint(row.try_get(1)?)?,
                    weight: uint(row.try_get::<_, i16>(2)?.into())?,
                    row: reading_at(row, 3)?,
                })
            })
            .collect()
    }

    fn changed_times(&self, stream: &str, after: u64, through: u64) -> Result<Vec<i64>> {
        let rows = self.client.borrow_mut().query(
            "SELECT DISTINCT event_time FROM changes
             WHERE epoch > $1 AND epoch <= $2 AND stream = $3 ORDER BY event_time",
            &[&int(after)?, &int(through)?, &stream],
        )?;
        Ok(rows
            .iter()
            .map(|row| row.try_get(0))
            .collect::<std::result::Result<_, _>>()?)
    }

    fn epochs(&self, after: u64, rows: usize) -> Result<Vec<(u64, u64)>> {
        let rows = self.client.borrow_mut().query(
            "SELECT epoch, applied FROM epochs WHERE epoch>$1 ORDER BY epoch LIMIT $2",
            &[&int(after)?, &limit(rows)],
        )?;
        rows.iter()
            .map(|r| Ok((uint(r.try_get(0)?)?, uint(r.try_get(1)?)?)))
            .collect()
    }

    fn epoch_of(&self, sequence: u64) -> Result<Option<u64>> {
        // Both columns only grow, so the least applied frontier past
        // `sequence` belongs to the earliest such epoch.
        let row = self.client.borrow_mut().query_opt(
            "SELECT epoch FROM epochs WHERE applied>=$1 ORDER BY applied LIMIT 1",
            &[&int(sequence)?],
        )?;
        row.map(|r| uint(r.try_get(0)?)).transpose()
    }

    fn activations(&self, first: u64, last: u64) -> Result<Vec<(u64, String)>> {
        let rows = self.client.borrow_mut().query(
            "SELECT epoch, plan FROM activations WHERE epoch BETWEEN $1 AND $2",
            &[&int(first)?, &int(last)?],
        )?;
        rows.iter()
            .map(|r| Ok((uint(r.try_get(0)?)?, r.try_get(1)?)))
            .collect()
    }

    fn executions(&self, first: u64, last: u64) -> Result<Vec<(u64, Execution)>> {
        let rows = self.client.borrow_mut().query(
            "SELECT epoch, operator, version, groups, changed_rows FROM executions
             WHERE epoch BETWEEN $1 AND $2 ORDER BY epoch, operator",
            &[&int(first)?, &int(last)?],
        )?;
        rows.iter()
            .map(|row| {
                Ok((
                    uint(row.try_get(0)?)?,
                    Execution {
                        operator: row.try_get(1)?,
                        version: row.try_get(2)?,
                        groups: uint(row.try_get(3)?)?,
                        changed_rows: uint(row.try_get(4)?)?,
                    },
                ))
            })
            .collect()
    }

    fn versions(&self, streams: &[&str], range: Range, at: Option<u64>) -> Result<Vec<Version>> {
        // Conditions on stream and event_time, partition columns of the
        // view's window, are pushed below it onto changes_key.
        let mut sql = String::from(
            "SELECT stream, event_time, sample, value, text, quality, revision, since_epoch,
                until_epoch FROM versions WHERE stream = ANY($1)",
        );
        let at = at.map(int).transpose()?;
        let mut params: Params<'_> = vec![&streams];
        if let Some(start) = &range.start {
            params.push(start);
            sql += &format!(" AND event_time >= ${}", params.len());
        }
        if let Some(end) = &range.end {
            params.push(end);
            sql += &format!(" AND event_time < ${}", params.len());
        }
        if let Some(epoch) = &at {
            params.push(epoch);
            let n = params.len();
            sql += &format!(
                " AND since_epoch <= ${n} AND (until_epoch IS NULL OR until_epoch > ${n})"
            );
        }
        let order = if range.descending { "DESC" } else { "ASC" };
        sql += &format!(" ORDER BY stream, event_time {order}, sample {order}, since_epoch");
        if range.limit < usize::MAX {
            sql += &format!(" LIMIT {}", range.limit);
        }
        let rows = self.client.borrow_mut().query(&sql, &params)?;
        rows.iter()
            .map(|row| {
                Ok(Version {
                    reading: reading_at(row, 0)?,
                    since_epoch: uint(row.try_get(7)?)?,
                    until_epoch: row.try_get::<_, Option<i64>>(8)?.map(uint).transpose()?,
                })
            })
            .collect()
    }
}
