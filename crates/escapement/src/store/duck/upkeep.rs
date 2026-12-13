//! Serialize physical work on the directory connection. Selection and
//! staging run outside the engine lock. A later source publication has a
//! higher epoch and remains in the suffix even if it commits during COPY.

use super::{DuckStore, directory::Directory};
use crate::geometry::Interval;
use crate::series::{Epoch, Error, Result, StreamKind};
use crate::store::{Physical, Upkeep, lock};
use duckdb::params;
use std::sync::atomic::Ordering;

impl DuckStore {
    /// Change the advisory row count only after a successful swap.
    pub(super) fn settle_counted(&self, directory: &mut Directory, through: Epoch) -> Result<u64> {
        let (generation, removed) = directory.settle(through)?;
        self.log_rows.fetch_sub(removed, Ordering::AcqRel);
        Ok(generation)
    }
}

/// Stop before the first epoch that would overflow this batch. An
/// oversized first epoch advances alone. Include any intervening empty
/// epochs, even when the whole eligible prefix has no changed keys.
fn cut(directory: &Directory, through: Epoch, budget: u64) -> Result<Epoch> {
    directory
        .db
        .query_row(
            "WITH sizes AS (
            SELECT since, count(*) AS n FROM change_log WHERE since <= ? GROUP BY since
         ), cumulative AS (
            SELECT since, n, sum(n) OVER (ORDER BY since) AS total FROM sizes
         )
         SELECT coalesce(min(since)-1, ?) FROM cumulative WHERE total > ? AND total > n",
            params![through, through, budget],
            |r| r.get(0),
        )
        .map_err(Error::backend)
}

impl Upkeep for DuckStore {
    fn physical(&self) -> Result<Physical> {
        let directory = lock(&self.directory);
        directory
            .db
            .query_row(
                "SELECT settled, generation, (SELECT count(*) FROM segments),
             (SELECT count(*) FROM retired_segments) FROM upkeep_state",
                [],
                |r| {
                    Ok(Physical {
                        settled: r.get(0)?,
                        generation: r.get(1)?,
                        sealed_files: r.get(2)?,
                        retired_files: r.get(3)?,
                    })
                },
            )
            .map_err(Error::backend)
    }

    fn backlog(&self) -> (u64, u64) {
        (
            self.log_rows.load(Ordering::Acquire),
            self.options.storage.change_log_rows,
        )
    }

    fn maintain_once(&self, through: Epoch, flush: bool) -> Result<bool> {
        let mut directory = lock(&self.directory);
        // Previous staging failures can leave bytes before a swap.
        // No staging operation can still be in flight under this lock.
        if super::recovery::collect(&directory.db, &self.root, &self.hooks)? != 0 {
            return Ok(true);
        }
        let settled: u64 = directory
            .db
            .query_row("SELECT settled FROM upkeep_state", [], |r| r.get(0))
            .map_err(Error::backend)?;
        if settled < through {
            let (rows, budget) = self.backlog();
            let target = if rows > budget {
                cut(&directory, through, budget)?
            } else {
                through
            };
            self.settle_counted(&mut directory, target)?;
            return Ok(true);
        }
        let floor = settled.min(self.retention.load(Ordering::Acquire));
        if directory.reclaim(floor, &self.current)? {
            return Ok(true);
        }
        if directory.policy.seal_after.is_some() {
            // All native spans use the same age policy. If the earliest
            // end is too recent, every later end must also wait.
            let candidate = {
                let mut query = directory.db.prepare(
                    "SELECT kind,lo,hi FROM spans WHERE native_table IS NOT NULL ORDER BY hi,kind LIMIT 1"
                ).map_err(Error::backend)?;
                let mut rows = query
                    .query_map([], |r| {
                        Ok((r.get::<_, String>(0)?, Interval::new(r.get(1)?, r.get(2)?)))
                    })
                    .map_err(Error::backend)?;
                rows.next().transpose().map_err(Error::backend)?
            };
            if let Some((kind, interval)) = candidate
                && directory.seal(StreamKind::parse(&kind)?, interval, flush)?
            {
                return Ok(true);
            }
        }
        Ok(self
            .generations
            .collect(&directory.db, &self.root, &self.hooks)?
            != 0)
    }

    fn expired(&self) -> Result<Option<Epoch>> {
        let Some(age) = self.options.retention else {
            return Ok(None);
        };
        let deadline = self.hooks.now().saturating_sub(age);
        // A backwards clock jump cannot prune a recent commit just
        // because a later epoch carries an older timestamp.
        let directory = lock(&self.directory);
        directory
            .db
            .query_row(
                "SELECT coalesce((SELECT min(epoch)-1 FROM epochs
                WHERE epoch <= u.settled AND (committed IS NULL OR committed > ?)),u.settled)
             FROM upkeep_state u",
                [deadline],
                |r| r.get(0),
            )
            .map_err(Error::backend)
    }

    fn pinned(&self, build: bool) -> Result<()> {
        self.hooks
            .at(if build { "build.pinned" } else { "live.pinned" })
            .map_err(Error::backend)
    }
}
