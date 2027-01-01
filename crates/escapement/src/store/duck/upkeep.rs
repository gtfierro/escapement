//! Serialize physical work on the directory connection. Selection and
//! staging run outside the engine lock. A later source publication has a
//! higher epoch and remains in the suffix even if it commits during COPY.

use super::{DuckStore, directory::Directory};
use crate::geometry::Interval;
use crate::series::{Epoch, Error, Result, StreamKind};
use crate::store::{Physical, Upkeep, lock};
use duckdb::params;
use std::sync::atomic::Ordering;
use std::time::Instant;

impl DuckStore {
    /// Change the advisory row count only after a successful swap.
    pub(super) fn settle_counted(&self, directory: &mut Directory, through: Epoch) -> Result<u64> {
        #[cfg(feature = "replay-profile")]
        let start = crate::profile::now();
        let (generation, removed) = directory.settle(through)?;
        self.log_rows.fetch_sub(removed, Ordering::AcqRel);
        // Include automatic settlement, which has no explicit flush or
        // prune event in the replay. The directory lock is already held.
        #[cfg(feature = "replay-profile")]
        self.profile
            .record(("settlement", through, start, crate::profile::now()));
        Ok(generation)
    }
}

/// The directory mutex covers the read and the following durable change.
/// No engine state or publication lock is held while waiting for it.
fn remaining(directory: &Directory, kind: StreamKind) -> Result<Option<Interval>> {
    let mut query = directory
        .db
        .prepare("SELECT lo,hi FROM pending_imports WHERE kind=?")
        .map_err(Error::backend)?;
    let mut rows = query
        .query_map([kind.as_str()], |r| Ok(Interval::new(r.get(0)?, r.get(1)?)))
        .map_err(Error::backend)?;
    rows.next().transpose().map_err(Error::backend)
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
                        upkeep: *self.generations.stats(),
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
        // A reader may have released old files since the last cut.
        // Reclaim them before retrying a reserve-constrained rewrite.
        if let Some(bytes) = directory.staging_reserve
            && super::segments::check_reserve(&self.root.join("staging"), bytes).is_err()
            && self
                .generations
                .collect_batch(&directory.db, &self.root, &self.hooks)?
                != 0
        {
            return Ok(true);
        }
        let settled: u64 = directory
            .db
            .query_row("SELECT settled FROM upkeep_state", [], |r| r.get(0))
            .map_err(Error::backend)?;
        if settled < through {
            // The wake threshold has already done its job. Even an idle
            // drain or explicit flush uses the same transaction budget.
            let rows = self.log_rows.load(Ordering::Acquire);
            let budget = directory.policy.settlement_rows;
            let (target, cut_ns) = if rows > budget {
                let start = Instant::now();
                let target = cut(&directory, through, budget)?;
                (target, start.elapsed().as_nanos() as u64)
            } else {
                (through, 0)
            };
            self.settle_counted(&mut directory, target)?;
            self.generations.stats().cut_ns += cut_ns;
            // A fixed target can take hundreds of cuts. Release obsolete
            // files between cuts, after committing progress so even a
            // recurring unlink failure cannot keep S at the same epoch.
            self.generations
                .collect_batch(&directory.db, &self.root, &self.hooks)?;
            return Ok(true);
        }
        let floor = settled.min(self.retention.load(Ordering::Acquire));
        #[cfg(feature = "replay-profile")]
        let reclaim_start = crate::profile::now();
        if directory.reclaim(
            floor,
            &self.current,
            #[cfg(feature = "replay-profile")]
            &self.profile,
        )? {
            #[cfg(feature = "replay-profile")]
            self.profile
                .record(("reclaim", floor, reclaim_start, crate::profile::now()));
            return Ok(true);
        }
        if directory.policy.seal_after.is_some() && directory.seal_next(None, flush)? {
            return Ok(true);
        }
        if self
            .generations
            .collect_batch(&directory.db, &self.root, &self.hooks)?
            != 0
        {
            return Ok(true);
        }
        self.shrink(&mut directory, super::shrink::LEAST_FREE)
    }

    fn begin_import(&self, kind: StreamKind, interval: Interval) -> Result<()> {
        if interval.is_empty() {
            return Err(Error::Invalid("import interval must be nonempty".into()));
        }
        let directory = lock(&self.directory);
        if remaining(&directory, kind)?.is_some() {
            return Err(Error::Invalid(format!(
                "unfinished {} import already registered",
                kind.as_str()
            )));
        }
        directory
            .db
            .execute(
                "INSERT INTO pending_imports VALUES (?, ?, ?)",
                params![kind.as_str(), interval.start, interval.end],
            )
            .map_err(Error::backend)?;
        Ok(())
    }

    fn advance_import(&self, kind: StreamKind, through: i64) -> Result<()> {
        let directory = lock(&self.directory);
        let interval = remaining(&directory, kind)?
            .ok_or_else(|| Error::Invalid(format!("no pending {} import", kind.as_str())))?;
        if through < interval.start || through > interval.end {
            return Err(Error::Invalid(
                "import boundary outside pending range".into(),
            ));
        }
        if through == interval.end {
            directory
                .db
                .execute("DELETE FROM pending_imports WHERE kind=?", [kind.as_str()])
                .map_err(Error::backend)?;
        } else if through > interval.start {
            directory
                .db
                .execute(
                    "UPDATE pending_imports SET lo=? WHERE kind=?",
                    params![through, kind.as_str()],
                )
                .map_err(Error::backend)?;
        }
        Ok(())
    }

    fn pending_import(&self, kind: StreamKind) -> Result<Option<Interval>> {
        remaining(&lock(&self.directory), kind)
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
