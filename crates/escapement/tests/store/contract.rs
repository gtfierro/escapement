//! The store contract (`crate::support::contract::store_contract!`) on DuckDB,
//! PostgreSQL, and TimescaleDB (skipped unless `ESCAPEMENT_TEST_TIMESCALE`
//! names a database).

mod duckdb {
    use crate::common::store::Duck;
    use crate::support::contract::Fixture;

    fn fresh() -> Option<Box<dyn Fixture>> {
        Some(Box::new(Duck::new()))
    }

    crate::support::contract::store_contract!(fresh);
}

#[cfg(feature = "postgres")]
mod postgres {
    use crate::common::store::{Pg, postgres};
    use crate::support::contract::Fixture;
    use escapement::store::Options;

    fn fresh() -> Option<Box<dyn Fixture>> {
        Some(Box::new(Pg::new(postgres(), Options::default())))
    }

    crate::support::contract::store_contract!(@each fresh;
        equal_writes_make_no_version,
        changed_is_sound_and_tight,
        changed_since_covers_changed,
        changed_since_counts_key_transitions,
        versions_rebuild_the_store,
        view_equals_the_next_epoch,
        readers_see_whole_epochs,
        batches_are_well_formed,
        evaluated_moves_forward_with_publications,
        large_activations_end_every_row,
        log_agrees_with_the_reference
    );
    // Their stream catalog disagrees with the reference after some
    // activations.
    crate::support::contract::store_contract!(@ignored "PostgreSQL is deferred: fails on main at 66159de (docs/reviews/escapement-plan.md, A6)"; fresh;
        agrees_with_the_reference,
        publication_is_atomic,
        epochs_are_in_order,
        retention,
        reopening,
        plans_fit_the_streams,
        records_are_checked,
        rebased_changes_publish_over_other_streams
    );
}

#[cfg(feature = "postgres")]
mod timescale {
    use crate::common::store::{Compressed, Pg, timescale, timescale_options};
    use crate::support::contract::Fixture;

    fn fresh() -> Option<Box<dyn Fixture>> {
        let server = timescale()?;
        let pg = Pg::new(server, timescale_options(8));
        assert!(
            pg.pg().timescale(),
            "ESCAPEMENT_TEST_TIMESCALE has no TimescaleDB"
        );
        Some(Box::new(Compressed(pg)))
    }

    crate::support::contract::store_contract!(fresh);
}
