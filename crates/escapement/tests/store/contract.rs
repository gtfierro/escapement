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

    crate::support::contract::store_contract!(fresh);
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
