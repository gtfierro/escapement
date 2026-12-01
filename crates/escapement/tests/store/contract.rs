//! The store contract (`escapement::store_contract!`) on DuckDB,
//! PostgreSQL, and TimescaleDB (skipped unless `ESCAPEMENT_TEST_TIMESCALE`
//! names a database).

mod duckdb {
    use crate::common::store::Duck;
    use escapement::series::contract::Fixture;

    fn fresh() -> Option<Box<dyn Fixture>> {
        Some(Box::new(Duck::new()))
    }

    escapement::store_contract!(fresh);
}

#[cfg(feature = "postgres")]
mod postgres {
    use crate::common::store::{Pg, postgres};
    use escapement::series::contract::Fixture;
    use escapement::store::Options;

    fn fresh() -> Option<Box<dyn Fixture>> {
        Some(Box::new(Pg::new(postgres(), Options::default())))
    }

    escapement::store_contract!(fresh);
}

#[cfg(feature = "postgres")]
mod timescale {
    use crate::common::store::{Compressed, Pg, timescale, timescale_options};
    use escapement::series::contract::Fixture;

    fn fresh() -> Option<Box<dyn Fixture>> {
        let server = timescale()?;
        let pg = Pg::new(server, timescale_options(8));
        assert!(
            pg.pg().timescale(),
            "ESCAPEMENT_TEST_TIMESCALE has no TimescaleDB"
        );
        Some(Box::new(Compressed(pg)))
    }

    escapement::store_contract!(fresh);
}
