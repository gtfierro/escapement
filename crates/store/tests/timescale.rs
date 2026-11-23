//! The TimescaleDB store against the contract, with every chunk but the
//! newest compressed after each publication. Skipped unless
//! ESCAPEMENT_TEST_TIMESCALE names a database.

#![cfg(feature = "postgres")]

mod common;

use common::{Compressed, Pg, timescale};
use escapement_series::contract::Fixture;
use escapement_store::Options;

/// Small chunks, so that the contract's times fall in several, and no
/// compression policy: the fixture compresses.
fn options() -> Options {
    Options {
        chunk_interval: 8,
        compress_after: None,
        ..Options::default()
    }
}

fn fresh() -> Option<Box<dyn Fixture>> {
    let server = timescale()?;
    let pg = Pg::new(server, options());
    assert!(
        pg.pg().timescale(),
        "ESCAPEMENT_TEST_TIMESCALE has no TimescaleDB"
    );
    Some(Box::new(Compressed(pg)))
}

escapement_series::store_contract!(fresh);
