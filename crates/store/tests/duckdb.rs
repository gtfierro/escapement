//! The DuckDB store against the contract.

mod common;

use escapement_series::contract::Fixture;

fn fresh() -> Option<Box<dyn Fixture>> {
    Some(Box::new(common::Duck::new()))
}

escapement_series::store_contract!(fresh);
