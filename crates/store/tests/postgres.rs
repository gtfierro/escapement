//! The PostgreSQL store against the contract.

#![cfg(feature = "postgres")]

mod common;

use common::{Pg, postgres};
use escapement_series::contract::Fixture;
use escapement_store::Options;

fn fresh() -> Option<Box<dyn Fixture>> {
    Some(Box::new(Pg::new(postgres(), Options::default())))
}

escapement_series::store_contract!(fresh);
