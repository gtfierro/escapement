//! The reference store passes its own contract.

#![cfg(feature = "contract")]

escapement_series::store_contract!(escapement_series::contract::memory);
