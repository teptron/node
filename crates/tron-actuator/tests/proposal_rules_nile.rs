//! What may be proposed on Nile, parameter by parameter.

mod proposal_rules;

use tron_chainbase::fork::{set_chain, Chain};

#[test]
fn every_parameter_by_its_row() {
    set_chain(Chain::Nile);
    proposal_rules::every_parameter_by_its_row();
}

#[test]
fn other_codes_are_refused() {
    set_chain(Chain::Nile);
    proposal_rules::other_codes_are_refused();
}

#[test]
fn total_energy_limit_is_of_the_past() {
    set_chain(Chain::Nile);
    proposal_rules::total_energy_limit_is_of_the_past();
}

#[test]
fn the_exchange_closes_level_by_level() {
    set_chain(Chain::Nile);
    proposal_rules::the_exchange_closes_level_by_level();
}

/// Nile's java takes both: 0 since 4.8.1, by which the market was closed in
/// January 2026, and 1 as before.
#[test]
fn the_market_is_proposed_open_and_closed() {
    set_chain(Chain::Nile);
    proposal_rules::the_market(true, true);
}
