//! What may be proposed on mainnet, parameter by parameter.

mod proposal_rules;

#[test]
fn every_parameter_by_its_row() {
    proposal_rules::every_parameter_by_its_row();
}

#[test]
fn other_codes_are_refused() {
    proposal_rules::other_codes_are_refused();
}

#[test]
fn total_energy_limit_is_of_the_past() {
    proposal_rules::total_energy_limit_is_of_the_past();
}

#[test]
fn the_exchange_closes_level_by_level() {
    proposal_rules::the_exchange_closes_level_by_level();
}

/// Mainnet's java refuses the parameter whole once 4.8.1 has passed.
#[test]
fn the_market_is_not_proposed_after_4_8_1() {
    proposal_rules::the_market(false, false);
}
