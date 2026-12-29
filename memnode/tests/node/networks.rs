//! A chain made with a live network's parameters is that network as far as
//! they go: it answers them as the network's own nodes did, and blocks are made
//! by them. The snapshots are files; nothing here asks a network.
use crate::common::{hex41, wallet};
use memnode::{Chain, Key, Network, Profile};
use prost::Message;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use tron_chainbase::AccountStore;
use tron_crypto::address::Address;
use tron_proto::transaction::contract::ContractType;

const TRX: i64 = 1_000_000;
const START: i64 = 1_800_000_000_000;

/// The rows by their names, each once; a zero has no value.
fn named(rows: &[Value]) -> BTreeMap<String, i64> {
    let named: BTreeMap<_, _> = rows.iter().map(|r| (r["key"].as_str().unwrap().to_owned(), r["value"].as_i64().unwrap_or(0))).collect();
    assert_eq!(named.len(), rows.len(), "a parameter named twice");
    named
}
/// A chain with the network's parameters, alice the staker of all its stake
/// and bob with TRX alone. Its wallet and its pool live in the chain's time.
pub fn on(network: &Network) -> (Chain, Key, Key) {
    let (alice, bob) = (Key::of(3), Key::of(4));
    let profile =
        Profile { network: Some(network.clone()), calendar: Some(std::sync::Arc::new(|| START + 60_000)), ..Default::default() };
    let mut chain = Chain::with_profile(START, &[&alice, &bob], 1_000_000 * TRX, profile);
    chain.endow(&alice.address, (network.energy_weight + network.net_weight) * TRX);
    chain.freeze(&alice, network.energy_weight * TRX, 1);
    chain.freeze(&alice, network.net_weight * TRX, 0);
    assert!(chain.block().iter().all(|d| d.success));
    (chain, alice, bob)
}
pub fn networks() -> [Network; 2] {
    ["mainnet", "nile"].map(Network::named)
}

#[test]
fn a_snapshot_says_where_and_when_it_was_taken() {
    for (name, file) in [("mainnet", include_str!("../../networks/mainnet.json")), ("nile", include_str!("../../networks/nile.json"))] {
        let said: Value = serde_json::from_str(file).unwrap();
        assert_eq!(said["network"], json!(name));
        assert!(said["source"]["node"].as_str().unwrap().starts_with("https://"));
        let [first, last] = ["first_block", "last_block"].map(|b| {
            let (number, id) = (said[b]["number"].as_u64().unwrap(), said[b]["id"].as_str().unwrap());
            assert!(id.len() == 64 && id.starts_with(&format!("{number:016x}")), "{name}: {b} {id}");
            (number, said[b]["time"].as_str().unwrap().to_owned())
        });
        let asked = said["asked"].as_str().unwrap().to_owned();
        assert!(first <= last && last.1 <= asked && asked.ends_with('Z'), "{name}: {first:?} {last:?} {asked}");
        let rows = named(said["chainParameter"].as_array().unwrap());
        // The totals and the rows say one limit of each resource.
        assert_eq!(said["totals"]["TotalEnergyLimit"], json!(rows["getTotalEnergyCurrentLimit"]), "{name}");
        assert_eq!(said["totals"]["TotalNetLimit"], json!(rows["getTotalNetLimit"]), "{name}");
    }
}

/// Name by name, value by value and in one order. A network whose nodes are of an
/// older version does not name the newest: those are not set there.
#[tokio::test]
async fn the_parameters_are_answered_as_the_network_answers_them() {
    for network in networks() {
        let (chain, _, _) = on(&network);
        let answered = wallet(chain.serve().await.http, "/wallet/getchainparameters", json!({})).await;
        let theirs = named(&network.parameters);
        let (known, newer): (Vec<_>, Vec<_>) = answered["chainParameter"].as_array().unwrap().iter()
            .partition(|row| theirs.contains_key(row["key"].as_str().unwrap()));
        assert_eq!(known, network.parameters.iter().collect::<Vec<_>>(), "{}", network.name);
        assert!(newer.iter().all(|row| row.get("value").is_none()), "{}: {newer:?}", network.name);
    }
}

/// The totals are the network's before anything is done on it and follow what
/// is done; the power to vote is counted by the network's resource model; an
/// unfreeze ends after the network's own days, not before.
#[tokio::test]
async fn stake_is_counted_and_released_by_the_network_s_terms() {
    for network in networks() {
        let (mut chain, alice, bob) = on(&network);
        let parameters = named(&network.parameters);
        let served = chain.serve().await;
        let resource = |of: [u8; 21]| wallet(served.http, "/wallet/getaccountresource", json!({"address":hex41(&of),"visible":false}));
        let said = resource(alice.address).await;
        let totals = |said: &Value| ["TotalEnergyWeight", "TotalNetWeight", "TotalEnergyLimit", "TotalNetLimit"].map(|n| said[n].as_i64().unwrap());
        let (energy_limit, net_limit) = (parameters["getTotalEnergyCurrentLimit"], parameters["getTotalNetLimit"]);
        assert_eq!(totals(&said), [network.energy_weight, network.net_weight, energy_limit, net_limit], "{}", network.name);
        assert_eq!(said["EnergyLimit"], json!(energy_limit), "all the stake has all the Energy");
        // Without the new resource model a stake for either gives its power.
        assert_eq!(parameters["getAllowNewResourceModel"], 0);
        assert_eq!(said["tronPowerLimit"], json!(network.energy_weight + network.net_weight), "{}", network.name);

        // The days are counted from the block before the unfreeze's own.
        let end = chain.head_time_ms() + parameters["getUnfreezeDelayDays"] * 86_400_000;
        chain.freeze(&bob, 1_000 * TRX, 1);
        chain.unfreeze(&alice, 400 * TRX, 1);
        assert!(chain.block().iter().all(|d| d.success));
        let said = resource(bob.address).await;
        assert_eq!(totals(&said), [network.energy_weight + 600, network.net_weight, energy_limit, net_limit], "{}", network.name);
        let theirs = 1_000 * energy_limit as i128 / (network.energy_weight + 600) as i128;
        assert!((said["EnergyLimit"].as_i64().unwrap() as i128 - theirs).abs() <= 1, "{}: {said}", network.name);

        let unfreezing = |chain: &Chain| {
            let account = AccountStore::new(chain.state.accounts.clone()).get(&Address::from_raw(alice.address)).unwrap().unwrap();
            account.unfrozen_v2.iter().map(|u| (u.unfreeze_amount, u.unfreeze_expire_time)).collect::<Vec<_>>()
        };
        assert_eq!(unfreezing(&chain), [(400 * TRX, end)], "{}", network.name);
        // A second unfreeze in a block takes out what has ended by it.
        let mut second = |at: i64| {
            chain.time_ms = at;
            chain.block();
            let before = chain.balance(&alice.address);
            chain.unfreeze(&alice, TRX, 1);
            assert!(chain.block().iter().all(|d| d.success));
            (chain.balance(&alice.address) - before, unfreezing(&chain).iter().any(|u| u.1 == end))
        };
        assert_eq!(second(end - 60_000), (0, true), "{}: a minute before", network.name);
        assert_eq!(second(end), (400 * TRX, false), "{}: at its end", network.name);
    }
}

/// The releases the parameters ask for have passed here, so a witness proposes
/// what it may propose on a live network.
#[test]
fn a_witness_proposes_a_total_energy_limit() {
    let alice = Key::of(3);
    let mut chain = Chain::new(START, &[&alice], 1_000_000 * TRX);
    chain.create_witness(&alice, "https://alice.example");
    assert!(chain.block()[0].success);
    let proposal = tron_proto::ProposalCreateContract { owner_address: alice.address.to_vec(), parameters: [(19, 60_000_000_000)].into() };
    chain.transaction(ContractType::ProposalCreateContract, "ProposalCreateContract", proposal.encode_to_vec(), &alice);
    assert_eq!(chain.block().iter().map(|d| d.success).collect::<Vec<_>>(), [true]);
}

/// With ALLOW_DYNAMIC_ENERGY on, as on both networks, the chain keeps what
/// each contract used in the maintenance period; memnode's own does not.
#[test]
fn a_contract_s_energy_is_counted_for_its_price() {
    let kept = |network: Option<Network>| {
        let alice = Key::of(3);
        let mut chain = Chain::with_profile(START, &[&alice], 1_000_000 * TRX, Profile { network, ..Default::default() });
        chain.freeze(&alice, 1_000 * TRX, 1);
        chain.block();
        // SSTORE(0, 1); STOP.
        let stores = chain.deploy(&alice, &hex::decode("600680600b6000396000f3600160005500").unwrap(), &[]);
        assert!(chain.block()[0].success);
        chain.call(&alice, &stores, vec![], 0);
        assert!(chain.block()[0].success);
        chain.state.contract_state.as_ref().unwrap().scan_all().unwrap().len()
    };
    assert_eq!(kept(None), 0);
    for network in networks() {
        assert_eq!(named(&network.parameters)["getAllowDynamicEnergy"], 1);
        assert_eq!(kept(Some(network)), 1);
    }
}

/// A contract whose parameter has a field prost refuses and java skips (field 1 as
/// a number, where java knows bytes): a transfer sent at the wallet's door and a
/// call of a smart contract are done as java does them, and both are answered for.
#[tokio::test]
async fn an_odd_field_in_a_contract_s_parameter_stops_nothing() {
    use prost::Message;
    use tron_proto::transaction::contract::ContractType;
    let odd = |parameter: Vec<u8>| [vec![0x08, 0x07], parameter].concat();
    for network in networks() {
        let (mut chain, alice, bob) = on(&network);
        // SSTORE(0, 1); STOP.
        let stores = chain.deploy(&alice, &hex::decode("600680600b6000396000f3600160005500").unwrap(), &[]);
        assert!(chain.block()[0].success);
        let served = chain.serve().await;
        let before = chain.balance(&bob.address);

        let transfer = tron_proto::TransferContract {
            owner_address: alice.address.to_vec(),
            to_address: bob.address.to_vec(),
            amount: 5 * TRX,
        };
        assert!(tron_proto::TransferContract::decode(odd(transfer.encode_to_vec()).as_slice()).is_err());
        let sent = chain.signed(ContractType::TransferContract, "TransferContract", odd(transfer.encode_to_vec()), &alice);
        let answer = wallet(
            served.http,
            "/wallet/broadcasttransaction",
            json!({"txID":hex::encode(tron_types::tx_id(&sent).unwrap()),
                "raw_data_hex":hex::encode(sent.raw_data.as_ref().unwrap().encode_to_vec()),
                "signature":[hex::encode(&sent.signature[0])]}),
        )
        .await;
        assert_eq!(answer["result"], json!(true), "{}: {answer}", network.name);
        let call = tron_proto::TriggerSmartContract {
            owner_address: alice.address.to_vec(),
            contract_address: stores.to_vec(),
            ..Default::default()
        };
        let called = chain.transaction(ContractType::TriggerSmartContract, "TriggerSmartContract", odd(call.encode_to_vec()), &alice);
        let done = chain.block();
        assert_eq!(done.len(), 2, "{}: {:?}", network.name, chain.dropped());
        assert!(done.iter().all(|d| d.success), "{}", network.name);
        assert_eq!(chain.balance(&bob.address), before + 5 * TRX, "{}", network.name);
        let written = chain.state.storage_row.as_ref().unwrap().scan_all().unwrap();
        assert_eq!(written.len(), 1, "{}: the call wrote its slot", network.name);

        let block = wallet(served.http, "/wallet/getblockbynum", json!({"num":chain.number()})).await;
        let in_block: Vec<_> = block["transactions"].as_array().unwrap().iter().map(|tx| tx["txID"].as_str().unwrap().to_owned()).collect();
        let transferred = tron_types::tx_id(&sent).unwrap();
        for id in [transferred, called] {
            assert!(in_block.contains(&hex::encode(id)), "{}: {block}", network.name);
            let tx = wallet(served.http, "/wallet/gettransactionbyid", json!({"value":hex::encode(id)})).await;
            assert_eq!(tx["txID"], hex::encode(id), "{}", network.name);
            let owner = &tx["raw_data"]["contract"][0]["parameter"]["value"]["owner_address"];
            assert_eq!(owner, &json!(hex41(&alice.address)), "{}: {tx}", network.name);
        }
    }
}
