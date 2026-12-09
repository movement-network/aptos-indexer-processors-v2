// Copyright © Aptos Foundation
// SPDX-License-Identifier: Apache-2.0

// This is required because a diesel macro makes clippy sad
#![allow(clippy::extra_unused_lifetimes)]
#![allow(clippy::unused_unit)]

use super::{
    v2_fungible_asset_balances::{get_paired_metadata_address, get_primary_fungible_store_address},
    v2_fungible_asset_utils::FungibleAssetStoreDeletionEvent,
};
use crate::{
    parquet_processors::parquet_utils::util::{HasVersion, NamedTable},
    processors::{
        fungible_asset::{
            coin_models::{
                coin_activities::CoinActivity,
                coin_utils::{CoinEvent, EventGuidResource},
            },
            fungible_asset_models::v2_fungible_asset_utils::{FeeStatement, FungibleAssetEvent},
        },
        objects::v2_object_utils::ObjectAggregatedDataMapping,
        token_v2::token_v2_models::v2_token_utils::TokenStandard,
    },
    schema::fungible_asset_activities,
};
use ahash::AHashMap;
use allocative::Allocative;
use anyhow::Context;
use aptos_indexer_processor_sdk::{
    aptos_protos::transaction::v1::{Event, TransactionInfo, UserTransactionRequest},
    utils::convert::{bigdecimal_to_u64, standardize_address},
};
use bigdecimal::{BigDecimal, Zero};
use field_count::FieldCount;
use parquet_derive::ParquetRecordWriter;
use serde::{Deserialize, Serialize};

pub const GAS_FEE_EVENT: &str = "0x1::aptos_coin::GasFeeEvent";
// We will never have a negative number on chain so this will avoid collision in postgres
pub const BURN_GAS_EVENT_CREATION_NUM: i64 = -1;
pub const BURN_GAS_EVENT_INDEX: i64 = -1;

pub type OwnerAddress = String;
pub type CoinType = String;
// Primary key of the current_coin_balances table, i.e. (owner_address, coin_type)
pub type CurrentCoinBalancePK = (OwnerAddress, CoinType);
pub type EventToCoinType = AHashMap<EventGuidResource, CoinType>;
pub type OwnerAddressToCoinType = AHashMap<String, String>;
pub type StoreAddressToDeletedFungibleAssetStoreEvent =
    AHashMap<String, FungibleAssetStoreDeletionEvent>;
/// Every FungibleStoreDeletion event per store address as (event index, event), in event order.
/// A store can be removed and another created at the same object address within the object's
/// creation transaction, so an activity must find the deletion that ends its own store lifetime.
/// The event index is the position in the transaction's `events` list, the same list the
/// activity's `event_index` comes from.
pub type StoreAddressToFungibleAssetStoreDeletions =
    AHashMap<String, Vec<(i64, FungibleAssetStoreDeletionEvent)>>;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FungibleAssetActivity {
    pub transaction_version: i64,
    pub event_index: i64,
    pub owner_address: Option<String>,
    pub storage_id: String,
    pub asset_type: Option<String>,
    pub is_frozen: Option<bool>,
    pub amount: Option<BigDecimal>,
    pub event_type: String,
    pub is_gas_fee: bool,
    pub gas_fee_payer_address: Option<String>,
    pub is_transaction_success: bool,
    pub entry_function_id_str: Option<String>,
    pub block_height: i64,
    pub token_standard: String,
    pub transaction_timestamp: chrono::NaiveDateTime,
    pub storage_refund_amount: BigDecimal,
}

impl FungibleAssetActivity {
    pub fn get_v2_from_event(
        event: &Event,
        txn_version: i64,
        block_height: i64,
        txn_timestamp: chrono::NaiveDateTime,
        event_index: i64,
        entry_function_id_str: &Option<String>,
        object_aggregated_data_mapping: &ObjectAggregatedDataMapping,
        store_address_to_fa_store_deletions: &StoreAddressToFungibleAssetStoreDeletions,
    ) -> anyhow::Result<Option<Self>> {
        let event_type = event.type_str.clone();
        if let Some(fa_event) =
            &FungibleAssetEvent::from_event(event_type.as_str(), &event.data, txn_version)?
        {
            let (storage_id, is_frozen, amount) = match fa_event {
                FungibleAssetEvent::WithdrawEvent(inner) => (
                    standardize_address(&event.key.as_ref().unwrap().account_address),
                    None,
                    Some(inner.amount.clone()),
                ),
                FungibleAssetEvent::DepositEvent(inner) => (
                    standardize_address(&event.key.as_ref().unwrap().account_address),
                    None,
                    Some(inner.amount.clone()),
                ),
                FungibleAssetEvent::FrozenEvent(inner) => (
                    standardize_address(&event.key.as_ref().unwrap().account_address),
                    Some(inner.frozen),
                    None,
                ),
                FungibleAssetEvent::WithdrawEventV2(inner) => (
                    standardize_address(&inner.store),
                    None,
                    Some(inner.amount.clone()),
                ),
                FungibleAssetEvent::DepositEventV2(inner) => (
                    standardize_address(&inner.store),
                    None,
                    Some(inner.amount.clone()),
                ),
                FungibleAssetEvent::FrozenEventV2(inner) => {
                    (standardize_address(&inner.store), Some(inner.frozen), None)
                },
            };

            // Lookup the event address in the object_aggregated_data_mapping to get additional metadata
            // The events are emitted on the address of the fungible store.
            let mut maybe_owner_address = None;
            let mut maybe_asset_type = None;
            let maybe_object_metadata = object_aggregated_data_mapping.get(&storage_id);
            let store_deletions = store_address_to_fa_store_deletions.get(&storage_id);
            // The deletion that ends this activity's store lifetime: the first one after it.
            let deletion_after_activity = store_deletions.and_then(|deletions| {
                deletions
                    .iter()
                    .find(|(deletion_index, _)| *deletion_index > event_index)
                    .map(|(_, deletion)| deletion)
            });
            match maybe_object_metadata {
                Some(metadata) => {
                    // A store removed after this activity has its own deletion event, which is
                    // authoritative for its owner and asset: the object may have changed owner
                    // since, and may hold a later store with another asset. Otherwise the
                    // activity belongs to the final store, if any, and the final owner.
                    match deletion_after_activity {
                        Some(deleted) => {
                            maybe_owner_address = Some(standardize_address(&deleted.owner));
                            maybe_asset_type = Some(standardize_address(&deleted.metadata));
                        },
                        None => {
                            maybe_owner_address =
                                Some(metadata.object.object_core.get_owner_address());
                            maybe_asset_type = metadata
                                .fungible_asset_store
                                .as_ref()
                                .map(|fa| fa.metadata.get_reference_address());
                        },
                    }
                },
                None => {
                    // If the object metadata does not exist, it means the fungible store got deleted in the same transaction
                    // We need to get the owner address from the deletion events
                    let deleted_fa_store_event = deletion_after_activity
                        .or_else(|| store_deletions.and_then(|d| d.last()).map(|(_, e)| e));
                    match deleted_fa_store_event {
                        Some(deleted_fa_store_event) => {
                            maybe_owner_address =
                                Some(standardize_address(&deleted_fa_store_event.owner));
                            maybe_asset_type =
                                Some(standardize_address(&deleted_fa_store_event.metadata));
                        },
                        None => {
                            // There might not be a deletion event if the transaction was committed before FungibleStoreDeletion
                            // events existed. Fallback to None.
                            tracing::warn!(
                                "Could not find fungible store deletion event in version {} for storage id: {}",
                                txn_version,
                                storage_id
                            );
                        },
                    }
                },
            }

            return Ok(Some(Self {
                transaction_version: txn_version,
                event_index,
                owner_address: maybe_owner_address,
                storage_id: storage_id.clone(),
                asset_type: maybe_asset_type,
                is_frozen,
                amount,
                event_type: event_type.clone(),
                is_gas_fee: false,
                gas_fee_payer_address: None,
                is_transaction_success: true,
                entry_function_id_str: entry_function_id_str.clone(),
                block_height,
                token_standard: TokenStandard::V2.to_string(),
                transaction_timestamp: txn_timestamp,
                storage_refund_amount: BigDecimal::zero(),
            }));
        }
        Ok(None)
    }

    pub fn get_v1_from_event(
        event: &Event,
        txn_version: i64,
        block_height: i64,
        transaction_timestamp: chrono::NaiveDateTime,
        entry_function_id_str: &Option<String>,
        event_to_coin_type: &EventToCoinType,
        event_index: i64,
        address_to_coin_type: &OwnerAddressToCoinType,
    ) -> anyhow::Result<Option<Self>> {
        if let Some(inner) =
            CoinEvent::from_event(event.type_str.as_str(), &event.data, txn_version)?
        {
            let (owner_address, amount, coin_type_option) = match inner {
                CoinEvent::WithdrawCoinEvent(inner) => (
                    standardize_address(&event.key.as_ref().unwrap().account_address),
                    inner.amount.clone(),
                    None,
                ),
                CoinEvent::DepositCoinEvent(inner) => (
                    standardize_address(&event.key.as_ref().unwrap().account_address),
                    inner.amount.clone(),
                    None,
                ),
                CoinEvent::WithdrawCoinEventV2(inner) => (
                    standardize_address(&inner.account),
                    inner.amount,
                    Some(inner.coin_type.clone()),
                ),
                CoinEvent::DepositCoinEventV2(inner) => (
                    standardize_address(&inner.account),
                    inner.amount,
                    Some(inner.coin_type.clone()),
                ),
            };
            let coin_type = if let Some(coin_type) = coin_type_option {
                coin_type
            } else {
                let event_key = event.key.as_ref().context("event must have a key")?;
                let event_move_guid = EventGuidResource {
                    addr: standardize_address(event_key.account_address.as_str()),
                    creation_num: event_key.creation_number as i64,
                };
                // Given this mapping only contains coin type < 1000 length, we should not assume that the mapping exists.
                // If it doesn't exist, skip.
                // First try to get from event_to_coin_type mapping
                match event_to_coin_type.get(&event_move_guid) {
                    Some(coin_type) => coin_type.clone(),
                    None => {
                        // If not found, try to get from address_to_coin_type mapping
                        // This is temporary until we have a way to get the coin type from a new event
                        match address_to_coin_type.get(&event_move_guid.addr) {
                            Some(coin_type) => coin_type.clone(),
                            None => {
                                tracing::warn!(
                                    "Could not find coin type from either event or address mapping, version: {}, event guid: {:?}",
                                    txn_version,
                                    event_move_guid
                                );
                                return Ok(None);
                            },
                        }
                    },
                }
            };

            // Storage id should be derived (for the FA migration)
            let metadata_addr = get_paired_metadata_address(&coin_type);
            let storage_id = get_primary_fungible_store_address(&owner_address, &metadata_addr)
                .expect("calculate primary fungible store failed");
            Ok(Some(Self {
                transaction_version: txn_version,
                event_index,
                owner_address: Some(owner_address),
                storage_id,
                asset_type: Some(coin_type),
                is_frozen: None,
                amount: Some(amount),
                event_type: event.type_str.clone(),
                is_gas_fee: false,
                gas_fee_payer_address: None,
                is_transaction_success: true,
                entry_function_id_str: entry_function_id_str.clone(),
                block_height,
                token_standard: TokenStandard::V1.to_string(),
                transaction_timestamp,
                storage_refund_amount: BigDecimal::zero(),
            }))
        } else {
            Ok(None)
        }
    }

    /// Artificially creates a gas event. If it's a fee payer, still show gas event to the sender
    /// but with an extra field to indicate the fee payer.
    pub fn get_gas_event(
        txn_info: &TransactionInfo,
        user_transaction_request: &UserTransactionRequest,
        entry_function_id_str: &Option<String>,
        transaction_version: i64,
        transaction_timestamp: chrono::NaiveDateTime,
        block_height: i64,
        fee_statement: Option<FeeStatement>,
    ) -> Self {
        let v1_activity = CoinActivity::get_gas_event(
            txn_info,
            user_transaction_request,
            entry_function_id_str,
            transaction_version,
            transaction_timestamp,
            block_height,
            fee_statement,
        );
        // Storage id should be derived (for the FA migration)
        let metadata_addr = get_paired_metadata_address(&v1_activity.coin_type);
        let storage_id =
            get_primary_fungible_store_address(&v1_activity.owner_address, &metadata_addr)
                .expect("calculate primary fungible store failed");
        Self {
            transaction_version,
            event_index: v1_activity.event_index.unwrap(),
            owner_address: Some(v1_activity.owner_address),
            storage_id,
            asset_type: Some(v1_activity.coin_type),
            is_frozen: None,
            amount: Some(v1_activity.amount),
            event_type: v1_activity.activity_type,
            is_gas_fee: v1_activity.is_gas_fee,
            gas_fee_payer_address: v1_activity.gas_fee_payer_address,
            is_transaction_success: v1_activity.is_transaction_success,
            entry_function_id_str: v1_activity.entry_function_id_str,
            block_height,
            token_standard: TokenStandard::V1.to_string(),
            transaction_timestamp,
            storage_refund_amount: v1_activity.storage_refund_amount,
        }
    }
}

// Parquet Model
#[derive(
    Allocative, Clone, Debug, Default, Deserialize, FieldCount, ParquetRecordWriter, Serialize,
)]
pub struct ParquetFungibleAssetActivity {
    pub txn_version: i64,
    pub event_index: i64,
    pub owner_address: Option<String>,
    pub storage_id: String,
    pub asset_type: Option<String>,
    pub is_frozen: Option<bool>,
    pub amount: Option<String>, // it is a string representation of the u128
    pub event_type: String,
    pub is_gas_fee: bool,
    pub gas_fee_payer_address: Option<String>,
    pub is_transaction_success: bool,
    pub entry_function_id_str: Option<String>,
    pub block_height: i64,
    pub token_standard: String,
    #[allocative(skip)]
    pub block_timestamp: chrono::NaiveDateTime,
    pub storage_refund_octa: u64,
}

impl NamedTable for ParquetFungibleAssetActivity {
    const TABLE_NAME: &'static str = "fungible_asset_activities";
}

impl HasVersion for ParquetFungibleAssetActivity {
    fn version(&self) -> i64 {
        self.txn_version
    }
}

impl From<FungibleAssetActivity> for ParquetFungibleAssetActivity {
    fn from(raw: FungibleAssetActivity) -> Self {
        Self {
            txn_version: raw.transaction_version,
            event_index: raw.event_index,
            owner_address: raw.owner_address,
            storage_id: raw.storage_id,
            asset_type: raw.asset_type,
            is_frozen: raw.is_frozen,
            amount: raw.amount.map(|v| v.to_string()),
            event_type: raw.event_type,
            is_gas_fee: raw.is_gas_fee,
            gas_fee_payer_address: raw.gas_fee_payer_address,
            is_transaction_success: raw.is_transaction_success,
            entry_function_id_str: raw.entry_function_id_str,
            block_height: raw.block_height,
            token_standard: raw.token_standard,
            block_timestamp: raw.transaction_timestamp,
            storage_refund_octa: bigdecimal_to_u64(&raw.storage_refund_amount),
        }
    }
}

// Postgres Model
#[derive(Clone, Debug, Deserialize, FieldCount, Identifiable, Insertable, Serialize)]
#[diesel(primary_key(transaction_version, event_index))]
#[diesel(table_name = fungible_asset_activities)]
pub struct PostgresFungibleAssetActivity {
    pub transaction_version: i64,
    pub event_index: i64,
    pub owner_address: Option<String>,
    pub storage_id: String,
    pub asset_type: Option<String>,
    pub is_frozen: Option<bool>,
    pub amount: Option<BigDecimal>,
    pub type_: String,
    pub is_gas_fee: bool,
    pub gas_fee_payer_address: Option<String>,
    pub is_transaction_success: bool,
    pub entry_function_id_str: Option<String>,
    pub block_height: i64,
    pub token_standard: String,
    pub transaction_timestamp: chrono::NaiveDateTime,
    pub storage_refund_amount: BigDecimal,
}

impl From<FungibleAssetActivity> for PostgresFungibleAssetActivity {
    fn from(raw: FungibleAssetActivity) -> Self {
        Self {
            transaction_version: raw.transaction_version,
            event_index: raw.event_index,
            owner_address: raw.owner_address,
            storage_id: raw.storage_id,
            asset_type: raw.asset_type,
            is_frozen: raw.is_frozen,
            amount: raw.amount,
            type_: raw.event_type,
            is_gas_fee: raw.is_gas_fee,
            gas_fee_payer_address: raw.gas_fee_payer_address,
            is_transaction_success: raw.is_transaction_success,
            entry_function_id_str: raw.entry_function_id_str,
            block_height: raw.block_height,
            token_standard: raw.token_standard,
            transaction_timestamp: raw.transaction_timestamp,
            storage_refund_amount: raw.storage_refund_amount,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::processors::objects::v2_object_utils::ObjectAggregatedData;

    fn deletion(store: &str, owner: &str, metadata: &str) -> FungibleAssetStoreDeletionEvent {
        FungibleAssetStoreDeletionEvent {
            store: store.to_string(),
            owner: owner.to_string(),
            metadata: metadata.to_string(),
        }
    }

    fn activity(
        event_type: &str,
        store: &str,
        event_index: i64,
        objects: &ObjectAggregatedDataMapping,
        deletions: &StoreAddressToFungibleAssetStoreDeletions,
    ) -> FungibleAssetActivity {
        let event = Event {
            type_str: event_type.to_string(),
            data: format!(r#"{{"store":"{store}","amount":"100"}}"#),
            ..Default::default()
        };
        FungibleAssetActivity::get_v2_from_event(
            &event,
            1,
            1,
            chrono::NaiveDateTime::default(),
            event_index,
            &None,
            objects,
            deletions,
        )
        .unwrap()
        .unwrap()
    }

    fn live_object(owner: &str, store_metadata: Option<&str>) -> ObjectAggregatedData {
        use crate::processors::{
            fungible_asset::fungible_asset_models::v2_fungible_asset_utils::FungibleAssetStore,
            objects::v2_object_utils::ObjectWithMetadata,
        };
        let object: ObjectWithMetadata = serde_json::from_value(serde_json::json!({
            "object_core": {
                "allow_ungated_transfer": true,
                "guid_creation_num": "1125899906842625",
                "owner": owner,
                "transfer_events": {"counter": "0", "guid": {"id": {"addr": "0x1", "creation_num": "0"}}}
            },
            "state_key_hash": "0x00"
        }))
        .unwrap();
        let fungible_asset_store = store_metadata.map(|m| {
            serde_json::from_value::<FungibleAssetStore>(serde_json::json!({
                "metadata": {"inner": m},
                "balance": "0",
                "frozen": false
            }))
            .unwrap()
        });
        ObjectAggregatedData {
            object,
            fungible_asset_store,
            ..ObjectAggregatedData::default()
        }
    }

    /// Event data writes addresses without leading zeros.
    #[test]
    fn test_deleted_store_activity_standardizes_owner_and_asset_type() {
        let deleted_stores = AHashMap::from([(standardize_address("0xabc"), vec![(
            1,
            deletion("0xabc", "0xdef", "0xa"),
        )])]);
        let activity = activity(
            "0x1::fungible_asset::Withdraw",
            "0xabc",
            0,
            &AHashMap::new(),
            &deleted_stores,
        );
        assert_eq!(activity.owner_address, Some(standardize_address("0xdef")));
        assert_eq!(activity.asset_type, Some(standardize_address("0xa")));
    }

    /// Case (a): withdraw A, delete A store, deposit B, final store is B. The object survives.
    #[test]
    fn test_two_store_lifetimes_final_store_survives() {
        let store = standardize_address("0xabc");
        let objects = AHashMap::from([(store.clone(), live_object("0xdef", Some("0xb")))]);
        let deletions =
            AHashMap::from([(store.clone(), vec![(1, deletion("0xabc", "0xdef", "0xa"))])]);
        let w = activity(
            "0x1::fungible_asset::Withdraw",
            "0xabc",
            0,
            &objects,
            &deletions,
        );
        let d = activity(
            "0x1::fungible_asset::Deposit",
            "0xabc",
            2,
            &objects,
            &deletions,
        );
        assert_eq!(w.asset_type, Some(standardize_address("0xa")));
        assert_eq!(d.asset_type, Some(standardize_address("0xb")));
        assert_eq!(w.owner_address, Some(standardize_address("0xdef")));
        assert_eq!(d.owner_address, Some(standardize_address("0xdef")));
    }

    /// The object changes owner after the first store is removed: the earlier activity keeps
    /// the owner its store's deletion reports, the later one gets the final owner.
    #[test]
    fn test_store_lifetime_owner_comes_from_its_deletion() {
        let store = standardize_address("0xabc");
        let objects = AHashMap::from([(store.clone(), live_object("0x999", Some("0xb")))]);
        let deletions =
            AHashMap::from([(store.clone(), vec![(1, deletion("0xabc", "0xdef", "0xa"))])]);
        let w = activity(
            "0x1::fungible_asset::Withdraw",
            "0xabc",
            0,
            &objects,
            &deletions,
        );
        let d = activity(
            "0x1::fungible_asset::Deposit",
            "0xabc",
            2,
            &objects,
            &deletions,
        );
        assert_eq!(w.owner_address, Some(standardize_address("0xdef")));
        assert_eq!(w.asset_type, Some(standardize_address("0xa")));
        assert_eq!(d.owner_address, Some(standardize_address("0x999")));
        assert_eq!(d.asset_type, Some(standardize_address("0xb")));
    }

    /// Case (b): both stores removed, the object survives without a final store.
    #[test]
    fn test_two_store_lifetimes_both_removed_object_survives() {
        let store = standardize_address("0xabc");
        let objects = AHashMap::from([(store.clone(), live_object("0xdef", None))]);
        let deletions = AHashMap::from([(store.clone(), vec![
            (1, deletion("0xabc", "0xdef", "0xa")),
            (4, deletion("0xabc", "0xdef", "0xb")),
        ])]);
        let a = activity(
            "0x1::fungible_asset::Withdraw",
            "0xabc",
            0,
            &objects,
            &deletions,
        );
        let b1 = activity(
            "0x1::fungible_asset::Deposit",
            "0xabc",
            2,
            &objects,
            &deletions,
        );
        let b2 = activity(
            "0x1::fungible_asset::Withdraw",
            "0xabc",
            3,
            &objects,
            &deletions,
        );
        assert_eq!(a.asset_type, Some(standardize_address("0xa")));
        assert_eq!(b1.asset_type, Some(standardize_address("0xb")));
        assert_eq!(b2.asset_type, Some(standardize_address("0xb")));
    }

    /// Case (c): object gone, one deletion after the activity: owner and asset from it.
    #[test]
    fn test_object_gone_single_deletion_after_activity() {
        let deletions = AHashMap::from([(standardize_address("0xabc"), vec![(
            5,
            deletion("0xabc", "0xdef", "0xa"),
        )])]);
        let a = activity(
            "0x1::fungible_asset::Withdraw",
            "0xabc",
            3,
            &AHashMap::new(),
            &deletions,
        );
        assert_eq!(a.owner_address, Some(standardize_address("0xdef")));
        assert_eq!(a.asset_type, Some(standardize_address("0xa")));
    }
}
