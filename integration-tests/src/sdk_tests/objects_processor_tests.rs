use ahash::AHashMap;
use aptos_indexer_processor_sdk::testing_framework::sdk_test_context::SdkTestContext;
use processor::{
    config::{
        db_config::{DbConfig, PostgresConfig},
        indexer_processor_config::IndexerProcessorConfig,
        processor_config::{DefaultProcessorConfig, ProcessorConfig},
        processor_mode::{ProcessorMode, TestingConfig},
    },
    processors::objects::objects_processor::ObjectsProcessorConfig,
};
use std::collections::HashSet;

pub fn setup_objects_processor_config(
    test_context: &SdkTestContext,
    db_url: &str,
) -> (IndexerProcessorConfig, &'static str) {
    let transaction_stream_config = test_context.create_transaction_stream_config();
    let postgres_config = PostgresConfig {
        connection_string: db_url.to_string(),
        db_pool_size: 100,
    };

    let db_config = DbConfig::PostgresConfig(postgres_config);
    let default_processor_config = DefaultProcessorConfig {
        per_table_chunk_sizes: AHashMap::new(),
        channel_size: 100,
        tables_to_write: HashSet::new(),
    };

    let objects_processor_config = ObjectsProcessorConfig {
        default_config: default_processor_config,
        // Avoid doing long lookups in tests
        query_retries: 1,
        query_retry_delay_ms: 100,
    };

    let processor_config = ProcessorConfig::ObjectsProcessor(objects_processor_config);

    let processor_name = processor_config.name();
    (
        IndexerProcessorConfig {
            processor_config,
            transaction_stream_config: transaction_stream_config.clone(),
            db_config,
            processor_mode: ProcessorMode::Testing(TestingConfig {
                override_starting_version: transaction_stream_config.starting_version.unwrap(),
                ending_version: transaction_stream_config.request_ending_version,
            }),
        },
        processor_name,
    )
}

#[allow(clippy::needless_return)]
#[cfg(test)]
mod sdk_objects_processor_tests {
    use super::setup_objects_processor_config;
    use crate::{
        diff_test_helper::objects_processor::load_data,
        sdk_tests::test_helpers::{
            run_processor_test, setup_test_environment, validate_json, DEFAULT_OUTPUT_FOLDER,
        },
    };
    use aptos_indexer_processor_sdk::{
        aptos_protos::transaction::v1::{DeleteResource, MoveStructTag},
        postgres::utils::database::{new_db_pool, run_migrations, DbContext},
        testing_framework::{
            cli_parser::get_test_config,
            database::{PostgresTestDatabase, TestDatabase},
        },
    };
    use aptos_indexer_test_transactions::json_transactions::generated_transactions::{
        IMPORTED_MAINNET_TXNS_1806220919_OBJECT_UNTRANSFERABLE,
        IMPORTED_MAINNET_TXNS_578318306_OBJECTS_WRITE_RESOURCE,
        IMPORTED_MAINNET_TXNS_578366445_TOKEN_V2_BURN_EVENT_V2,
    };
    use processor::{
        processors::objects::{objects_processor::ObjectsProcessor, v2_objects_models::Object},
        MIGRATIONS,
    };

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_objects_write_and_delete_resource() {
        // Need two transactions because the processor performs a lookup on previous transaction's
        // object address when parsing delete resource
        let txns = &[
            IMPORTED_MAINNET_TXNS_578318306_OBJECTS_WRITE_RESOURCE,
            IMPORTED_MAINNET_TXNS_578366445_TOKEN_V2_BURN_EVENT_V2,
        ];
        process_object_txns(
            txns,
            Some("test_objects_write_and_delete_resource".to_string()),
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_delete_object_without_write() {
        // Testing that a delete resource with no matching write resource will not write that row to DB.
        let txns = &[IMPORTED_MAINNET_TXNS_578366445_TOKEN_V2_BURN_EVENT_V2];
        process_object_txns(txns, Some("test_delete_object_without_write".to_string())).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_untransferable_object() {
        let txns = &[IMPORTED_MAINNET_TXNS_1806220919_OBJECT_UNTRANSFERABLE];
        process_object_txns(txns, Some("test_untransferable".to_string())).await;
    }

    /**
     * Deleting an object looks up its current_objects row. A failed query must fail the batch
     * instead of dropping the delete. Before the migrations run the table does not exist, so the
     * query fails; afterwards it is empty, so the row is missing and the delete is skipped as
     * before. With no attempts allowed no query runs, and that is an error too.
     */
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_delete_object_lookup_returns_database_errors() {
        let mut db = PostgresTestDatabase::new();
        db.setup().await.unwrap();
        let db_url = db.get_db_url();
        let pool = new_db_pool(&db_url, Some(1)).await.unwrap();
        let delete_object_group = DeleteResource {
            address: "0x1".to_string(),
            r#type: Some(MoveStructTag {
                address: "0x1".to_string(),
                module: "object".to_string(),
                name: "ObjectGroup".to_string(),
                generic_type_params: vec![],
            }),
            type_str: "0x1::object::ObjectGroup".to_string(),
            ..Default::default()
        };
        let lookup_failed = Object::from_delete_resource(
            &delete_object_group,
            1,
            0,
            &Default::default(),
            &mut Some(DbContext {
                conn: pool.get().await.unwrap(),
                query_retries: 1,
                query_retry_delay_ms: 0,
            }),
            Default::default(),
        )
        .await;
        assert!(lookup_failed.is_err());

        run_migrations(db_url, pool.clone(), MIGRATIONS).await;
        let row_missing = Object::from_delete_resource(
            &delete_object_group,
            1,
            0,
            &Default::default(),
            &mut Some(DbContext {
                conn: pool.get().await.unwrap(),
                query_retries: 1,
                query_retry_delay_ms: 0,
            }),
            Default::default(),
        )
        .await;
        assert!(row_missing.unwrap().is_none());

        // With no attempts no query runs, which says nothing about the row.
        let no_lookup = Object::from_delete_resource(
            &delete_object_group,
            1,
            0,
            &Default::default(),
            &mut Some(DbContext {
                conn: pool.get().await.unwrap(),
                query_retries: 0,
                query_retry_delay_ms: 0,
            }),
            Default::default(),
        )
        .await;
        assert!(no_lookup.is_err());
    }

    // Helper function to abstract out the transaction processing
    async fn process_object_txns(txns: &[&[u8]], test_case_name: Option<String>) {
        let (generate_flag, custom_output_path) = get_test_config();
        let output_path = custom_output_path.unwrap_or_else(|| DEFAULT_OUTPUT_FOLDER.to_string());

        let (db, mut test_context) = setup_test_environment(txns).await;

        let db_url = db.get_db_url();
        let (indexer_processor_config, processor_name) =
            setup_objects_processor_config(&test_context, &db_url);

        let objects_processor = ObjectsProcessor::new(indexer_processor_config)
            .await
            .expect("Failed to create ObjectsProcessor");

        match run_processor_test(
            &mut test_context,
            objects_processor,
            load_data,
            db_url,
            generate_flag,
            output_path.clone(),
            test_case_name.clone(),
        )
        .await
        {
            Ok(mut db_value) => {
                let _ = validate_json(
                    &mut db_value,
                    test_context.get_request_start_version(),
                    processor_name,
                    output_path.clone(),
                    test_case_name,
                );
            },
            Err(e) => {
                panic!(
                    "Test failed on transactions {:?} due to processor error: {}",
                    test_context.get_test_transaction_versions(),
                    e
                );
            },
        }
    }
}
