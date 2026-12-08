"""Dagster community components.

Lazy-loaded — importing this package is cheap; component classes are loaded on
attribute access. This avoids pulling in every component's optional
dependencies just to make any one of them available.

Use directly:

    from dagster_community_components import OneHotEncodingComponent
    component = OneHotEncodingComponent(asset_name="features", ...)

Or via Dagster's component YAML loader:

    type: dagster_community_components.OneHotEncodingComponent

Hand-maintained `_CLASS_PATHS` dict below. After adding a new component,
run `python3 tools/check_component_registry.py --fix` to append its entry
automatically (additive-only — it never touches anything else in this
file). This is not merely a convention: `.github/workflows/tests.yml` runs
`python tools/check_component_registry.py` (no `--fix`) as a required CI
step on every push/PR, so a forgotten entry fails the build rather than
silently shipping — "hand-maintained" here means append-only and
tool-assisted, not fragile or easy to miss in practice.

Mapping a `type:` string (e.g. from a `defs.yaml`) to a component id (or vice
versa) programmatically? Don't parse this hand-maintained dict — read
`manifest.json`'s own `component_type` field instead (shipped in the wheel
alongside this package; every entry has had `component_type` populated since
0.10.210). `_CLASS_PATHS` exists only to serve this module's own lazy
`__getattr__` import machinery, not as a public lookup table.

Source: https://github.com/eric-thomas-dagster/dagster-component-templates
"""
from __future__ import annotations

import importlib.util
from importlib.metadata import PackageNotFoundError, version as _pkg_version
from pathlib import Path

try:
    # Single source of truth is pyproject.toml's [project] version; read it back
    # via installed package metadata so this constant can't drift out of sync on
    # a release bump the way a hand-duplicated string literal has before.
    __version__ = _pkg_version("dagster-community-components")
except PackageNotFoundError:
    # Not installed (e.g. running straight out of a git checkout with no editable
    # install) -- fall back to a literal, kept roughly in sync by each version bump.
    __version__ = "0.10.214"

_PACKAGE_ROOT = Path(__file__).resolve().parent

# class name -> component.py path (relative to package root).
_CLASS_PATHS: dict[str, str] = {
    # (2026-08-29). Each one enumerated vendor items and emitted one asset per
    # 8 dlt-shaped _workspace components removed in the Bucket B reshape sweep
    # Bucket B Phase B — reverse-ETL sinks (2026-08-29)
    # Use `<vendor>_ingestion` for bulk pulls and `<vendor>_resource` for
    # ad-hoc calls; sinks land in Phase B for write-capable vendors.
    # item — the exact shape `_ingestion` already provides via dlt.

    "ABControlsComponent": "assets/analytics/ab_controls/component.py",
    "ABTestAnalysisComponent": "assets/analytics/ab_test_analysis/component.py",
    "ABTreatmentsComponent": "assets/analytics/ab_treatments/component.py",
    "ABTrendComponent": "assets/analytics/ab_trend/component.py",
    "ADLSIngestionComponent": "assets/ingestion/adls_ingestion/component.py",
    "ADLSMonitorSensorComponent": "sensors/adls_monitor/component.py",
    "ADLSToDatabaseAssetComponent": "assets/ingestion/adls_to_database_asset/component.py",
    "AWSCDKAssetComponent": "assets/infrastructure/aws_cdk_asset/component.py",
    "AWSDMSComponent": "integrations/aws_dms/component.py",
    "AWSGlueComponent": "integrations/aws_glue/component.py",
    "AWSKinesisComponent": "integrations/aws_kinesis/component.py",
    "AWSRedshiftComponent": "integrations/aws_redshift/component.py",
    "AWSSageMakerComponent": "integrations/aws_sagemaker/component.py",
    "AbInitioJobSensorComponent": "sensors/abinitio_job_sensor/component.py",
    "AbInitioResource": "sensors/abinitio_job_sensor/component.py",
    "AbInitioRunAssetComponent": "assets/infrastructure/abinitio_run_asset/component.py",
    "AcceldataCheckComponent": "asset_checks/acceldata_check/component.py",
    "AcordXmlParserComponent": "assets/transforms/acord_xml_parser/component.py",
    "ActiveBatchIntegrationComponent": "integrations/activebatch_integration/component.py",
    "ActiveCampaignIngestionComponent": "assets/ingestion/activecampaign_ingestion/component.py",
    "AcuitySchedulingIngestionComponent": "assets/ingestion/acuity_scheduling_ingestion/component.py",
    "AdSpendStandardizerComponent": "assets/analytics/ad_spend_standardizer/component.py",
    "AdaptiveResearchBriefComponent": "assets/ai/adaptive_research_brief/component.py",
    "AddressStandardizeComponent": "assets/transforms/address_standardize/component.py",
    "AdlsCleanupJobComponent": "jobs/adls_cleanup_job/component.py",
    "AdlsObservationSensorComponent": "observations/adls_observation_sensor/component.py",
    "AdlsResourceComponent": "resources/adls_resource/component.py",
    "AdpWorkforceNowIngestionComponent": "assets/ingestion/adp_workforce_now_ingestion/component.py",
    "AdyenIngestionComponent": "assets/ingestion/adyen_ingestion/component.py",
    "AgentCardComponent": "assets/ai/agent_card/component.py",
    "AgentCardWorkspaceComponent": "assets/ai/agent_card_workspace/component.py",
    "AgentFixtureCheckComponent": "assets/ai/agent_fixture_check/component.py",
    "AgentMemoryStoreComponent": "assets/ai/agent_memory_store/component.py",
    "AgentResultToDataFrameComponent": "assets/transforms/agent_result_to_dataframe/component.py",
    "AgentReviewQueueComponent": "assets/ai/agent_review_queue/component.py",
    "AgenticPipelineAuthoringToolsComponent": "assets/ai/agentic_pipeline_authoring_tools/component.py",
    "AgenticPipelineComponent": "assets/ai/agentic_pipeline/component.py",
    "AggregateFreshnessSensorComponent": "sensors/aggregate_freshness_sensor/component.py",
    "AirbyteAssetsComponent": "integrations/airbyte_assets/component.py",
    "AirbyteResourceComponent": "resources/airbyte_resource/component.py",
    "AirbyteSyncSensorComponent": "sensors/airbyte_sync_sensor/component.py",
    "AirbyteSyncTriggerJobComponent": "jobs/airbyte_sync_trigger_job/component.py",
    "AirflowDagProxyComponent": "integrations/airflow_dag_proxy/component.py",
    "AirflowTriggerJobComponent": "jobs/airflow_trigger_job/component.py",
    "AirliftDagAssetsComponent": "integrations/airlift_dag_assets/component.py",
    "AirtableIngestionComponent": "assets/ingestion/airtable_ingestion/component.py",
    "AirtableRecordUpsertComponent": "assets/reverse_etl/airtable_record_upsert/component.py",
    "AirtableResource": "resources/airtable_resource/component.py",
    "AirtableResourceComponent": "resources/airtable_resource/component.py",
    "AlationExportJobComponent": "jobs/alation_export_job/component.py",
    "AlgoliaIndexUpsertComponent": "assets/reverse_etl/algolia_index_upsert/component.py",
    "AlgoliaResourceComponent": "resources/algolia_resource/component.py",
    "AlterRowComponent": "transforms/alter_row/component.py",
    "AmazonAdsIngestionComponent": "assets/ingestion/amazon_ads_ingestion/component.py",
    "AmazonSpApiIngestionComponent": "assets/ingestion/amazon_sp_api_ingestion/component.py",
    "AmperityIngestionComponent": "assets/ingestion/amperity_ingestion/component.py",
    "AmplitudeEventTrackComponent": "assets/reverse_etl/amplitude_event_track/component.py",
    "AmplitudeIngestionComponent": "assets/ingestion/amplitude_ingestion/component.py",
    "AmplitudeResource": "resources/amplitude_resource/component.py",
    "AmplitudeResourceComponent": "resources/amplitude_resource/component.py",
    "AnomalyDetectionComponent": "assets/analytics/anomaly_detection/component.py",
    "AnsibleAssetComponent": "assets/infrastructure/ansible_asset/component.py",
    "AnthropicAgentComponent": "assets/ai/anthropic_agent/component.py",
    "AnthropicLLMComponent": "assets/ai/anthropic_llm/component.py",
    "AnthropicLlmBatchComponent": "assets/ai/anthropic_llm_batch/component.py",
    "AnthropicResourceComponent": "resources/anthropic_resource/component.py",
    "AnthropicUsageIngestionComponent": "assets/ingestion/anthropic_usage_ingestion/component.py",
    "ApolloIngestionComponent": "assets/ingestion/apollo_ingestion/component.py",
    "AppcuesIngestionComponent": "assets/ingestion/appcues_ingestion/component.py",
    "AppendClusterComponent": "assets/analytics/append_cluster/component.py",
    "AppendFields": "assets/transforms/append_fields/component.py",
    "ApprovalAuditAssetComponent": "assets/ai/approval_audit_asset/component.py",
    "ArangoDBResourceComponent": "resources/arangodb_resource/component.py",
    "ArchiveFetcherComponent": "assets/ingestion/archive_fetcher/component.py",
    "ArgoWorkflowSensorComponent": "sensors/argo_workflow_sensor/component.py",
    "ArgoWorkflowTriggerComponent": "assets/infrastructure/argo_workflow_trigger/component.py",
    "ArimaForecastComponent": "assets/transforms/arima_forecast/component.py",
    "ArmTemplateAssetComponent": "assets/infrastructure/arm_template_asset/component.py",
    "ArrangeComponent": "assets/transforms/arrange/component.py",
    "ArrayExploderComponent": "assets/transforms/array_exploder/component.py",
    "AsanaIngestionComponent": "assets/ingestion/asana_ingestion/component.py",
    "AsanaResource": "resources/asana_resource/component.py",
    "AsanaResourceComponent": "resources/asana_resource/component.py",
    "AsanaTaskCreateComponent": "assets/reverse_etl/asana_task_create/component.py",
    "AssetJobComponent": "schedules/asset_job/component.py",
    "AssetReferenceComponent": "core/asset_reference/component.py",
    "AssetToJobTriggerSensorComponent": "sensors/asset_to_job_trigger_sensor/component.py",
    "AsyncBigQueryContextReceiptStore": "resources/context_receipt_store/component.py",
    "AsyncReceiptWriter": "resources/context_receipt_store/component.py",
    "AsyncSqlContextReceiptStore": "resources/context_receipt_store/component.py",
    "AthenaIOManagerComponent": "io_managers/athena_io_manager/component.py",
    "AthenaResourceComponent": "resources/athena_resource/component.py",
    "AtlassianMcpServerComponent": "assets/ai/atlassian_mcp_server/component.py",
    "AttentiveIngestionComponent": "assets/ingestion/attentive_ingestion/component.py",
    "AudioDiarizedTranscriberComponent": "assets/ai/audio_diarized_transcriber/component.py",
    "AudioTranscriberComponent": "assets/ai/audio_transcriber/component.py",
    "AudioTransformAssetComponent": "assets/transforms/audio_transform_asset/component.py",
    "AuditColumnsComponent": "transforms/audit_columns/component.py",
    "AuditLogsToChronicleComponent": "sinks/audit_logs_to_chronicle/component.py",
    "AuditLogsToDatadogLogsComponent": "sinks/audit_logs_to_datadog_logs/component.py",
    "AuditLogsToElasticSecurityComponent": "sinks/audit_logs_to_elastic_security/component.py",
    "AuditLogsToQradarComponent": "sinks/audit_logs_to_qradar/component.py",
    "AuditLogsToSentinelComponent": "sinks/audit_logs_to_sentinel/component.py",
    "AuditLogsToSplunkComponent": "sinks/audit_logs_to_splunk/component.py",
    "AuditLogsToSumoLogicComponent": "sinks/audit_logs_to_sumo_logic/component.py",
    "Auth0LogsIngestionComponent": "ingestion/auth0_logs_ingestion/component.py",
    "Auth0ManagementIngestionComponent": "assets/ingestion/auth0_management_ingestion/component.py",
    "Auth0ResourceComponent": "resources/auth0_resource/component.py",
    "Auth0UserUpsertComponent": "assets/reverse_etl/auth0_user_upsert/component.py",
    "AutoFieldComponent": "assets/transforms/auto_field/component.py",
    "AutoMLAssetComponent": "assets/analytics/automl_asset/component.py",
    "AutoSysAssetComponent": "assets/infrastructure/autosys_asset/component.py",
    "AutomationAnywhereIntegrationComponent": "integrations/automation_anywhere_integration/component.py",
    "AutomationConditionApplicatorComponent": "assets/infrastructure/automation_condition_applicator/component.py",
    "AwsBatchWorkspaceComponent": "integrations/aws_batch_workspace/component.py",
    "AwsCloudTrailIngestionComponent": "ingestion/aws_cloudtrail_ingestion/component.py",
    "AwsCloudwatchLogsInsightsQueryComponent": "assets/sources/aws_cloudwatch_logs_insights_query/component.py",
    "AwsCloudwatchMetricsQueryComponent": "assets/sources/aws_cloudwatch_metrics_query/component.py",
    "AzureActivityLogIngestionComponent": "ingestion/azure_activity_log_ingestion/component.py",
    "AzureBlobParquetIOManagerComponent": "io_managers/azure_blob_parquet_io_manager/component.py",
    "AzureDataFactoryComponent": "integrations/azure_data_factory/component.py",
    "AzureDataFactoryResource": "integrations/azure_data_factory/component.py",
    "AzureLogAnalyticsQueryComponent": "assets/sources/azure_log_analytics_query/component.py",
    "AzureOpenAIResource": "resources/azure_openai_resource/component.py",
    "AzureOpenAIResourceComponent": "resources/azure_openai_resource/component.py",
    "AzureSearchIndexerComponent": "assets/sinks/azure_search_indexer/component.py",
    "AzureSearchQueryComponent": "assets/sources/azure_search_query/component.py",
    "AzureStreamAnalyticsComponent": "integrations/azure_stream_analytics/component.py",
    "AzureSynapseComponent": "integrations/azure_synapse/component.py",
    "AzureTableReaderComponent": "assets/sources/azure_table_reader/component.py",
    "BambooHrIngestionComponent": "assets/ingestion/bamboohr_ingestion/component.py",
    "BankStatementExtractorComponent": "assets/ai/bank_statement_extractor/component.py",
    "Base64TransformComponent": "assets/transforms/base64_transform/component.py",
    "BasecampIngestionComponent": "assets/ingestion/basecamp_ingestion/component.py",
    "BasecampResourceComponent": "resources/basecamp_resource/component.py",
    "BasecampTodoUpsertComponent": "assets/reverse_etl/basecamp_todo_upsert/component.py",
    "BeamPipelineResourceComponent": "resources/beam_pipeline_resource/component.py",
    "BedrockConverseAssetComponent": "assets/ai/bedrock_converse_asset/component.py",
    "BicepAssetComponent": "assets/infrastructure/bicep_asset/component.py",
    "BigCommerceIngestionComponent": "assets/ingestion/bigcommerce_ingestion/component.py",
    "BigCommerceProductUpsertComponent": "assets/reverse_etl/bigcommerce_product_upsert/component.py",
    "BigCommerceResourceComponent": "resources/bigcommerce_resource/component.py",
    "BigQueryContextReceiptStore": "resources/context_receipt_store/component.py",
    "BigQueryCreateTableFromQueryAssetComponent": "assets/transforms/bigquery_create_table_from_query_asset/component.py",
    "BigQueryDdlResourceComponent": "resources/bigquery_ddl_resource/component.py",
    "BigQueryExportToGcsAssetComponent": "assets/sinks/bigquery_export_to_gcs_asset/component.py",
    "BigQueryIOManagerComponent": "io_managers/bigquery_io_manager/component.py",
    "BigQueryLoadFromGcsAssetComponent": "assets/ingestion/bigquery_load_from_gcs_asset/component.py",
    "BigQueryMLPredictAssetComponent": "assets/ai/bigquery_ml_predict_asset/component.py",
    "BigQueryMLTrainAssetComponent": "assets/ai/bigquery_ml_train_asset/component.py",
    "BigQueryQueryAssetComponent": "assets/source/bigquery_query_asset/component.py",
    "BigQueryResourceComponent": "resources/bigquery_resource/component.py",
    "BigQueryTableObservationSensorComponent": "observations/bigquery_table_observation_sensor/component.py",
    "BigqueryDryRunCheckComponent": "asset_checks/bigquery_dry_run_check/component.py",
    "BigqueryTableFreshnessCheckComponent": "asset_checks/bigquery_table_freshness_check/component.py",
    "BigqueryVectorSearchAssetComponent": "assets/source/bigquery_vector_search_asset/component.py",
    "BigtableReaderAssetComponent": "assets/source/bigtable_reader_asset/component.py",
    "BigtableWriterAssetComponent": "assets/sinks/bigtable_writer_asset/component.py",
    "BillComIngestionComponent": "assets/ingestion/bill_com_ingestion/component.py",
    "BitbucketIngestionComponent": "assets/ingestion/bitbucket_ingestion/component.py",
    "BlobConvertComponent": "assets/transforms/blob_convert/component.py",
    "BluePrismIntegrationComponent": "integrations/blue_prism_integration/component.py",
    "BoundingBoxFilterComponent": "assets/analytics/bounding_box_filter/component.py",
    "BoxIngestionComponent": "assets/ingestion/box_ingestion/component.py",
    "BrazeIngestionComponent": "assets/ingestion/braze_ingestion/component.py",
    "BrazeResourceComponent": "resources/braze_resource/component.py",
    "BrazeSinkComponent": "assets/reverse_etl/braze_sink/component.py",
    "BrexIngestionComponent": "assets/ingestion/brex_ingestion/component.py",
    "BudgetAssetComponent": "assets/infrastructure/budget_asset/component.py",
    "BufferComponent": "assets/analytics/buffer/component.py",
    "BuildkiteIngestionComponent": "assets/ingestion/buildkite_ingestion/component.py",
    "CRMDataStandardizerComponent": "assets/analytics/crm_data_standardizer/component.py",
    "CacheInvalidationJobComponent": "jobs/cache_invalidation_job/component.py",
    "CachedAssetComponent": "assets/infrastructure/cached_asset/component.py",
    "CalendlyIngestionComponent": "assets/ingestion/calendly_ingestion/component.py",
    "CallerContext": "resources/context_receipt_store/component.py",
    "CampaignPerformanceComponent": "assets/analytics/campaign_performance/component.py",
    "CassandraReaderComponent": "assets/sources/cassandra_reader/component.py",
    "CassandraResource": "resources/cassandra_resource/component.py",
    "CassandraResourceComponent": "resources/cassandra_resource/component.py",
    "CassandraWriterComponent": "assets/sinks/cassandra_writer/component.py",
    "CastordocExportJobComponent": "jobs/castordoc_export_job/component.py",
    "CatalogAgentComponent": "assets/ai/catalog_agent/component.py",
    "CensusSyncAssetComponent": "integrations/census_sync_asset/component.py",
    "ChameleonIngestionComponent": "assets/ingestion/chameleon_ingestion/component.py",
    "ChargebeeCustomerUpsertComponent": "assets/reverse_etl/chargebee_customer_upsert/component.py",
    "ChargebeeIngestionComponent": "assets/ingestion/chargebee_ingestion/component.py",
    "ChargebeeResourceComponent": "resources/chargebee_resource/component.py",
    "ChargifyIngestionComponent": "assets/ingestion/chargify_ingestion/component.py",
    "ChatgptEnterpriseIngestionComponent": "assets/ingestion/chatgpt_enterprise_ingestion/component.py",
    "CheckpointComponent": "assets/ai/checkpoint/component.py",
    "ChorusByZoomInfoIngestionComponent": "assets/ingestion/chorus_by_zoominfo_ingestion/component.py",
    "ChromaResourceComponent": "resources/chroma_resource/component.py",
    "ChromadbAssetComponent": "assets/analytics/chromadb_asset/component.py",
    "ChromadbReaderComponent": "assets/sources/chromadb_reader/component.py",
    "ChurnPredictionComponent": "assets/analytics/churn_prediction/component.py",
    "ChurnZeroAccountsIngestionComponent": "assets/ingestion/churnzero_ingestion/component.py",
    "ChurnZeroResourceComponent": "resources/churnzero_resource/component.py",
    "CircleCIIngestionComponent": "assets/ingestion/circleci_ingestion/component.py",
    "ClerkIngestionComponent": "assets/ingestion/clerk_ingestion/component.py",
    "ClickHouseResource": "resources/clickhouse_resource/component.py",
    "ClickHouseResourceComponent": "resources/clickhouse_resource/component.py",
    "ClickHouseTableObservationSensorComponent": "observations/clickhouse_table_observation_sensor/component.py",
    "ClickUpIngestionComponent": "assets/ingestion/clickup_ingestion/component.py",
    "ClickUpResourceComponent": "resources/clickup_resource/component.py",
    "ClickUpTaskUpsertComponent": "assets/reverse_etl/clickup_task_upsert/component.py",
    "ClickhouseIOManagerComponent": "io_managers/clickhouse_io_manager/component.py",
    "ClickhousePolarsIOManagerComponent": "io_managers/clickhouse_polars_io_manager/component.py",
    "ClickhouseSqlQueryComponent": "assets/sources/clickhouse_sql_query/component.py",
    "CloseCrmIngestionComponent": "assets/ingestion/close_crm_ingestion/component.py",
    "CloseCrmLeadUpsertComponent": "assets/reverse_etl/close_crm_lead_upsert/component.py",
    "CloseCrmResourceComponent": "resources/close_crm_resource/component.py",
    "CloudDlpInspectAssetComponent": "assets/ai/cloud_dlp_inspect_asset/component.py",
    "CloudDlpPiiCheckComponent": "asset_checks/cloud_dlp_pii_check/component.py",
    "CloudDocumentsComponent": "assets/ingestion/cloud_documents/component.py",
    "CloudFormationAssetComponent": "assets/infrastructure/cloudformation_asset/component.py",
    "CloudFunctionsInvokeAssetComponent": "assets/infrastructure/cloud_functions_invoke_asset/component.py",
    "CloudLoggingQueryAssetComponent": "assets/source/cloud_logging_query_asset/component.py",
    "CloudMonitoringMetricsAssetComponent": "assets/source/cloud_monitoring_metrics_asset/component.py",
    "CloudRunJobTriggerAssetComponent": "assets/infrastructure/cloud_run_job_trigger_asset/component.py",
    "CloudStorageCopyAssetComponent": "assets/ingestion/cloud_storage_copy_asset/component.py",
    "CloudTasksEnqueueAssetComponent": "assets/sinks/cloud_tasks_enqueue_asset/component.py",
    "CloudTextToSpeechAssetComponent": "assets/ai/cloud_text_to_speech_asset/component.py",
    "CloudflareMcpServerComponent": "assets/ai/cloudflare_mcp_server/component.py",
    "CoalesceJobSensorComponent": "sensors/coalesce_job_sensor/component.py",
    "CoalesceResource": "integrations/coalesce_workspace/component.py",
    "CoalesceResourceComponent": "resources/coalesce_resource/component.py",
    "CoalesceWorkspaceComponent": "integrations/coalesce_workspace/component.py",
    "CognosReportDataIngestionComponent": "assets/ingestion/cognos_report_data_ingestion/component.py",
    "CognosReportRunJobComponent": "jobs/cognos_report_run_job/component.py",
    "CognosReportStatusSensorComponent": "sensors/cognos_report_status_sensor/component.py",
    "CognosResource": "resources/cognos_resource/component.py",
    "CognosResourceComponent": "resources/cognos_resource/component.py",
    "CognosWorkspaceComponent": "integrations/cognos_workspace/component.py",
    "CohortAnalysisComponent": "assets/analytics/cohort_analysis/component.py",
    "CollibraExportJobComponent": "jobs/collibra_export_job/component.py",
    "ComfyUIWorkflowRunAssetComponent": "assets/ai/comfyui_workflow_run_asset/component.py",
    "CommitWatchSensorComponent": "sensors/commit_watch_sensor/component.py",
    "CommunityComponentInstallerComponent": "assets/infrastructure/community_component_installer/component.py",
    "ComposerAirflowAuthBackendResourceComponent": "resources/composer_airflow_auth_backend/component.py",
    "ConcurIngestionComponent": "assets/ingestion/concur_ingestion/component.py",
    "ConditionalAssetComponent": "assets/infrastructure/conditional_asset/component.py",
    "ConfluenceDocumentsComponent": "assets/ingestion/confluence_documents/component.py",
    "ConfluenceIngestionComponent": "assets/ingestion/confluence_ingestion/component.py",
    "ConfluencePageUpsertComponent": "assets/reverse_etl/confluence_page_upsert/component.py",
    "ConfluenceResourceComponent": "resources/confluence_resource/component.py",
    "ConstantContactIngestionComponent": "assets/ingestion/constant_contact_ingestion/component.py",
    "ContextEngineeringPipelineComponent": "assets/ai/context_engineering_pipeline/component.py",
    "ContextPolicy": "resources/context_receipt_store/component.py",
    "ContextReceiptStore": "resources/context_receipt_store/component.py",
    "ContextReceiptStoreComponent": "resources/context_receipt_store/component.py",
    "ContextReceiptSyncComponent": "assets/ai/context_receipt_sync/component.py",
    "ContextSqlToolServerComponent": "assets/ai/context_sql_tool_server/component.py",
    "ContractExtractorComponent": "assets/ai/contract_extractor/component.py",
    "ControlMIntegrationComponent": "integrations/controlm_integration/component.py",
    "ConversationMemoryComponent": "assets/ai/conversation_memory/component.py",
    "ConvertKitIngestionComponent": "assets/ingestion/convertkit_ingestion/component.py",
    "CoordinateTransformerComponent": "assets/analytics/coordinate_transformer/component.py",
    "CopperIngestionComponent": "assets/ingestion/copper_ingestion/component.py",
    "CopperRecordUpsertComponent": "assets/reverse_etl/copper_record_upsert/component.py",
    "CopperResourceComponent": "resources/copper_resource/component.py",
    "CosmosDBResource": "resources/cosmosdb_resource/component.py",
    "CosmosDBResourceComponent": "resources/cosmosdb_resource/component.py",
    "CosmosdbReaderComponent": "assets/sources/cosmosdb_reader/component.py",
    "CosmosdbWriterComponent": "assets/sinks/cosmosdb_writer/component.py",
    "CouchDBResource": "resources/couchdb_resource/component.py",
    "CouchDBResourceComponent": "resources/couchdb_resource/component.py",
    "CouchdbReaderComponent": "assets/sources/couchdb_reader/component.py",
    "CouchdbWriterComponent": "assets/sinks/couchdb_writer/component.py",
    "CountRecordsComponent": "assets/transforms/count_records/component.py",
    "CountRegressionComponent": "assets/analytics/count_regression/component.py",
    "CoupaIngestionComponent": "assets/ingestion/coupa_ingestion/component.py",
    "CreatePointsComponent": "assets/analytics/create_points/component.py",
    "CreateSamplesComponent": "assets/transforms/create_samples/component.py",
    "CriteoIngestionComponent": "assets/ingestion/criteo_ingestion/component.py",
    "CronScheduleComponent": "schedules/cron_schedule/component.py",
    "CrossJoinComponent": "transforms/cross_join/component.py",
    "CrossTabComponent": "assets/transforms/cross_tab/component.py",
    "CrossValidationComponent": "assets/analytics/cross_validation/component.py",
    "CubeQueryAssetComponent": "assets/analytics/cube_query_asset/component.py",
    "CultureAmpIngestionComponent": "assets/ingestion/culture_amp_ingestion/component.py",
    "Customer360Component": "assets/analytics/customer_360/component.py",
    "CustomerHealthScoreComponent": "assets/analytics/customer_health_score/component.py",
    "CustomerIOIngestionComponent": "assets/ingestion/customerio_ingestion/component.py",
    "CustomerIoResource": "resources/customer_io_resource/component.py",
    "CustomerIoResourceComponent": "resources/customer_io_resource/component.py",
    "CustomerIoSinkComponent": "assets/reverse_etl/customer_io_sink/component.py",
    "CustomerJourneyMappingComponent": "assets/analytics/customer_journey_mapping/component.py",
    "CustomerSegmentationComponent": "assets/analytics/customer_segmentation/component.py",
    "DLTDataFrameWriterComponent": "assets/sinks/dlt_dataframe_writer/component.py",
    "DagsterApiCheckToolsComponent": "assets/ai/dagster_api_check_tools/component.py",
    "DagsterAssetMaterializationPruneJobComponent": "jobs/dagster_asset_materialization_prune_job/component.py",
    "DagsterAuditToWarehouseJobComponent": "jobs/dagster_audit_to_warehouse_job/component.py",
    "DagsterCheckResultsPruneJobComponent": "jobs/dagster_check_results_prune_job/component.py",
    "DagsterComputeLogsArchiveJobComponent": "jobs/dagster_compute_logs_archive_job/component.py",
    "DagsterDiscoveryToolsComponent": "assets/ai/dagster_discovery_tools/component.py",
    "DagsterEvidenceToolsComponent": "assets/ai/dagster_evidence_tools/component.py",
    "DagsterFailuresToOtlpSensorComponent": "sensors/dagster_failures_to_otlp_sensor/component.py",
    "DagsterInstanceToolsComponent": "assets/ai/dagster_instance_tools/component.py",
    "DagsterMaterializationsToPrometheusSensorComponent": "sensors/dagster_materializations_to_prometheus_sensor/component.py",
    "DagsterPlusAssetEventsIngestionComponent": "ingestion/dagster_plus_asset_events_ingestion/component.py",
    "DagsterPlusAuditLogIngestionComponent": "ingestion/dagster_plus_audit_log_ingestion/component.py",
    "DagsterPlusRunEventsIngestionComponent": "ingestion/dagster_plus_run_events_ingestion/component.py",
    "DagsterPlusToSiemJobComponent": "jobs/dagster_plus_to_siem_job/component.py",
    "DagsterRunPruneJobComponent": "jobs/dagster_run_prune_job/component.py",
    "DagsterRunsToInfluxdbSensorComponent": "sensors/dagster_runs_to_influxdb_sensor/component.py",
    "DagsterRunsToOtlpMetricsSensorComponent": "sensors/dagster_runs_to_otlp_metrics_sensor/component.py",
    "DagsterRunsToOtlpSensorComponent": "sensors/dagster_runs_to_otlp_sensor/component.py",
    "DagsterRunsToPrometheusSensorComponent": "sensors/dagster_runs_to_prometheus_sensor/component.py",
    "DagsterRunsToSplunkHecSensorComponent": "sensors/dagster_runs_to_splunk_hec_sensor/component.py",
    "DagsterRunsToStatsdSensorComponent": "sensors/dagster_runs_to_statsd_sensor/component.py",
    "DagsterStalePartitionCleanupJobComponent": "jobs/dagster_stale_partition_cleanup_job/component.py",
    "DagsterWorkflowToolsComponent": "assets/ai/dagster_workflow_tools/component.py",
    "DagstermillNotebookAssetComponent": "assets/infrastructure/dagstermill_notebook_asset/component.py",
    "Data360ExportJobComponent": "jobs/data360_export_job/component.py",
    "DataCleansingComponent": "assets/transforms/data_cleansing/component.py",
    "DataContractComponent": "assets/infrastructure/data_contract/component.py",
    "DataEnricherComponent": "assets/ai/data_enricher/component.py",
    "DataFrameTransformerComponent": "assets/transforms/dataframe_transformer/component.py",
    "DataHubExportJobComponent": "jobs/datahub_export_job/component.py",
    "DataMaskingComponent": "transforms/data_masking/component.py",
    "DataRemediationAssetComponent": "assets/ai/data_remediation_asset/component.py",
    "DataVaultHubLinkSatelliteComponent": "assets/transforms/data_vault_hub_link_satellite/component.py",
    "DatabaseConstraintsMigrationComponent": "assets/ingestion/database_constraints_migration/component.py",
    "DatabaseMigrationAssessmentComponent": "assets/sources/database_migration_assessment/component.py",
    "DatabaseQueryComponent": "assets/sources/database_query/component.py",
    "DatabaseReplicationComponent": "assets/ingestion/database_replication/component.py",
    "DatabaseSchemaInventoryComponent": "assets/sources/database_schema_inventory/component.py",
    "DatabaseTablesMigrationComponent": "assets/ingestion/database_tables_migration/component.py",
    "DatabaseViewMigrationComponent": "assets/ingestion/database_view_migration/component.py",
    "DatabaseViewsMigrationComponent": "assets/ingestion/database_views_migration/component.py",
    "DatabricksAssetBundleComponent": "integrations/databricks_asset_bundle/component.py",
    "DatabricksCleanRoomNotebookRunComponent": "integrations/databricks_clean_room_notebook_run/component.py",
    "DatabricksGenieQueryComponent": "assets/ai/databricks_genie_query/component.py",
    "DatabricksIOManagerComponent": "io_managers/databricks_io_manager/component.py",
    "DatabricksJobsResourceComponent": "resources/databricks_jobs_resource/component.py",
    "DatabricksResourceComponent": "resources/databricks_resource/component.py",
    "DatabricksSqlResourceComponent": "resources/databricks_sql_resource/component.py",
    "DatabricksTableObservationSensorComponent": "observations/databricks_table_observation_sensor/component.py",
    "DatabricksWorkspaceResource": "integrations/databricks_asset_bundle/component.py",
    "DatadogResourceComponent": "resources/datadog_resource/component.py",
    "DataflowResourceComponent": "resources/dataflow_resource/component.py",
    "DataformRepositoryResourceComponent": "resources/dataform_repository_resource/component.py",
    "DataframeDescribeComponent": "assets/transforms/dataframe_describe/component.py",
    "DataframeExtractFieldComponent": "assets/transforms/dataframe_extract_field/component.py",
    "DataframeFlattenNestedColumnsComponent": "assets/transforms/dataframe_flatten_nested_columns/component.py",
    "DataframeFromCsvComponent": "assets/sources/dataframe_from_csv/component.py",
    "DataframeFromExcelComponent": "assets/sources/dataframe_from_excel/component.py",
    "DataframeFromKustoComponent": "assets/sources/dataframe_from_kusto/component.py",
    "DataframeFromPrometheusComponent": "assets/sources/dataframe_from_prometheus/component.py",
    "DataframeFromSqlComponent": "assets/sources/dataframe_from_sql/component.py",
    "DataframeFromTableComponent": "assets/sources/dataframe_from_table/component.py",
    "DataframeFromYxdbComponent": "assets/sources/dataframe_from_yxdb/component.py",
    "DataframeJoin": "assets/transforms/dataframe_join/component.py",
    "DataframeToAdlsComponent": "assets/sinks/dataframe_to_adls/component.py",
    "DataframeToAvroComponent": "assets/sinks/dataframe_to_avro/component.py",
    "DataframeToAzureTableComponent": "assets/sinks/dataframe_to_azure_table/component.py",
    "DataframeToBigqueryComponent": "assets/sinks/dataframe_to_bigquery/component.py",
    "DataframeToClickHouseComponent": "assets/sinks/dataframe_to_clickhouse/component.py",
    "DataframeToCsvComponent": "assets/sinks/dataframe_to_csv/component.py",
    "DataframeToDatabricksComponent": "assets/sinks/dataframe_to_databricks/component.py",
    "DataframeToDeltaTableComponent": "assets/sinks/dataframe_to_delta_table/component.py",
    "DataframeToDorisComponent": "assets/sinks/dataframe_to_doris/component.py",
    "DataframeToDynatraceEventsComponent": "assets/sinks/dataframe_to_dynatrace_events/component.py",
    "DataframeToEventHubComponent": "assets/sinks/dataframe_to_eventhub/component.py",
    "DataframeToExcelComponent": "assets/sinks/dataframe_to_excel/component.py",
    "DataframeToFabricLakehouseComponent": "assets/sinks/dataframe_to_fabric_lakehouse/component.py",
    "DataframeToGcsComponent": "assets/sinks/dataframe_to_gcs/component.py",
    "DataframeToHttpComponent": "assets/sinks/dataframe_to_http/component.py",
    "DataframeToIcebergTableComponent": "assets/sinks/dataframe_to_iceberg_table/component.py",
    "DataframeToInfluxDBComponent": "assets/sinks/dataframe_to_influxdb/component.py",
    "DataframeToJsonComponent": "assets/sinks/dataframe_to_json/component.py",
    "DataframeToKafkaComponent": "assets/sinks/dataframe_to_kafka/component.py",
    "DataframeToKustoComponent": "assets/sinks/dataframe_to_kusto/component.py",
    "DataframeToMssqlComponent": "assets/sinks/dataframe_to_mssql/component.py",
    "DataframeToNewRelicLogsComponent": "assets/sinks/dataframe_to_newrelic_logs/component.py",
    "DataframeToODataComponent": "assets/sinks/dataframe_to_odata/component.py",
    "DataframeToOtlpLogsComponent": "assets/sinks/dataframe_to_otlp_logs/component.py",
    "DataframeToOtlpMetricsComponent": "assets/sinks/dataframe_to_otlp_metrics/component.py",
    "DataframeToOtlpTracesComponent": "assets/sinks/dataframe_to_otlp_traces/component.py",
    "DataframeToParquetComponent": "assets/sinks/dataframe_to_parquet/component.py",
    "DataframeToPrometheusComponent": "assets/sinks/dataframe_to_prometheus/component.py",
    "DataframeToRedshiftComponent": "assets/sinks/dataframe_to_redshift/component.py",
    "DataframeToS3Component": "assets/sinks/dataframe_to_s3/component.py",
    "DataframeToSecurityLakeComponent": "sinks/dataframe_to_security_lake/component.py",
    "DataframeToSentryComponent": "assets/sinks/dataframe_to_sentry/component.py",
    "DataframeToServiceBusComponent": "assets/sinks/dataframe_to_servicebus/component.py",
    "DataframeToSnowflakeBulkComponent": "assets/sinks/dataframe_to_snowflake_bulk/component.py",
    "DataframeToSnowflakeComponent": "assets/sinks/dataframe_to_snowflake/component.py",
    "DataframeToStarRocksComponent": "assets/sinks/dataframe_to_starrocks/component.py",
    "DataframeToTableComponent": "assets/sinks/dataframe_to_table/component.py",
    "DataframeToVictoriaMetricsComponent": "assets/sinks/dataframe_to_victoriametrics/component.py",
    "DataframeUnion": "assets/transforms/dataframe_union/component.py",
    "DataikuAssetComponent": "assets/analytics/dataiku_asset/component.py",
    "DataplexDqScanResultsAssetComponent": "assets/source/dataplex_dq_scan_results_asset/component.py",
    "DataprocResourceComponent": "resources/dataproc_resource/component.py",
    "DatetimeParser": "assets/transforms/datetime_parser/component.py",
    "Db2Resource": "resources/db2_resource/component.py",
    "Db2ResourceComponent": "resources/db2_resource/component.py",
    "DbtCloudJobSensorComponent": "sensors/dbt_cloud_job_sensor/component.py",
    "DbtCloudResourceComponent": "resources/dbt_cloud_resource/component.py",
    "DbtCloudTriggerJobComponent": "jobs/dbt_cloud_trigger_job/component.py",
    "DbtCommandResourceComponent": "resources/dbt_command_resource/component.py",
    "DbtDocsEnrichedProjectComponent": "assets/dbt/enriched_dbt_project/component.py",
    "DbtRunJobComponent": "jobs/dbt_run_job/component.py",
    "DbtStateReusePatchComponent": "integrations/dbt_state_reuse_patch/component.py",
    "DecisionTreeModelComponent": "assets/analytics/decision_tree_model/component.py",
    "DeelIngestionComponent": "assets/ingestion/deel_ingestion/component.py",
    "DefaultResourceComponent": "resources/default_resource/component.py",
    "DefaultWorkflowTriggerComponent": "assets/reverse_etl/default_workflow_trigger/component.py",
    "DeferredExternalJobComponent": "assets/infrastructure/deferred_external_job/component.py",
    "DeltaIngestionComponent": "assets/ingestion/delta_ingestion/component.py",
    "DeltaLakeIOManagerComponent": "io_managers/delta_lake_io_manager/component.py",
    "DeltaLakePolarsIOManagerComponent": "io_managers/deltalake_polars_io_manager/component.py",
    "DependencyGraphComponent": "core/dependency_graph/component.py",
    "DetectChangesComponent": "transforms/detect_changes/component.py",
    "DiscordResourceComponent": "resources/discord_resource/component.py",
    "DistanceCalculatorComponent": "assets/analytics/distance_calculator/component.py",
    "DltPipelineAssetsComponent": "integrations/dlt_pipeline_assets/component.py",
    "DltRestApiSourceComponent": "assets/ingestion/dlt_rest_api_source/component.py",
    "DltYamlSourceComponent": "assets/ingestion/dlt_load_collection/component.py",
    "DoceboIngestionComponent": "assets/ingestion/docebo_ingestion/component.py",
    "DockerContainerAssetComponent": "assets/infrastructure/docker_container_asset/component.py",
    "DocuSignEnvelopeSendComponent": "assets/reverse_etl/docusign_envelope_send/component.py",
    "DocuSignIngestionComponent": "assets/ingestion/docusign_ingestion/component.py",
    "DocuSignResourceComponent": "resources/docusign_resource/component.py",
    "DocumentAiExtractorComponent": "assets/ai/document_ai_extractor/component.py",
    "DocumentChunkerComponent": "assets/ai/document_chunker/component.py",
    "DocumentCorpusComponent": "assets/ai/document_corpus/component.py",
    "DocumentIngestionComponent": "assets/ingestion/document_ingestion/component.py",
    "DocumentIntakeStatusLedgerComponent": "assets/ai/document_intake_status_ledger/component.py",
    "DocumentIntelligenceToolsComponent": "assets/ai/document_intelligence_tools/component.py",
    "DocumentLayoutAnalyzerComponent": "assets/ai/document_layout_analyzer/component.py",
    "DocumentMergerComponent": "assets/transforms/document_merger/component.py",
    "DocumentSectionSplitterComponent": "assets/ai/document_section_splitter/component.py",
    "DocumentSummarizerComponent": "assets/ai/document_summarizer/component.py",
    "DocumentTextExtractorComponent": "assets/ai/document_text_extractor/component.py",
    "DocumentWordBoxesComponent": "assets/ai/document_word_boxes/component.py",
    "DominoDataLabIngestionComponent": "assets/ingestion/domino_data_lab_ingestion/component.py",
    "DomoWorkspaceComponent": "integrations/domo_workspace/component.py",
    "DorisQueryAssetComponent": "assets/sources/doris_query_asset/component.py",
    "DorisResource": "resources/doris_resource/component.py",
    "DorisResourceComponent": "resources/doris_resource/component.py",
    "DorisRoutineLoadSensorComponent": "sensors/doris_routine_load_sensor/component.py",
    "DorisWorkspaceComponent": "integrations/doris_workspace/component.py",
    "DremioIngestionComponent": "assets/ingestion/dremio_ingestion/component.py",
    "DriftConversationsIngestionComponent": "assets/ingestion/drift_conversations_ingestion/component.py",
    "DriftResourceComponent": "resources/drift_resource/component.py",
    "DriveTimeComponent": "assets/transforms/drive_time/component.py",
    "DropboxIngestionComponent": "assets/ingestion/dropbox_ingestion/component.py",
    "DropboxSignIngestionComponent": "assets/ingestion/dropbox_sign_ingestion/component.py",
    "DruidResourceComponent": "resources/druid_resource/component.py",
    "DruidSqlQueryComponent": "assets/sources/druid_sql_query/component.py",
    "DryRunAssetComponent": "assets/infrastructure/dry_run_asset/component.py",
    "DspyProgramComponent": "assets/ai/dspy_program/component.py",
    "DuckDBIOManagerComponent": "io_managers/duckdb_io_manager/component.py",
    "DuckDBPolarsIOManagerComponent": "io_managers/duckdb_polars_io_manager/component.py",
    "DuckDBPySparkIOManagerComponent": "io_managers/duckdb_pyspark_io_manager/component.py",
    "DuckDBQueryReaderComponent": "assets/sources/duckdb_query_reader/component.py",
    "DuckDBResourceComponent": "resources/duckdb_resource/component.py",
    "DuckDBTableWriterComponent": "assets/sinks/duckdb_table_writer/component.py",
    "DurableOpenAIAgentComponent": "assets/ai/durable_openai_agent/component.py",
    "Dv360IngestionComponent": "assets/ingestion/dv360_ingestion/component.py",
    "DynamicFanoutAssetComponent": "assets/transforms/dynamic_fanout_asset/component.py",
    "DynamicFanoutJobComponent": "jobs/dynamic_fanout_job/component.py",
    "DynamicPartitionMappingSensorComponent": "sensors/dynamic_partition_mapping_sensor/component.py",
    "DynamicRenameComponent": "assets/transforms/dynamic_rename/component.py",
    "DynamicsCrmIngestionComponent": "assets/ingestion/dynamics_crm_ingestion/component.py",
    "DynamicsCrmRecordUpsertComponent": "assets/reverse_etl/dynamics_crm_record_upsert/component.py",
    "DynamicsCrmResourceComponent": "resources/dynamics_crm_resource/component.py",
    "DynamoDBResource": "resources/dynamodb_resource/component.py",
    "DynamoDBResourceComponent": "resources/dynamodb_resource/component.py",
    "DynamodbReaderComponent": "assets/sources/dynamodb_reader/component.py",
    "DynamodbWriterComponent": "assets/sinks/dynamodb_writer/component.py",
    "DynatraceMetricsQueryComponent": "assets/sources/dynatrace_metrics_query/component.py",
    "DynatraceResource": "resources/dynatrace_resource/component.py",
    "DynatraceResourceComponent": "resources/dynatrace_resource/component.py",
    "EClinicalWorksIngestionComponent": "assets/ingestion/eclinicalworks_ingestion/component.py",
    "EbayIngestionComponent": "assets/ingestion/ebay_ingestion/component.py",
    "EcommerceStandardizerComponent": "assets/analytics/ecommerce_standardizer/component.py",
    "EcsPipesAssetComponent": "assets/infrastructure/ecs_pipes_asset/component.py",
    "EgnyteIngestionComponent": "assets/ingestion/egnyte_ingestion/component.py",
    "ElasticsearchAssetComponent": "assets/analytics/elasticsearch_asset/component.py",
    "ElasticsearchReaderComponent": "assets/sources/elasticsearch_reader/component.py",
    "ElasticsearchResource": "resources/elasticsearch_resource/component.py",
    "ElasticsearchResourceComponent": "resources/elasticsearch_resource/component.py",
    "EmailApprovalGateComponent": "assets/ai/email_approval_gate/component.py",
    "EmailInboxSensorComponent": "sensors/email_inbox_sensor/component.py",
    "EmailParserComponent": "assets/transforms/email_parser/component.py",
    "EmailSendAssetComponent": "assets/sinks/email_send_asset/component.py",
    "EmbeddingMergeCalibrationCheckComponent": "assets/ai/embedding_merge_calibration_check/component.py",
    "EmbeddingsGeneratorComponent": "assets/ai/embeddings_generator/component.py",
    "EmrResourceComponent": "resources/emr_resource/component.py",
    "EnhancedDataQualityChecks": "asset_checks/enhanced_data_quality_checks/component.py",
    "EnrichedDatabricksWorkspaceComponent": "integrations/enriched_databricks_workspace/component.py",
    "EnrichedDbtCloudWorkspaceComponent": "assets/dbt/enriched_dbt_cloud_workspace/component.py",
    "EnrichedDbtProjectComponent": "assets/dbt/enriched_dbt_project/component.py",
    "EnrichedPowerBIWorkspaceComponent": "integrations/enriched_powerbi_workspace/component.py",
    "EntityExtractorComponent": "assets/ai/entity_extractor/component.py",
    "EtsForecastComponent": "assets/transforms/ets_forecast/component.py",
    "EtsyIngestionComponent": "assets/ingestion/etsy_ingestion/component.py",
    "EventAutomationComponent": "sensors/event_automation/component.py",
    "EventDataStandardizerComponent": "assets/analytics/event_data_standardizer/component.py",
    "EventHubsMonitorSensorComponent": "sensors/eventhubs_monitor/component.py",
    "EventHubsObservationSensorComponent": "observations/eventhubs_observation_sensor/component.py",
    "EventHubsToDatabaseAssetComponent": "assets/ingestion/eventhubs_to_database_asset/component.py",
    "EventLogToBigQueryJobComponent": "jobs/event_log_to_bigquery_job/component.py",
    "EventLogToDatadogJobComponent": "jobs/event_log_to_datadog_job/component.py",
    "EventLogToS3JobComponent": "jobs/event_log_to_s3_job/component.py",
    "EventLogToSnowflakeJobComponent": "jobs/event_log_to_snowflake_job/component.py",
    "EventLogToSplunkJobComponent": "jobs/event_log_to_splunk_job/component.py",
    "ExpenseReportExtractorComponent": "assets/ai/expense_report_extractor/component.py",
    "ExpensifyIngestionComponent": "assets/ingestion/expensify_ingestion/component.py",
    "ExternalAdlsAsset": "external_assets/external_adls_asset/component.py",
    "ExternalArgoWorkflowAsset": "external_assets/external_argo_workflow/component.py",
    "ExternalAssetCatalogComponent": "external_assets/external_asset_catalog/component.py",
    "ExternalBigQueryTableAsset": "external_assets/external_bigquery_table/component.py",
    "ExternalClickHouseTableComponent": "external_assets/external_clickhouse_table/component.py",
    "ExternalCubeMetricAsset": "external_assets/external_cube_metric/component.py",
    "ExternalDatabricksTableAsset": "external_assets/external_databricks_table/component.py",
    "ExternalDeltaTableAsset": "external_assets/external_delta_table/component.py",
    "ExternalDorisTableAsset": "external_assets/external_doris_table/component.py",
    "ExternalEventHubsAsset": "external_assets/external_eventhubs_asset/component.py",
    "ExternalFlinkJobComponent": "external_assets/external_flink_job/component.py",
    "ExternalGcsAsset": "external_assets/external_gcs_asset/component.py",
    "ExternalHuggingfaceSpaceAsset": "external_assets/external_huggingface_space/component.py",
    "ExternalIcebergTableAsset": "external_assets/external_iceberg_table/component.py",
    "ExternalKafkaAsset": "external_assets/external_kafka_asset/component.py",
    "ExternalKinesisAsset": "external_assets/external_kinesis_asset/component.py",
    "ExternalMqttAsset": "external_assets/external_mqtt_asset/component.py",
    "ExternalNatsAsset": "external_assets/external_nats_asset/component.py",
    "ExternalPreciselyJobAsset": "external_assets/external_precisely_job/component.py",
    "ExternalPubsubAsset": "external_assets/external_pubsub_asset/component.py",
    "ExternalPulsarAsset": "external_assets/external_pulsar_asset/component.py",
    "ExternalRabbitmqAsset": "external_assets/external_rabbitmq_asset/component.py",
    "ExternalRedisStreamAsset": "external_assets/external_redis_stream_asset/component.py",
    "ExternalS3Asset": "external_assets/external_s3_asset/component.py",
    "ExternalServiceBusAsset": "external_assets/external_servicebus_asset/component.py",
    "ExternalSftpPathAsset": "external_assets/external_sftp_path/component.py",
    "ExternalSharePointLibraryAsset": "external_assets/external_sharepoint_library/component.py",
    "ExternalSnowflakeOpenflowFlowAsset": "external_assets/external_snowflake_openflow_flow/component.py",
    "ExternalSnowflakeTableAsset": "external_assets/external_snowflake_table/component.py",
    "ExternalSqlAsset": "external_assets/external_sql_asset/component.py",
    "ExternalSqsAsset": "external_assets/external_sqs_asset/component.py",
    "ExternalStarRocksTableAsset": "external_assets/external_starrocks_table/component.py",
    "ExternalTemporalWorkflowAsset": "external_assets/external_temporal_workflow/component.py",
    "ExternalVercelDeploymentAsset": "external_assets/external_vercel_deployment/component.py",
    "FTPResourceComponent": "resources/ftp_resource/component.py",
    "FabricCapacityAdminJobComponent": "jobs/fabric_capacity_admin_job/component.py",
    "FabricLakehouseIOManagerComponent": "io_managers/fabric_lakehouse_io_manager/component.py",
    "FabricLakehouseResource": "resources/fabric_lakehouse_resource/component.py",
    "FabricLakehouseResourceComponent": "resources/fabric_lakehouse_resource/component.py",
    "FabricPipelineTriggerJobComponent": "jobs/fabric_pipeline_trigger_job/component.py",
    "FabricWorkspaceComponent": "integrations/fabric_workspace/component.py",
    "FabricWorkspaceResource": "resources/fabric_workspace_resource/component.py",
    "FabricWorkspaceResourceComponent": "resources/fabric_workspace_resource/component.py",
    "FaceDetectorComponent": "assets/ai/face_detector/component.py",
    "FacebookAdsIngestionComponent": "assets/ingestion/facebook_ads_ingestion/component.py",
    "FacebookAdsResource": "resources/facebook_ads_resource/component.py",
    "FacebookAdsResourceComponent": "resources/facebook_ads_resource/component.py",
    "FailedRunAgentSensorComponent": "sensors/failed_run_agent_sensor/component.py",
    "FeastAssetComponent": "assets/analytics/feast_asset/component.py",
    "FeatureScalerComponent": "assets/transforms/feature_scaler/component.py",
    "FhirResourceNormalizerComponent": "assets/transforms/fhir_resource_normalizer/component.py",
    "FieldEncryptionComponent": "transforms/field_encryption/component.py",
    "FieldMapperComponent": "assets/transforms/field_mapper/component.py",
    "FieldMergerComponent": "assets/transforms/field_merger/component.py",
    "FigmentResourceComponent": "resources/figment_resource/component.py",
    "FigmentStakingRewardsIngestionComponent": "assets/ingestion/figment_staking_rewards_ingestion/component.py",
    "FileIngestionComponent": "assets/ingestion/file_ingestion/component.py",
    "FileListerComponent": "assets/source/file_lister/component.py",
    "FileTransformerComponent": "assets/transforms/file_transformer/component.py",
    "FilesystemMonitorSensorComponent": "sensors/filesystem_monitor/component.py",
    "FilterComponent": "assets/transforms/filter/component.py",
    "FinancialTableExtractorComponent": "assets/ai/financial_table_extractor/component.py",
    "FindReplace": "assets/transforms/find_replace/component.py",
    "FirebaseFcmSendComponent": "assets/reverse_etl/firebase_fcm_send/component.py",
    "FirebaseResource": "resources/firebase_resource/component.py",
    "FirebaseResourceComponent": "resources/firebase_resource/component.py",
    "FirebaseStorageMonitorComponent": "sensors/firebase_storage_monitor/component.py",
    "FirecrawlIngestionComponent": "assets/ingestion/firecrawl_ingestion/component.py",
    "FirestoreCollectionIngestionComponent": "assets/ingestion/firestore_collection_ingestion/component.py",
    "FirestoreReaderAssetComponent": "assets/source/firestore_reader_asset/component.py",
    "FirestoreReaderComponent": "assets/sources/firestore_reader/component.py",
    "FirestoreResource": "resources/firestore_resource/component.py",
    "FirestoreResourceComponent": "resources/firestore_resource/component.py",
    "FirestoreWriterAssetComponent": "assets/sinks/firestore_writer_asset/component.py",
    "FirestoreWriterComponent": "assets/sinks/firestore_writer/component.py",
    "FivetranAssetsComponent": "integrations/fivetran_assets/component.py",
    "FivetranResourceComponent": "resources/fivetran_resource/component.py",
    "FivetranSyncSensorComponent": "sensors/fivetran_sync_sensor/component.py",
    "FivetranSyncTriggerJobComponent": "jobs/fivetran_sync_trigger_job/component.py",
    "FivetranUsageObservationSensorComponent": "observations/fivetran_usage_observation_sensor/component.py",
    "FixMessageParserComponent": "assets/transforms/fix_message_parser/component.py",
    "FlagsmithIngestionComponent": "assets/ingestion/flagsmith_ingestion/component.py",
    "FlinkJobRunAssetComponent": "assets/infrastructure/flink_job_run_asset/component.py",
    "FootnoteReferenceLinkerComponent": "assets/ai/footnote_reference_linker/component.py",
    "ForgejoDocumentsComponent": "assets/ingestion/forgejo_documents/component.py",
    "FormulaComponent": "assets/transforms/formula/component.py",
    "FreshdeskContactUpsertComponent": "assets/reverse_etl/freshdesk_contact_upsert/component.py",
    "FreshdeskIngestionComponent": "assets/ingestion/freshdesk_ingestion/component.py",
    "FreshdeskResource": "resources/freshdesk_resource/component.py",
    "FreshdeskResourceComponent": "resources/freshdesk_resource/component.py",
    "FreshnessCheckComponent": "asset_checks/freshness_check/component.py",
    "FreshsalesIngestionComponent": "assets/ingestion/freshsales_ingestion/component.py",
    "FreshserviceIngestionComponent": "assets/ingestion/freshservice_ingestion/component.py",
    "FreshserviceResourceComponent": "resources/freshservice_resource/component.py",
    "FreshserviceTicketUpsertComponent": "assets/reverse_etl/freshservice_ticket_upsert/component.py",
    "FrontIngestionComponent": "assets/ingestion/front_ingestion/component.py",
    "FronteggIngestionComponent": "assets/ingestion/frontegg_ingestion/component.py",
    "FullstoryIngestionComponent": "assets/ingestion/fullstory_ingestion/component.py",
    "FunnelAnalysisComponent": "assets/analytics/funnel_analysis/component.py",
    "FuzzyMatch": "assets/transforms/fuzzy_match/component.py",
    "GCSMonitorSensorComponent": "sensors/gcs_monitor/component.py",
    "GCSParquetIOManagerComponent": "io_managers/gcs_parquet_io_manager/component.py",
    "GCSResourceComponent": "resources/gcs_resource/component.py",
    "GCSToDatabaseAssetComponent": "assets/ingestion/gcs_to_database_asset/component.py",
    "GainsightCompanyIngestionComponent": "assets/ingestion/gainsight_ingestion/component.py",
    "GainsightResourceComponent": "resources/gainsight_resource/component.py",
    "GammaRegressionComponent": "assets/analytics/gamma_regression/component.py",
    "GcpAuditLogIngestionComponent": "ingestion/gcp_audit_log_ingestion/component.py",
    "GcpDeploymentManagerAssetComponent": "assets/infrastructure/gcp_deployment_manager_asset/component.py",
    "GcsBucketResourceComponent": "resources/gcs_bucket_resource/component.py",
    "GcsCleanupJobComponent": "jobs/gcs_cleanup_job/component.py",
    "GcsCopyAssetComponent": "assets/infrastructure/gcs_copy_asset/component.py",
    "GcsIngestionComponent": "assets/ingestion/gcs_ingestion/component.py",
    "GcsObjectResourceComponent": "resources/gcs_object_resource/component.py",
    "GcsObservationSensorComponent": "observations/gcs_observation_sensor/component.py",
    "GeminiAgentComponent": "assets/ai/gemini_agent/component.py",
    "GeminiImageGenerationComponent": "assets/ai/gemini_image_generation/component.py",
    "GeminiLLMComponent": "assets/ai/gemini_llm/component.py",
    "GeminiResourceComponent": "resources/gemini_resource/component.py",
    "GenerateRowsComponent": "assets/transforms/generate_rows/component.py",
    "GeoBufferComponent": "assets/transforms/geo_buffer/component.py",
    "GeoIpDatabaseUpdaterComponent": "assets/analytics/geoip_database_updater/component.py",
    "GeoIpLookupComponent": "assets/analytics/geoip_lookup/component.py",
    "GeoOverlayComponent": "assets/transforms/geo_overlay/component.py",
    "GeoSimplifyComponent": "assets/transforms/geo_simplify/component.py",
    "GeocoderComponent": "assets/analytics/geocoder/component.py",
    "GitHubIngestionComponent": "assets/ingestion/github_ingestion/component.py",
    "GitHubIssueUpsertComponent": "assets/reverse_etl/github_issue_upsert/component.py",
    "GitHubResource": "resources/github_resource/component.py",
    "GithubAuditLogIngestionComponent": "ingestion/github_audit_log_ingestion/component.py",
    "GithubDocumentsComponent": "assets/ingestion/github_documents/component.py",
    "GithubEventSensorComponent": "sensors/github_event_sensor/component.py",
    "GithubPrToolsComponent": "assets/ai/github_pr_tools/component.py",
    "GithubPullRequestAgentSensorComponent": "sensors/github_pull_request_agent_sensor/component.py",
    "GithubResourceComponent": "resources/github_resource/component.py",
    "GitlabDocumentsComponent": "assets/ingestion/gitlab_documents/component.py",
    "GitlabEventSensorComponent": "sensors/gitlab_event_sensor/component.py",
    "GitlabIngestionComponent": "assets/ingestion/gitlab_ingestion/component.py",
    "GmailDraftCreateComponent": "assets/sinks/gmail_draft_create/component.py",
    "GmailIngestionComponent": "assets/ingestion/gmail_ingestion/component.py",
    "GoAnywhereIntegrationComponent": "integrations/goanywhere_integration/component.py",
    "GongCallSummaryAssetComponent": "assets/ai/gong_call_summary_asset/component.py",
    "GongCallsIngestionComponent": "assets/ingestion/gong_calls_ingestion/component.py",
    "GongClient": "resources/gong_resource/component.py",
    "GongResource": "resources/gong_resource/component.py",
    "GongResourceComponent": "resources/gong_resource/component.py",
    "GoogleAdsCustomerMatchUpsertComponent": "assets/reverse_etl/google_ads_customer_match_upsert/component.py",
    "GoogleAdsIngestionComponent": "assets/ingestion/google_ads_ingestion/component.py",
    "GoogleAdsResourceComponent": "resources/google_ads_resource/component.py",
    "GoogleAnalyticsIngestionComponent": "assets/ingestion/google_analytics_ingestion/component.py",
    "GoogleAnalyticsResource": "resources/google_analytics_resource/component.py",
    "GoogleAnalyticsResourceComponent": "resources/google_analytics_resource/component.py",
    "GoogleBigQueryComponent": "integrations/google_bigquery/component.py",
    "GoogleCalendarIngestionComponent": "assets/ingestion/google_calendar_ingestion/component.py",
    "GoogleCloudFunctionsComponent": "integrations/google_cloud_functions/component.py",
    "GoogleCloudRunJobsComponent": "integrations/google_cloud_run_jobs/component.py",
    "GoogleDataflowComponent": "integrations/google_dataflow/component.py",
    "GoogleDatastreamComponent": "integrations/google_datastream/component.py",
    "GoogleDocsExtractorComponent": "assets/ingestion/google_docs_extractor/component.py",
    "GoogleDriveDocumentsComponent": "assets/ingestion/google_drive_documents/component.py",
    "GoogleDriveIngestionComponent": "assets/ingestion/google_drive_ingestion/component.py",
    "GooglePubSubComponent": "integrations/google_pubsub/component.py",
    "GoogleSheetsIngestionComponent": "assets/ingestion/google_sheets_ingestion/component.py",
    "GoogleSheetsResource": "resources/google_sheets_resource/component.py",
    "GoogleSheetsResourceComponent": "resources/google_sheets_resource/component.py",
    "GoogleSheetsRowUpsertComponent": "assets/reverse_etl/google_sheets_row_upsert/component.py",
    "GoogleVertexAIComponent": "integrations/google_vertex_ai/component.py",
    "GorgiasResourceComponent": "resources/gorgias_resource/component.py",
    "GorgiasTicketsIngestionComponent": "assets/ingestion/gorgias_tickets_ingestion/component.py",
    "GradientBoostingModelComponent": "assets/analytics/gradient_boosting_model/component.py",
    "GrafanaCloudIngestionComponent": "assets/ingestion/grafana_cloud_ingestion/component.py",
    "GranolaIngestionComponent": "assets/ingestion/granola_ingestion/component.py",
    "GraphFirstAssetsComponent": "core/graph_first_assets/component.py",
    "GraphQLIngestionComponent": "assets/ingestion/graphql_ingestion/component.py",
    "GreatExpectationsCheckComponent": "asset_checks/great_expectations_check/component.py",
    "GreenhouseCandidateUpdateComponent": "assets/reverse_etl/greenhouse_candidate_update/component.py",
    "GreenhouseHarvestIngestionComponent": "assets/ingestion/greenhouse_harvest_ingestion/component.py",
    "GreenhouseResourceComponent": "resources/greenhouse_resource/component.py",
    "GroqLLMComponent": "assets/ai/groq_llm/component.py",
    "GroundingCalibrationCheckComponent": "assets/ai/grounding_calibration_check/component.py",
    "GrowthBookIngestionComponent": "assets/ingestion/growthbook_ingestion/component.py",
    "GustoIngestionComponent": "assets/ingestion/gusto_ingestion/component.py",
    "HDFSResourceComponent": "resources/hdfs_resource/component.py",
    "HTTPResource": "resources/http_resource/component.py",
    "HTTPResourceComponent": "resources/http_resource/component.py",
    "HashComponent": "transforms/hash/component.py",
    "HealthThresholds": "resources/context_receipt_store/component.py",
    "HeapResourceComponent": "resources/heap_resource/component.py",
    "HeapUserPropertySyncComponent": "assets/reverse_etl/heap_user_property_sync/component.py",
    "HelmDeployComponent": "assets/infrastructure/helm_deploy/component.py",
    "HelpScoutConversationUpsertComponent": "assets/reverse_etl/help_scout_conversation_upsert/component.py",
    "HelpScoutIngestionComponent": "assets/ingestion/help_scout_ingestion/component.py",
    "HelpScoutResourceComponent": "resources/help_scout_resource/component.py",
    "HexProjectAssetsComponent": "integrations/hex_project_assets/component.py",
    "HexWorkspaceComponent": "integrations/hex_workspace/component.py",
    "Hl7V2ParserComponent": "assets/transforms/hl7_v2_parser/component.py",
    "HoneycombIngestionComponent": "assets/ingestion/honeycomb_ingestion/component.py",
    "HooksAssetComponent": "assets/infrastructure/hooks_asset/component.py",
    "HostedMcpServerComponent": "assets/ai/hosted_mcp_server/component.py",
    "HotjarIngestionComponent": "assets/ingestion/hotjar_ingestion/component.py",
    "HrisNormalizerComponent": "assets/transforms/hris_normalizer/component.py",
    "HtmlParserComponent": "assets/transforms/html_parser/component.py",
    "HttpAuthResource": "integrations/http_external_asset/component.py",
    "HttpExternalAssetComponent": "integrations/http_external_asset/component.py",
    "HttpPollSensorComponent": "sensors/http_poll_sensor/component.py",
    "HttpWebhookJobComponent": "jobs/http_webhook_job/component.py",
    "HubSpotIngestionComponent": "assets/ingestion/hubspot_ingestion/component.py",
    "HubSpotObjectUpsertComponent": "assets/reverse_etl/hubspot_object_upsert/component.py",
    "HubSpotResource": "resources/hubspot_resource/component.py",
    "HubSpotResourceComponent": "resources/hubspot_resource/component.py",
    "HuggingfaceChatCompletionComponent": "assets/ai/huggingface_chat_completion/component.py",
    "HuggingfaceDatasetAssetComponent": "assets/ai/huggingface_dataset_asset/component.py",
    "HuggingfaceInferenceEndpointComponent": "assets/ai/huggingface_inference_endpoint/component.py",
    "HuggingfaceModelAssetComponent": "assets/ai/huggingface_model_asset/component.py",
    "HuggingfacePipelineComponent": "assets/ai/huggingface_pipeline/component.py",
    "HuggingfaceSpaceStatusSensorComponent": "sensors/huggingface_space_status_sensor/component.py",
    "HuggingfaceTextToImageComponent": "assets/ai/huggingface_text_to_image/component.py",
    "HumanApprovalGateComponent": "assets/ai/human_approval_gate/component.py",
    "HvrHubResource": "integrations/hvr_hub_workspace/component.py",
    "HvrHubWorkspaceComponent": "integrations/hvr_hub_workspace/component.py",
    "HybridKnowledgeSearchQueryComponent": "assets/ai/hybrid_knowledge_search_query/component.py",
    "HybridKnowledgeSearchServerComponent": "assets/ai/hybrid_knowledge_search_server/component.py",
    "IWSIntegrationComponent": "integrations/iws_integration/component.py",
    "IbmMqResourceComponent": "resources/ibmmq_resource/component.py",
    "IcebergCatalogResourceComponent": "resources/iceberg_catalog_resource/component.py",
    "IcebergIOManagerComponent": "io_managers/iceberg_io_manager/component.py",
    "IcebergIngestionComponent": "assets/ingestion/iceberg_ingestion/component.py",
    "IcebergMaintenanceJobComponent": "jobs/iceberg_maintenance_job/component.py",
    "ImageCaptionerComponent": "assets/ai/image_captioner/component.py",
    "ImageClassifierComponent": "assets/ai/image_classifier/component.py",
    "ImageExifExtractorComponent": "assets/transforms/image_exif_extractor/component.py",
    "ImageLlmExtractorComponent": "assets/ai/image_llm_extractor/component.py",
    "ImageMetadataExtractorComponent": "assets/ai/image_metadata_extractor/component.py",
    "ImageObjectDetectorComponent": "assets/ai/image_object_detector/component.py",
    "ImageSimilarityScorerComponent": "assets/ai/image_similarity_scorer/component.py",
    "ImageTransformAssetComponent": "assets/transforms/image_transform_asset/component.py",
    "ImapInboxSourceComponent": "assets/ingestion/imap_inbox_source/component.py",
    "ImputationComponent": "assets/transforms/imputation/component.py",
    "InferenceCostReportComponent": "assets/ai/inference_cost_report/component.py",
    "InferenceProviderABTestComponent": "assets/ai/inference_provider_ab_test/component.py",
    "InfluxDBResource": "resources/influxdb_resource/component.py",
    "InfluxDBResourceComponent": "resources/influxdb_resource/component.py",
    "InformaticaPowerCenterWorkspaceComponent": "integrations/informatica_powercenter_workspace/component.py",
    "InformaticaWorkspaceComponent": "integrations/informatica_workspace/component.py",
    "InlineDataframeComponent": "assets/sources/inline_dataframe/component.py",
    "InsightlyIngestionComponent": "assets/ingestion/insightly_ingestion/component.py",
    "InsightlyRecordUpsertComponent": "assets/reverse_etl/insightly_record_upsert/component.py",
    "InsightlyResourceComponent": "resources/insightly_resource/component.py",
    "InsightsCustomMetricsSyncComponent": "assets/ai/insights_custom_metrics_sync/component.py",
    "InstructorExtractorComponent": "assets/ai/instructor_extractor/component.py",
    "InsuranceClaimExtractorComponent": "assets/ai/insurance_claim_extractor/component.py",
    "IntercomContactUpsertComponent": "assets/reverse_etl/intercom_contact_upsert/component.py",
    "IntercomIngestionComponent": "assets/ingestion/intercom_ingestion/component.py",
    "IntercomResource": "resources/intercom_resource/component.py",
    "IntercomResourceComponent": "resources/intercom_resource/component.py",
    "IntervalScheduleComponent": "schedules/interval_schedule/component.py",
    "InvoiceExtractorComponent": "assets/ai/invoice_extractor/component.py",
    "Iso20022PaymentParserComponent": "assets/transforms/iso20022_payment_parser/component.py",
    "IterableResource": "resources/iterable_resource/component.py",
    "IterableResourceComponent": "resources/iterable_resource/component.py",
    "IterableSinkComponent": "assets/reverse_etl/iterable_sink/component.py",
    "IterativeSupervisorAgentComponent": "assets/ai/iterative_supervisor_agent/component.py",
    "JAMSIntegrationComponent": "integrations/jams_integration/component.py",
    "JDEOrchestrationOutputIngestionComponent": "assets/ingestion/jde_orchestration_output_ingestion/component.py",
    "JDEOrchestrationStatusSensorComponent": "sensors/jde_orchestration_status_sensor/component.py",
    "JDEOrchestrationTriggerJobComponent": "jobs/jde_orchestration_trigger_job/component.py",
    "JDEOrchestratorResource": "resources/jde_orchestrator_resource/component.py",
    "JDEOrchestratorResourceComponent": "resources/jde_orchestrator_resource/component.py",
    "JDEOrchestratorWorkspaceComponent": "integrations/jde_orchestrator_workspace/component.py",
    "JenkinsIntegrationComponent": "integrations/jenkins_integration/component.py",
    "JinaReaderIngestionComponent": "assets/ingestion/jina_reader_ingestion/component.py",
    "JiraIngestionComponent": "assets/ingestion/jira_ingestion/component.py",
    "JiraIssueSensorComponent": "sensors/jira_issue_sensor/component.py",
    "JiraIssueUpsertComponent": "assets/reverse_etl/jira_issue_upsert/component.py",
    "JiraResource": "resources/jira_resource/component.py",
    "JiraResourceComponent": "resources/jira_resource/component.py",
    "JiraServiceManagementIngestionComponent": "assets/ingestion/jira_service_management_ingestion/component.py",
    "JiraServiceManagementRequestUpsertComponent": "assets/reverse_etl/jira_service_management_request_upsert/component.py",
    "JiraServiceManagementResourceComponent": "resources/jira_service_management_resource/component.py",
    "JobPostingExtractorComponent": "assets/ai/job_posting_extractor/component.py",
    "JsonFlattenComponent": "assets/transforms/json_flatten/component.py",
    "JsonPathExtractorComponent": "assets/transforms/json_path_extractor/component.py",
    "JupyterNotebookAssetComponent": "assets/analytics/jupyter_notebook_asset/component.py",
    "JupyterNotebookComponent": "assets/transforms/jupyter_notebook/component.py",
    "K8sJobAssetComponent": "assets/infrastructure/k8s_job_asset/component.py",
    "KCentroidsDiagnosticsComponent": "assets/analytics/k_centroids_diagnostics/component.py",
    "KMeansClusteringComponent": "assets/analytics/k_means_clustering/component.py",
    "KafkaMonitorSensorComponent": "sensors/kafka_monitor/component.py",
    "KafkaObservationSensorComponent": "observations/kafka_observation_sensor/component.py",
    "KafkaResource": "resources/kafka_resource/component.py",
    "KafkaResourceComponent": "resources/kafka_resource/component.py",
    "KafkaToDatabaseAssetComponent": "assets/ingestion/kafka_to_database_asset/component.py",
    "KeyVaultResource": "resources/key_vault_resource/component.py",
    "KeyVaultResourceComponent": "resources/key_vault_resource/component.py",
    "KeywordExtractorComponent": "assets/ai/keyword_extractor/component.py",
    "KinesisMonitorSensorComponent": "sensors/kinesis_monitor/component.py",
    "KinesisObservationSensorComponent": "observations/kinesis_observation_sensor/component.py",
    "KinesisToDatabaseAssetComponent": "assets/ingestion/kinesis_to_database_asset/component.py",
    "KlaviyoIngestionComponent": "assets/ingestion/klaviyo_ingestion/component.py",
    "KlaviyoProfileUpsertComponent": "assets/reverse_etl/klaviyo_profile_upsert/component.py",
    "KlaviyoResource": "resources/klaviyo_resource/component.py",
    "KlaviyoResourceComponent": "resources/klaviyo_resource/component.py",
    "KnowledgeBaseEvalComponent": "assets/ai/knowledge_base_eval/component.py",
    "KnowledgeGraphBuilderComponent": "assets/ai/knowledge_graph_builder/component.py",
    "KnowledgeGraphSearchQueryComponent": "assets/ai/knowledge_graph_search_query/component.py",
    "KnowledgeGraphSearchServerComponent": "assets/ai/knowledge_graph_search_server/component.py",
    "KnowledgeSearchServerComponent": "assets/ai/knowledge_search_server/component.py",
    "KustomerConversationsIngestionComponent": "assets/ingestion/kustomer_conversations_ingestion/component.py",
    "KustomerResourceComponent": "resources/kustomer_resource/component.py",
    "LLMChainExecutorComponent": "assets/ai/llm_chain_executor/component.py",
    "LLMEvaluatorComponent": "assets/ai/llm_evaluator/component.py",
    "LLMOutputParserComponent": "assets/ai/llm_output_parser/component.py",
    "LLMPromptExecutorComponent": "assets/ai/llm_prompt_executor/component.py",
    "LTVPredictionComponent": "assets/analytics/ltv_prediction/component.py",
    "LabelEncoderComponent": "assets/transforms/label_encoder/component.py",
    "LakeFSAssetComponent": "assets/analytics/lakefs_asset/component.py",
    "LakeFSIOManagerComponent": "io_managers/lakefs_io_manager/component.py",
    "LambdaInvokeAssetComponent": "assets/infrastructure/lambda_invoke_asset/component.py",
    "LambdaResourceComponent": "resources/lambda_resource/component.py",
    "LanceIOManagerComponent": "io_managers/lance_io_manager/component.py",
    "LangChainChainAssetComponent": "assets/ai/langchain_chain_asset/component.py",
    "LangGraphAgentComponent": "assets/ai/langgraph_agent/component.py",
    "LanguageDetectorComponent": "assets/ai/language_detector/component.py",
    "LatticeIngestionComponent": "assets/ingestion/lattice_ingestion/component.py",
    "LaunchDarklyIngestionComponent": "assets/ingestion/launchdarkly_ingestion/component.py",
    "LaunchDarklyResourceComponent": "resources/launchdarkly_resource/component.py",
    "LaunchDarklySegmentUpdateComponent": "assets/reverse_etl/launchdarkly_segment_update/component.py",
    "LeadScoringComponent": "assets/analytics/lead_scoring/component.py",
    "LegalDocumentExtractorComponent": "assets/ai/legal_document_extractor/component.py",
    "LeverCandidateUpsertComponent": "assets/reverse_etl/lever_candidate_upsert/component.py",
    "LeverIngestionComponent": "assets/ingestion/lever_ingestion/component.py",
    "LeverResourceComponent": "resources/lever_resource/component.py",
    "LifecycleWapComponent": "assets/infrastructure/lifecycle_wap/component.py",
    "LiftChartComponent": "assets/analytics/lift_chart/component.py",
    "LineageGraphExtractorComponent": "assets/sources/lineage_graph_extractor/component.py",
    "LineageToAlationComponent": "assets/sinks/lineage_to_alation/component.py",
    "LineageToCastordocComponent": "assets/sinks/lineage_to_castordoc/component.py",
    "LineageToCollibraComponent": "assets/sinks/lineage_to_collibra/component.py",
    "LineageToData360Component": "assets/sinks/lineage_to_data360/component.py",
    "LineageToDataHubComponent": "assets/sinks/lineage_to_datahub/component.py",
    "LineageToFileComponent": "assets/sinks/lineage_to_file/component.py",
    "LineageToOpenMetadataComponent": "assets/sinks/lineage_to_openmetadata/component.py",
    "LineageToPurviewComponent": "assets/sinks/lineage_to_purview/component.py",
    "LineageToWebhookComponent": "assets/sinks/lineage_to_webhook/component.py",
    "LinearIngestionComponent": "assets/ingestion/linear_ingestion/component.py",
    "LinearIssueSensorComponent": "sensors/linear_issue_sensor/component.py",
    "LinearIssueUpsertComponent": "assets/reverse_etl/linear_issue_upsert/component.py",
    "LinearRegressionModelComponent": "assets/analytics/linear_regression_model/component.py",
    "LinearResourceComponent": "resources/linear_resource/component.py",
    "LinearTicketToolsComponent": "assets/ai/linear_ticket_tools/component.py",
    "LinkedInAdsIngestionComponent": "assets/ingestion/linkedin_ads_ingestion/component.py",
    "LinkedInAdsResource": "resources/linkedin_ads_resource/component.py",
    "LinkedInAdsResourceComponent": "resources/linkedin_ads_resource/component.py",
    "LinkedInMatchedAudienceUpsertComponent": "assets/reverse_etl/linkedin_matched_audience_upsert/component.py",
    "LiteLLMAgentComponent": "assets/ai/litellm_agent/component.py",
    "LiteLLMInferenceAssetComponent": "assets/ai/litellm_inference_asset/component.py",
    "LiteLLMResource": "assets/ai/litellm_inference_asset/component.py",
    "LitellmAudioTranscriptionComponent": "assets/ai/litellm_audio_transcription/component.py",
    "LitellmBatchCompletionComponent": "assets/ai/litellm_batch_completion/component.py",
    "LitellmEmbeddingBatchComponent": "assets/ai/litellm_embedding_batch/component.py",
    "LitellmFunctionCallingComponent": "assets/ai/litellm_function_calling/component.py",
    "LitellmImageGenerationComponent": "assets/ai/litellm_image_generation/component.py",
    "LitellmStructuredOutputComponent": "assets/ai/litellm_structured_output/component.py",
    "LitellmTextToSpeechComponent": "assets/ai/litellm_text_to_speech/component.py",
    "LlamaParseDocumentExtractorComponent": "assets/ai/llamaparse_document_extractor/component.py",
    "LlmConfidenceGateComponent": "asset_checks/llm_confidence_gate/component.py",
    "LlmJudgeComponent": "assets/ai/llm_judge/component.py",
    "LlmMultiPathRouterComponent": "assets/ai/llm_multi_path_router/component.py",
    "LocalCsvIOManagerComponent": "io_managers/local_csv_io_manager/component.py",
    "LocalJsonIOManagerComponent": "io_managers/local_json_io_manager/component.py",
    "LocalParquetIOManagerComponent": "io_managers/local_parquet_io_manager/component.py",
    "LogPrintsAssetComponent": "assets/infrastructure/log_prints_asset/component.py",
    "LogRocketIngestionComponent": "assets/ingestion/logrocket_ingestion/component.py",
    "LogisticRegressionModelComponent": "assets/analytics/logistic_regression_model/component.py",
    "LookerAssetsComponent": "integrations/looker_assets/component.py",
    "LookupComponent": "assets/transforms/lookup/component.py",
    "LoopGateAssetComponent": "assets/infrastructure/loop_gate_asset/component.py",
    "MCPServerResourceComponent": "resources/mcp_server_resource/component.py",
    "MCPServerSpec": "assets/ai/anthropic_agent/component.py",
    "MCPToolCallComponent": "assets/sources/mcp_tool_call/component.py",
    "MCPToolPickerComponent": "assets/ai/mcp_tool_picker/component.py",
    "MLPipelineComponent": "assets/analytics/ml_pipeline/component.py",
    "MLflowExperimentSensorComponent": "sensors/mlflow_experiment_sensor/component.py",
    "MLflowModelInferenceComponent": "assets/ai/mlflow_model_inference/component.py",
    "MLflowModelPromotionComponent": "integrations/mlflow_model_promotion/component.py",
    "MLflowModelSensor": "sensors/mlflow_model_sensor/component.py",
    "MLflowModelVersionCheckComponent": "asset_checks/mlflow_model_version_check/component.py",
    "MLflowResource": "resources/mlflow_resource/component.py",
    "MLflowResourceComponent": "resources/mlflow_resource/component.py",
    "MLflowWorkspaceComponent": "integrations/mlflow_workspace/component.py",
    "MParticleIngestionComponent": "assets/ingestion/mparticle_ingestion/component.py",
    "MQTTMonitorSensorComponent": "sensors/mqtt_monitor/component.py",
    "MQTTToDatabaseAssetComponent": "assets/ingestion/mqtt_to_database_asset/component.py",
    "MSSQLIOManagerComponent": "io_managers/mssql_io_manager/component.py",
    "MSTeamsMessageSendComponent": "assets/sinks/msteams_message_send/component.py",
    "MSTeamsResourceComponent": "resources/msteams_resource/component.py",
    "MagentoIngestionComponent": "assets/ingestion/magento_ingestion/component.py",
    "MagentoProductUpsertComponent": "assets/reverse_etl/magento_product_upsert/component.py",
    "MagentoResourceComponent": "resources/magento_resource/component.py",
    "MailchimpIngestionComponent": "assets/ingestion/mailchimp_ingestion/component.py",
    "MailchimpMemberUpsertComponent": "assets/reverse_etl/mailchimp_member_upsert/component.py",
    "MailchimpResourceComponent": "resources/mailchimp_resource/component.py",
    "MakeColumnsComponent": "assets/transforms/make_columns/component.py",
    "MakeGridComponent": "assets/analytics/make_grid/component.py",
    "MakeGroupComponent": "assets/transforms/make_group/component.py",
    "MammouthLLMComponent": "assets/ai/mammouth_llm/component.py",
    "ManagedFlinkApplicationAssetComponent": "assets/infrastructure/managed_flink_application_asset/component.py",
    "MapValuesComponent": "transforms/map_values/component.py",
    "MarkdownStripperComponent": "assets/transforms/markdown_stripper/component.py",
    "MarketBasketRulesComponent": "assets/analytics/market_basket_rules/component.py",
    "MarketingDataStandardizerComponent": "assets/analytics/marketing_data_standardizer/component.py",
    "MarketoLeadUpsertComponent": "assets/reverse_etl/marketo_lead_upsert/component.py",
    "MarketoResource": "resources/marketo_resource/component.py",
    "MarketoResourceComponent": "resources/marketo_resource/component.py",
    "MatillionJobSensorComponent": "sensors/matillion_job_sensor/component.py",
    "MatillionResource": "assets/infrastructure/matillion_run_asset/component.py",
    "MatillionRunAssetComponent": "assets/infrastructure/matillion_run_asset/component.py",
    "MatomoIngestionComponent": "assets/ingestion/matomo_ingestion/component.py",
    "McpTokenRefresherComponent": "assets/ai/mcp_token_refresher/component.py",
    "MedicalRecordExtractorComponent": "assets/ai/medical_record_extractor/component.py",
    "MeltanoSyncTriggerJobComponent": "jobs/meltano_sync_trigger_job/component.py",
    "MemcachedCacheFlushJobComponent": "jobs/memcached_cache_flush_job/component.py",
    "MemcachedResource": "resources/memcached_resource/component.py",
    "MemcachedResourceComponent": "resources/memcached_resource/component.py",
    "MetaCustomAudienceUpsertComponent": "assets/reverse_etl/meta_custom_audience_upsert/component.py",
    "MetabaseIngestionComponent": "assets/ingestion/metabase_ingestion/component.py",
    "MetronomeInvoicesIngestionComponent": "assets/ingestion/metronome_invoices_ingestion/component.py",
    "MetronomeResourceComponent": "resources/metronome_resource/component.py",
    "MetronomeUsageEventSendComponent": "assets/reverse_etl/metronome_usage_event_send/component.py",
    "MicrosoftAdvertisingIngestionComponent": "assets/ingestion/microsoft_advertising_ingestion/component.py",
    "MinIOIOManagerComponent": "io_managers/minio_io_manager/component.py",
    "MinIOResource": "resources/minio_resource/component.py",
    "MinIOResourceComponent": "resources/minio_resource/component.py",
    "MirthConnectWorkspaceComponent": "integrations/mirth_connect_workspace/component.py",
    "MistralLLMComponent": "assets/ai/mistral_llm/component.py",
    "MistralOcrComponent": "assets/ai/mistral_ocr/component.py",
    "MixpanelEventTrackComponent": "assets/reverse_etl/mixpanel_event_track/component.py",
    "MixpanelResource": "resources/mixpanel_resource/component.py",
    "MixpanelResourceComponent": "resources/mixpanel_resource/component.py",
    "ModalAssetComponent": "assets/infrastructure/modal_asset/component.py",
    "ModalPipesAssetComponent": "assets/infrastructure/modal_pipes_asset/component.py",
    "ModelCoefficientsComponent": "assets/analytics/model_coefficients/component.py",
    "ModelComparisonComponent": "assets/analytics/model_comparison/component.py",
    "ModelProviderComponent": "assets/ai/model_provider/component.py",
    "ModelScoreComponent": "assets/analytics/model_score/component.py",
    "ModerationScorerComponent": "assets/ai/moderation_scorer/component.py",
    "MondayBoardItemsIngestionComponent": "assets/ingestion/monday_board_items_ingestion/component.py",
    "MondayIngestionComponent": "assets/ingestion/monday_ingestion/component.py",
    "MondayResourceComponent": "resources/monday_resource/component.py",
    "MongoDBIOManagerComponent": "io_managers/mongodb_io_manager/component.py",
    "MongoDBIngestionComponent": "assets/ingestion/mongodb_ingestion/component.py",
    "MongoDBResource": "resources/mongodb_resource/component.py",
    "MongoDBResourceComponent": "resources/mongodb_resource/component.py",
    "MongodbReaderComponent": "assets/sources/mongodb_reader/component.py",
    "MongodbWriterComponent": "assets/sinks/mongodb_writer/component.py",
    "MonteCarloCheckComponent": "asset_checks/monte_carlo_check/component.py",
    "MotherDuckIOManagerComponent": "io_managers/motherduck_io_manager/component.py",
    "MqttObservationSensorComponent": "observations/mqtt_observation_sensor/component.py",
    "MssqlResource": "resources/mssql_resource/component.py",
    "MssqlResourceComponent": "resources/mssql_resource/component.py",
    "MultiApproverGateComponent": "assets/ai/multi_approver_gate/component.py",
    "MultiFieldBinningComponent": "assets/transforms/multi_field_binning/component.py",
    "MultiFieldFormulaComponent": "assets/transforms/multi_field_formula/component.py",
    "MultiRowFormulaComponent": "assets/transforms/multi_row_formula/component.py",
    "MultiTouchAttributionComponent": "assets/analytics/multi_touch_attribution/component.py",
    "MultidimensionalScalingComponent": "assets/analytics/multidimensional_scaling/component.py",
    "MySQLCDCMonitorSensorComponent": "sensors/mysql_cdc_monitor/component.py",
    "MySQLIOManagerComponent": "io_managers/mysql_io_manager/component.py",
    "MySQLResource": "resources/mysql_resource/component.py",
    "MySQLResourceComponent": "resources/mysql_resource/component.py",
    "N8nResourceComponent": "resources/n8n_resource/component.py",
    "NATSMonitorSensorComponent": "sensors/nats_monitor/component.py",
    "NATSToDatabaseAssetComponent": "assets/ingestion/nats_to_database_asset/component.py",
    "NaiveBayesModelComponent": "assets/analytics/naive_bayes_model/component.py",
    "NatsObservationSensorComponent": "observations/nats_observation_sensor/component.py",
    "NavanIngestionComponent": "assets/ingestion/navan_ingestion/component.py",
    "NearestNeighborsComponent": "assets/analytics/nearest_neighbors/component.py",
    "Neo4jReaderComponent": "assets/sources/neo4j_reader/component.py",
    "Neo4jResource": "resources/neo4j_resource/component.py",
    "Neo4jResourceComponent": "resources/neo4j_resource/component.py",
    "Neo4jWriterComponent": "assets/sinks/neo4j_writer/component.py",
    "NestedFieldExtractorComponent": "assets/transforms/nested_field_extractor/component.py",
    "NetSuiteIngestionComponent": "assets/ingestion/netsuite_ingestion/component.py",
    "NetSuiteRecordUpsertComponent": "assets/reverse_etl/netsuite_record_upsert/component.py",
    "NetSuiteResourceComponent": "resources/netsuite_resource/component.py",
    "NetlifyIngestionComponent": "assets/ingestion/netlify_ingestion/component.py",
    "NeuralNetworkModelComponent": "assets/analytics/neural_network_model/component.py",
    "NewRelicNrqlQueryComponent": "assets/sources/newrelic_nrql_query/component.py",
    "NewRelicResource": "resources/newrelic_resource/component.py",
    "NewRelicResourceComponent": "resources/newrelic_resource/component.py",
    "NiFiResourceComponent": "resources/nifi_resource/component.py",
    "NotionBriefPageComponent": "assets/reverse_etl/notion_brief_page/component.py",
    "NotionDatabaseSensorComponent": "sensors/notion_database_sensor/component.py",
    "NotionDatabaseUpsertComponent": "assets/reverse_etl/notion_database_upsert/component.py",
    "NotionDocumentsComponent": "assets/ingestion/notion_documents/component.py",
    "NotionIngestionComponent": "assets/ingestion/notion_ingestion/component.py",
    "NotionMcpDocumentsComponent": "assets/ingestion/notion_mcp_documents/component.py",
    "NotionMcpServerComponent": "assets/ai/notion_mcp_server/component.py",
    "NotionPageSyncComponent": "assets/reverse_etl/notion_page_sync/component.py",
    "NotionResource": "resources/notion_resource/component.py",
    "NotionResourceComponent": "resources/notion_resource/component.py",
    "O365AuditLogIngestionComponent": "ingestion/o365_audit_log_ingestion/component.py",
    "OAuthRestIngestionComponent": "assets/ingestion/oauth_rest_ingestion/component.py",
    "OAuthTokenResourceComponent": "resources/oauth_token_resource/component.py",
    "ODataCheckComponent": "asset_checks/odata_check/component.py",
    "ODataIngestionComponent": "assets/ingestion/odata_ingestion/component.py",
    "ODataResourceComponent": "resources/odata_resource/component.py",
    "ObservabilityHeartbeatJobComponent": "jobs/observability_heartbeat_job/component.py",
    "OcrExtractorComponent": "assets/ai/ocr_extractor/component.py",
    "OcsfNormalizerComponent": "transforms/ocsf_normalizer/component.py",
    "OcsfValidatorComponent": "asset_checks/ocsf_validator/component.py",
    "OktaManagementIngestionComponent": "assets/ingestion/okta_management_ingestion/component.py",
    "OktaResourceComponent": "resources/okta_resource/component.py",
    "OktaSystemLogIngestionComponent": "ingestion/okta_system_log_ingestion/component.py",
    "OktaUserUpsertComponent": "assets/reverse_etl/okta_user_upsert/component.py",
    "OllamaInferenceAssetComponent": "assets/ai/ollama_inference_asset/component.py",
    "OllamaResource": "assets/ai/ollama_inference_asset/component.py",
    "OmniIngestionComponent": "assets/ingestion/omni_ingestion/component.py",
    "OneDriveIngestionComponent": "assets/ingestion/onedrive_ingestion/component.py",
    "OneHotEncodingComponent": "assets/transforms/one_hot_encoding/component.py",
    "OneSignalPushSendComponent": "assets/reverse_etl/onesignal_push_send/component.py",
    "OneSignalResourceComponent": "resources/onesignal_resource/component.py",
    "OpConIntegrationComponent": "integrations/opcon_integration/component.py",
    "OpenAIAgentComponent": "assets/ai/openai_agent/component.py",
    "OpenAILLMComponent": "assets/ai/openai_llm/component.py",
    "OpenAIResourceComponent": "resources/openai_resource/component.py",
    "OpenAPIIngestionComponent": "assets/ingestion/openapi_ingestion/component.py",
    "OpenApiToolServerComponent": "assets/ai/openapi_tool_server/component.py",
    "OpenLineageExportJobComponent": "jobs/openlineage_export_job/component.py",
    "OpenMetadataExportJobComponent": "jobs/openmetadata_export_job/component.py",
    "OpenRouterLLMComponent": "assets/ai/openrouter_llm/component.py",
    "OpenSearchIndexUpsertComponent": "assets/reverse_etl/opensearch_index_upsert/component.py",
    "OpenSearchResourceComponent": "resources/opensearch_resource/component.py",
    "OpenaiLlmBatchComponent": "assets/ai/openai_llm_batch/component.py",
    "OpenaiUsageIngestionComponent": "assets/ingestion/openai_usage_ingestion/component.py",
    "OpenlineageEmitterComponent": "asset_checks/openlineage_emitter/component.py",
    "OpsgenieIngestionComponent": "assets/ingestion/opsgenie_ingestion/component.py",
    "OptimizationComponent": "assets/analytics/optimization/component.py",
    "OptimizelyIngestionComponent": "assets/ingestion/optimizely_ingestion/component.py",
    "OracleCDCMonitorSensorComponent": "sensors/oracle_cdc_monitor/component.py",
    "OracleResource": "resources/oracle_resource/component.py",
    "OracleResourceComponent": "resources/oracle_resource/component.py",
    "OrbIngestionComponent": "assets/ingestion/orb_ingestion/component.py",
    "OutlierClipperComponent": "assets/transforms/outlier_clipper/component.py",
    "OutreachProspectsIngestionComponent": "assets/ingestion/outreach_prospects_ingestion/component.py",
    "OutreachResourceComponent": "resources/outreach_resource/component.py",
    "OversampleFieldComponent": "assets/analytics/oversample_field/component.py",
    "PaddleIngestionComponent": "assets/ingestion/paddle_ingestion/component.py",
    "PagerDutyIncidentSensorComponent": "sensors/pagerduty_incident_sensor/component.py",
    "PagerDutyIncidentUpsertComponent": "assets/reverse_etl/pagerduty_incident_upsert/component.py",
    "PagerDutyIngestionComponent": "assets/ingestion/pagerduty_events_ingestion/component.py",
    "PagerDutyResource": "resources/pagerduty_resource/component.py",
    "PagerDutyResourceComponent": "resources/pagerduty_resource/component.py",
    "PagerdutyHeartbeatJobComponent": "jobs/pagerduty_heartbeat_job/component.py",
    "PandaDocDocumentCreateComponent": "assets/reverse_etl/pandadoc_document_create/component.py",
    "PandaDocIngestionComponent": "assets/ingestion/pandadoc_ingestion/component.py",
    "PandaDocResourceComponent": "resources/pandadoc_resource/component.py",
    "PandasDataframeCheckComponent": "asset_checks/pandas_dataframe_check/component.py",
    "PandasPipelineComponent": "assets/transforms/pandas_pipeline/component.py",
    "PanderaAssetCheckComponent": "asset_checks/pandera_asset_check/component.py",
    "PapertrailResourceComponent": "resources/papertrail_resource/component.py",
    "ParametricDataGeneratorComponent": "assets/source/parametric_data_generator/component.py",
    "PardotIngestionComponent": "assets/ingestion/pardot_ingestion/component.py",
    "PartOfSpeechTaggerComponent": "assets/ai/part_of_speech_tagger/component.py",
    "PartitionLockAssetComponent": "assets/infrastructure/partition_lock_asset/component.py",
    "PartitionWindowSensorComponent": "sensors/partition_window_sensor/component.py",
    "PartitionedAssetLauncherJobComponent": "jobs/partitioned_asset_launcher_job/component.py",
    "PayPalIngestionComponent": "assets/ingestion/paypal_ingestion/component.py",
    "PaylocityIngestionComponent": "assets/ingestion/paylocity_ingestion/component.py",
    "PayscaleCompensationEnrichmentComponent": "assets/analytics/payscale_compensation_enrichment/component.py",
    "PayscaleResourceComponent": "resources/payscale_resource/component.py",
    "PcaComponent": "assets/analytics/pca/component.py",
    "PctChangeComponent": "assets/transforms/pct_change/component.py",
    "PdfReportComponent": "assets/sinks/pdf_report/component.py",
    "PdfTextExtractorComponent": "assets/transforms/pdf_text_extractor/component.py",
    "PearsonCorrelationComponent": "assets/analytics/pearson_correlation/component.py",
    "PendoIngestionComponent": "assets/ingestion/pendo_ingestion/component.py",
    "PerFileProcessorJobComponent": "jobs/per_file_processor_job/component.py",
    "PerPartitionBackfillJobComponent": "jobs/per_partition_backfill_job/component.py",
    "PerRowHttpFetcherComponent": "assets/transforms/per_row_http_fetcher/component.py",
    "PerplexityLLMComponent": "assets/ai/perplexity_llm/component.py",
    "PersonaIngestionComponent": "assets/ingestion/persona_ingestion/component.py",
    "PersonioIngestionComponent": "assets/ingestion/personio_ingestion/component.py",
    "PersonioResource": "resources/personio_resource/component.py",
    "PersonioResourceComponent": "resources/personio_resource/component.py",
    "PgvectorAssetComponent": "assets/analytics/pgvector_asset/component.py",
    "PgvectorReaderComponent": "assets/sources/pgvector_reader/component.py",
    "PiiDetectorComponent": "assets/ai/pii_detector/component.py",
    "PiiHasherComponent": "assets/transforms/pii_hasher/component.py",
    "PiiRedactorComponent": "assets/ai/pii_redactor/component.py",
    "PineconeAssetComponent": "assets/analytics/pinecone_asset/component.py",
    "PineconeReaderComponent": "assets/sources/pinecone_reader/component.py",
    "PinotResourceComponent": "resources/pinot_resource/component.py",
    "PinotSqlQueryComponent": "assets/sources/pinot_sql_query/component.py",
    "PinterestAdsIngestionComponent": "assets/ingestion/pinterest_ads_ingestion/component.py",
    "PinterestAdsResourceComponent": "resources/pinterest_ads_resource/component.py",
    "PinterestAudienceUpsertComponent": "assets/reverse_etl/pinterest_audience_upsert/component.py",
    "PipedriveIngestionComponent": "assets/ingestion/pipedrive_ingestion/component.py",
    "PipedrivePersonUpsertComponent": "assets/reverse_etl/pipedrive_person_upsert/component.py",
    "PipedriveResource": "resources/pipedrive_resource/component.py",
    "PipedriveResourceComponent": "resources/pipedrive_resource/component.py",
    "PipesPythonAssetComponent": "assets/infrastructure/pipes_python_asset/component.py",
    "PivotComponent": "transforms/pivot/component.py",
    "PlaidResource": "resources/plaid_resource/component.py",
    "PlaidResourceComponent": "resources/plaid_resource/component.py",
    "PlannedCatalogAgentComponent": "assets/ai/planned_catalog_agent/component.py",
    "PointInPolygonComponent": "assets/analytics/point_in_polygon/component.py",
    "PointsFromLatLonComponent": "assets/transforms/points_from_latlon/component.py",
    "PolarsIOManagerComponent": "io_managers/polars_io_manager/component.py",
    "PolarsPipelineComponent": "assets/transforms/polars_pipeline/component.py",
    "PolarsReadDatabaseComponent": "assets/sources/polars_read_database/component.py",
    "PolarsScanParquetComponent": "assets/sources/polars_scan_parquet/component.py",
    "PolyBuildComponent": "assets/transforms/poly_build/component.py",
    "PolytomicAssetComponent": "assets/sinks/polytomic_asset/component.py",
    "PostHogEventsIngestionComponent": "assets/ingestion/posthog_events_ingestion/component.py",
    "PostgresBackupJobComponent": "jobs/postgres_backup_job/component.py",
    "PostgresCDCMonitorSensorComponent": "sensors/postgres_cdc_monitor/component.py",
    "PostgresIOManagerComponent": "io_managers/postgres_io_manager/component.py",
    "PostgresResource": "resources/postgres_resource/component.py",
    "PostgresResourceComponent": "resources/postgres_resource/component.py",
    "PostmanIngestionComponent": "assets/ingestion/postman_ingestion/component.py",
    "PowerAutomateIntegrationComponent": "integrations/power_automate_integration/component.py",
    "PreciselyAddressVerifyComponent": "assets/transforms/precisely_address_verify/component.py",
    "PreciselyConnectJobTriggerComponent": "assets/infrastructure/precisely_connect_job_trigger/component.py",
    "PreciselyDISDQCheckComponent": "asset_checks/precisely_dis_dq_check/component.py",
    "PreciselyJobSensorComponent": "sensors/precisely_job_sensor/component.py",
    "PreciselyResource": "sensors/precisely_job_sensor/component.py",
    "PrecisionMatchComponent": "assets/ai/precision_match/component.py",
    "PrefectBackgroundTaskAssetComponent": "assets/infrastructure/prefect_background_task/component.py",
    "PrefectFlowRunAssetComponent": "assets/infrastructure/prefect_flow_run/component.py",
    "PrefectFlowRunSensorComponent": "sensors/prefect_flow_run_sensor/component.py",
    "PrefectResourceComponent": "resources/prefect_resource/component.py",
    "PrefectWorkspaceComponent": "integrations/prefect_workspace/component.py",
    "PrestoResourceComponent": "resources/presto_resource/component.py",
    "PriorityScorerComponent": "assets/analytics/priority_scorer/component.py",
    "ProductAnalyticsStandardizerComponent": "assets/analytics/product_analytics_standardizer/component.py",
    "ProductRecommendationsComponent": "assets/analytics/product_recommendations/component.py",
    "ProductUsageAnalyticsComponent": "assets/analytics/product_usage_analytics/component.py",
    "ProductboardIngestionComponent": "assets/ingestion/productboard_ingestion/component.py",
    "ProfileAssetComponent": "assets/infrastructure/profile_asset/component.py",
    "PrometheusResourceComponent": "resources/prometheus_resource/component.py",
    "PropensityScoringComponent": "assets/analytics/propensity_scoring/component.py",
    "ProviderABEvaluatorComponent": "assets/ai/provider_ab_evaluator/component.py",
    "PubSubMonitorSensorComponent": "sensors/pubsub_monitor/component.py",
    "PubSubPublishAssetComponent": "assets/sinks/pubsub_publish_asset/component.py",
    "PubSubToDatabaseAssetComponent": "assets/ingestion/pubsub_to_database_asset/component.py",
    "PubsubObservationSensorComponent": "observations/pubsub_observation_sensor/component.py",
    "PubsubResourceComponent": "resources/pubsub_resource/component.py",
    "PulsarMonitorSensorComponent": "sensors/pulsar_monitor/component.py",
    "PulsarObservationSensorComponent": "observations/pulsar_observation_sensor/component.py",
    "PulsarToDatabaseAssetComponent": "assets/ingestion/pulsar_to_database_asset/component.py",
    "PulsarTopicStatsQueryComponent": "assets/sources/pulsar_topic_stats_query/component.py",
    "PulumiAssetComponent": "assets/infrastructure/pulumi_asset/component.py",
    "PurchaseOrderExtractorComponent": "assets/ai/purchase_order_extractor/component.py",
    "PurviewExportJobComponent": "jobs/purview_export_job/component.py",
    "PySparkFeedOrchestratorComponent": "assets/transforms/pyspark_feed_orchestrator/component.py",
    "PySparkPipelineComponent": "assets/transforms/pyspark_pipeline/component.py",
    "PySparkResourceComponent": "resources/pyspark_resource/component.py",
    "PythonAssetComponent": "assets/infrastructure/python_asset/component.py",
    "PythonCallableAssetComponent": "assets/infrastructure/python_callable_asset/component.py",
    "PythonCallableJobComponent": "jobs/python_callable_job/component.py",
    "PythonSensorComponent": "sensors/python_sensor/component.py",
    "QdrantResourceComponent": "resources/qdrant_resource/component.py",
    "QlikCloudAppReloadComponent": "integrations/qlik_cloud_app_reload/component.py",
    "QlikCloudWorkspaceComponent": "integrations/qlik_cloud_workspace/component.py",
    "QlikComposeResource": "resources/qlik_compose_resource/component.py",
    "QlikComposeResourceComponent": "resources/qlik_compose_resource/component.py",
    "QlikComposeWorkflowMetricsIngestionComponent": "assets/ingestion/qlik_compose_workflow_metrics_ingestion/component.py",
    "QlikComposeWorkflowStatusSensorComponent": "sensors/qlik_compose_workflow_status_sensor/component.py",
    "QlikComposeWorkflowTriggerJobComponent": "jobs/qlik_compose_workflow_trigger_job/component.py",
    "QlikComposeWorkspaceComponent": "integrations/qlik_compose_workspace/component.py",
    "QlikReplicateResource": "resources/qlik_replicate_resource/component.py",
    "QlikReplicateResourceComponent": "resources/qlik_replicate_resource/component.py",
    "QlikReplicateTaskMetricsIngestionComponent": "assets/ingestion/qlik_replicate_task_metrics_ingestion/component.py",
    "QlikReplicateTaskStatusSensorComponent": "sensors/qlik_replicate_task_status_sensor/component.py",
    "QlikReplicateTaskTriggerJobComponent": "jobs/qlik_replicate_task_trigger_job/component.py",
    "QlikReplicateWorkspaceComponent": "integrations/qlik_replicate_workspace/component.py",
    "QualtricsIngestionComponent": "assets/ingestion/qualtrics_ingestion/component.py",
    "QuestdbResourceComponent": "resources/questdb_resource/component.py",
    "QuestdbSqlQueryComponent": "assets/sources/questdb_sql_query/component.py",
    "QuickBooksCustomerUpsertComponent": "assets/reverse_etl/quickbooks_customer_upsert/component.py",
    "QuickBooksIngestionComponent": "assets/ingestion/quickbooks_ingestion/component.py",
    "QuickBooksResourceComponent": "resources/quickbooks_resource/component.py",
    "RAGPipelineComponent": "assets/ai/rag_pipeline/component.py",
    "RFMSegmentationComponent": "assets/analytics/rfm_segmentation/component.py",
    "RPAHealthCheckComponent": "asset_checks/rpa_health_check/component.py",
    "RPAOutputParserComponent": "assets/transforms/rpa_output_parser/component.py",
    "RPAQueueConcurrencyLockComponent": "assets/infrastructure/rpa_queue_concurrency_lock/component.py",
    "RScriptComponent": "assets/transforms/r_script/component.py",
    "RabbitMQMonitorSensorComponent": "sensors/rabbitmq_monitor/component.py",
    "RabbitMQToDatabaseAssetComponent": "assets/ingestion/rabbitmq_to_database_asset/component.py",
    "RabbitmqObservationSensorComponent": "observations/rabbitmq_observation_sensor/component.py",
    "RagEvalComponent": "assets/ai/rag_eval/component.py",
    "RagGroundingCheckComponent": "assets/ai/rag_grounding_check/component.py",
    "RampIngestionComponent": "assets/ingestion/ramp_ingestion/component.py",
    "RampReimbursementCardWriteComponent": "assets/reverse_etl/ramp_reimbursement_card_write/component.py",
    "RampResourceComponent": "resources/ramp_resource/component.py",
    "RandomForestModelComponent": "assets/analytics/random_forest_model/component.py",
    "RankComponent": "assets/transforms/rank/component.py",
    "ReceiptExtractorComponent": "assets/ai/receipt_extractor/component.py",
    "ReceiptOutcomeIngestionComponent": "assets/ai/receipt_outcome_ingestion/component.py",
    "ReclaimIngestionComponent": "assets/ingestion/reclaim_ingestion/component.py",
    "RecordIdComponent": "assets/transforms/record_id/component.py",
    "RecurlyAccountUpsertComponent": "assets/reverse_etl/recurly_account_upsert/component.py",
    "RecurlyIngestionComponent": "assets/ingestion/recurly_ingestion/component.py",
    "RecurlyResourceComponent": "resources/recurly_resource/component.py",
    "RedditAdsIngestionComponent": "assets/ingestion/reddit_ads_ingestion/component.py",
    "RedisReaderComponent": "assets/sources/redis_reader/component.py",
    "RedisResource": "resources/redis_resource/component.py",
    "RedisResourceComponent": "resources/redis_resource/component.py",
    "RedisStreamObservationSensorComponent": "observations/redis_stream_observation_sensor/component.py",
    "RedisStreamsMonitorSensorComponent": "sensors/redis_streams_monitor/component.py",
    "RedisStreamsToDatabaseAssetComponent": "assets/ingestion/redis_streams_to_database_asset/component.py",
    "RedisWriterComponent": "assets/sinks/redis_writer/component.py",
    "RedshiftDataApiResourceComponent": "resources/redshift_data_api_resource/component.py",
    "RedshiftIOManagerComponent": "io_managers/redshift_io_manager/component.py",
    "RedshiftResourceComponent": "resources/redshift_resource/component.py",
    "RegexParser": "assets/transforms/regex_parser/component.py",
    "RejectionFeedbackLoopComponent": "assets/ai/rejection_feedback_loop/component.py",
    "ReportToolsServerComponent": "assets/ai/report_tools_server/component.py",
    "RequiresContractComponent": "assets/infrastructure/data_contract/component.py",
    "RerankerComponent": "assets/ai/reranker/component.py",
    "RestApiIngestionComponent": "assets/ingestion/rest_api_ingestion/component.py",
    "ResumeExtractorComponent": "assets/ai/resume_extractor/component.py",
    "RetrievalRelevanceCalibrationCheckComponent": "assets/ai/retrieval_relevance_calibration_check/component.py",
    "RevenueAttributionComponent": "assets/analytics/revenue_attribution/component.py",
    "ReverseGeocoderComponent": "assets/analytics/reverse_geocoder/component.py",
    "RingCentralIngestionComponent": "assets/ingestion/ringcentral_ingestion/component.py",
    "RippleIngestionComponent": "assets/ingestion/rippling_ingestion/component.py",
    "RiveryJobSensorComponent": "sensors/rivery_job_sensor/component.py",
    "RiveryResource": "assets/infrastructure/rivery_run_asset/component.py",
    "RiveryRunAssetComponent": "assets/infrastructure/rivery_run_asset/component.py",
    "RouterComponent": "transforms/router/component.py",
    "RssFeedSensorComponent": "sensors/rss_feed_sensor/component.py",
    "RudderStackIngestionComponent": "assets/ingestion/rudderstack_ingestion/component.py",
    "RunFailureRemediationComponent": "assets/ai/run_failure_remediation/component.py",
    "RunHistoryToWarehouseJobComponent": "jobs/run_history_to_warehouse_job/component.py",
    "RunMyJobsIntegrationComponent": "integrations/runmyjobs_integration/component.py",
    "RundeckIntegrationComponent": "integrations/rundeck_integration/component.py",
    "RunningTotalComponent": "assets/transforms/running_total/component.py",
    "RuntimePartitionAssetComponent": "assets/infrastructure/runtime_partition_asset/component.py",
    "S3BucketResourceComponent": "resources/s3_bucket_resource/component.py",
    "S3CleanupJobComponent": "jobs/s3_cleanup_job/component.py",
    "S3CopyObjectAssetComponent": "assets/infrastructure/s3_copy_object_asset/component.py",
    "S3CreateObjectAssetComponent": "assets/infrastructure/s3_create_object_asset/component.py",
    "S3CsvIOManagerComponent": "io_managers/s3_csv_io_manager/component.py",
    "S3DeleteObjectsAssetComponent": "assets/infrastructure/s3_delete_objects_asset/component.py",
    "S3IngestionComponent": "assets/ingestion/s3_ingestion/component.py",
    "S3ListKeysAssetComponent": "assets/sources/s3_list_keys_asset/component.py",
    "S3MonitorSensorComponent": "sensors/s3_monitor/component.py",
    "S3ObservationSensorComponent": "observations/s3_observation_sensor/component.py",
    "S3ParquetIOManagerComponent": "io_managers/s3_parquet_io_manager/component.py",
    "S3ResourceComponent": "resources/aws_s3_resource/component.py",
    "S3ToDatabaseAssetComponent": "assets/ingestion/s3_to_database_asset/component.py",
    "S3UploadFileAssetComponent": "assets/infrastructure/s3_upload_file_asset/component.py",
    "SFTPResource": "resources/sftp_resource/component.py",
    "SFTPResourceComponent": "resources/sftp_resource/component.py",
    "SFTPToDatabaseAssetComponent": "assets/ingestion/sftp_to_database_asset/component.py",
    "SMTPResource": "resources/smtp_resource/component.py",
    "SMTPResourceComponent": "resources/smtp_resource/component.py",
    "SQLMonitorSensorComponent": "sensors/sql_monitor/component.py",
    "SQLServerCDCMonitorSensorComponent": "sensors/sqlserver_cdc_monitor/component.py",
    "SQLToDatabaseAssetComponent": "assets/ingestion/sql_to_database_asset/component.py",
    "SQLUrlResourceComponent": "resources/sql_url_resource/component.py",
    "SQSMonitorSensorComponent": "sensors/sqs_monitor/component.py",
    "SQSToDatabaseAssetComponent": "assets/ingestion/sqs_to_database_asset/component.py",
    "SSHAssetComponent": "assets/ingestion/ssh_asset/component.py",
    "SSHResourceComponent": "resources/ssh_resource/component.py",
    "SVMComponent": "assets/analytics/svm/component.py",
    "SageIntacctArInvoicesIngestionComponent": "assets/ingestion/sage_intacct_ar_invoices_ingestion/component.py",
    "SageIntacctResourceComponent": "resources/sage_intacct_resource/component.py",
    "SalesforceEventLogIngestionComponent": "ingestion/salesforce_event_log_ingestion/component.py",
    "SalesforceIngestionComponent": "assets/ingestion/salesforce_ingestion/component.py",
    "SalesforceRecordSensorComponent": "sensors/salesforce_record_sensor/component.py",
    "SalesforceRecordUpsertComponent": "assets/reverse_etl/salesforce_record_upsert/component.py",
    "SalesforceResourceComponent": "resources/salesforce_resource/component.py",
    "SalesloftPeopleIngestionComponent": "assets/ingestion/salesloft_people_ingestion/component.py",
    "SalesloftResourceComponent": "resources/salesloft_resource/component.py",
    "SambaResourceComponent": "resources/samba_resource/component.py",
    "SampleComponent": "assets/transforms/sample/component.py",
    "SapCPIObservationSensorComponent": "sensors/sap_cpi_observation_sensor/component.py",
    "SapEventMeshSensorComponent": "sensors/sap_event_mesh_sensor/component.py",
    "SapHanaIngestionComponent": "assets/ingestion/sap_hana_ingestion/component.py",
    "SapHanaResourceComponent": "resources/sap_hana_resource/component.py",
    "SapJobTriggerAssetComponent": "assets/infrastructure/sap_job_trigger_asset/component.py",
    "SapRFCIngestionComponent": "assets/ingestion/sap_rfc_ingestion/component.py",
    "SapRFCResourceComponent": "resources/sap_rfc_resource/component.py",
    "ScaleAIIngestionComponent": "assets/ingestion/scale_ai_ingestion/component.py",
    "ScdType1Component": "transforms/scd_type_1/component.py",
    "ScdType2Component": "transforms/scd_type_2/component.py",
    "ScheduledSlackAgentSensorComponent": "sensors/scheduled_slack_agent_sensor/component.py",
    "SchemaDriftNarratorComponent": "assets/ai/schema_drift_narrator/component.py",
    "SchemaFitComponent": "assets/ai/schema_fit/component.py",
    "SchemaValidatorComponent": "assets/transforms/schema_validator/component.py",
    "ScientificPaperExtractorComponent": "assets/ai/scientific_paper_extractor/component.py",
    "ScopedSetupTeardownComponent": "resources/scoped_setup_teardown/component.py",
    "ScriptEvaluatorComponent": "assets/transforms/script_evaluator/component.py",
    "SeedDataAssetComponent": "assets/source/seed_data_asset/component.py",
    "SegmentIngestionComponent": "assets/ingestion/segment_ingestion/component.py",
    "SegmentResource": "resources/segment_resource/component.py",
    "SegmentResourceComponent": "resources/segment_resource/component.py",
    "SegmentTrackComponent": "assets/reverse_etl/segment_track/component.py",
    "SelectColumnsComponent": "assets/transforms/select_columns/component.py",
    "SelectRecordsComponent": "assets/transforms/select_records/component.py",
    "SemanticModelRefreshAssetComponent": "assets/infrastructure/semantic_model_refresh_asset/component.py",
    "SendGridContactUpsertComponent": "assets/reverse_etl/sendgrid_contact_upsert/component.py",
    "SendGridResource": "resources/sendgrid_resource/component.py",
    "SendGridResourceComponent": "resources/sendgrid_resource/component.py",
    "SensitiveAssetComponent": "assets/infrastructure/sensitive_asset/component.py",
    "SentimentAnalyzerComponent": "assets/ai/sentiment_analyzer/component.py",
    "SentryAlertJobComponent": "jobs/sentry_alert_job/component.py",
    "SentryIssuesIngestionComponent": "assets/ingestion/sentry_issues_ingestion/component.py",
    "SentryMonitorCheckinJobComponent": "jobs/sentry_monitor_checkin_job/component.py",
    "ServiceBusMonitorSensorComponent": "sensors/servicebus_monitor/component.py",
    "ServiceBusObservationSensorComponent": "observations/servicebus_observation_sensor/component.py",
    "ServiceBusToDatabaseAssetComponent": "assets/ingestion/servicebus_to_database_asset/component.py",
    "ServiceNowIngestionComponent": "assets/ingestion/servicenow_ingestion/component.py",
    "ServiceNowRecordUpsertComponent": "assets/reverse_etl/servicenow_record_upsert/component.py",
    "ServiceNowResource": "resources/servicenow_resource/component.py",
    "ServiceNowResourceComponent": "resources/servicenow_resource/component.py",
    "ServiceNowSensorComponent": "sensors/servicenow_sensor/component.py",
    "SftpIngestionComponent": "assets/ingestion/sftp_ingestion/component.py",
    "SftpMonitorSensorComponent": "sensors/sftp_monitor/component.py",
    "SftpPathObservationSensorComponent": "observations/sftp_path_observation_sensor/component.py",
    "ShadowAssetComponent": "assets/infrastructure/shadow_asset/component.py",
    "SharePointMonitorSensorComponent": "sensors/sharepoint_monitor/component.py",
    "SharePointResourceComponent": "resources/sharepoint_resource/component.py",
    "SharepointIngestionComponent": "assets/ingestion/sharepoint_ingestion/component.py",
    "ShellCommandAssetComponent": "assets/infrastructure/shell_command_asset/component.py",
    "ShellCommandJobComponent": "jobs/shell_command_job/component.py",
    "ShippingLabelExtractorComponent": "assets/ai/shipping_label_extractor/component.py",
    "ShopifyIngestionComponent": "assets/ingestion/shopify_ingestion/component.py",
    "ShopifyProductUpsertComponent": "assets/reverse_etl/shopify_product_upsert/component.py",
    "ShopifyResource": "resources/shopify_resource/component.py",
    "ShopifyResourceComponent": "resources/shopify_resource/component.py",
    "SiemAuditExportJobComponent": "jobs/siem_audit_export_job/component.py",
    "SiemEventNormalizerComponent": "transforms/siem_event_normalizer/component.py",
    "SiffletCheckComponent": "asset_checks/sifflet_check/component.py",
    "SigmaInputTableUpsertComponent": "assets/reverse_etl/sigma_input_table_upsert/component.py",
    "SigmaResourceComponent": "resources/sigma_resource/component.py",
    "SigmaWorkbookIngestionComponent": "assets/ingestion/sigma_workbook_ingestion/component.py",
    "SimulationSamplingComponent": "assets/analytics/simulation_sampling/component.py",
    "SitemapCrawlerIngestionComponent": "assets/ingestion/sitemap_crawler_ingestion/component.py",
    "SkillResourceComponent": "resources/skill_resource/component.py",
    "SlaAssetComponent": "assets/infrastructure/sla_asset/component.py",
    "SlackAgentRequestSensorComponent": "sensors/slack_agent_request_sensor/component.py",
    "SlackApprovalGateComponent": "assets/ai/slack_approval_gate/component.py",
    "SlackAuditLogIngestionComponent": "ingestion/slack_audit_log_ingestion/component.py",
    "SlackChatToolsComponent": "assets/ai/slack_chat_tools/component.py",
    "SlackIngestionComponent": "assets/ingestion/slack_ingestion/component.py",
    "SlackMessageSendComponent": "assets/sinks/slack_message_send/component.py",
    "SlackNotificationJobComponent": "jobs/slack_notification_job/component.py",
    "SlackNotificationSensorComponent": "sensors/slack_notification/component.py",
    "SlackPrApprovalWatcherComponent": "sensors/slack_pr_approval_watcher/component.py",
    "SlackReplyComponent": "assets/sinks/slack_reply/component.py",
    "SlackResourceComponent": "resources/slack_resource/component.py",
    "SlackRunRequestSensorComponent": "sensors/slack_run_request_sensor/component.py",
    "SlingReplicationAssetComponent": "integrations/sling_replication_asset/component.py",
    "SmartRetryComponent": "assets/infrastructure/smart_retry/component.py",
    "SmartsheetIngestionComponent": "assets/ingestion/smartsheet_ingestion/component.py",
    "SmartsheetResourceComponent": "resources/smartsheet_resource/component.py",
    "SmartsheetRowUpsertComponent": "assets/reverse_etl/smartsheet_row_upsert/component.py",
    "SmoothComponent": "assets/analytics/smooth/component.py",
    "SmtpSendAssetComponent": "assets/sinks/smtp_send_asset/component.py",
    "SnapLogicProjectComponent": "integrations/snaplogic_project/component.py",
    "SnapchatAdsIngestionComponent": "assets/ingestion/snapchat_ads_ingestion/component.py",
    "SnapshotAssetComponent": "assets/infrastructure/snapshot_asset/component.py",
    "SnowflakeAccessHistoryIngestionComponent": "ingestion/snowflake_access_history_ingestion/component.py",
    "SnowflakeAlertComponent": "integrations/snowflake_alert/component.py",
    "SnowflakeCopyIntoAssetComponent": "assets/data-warehouse/snowflake_copy_into_asset/component.py",
    "SnowflakeCortexAgentComponent": "assets/ai/snowflake_cortex_agent/component.py",
    "SnowflakeCortexAssetComponent": "assets/ai/snowflake_cortex_asset/component.py",
    "SnowflakeCortexSearchComponent": "integrations/snowflake_cortex_search/component.py",
    "SnowflakeDynamicTableComponent": "integrations/snowflake_dynamic_table/component.py",
    "SnowflakeDynamicTableRefreshAssetComponent": "assets/data-warehouse/snowflake_dynamic_table_refresh_asset/component.py",
    "SnowflakeIOManagerComponent": "io_managers/snowflake_io_manager/component.py",
    "SnowflakeIcebergTableComponent": "integrations/snowflake_iceberg_table/component.py",
    "SnowflakeMaterializedViewComponent": "integrations/snowflake_materialized_view/component.py",
    "SnowflakeOpenflowStatusSensorComponent": "sensors/snowflake_openflow_status_sensor/component.py",
    "SnowflakePolarsIOManagerComponent": "io_managers/snowflake_polars_io_manager/component.py",
    "SnowflakePySparkIOManagerComponent": "io_managers/snowflake_pyspark_io_manager/component.py",
    "SnowflakeResourceComponent": "resources/snowflake_resource/component.py",
    "SnowflakeSnowpipeComponent": "integrations/snowflake_snowpipe/component.py",
    "SnowflakeSnowpipeLoadSensorComponent": "sensors/snowflake_snowpipe_load_sensor/component.py",
    "SnowflakeSqlAssetComponent": "assets/data-warehouse/snowflake_sql_asset/component.py",
    "SnowflakeStoredProcedureCallAssetComponent": "assets/data-warehouse/snowflake_stored_procedure_call_asset/component.py",
    "SnowflakeStoredProcedureComponent": "integrations/snowflake_stored_procedure/component.py",
    "SnowflakeStreamComponent": "integrations/snowflake_stream/component.py",
    "SnowflakeTableObservationSensorComponent": "observations/snowflake_table_observation_sensor/component.py",
    "SnowflakeTaskCompletionSensorComponent": "sensors/snowflake_task_completion_sensor/component.py",
    "SnowflakeTaskComponent": "integrations/snowflake_task/component.py",
    "SnowflakeTaskExecuteAssetComponent": "assets/data-warehouse/snowflake_task_execute_asset/component.py",
    "SnowflakeTimeTravelAssetComponent": "integrations/snowflake_time_travel_asset/component.py",
    "SnowflakeWorkspaceComponent": "integrations/snowflake_workspace/component.py",
    "SnowparkPipelineComponent": "assets/transforms/snowpark_pipeline/component.py",
    "SodaCheckComponent": "asset_checks/soda_check/component.py",
    "SortComponent": "assets/transforms/sort/component.py",
    "SpannerQueryAssetComponent": "assets/source/spanner_query_asset/component.py",
    "SparkK8sOperatorAssetComponent": "assets/infrastructure/spark_k8s_operator_asset/component.py",
    "SparkLivyBatchAssetComponent": "assets/infrastructure/spark_livy_batch_asset/component.py",
    "SparkSubmitResourceComponent": "resources/spark_submit_resource/component.py",
    "SpatialClusterComponent": "assets/analytics/spatial_cluster/component.py",
    "SpatialInfoComponent": "assets/transforms/spatial_info/component.py",
    "SpatialJoinComponent": "assets/analytics/spatial_join/component.py",
    "SpatialProcessComponent": "assets/transforms/spatial_process/component.py",
    "SpeechToTextAssetComponent": "assets/ai/speech_to_text_asset/component.py",
    "SplineModelComponent": "assets/analytics/spline_model/component.py",
    "SplitIngestionComponent": "assets/ingestion/split_ingestion/component.py",
    "SpreadsheetFinancialExtractorComponent": "assets/ai/spreadsheet_financial_extractor/component.py",
    "SqlAssetComponent": "assets/data-warehouse/sql_asset/component.py",
    "SqlCommandJobComponent": "jobs/sql_command_job/component.py",
    "SqlContextReceiptStore": "resources/context_receipt_store/component.py",
    "SqlGeneratorComponent": "assets/ai/sql_generator/component.py",
    "SqlObservationSensorComponent": "observations/sql_observation_sensor/component.py",
    "SqlServerChangeTrackingAssetComponent": "assets/sources/sql_server_change_tracking_asset/component.py",
    "SqlServerStoredProcedureWorkspaceComponent": "integrations/sql_server_stored_procedure_workspace/component.py",
    "SqlToFileAssetComponent": "assets/ingestion/sql_to_file_asset/component.py",
    "SqlTransformComponent": "assets/transforms/sql_transform/component.py",
    "SqsObservationSensorComponent": "observations/sqs_observation_sensor/component.py",
    "SquareIngestionComponent": "assets/ingestion/square_ingestion/component.py",
    "SsisWorkspaceComponent": "integrations/ssis_workspace/component.py",
    "StarRocksResource": "resources/starrocks_resource/component.py",
    "StarRocksResourceComponent": "resources/starrocks_resource/component.py",
    "StarburstResource": "resources/starburst_resource/component.py",
    "StarburstResourceComponent": "resources/starburst_resource/component.py",
    "StateStoreResourceComponent": "resources/state_store_resource/component.py",
    "StatsigIngestionComponent": "assets/ingestion/statsig_ingestion/component.py",
    "StatuspageIngestionComponent": "assets/ingestion/statuspage_ingestion/component.py",
    "StepFunctionsAssetComponent": "assets/infrastructure/step_functions_asset/component.py",
    "StepwiseComponent": "assets/analytics/stepwise/component.py",
    "StitchSyncTriggerJobComponent": "jobs/stitch_sync_trigger_job/component.py",
    "StonebranchUACIntegrationComponent": "integrations/stonebranch_uac_integration/component.py",
    "StreamSetsEngineComponent": "integrations/streamsets_engine/component.py",
    "StreamSetsWorkspaceComponent": "integrations/streamsets_workspace/component.py",
    "StreamingConsumerComponent": "assets/ingestion/streaming_consumer/component.py",
    "StreamingRunHealthSensorComponent": "sensors/streaming_run_health_sensor/component.py",
    "StripeCustomerUpsertComponent": "assets/reverse_etl/stripe_customer_upsert/component.py",
    "StripeEventSensorComponent": "sensors/stripe_event_sensor/component.py",
    "StripeIngestionComponent": "assets/ingestion/stripe_ingestion/component.py",
    "StripeMcpServerComponent": "assets/ai/stripe_mcp_server/component.py",
    "StripeResource": "resources/stripe_resource/component.py",
    "StripeResourceComponent": "resources/stripe_resource/component.py",
    "StructuredDocumentExtractorComponent": "assets/ai/structured_document_extractor/component.py",
    "StuckRunTerminatorJobComponent": "jobs/stuck_run_terminator_job/component.py",
    "SubscriptionMetricsComponent": "assets/analytics/subscription_metrics/component.py",
    "SummarizeComponent": "assets/transforms/summarize/component.py",
    "SumoLogicIngestionComponent": "assets/ingestion/sumo_logic_ingestion/component.py",
    "SupabaseEdgeFunctionTriggerComponent": "assets/infrastructure/supabase_edge_function_trigger/component.py",
    "SupabaseResource": "resources/supabase_resource/component.py",
    "SupabaseResourceComponent": "resources/supabase_resource/component.py",
    "SupabaseStorageMonitorComponent": "sensors/supabase_storage_monitor/component.py",
    "SupabaseVectorSearchAssetComponent": "assets/ai/supabase_vector_search_asset/component.py",
    "SupervisorAgentComponent": "assets/ai/supervisor_agent/component.py",
    "SupportTicketIngestionComponent": "assets/ingestion/support_ticket_ingestion/component.py",
    "SupportTicketStandardizerComponent": "assets/analytics/support_ticket_standardizer/component.py",
    "SurrogateKeyComponent": "transforms/surrogate_key/component.py",
    "SurveyMonkeyIngestionComponent": "assets/ingestion/surveymonkey_ingestion/component.py",
    "SurvivalAnalysisComponent": "assets/analytics/survival_analysis/component.py",
    "SynapseSqlPoolAdminJobComponent": "jobs/synapse_sql_pool_admin_job/component.py",
    "SyntheticAudioGeneratorComponent": "assets/source/synthetic_audio_generator/component.py",
    "SyntheticDataComponent": "assets/ai/synthetic_data/component.py",
    "SyntheticDataGeneratorComponent": "assets/ai/synthetic_data_generator/component.py",
    "SyntheticImageGeneratorComponent": "assets/source/synthetic_image_generator/component.py",
    "SyntheticPdfGeneratorComponent": "assets/source/synthetic_pdf_generator/component.py",
    "SyntheticPromptGeneratorComponent": "assets/source/synthetic_prompt_generator/component.py",
    "SyntheticVideoGeneratorComponent": "assets/source/synthetic_video_generator/component.py",
    "TM1CubeDataIngestionComponent": "assets/ingestion/tm1_cube_data_ingestion/component.py",
    "TM1ProcessStatusSensorComponent": "sensors/tm1_process_status_sensor/component.py",
    "TM1ProcessTriggerJobComponent": "jobs/tm1_process_trigger_job/component.py",
    "TM1Resource": "resources/tm1_resource/component.py",
    "TM1ResourceComponent": "resources/tm1_resource/component.py",
    "TM1WorkspaceComponent": "integrations/tm1_workspace/component.py",
    "TSCovariateForecastComponent": "assets/analytics/ts_covariate_forecast/component.py",
    "TableauAssetsComponent": "integrations/tableau_assets/component.py",
    "TalendCloudWorkspaceComponent": "integrations/talend_cloud_workspace/component.py",
    "TalkdeskIngestionComponent": "assets/ingestion/talkdesk_ingestion/component.py",
    "TaskAssetComponent": "assets/infrastructure/task_asset/component.py",
    "TaskChainAssetComponent": "assets/infrastructure/task_chain_asset/component.py",
    "TavilyIngestionComponent": "assets/ingestion/tavily_ingestion/component.py",
    "TealiumIngestionComponent": "assets/ingestion/tealium_ingestion/component.py",
    "TeamsAgentRequestSensorComponent": "sensors/teams_agent_request_sensor/component.py",
    "TeamsApprovalGateComponent": "assets/ai/teams_approval_gate/component.py",
    "TeamsChatToolsComponent": "assets/ai/teams_chat_tools/component.py",
    "TeamsNotificationJobComponent": "jobs/teams_notification_job/component.py",
    "TeamsPrApprovalWatcherComponent": "sensors/teams_pr_approval_watcher/component.py",
    "TeamsReplyComponent": "assets/sinks/teams_reply/component.py",
    "TeamsRunRequestSensorComponent": "sensors/teams_run_request_sensor/component.py",
    "TectonAssetComponent": "assets/analytics/tecton_asset/component.py",
    "TemporalQueryAssetComponent": "assets/infrastructure/temporal_query_asset/component.py",
    "TemporalSignalAssetComponent": "assets/infrastructure/temporal_signal_asset/component.py",
    "TemporalWorkflowSensorComponent": "sensors/temporal_workflow_sensor/component.py",
    "TemporalWorkflowTriggerComponent": "assets/infrastructure/temporal_workflow_trigger/component.py",
    "TerraformAssetComponent": "assets/infrastructure/terraform_asset/component.py",
    "TerraformCloudAssetComponent": "assets/infrastructure/terraform_cloud_asset/component.py",
    "TestOfMeansComponent": "assets/analytics/test_of_means/component.py",
    "TextChunkerComponent": "assets/ai/text_chunker/component.py",
    "TextClassifierComponent": "assets/ai/text_classifier/component.py",
    "TextCodecConvertAssetComponent": "assets/transforms/text_codec_convert_asset/component.py",
    "TextEmbeddingAssetComponent": "assets/ai/text_embedding_asset/component.py",
    "TextModeratorComponent": "assets/ai/text_moderator/component.py",
    "TextPreprocessingComponent": "assets/analytics/text_preprocessing/component.py",
    "TextSimilarityComponent": "assets/ai/text_similarity/component.py",
    "TextToColumns": "assets/transforms/text_to_columns/component.py",
    "ThrottleAssetComponent": "assets/infrastructure/throttle_asset/component.py",
    "TicketAnnouncerComponent": "sensors/ticket_announcer/component.py",
    "TicketClassifierComponent": "assets/ai/ticket_classifier/component.py",
    "TikTokAdsIngestionComponent": "assets/ingestion/tiktok_ads_ingestion/component.py",
    "TikTokAdsResourceComponent": "resources/tiktok_ads_resource/component.py",
    "TikTokCustomAudienceUpsertComponent": "assets/reverse_etl/tiktok_custom_audience_upsert/component.py",
    "TileBinningComponent": "assets/transforms/tile_binning/component.py",
    "TimeSeriesGeneratorComponent": "assets/analytics/time_series_generator/component.py",
    "TimeoutAssetComponent": "assets/infrastructure/timeout_asset/component.py",
    "TimescaleDBResource": "resources/timescaledb_resource/component.py",
    "TimescaleDBResourceComponent": "resources/timescaledb_resource/component.py",
    "TogglTrackIngestionComponent": "assets/ingestion/toggl_track_ingestion/component.py",
    "TopNPerGroupComponent": "assets/transforms/top_n_per_group/component.py",
    "TopicModelerComponent": "assets/ai/topic_modeler/component.py",
    "TopicModelingComponent": "assets/analytics/topic_modeling/component.py",
    "TotangoAccountsIngestionComponent": "assets/ingestion/totango_ingestion/component.py",
    "TotangoResourceComponent": "resources/totango_resource/component.py",
    "TradeDeskIngestionComponent": "assets/ingestion/trade_desk_ingestion/component.py",
    "TrainTestSplitterComponent": "assets/transforms/train_test_splitter/component.py",
    "TranslationApiAssetComponent": "assets/ai/translation_api_asset/component.py",
    "TransposeComponent": "assets/transforms/transpose/component.py",
    "TrelloCardUpsertComponent": "assets/reverse_etl/trello_card_upsert/component.py",
    "TrelloIngestionComponent": "assets/ingestion/trello_ingestion/component.py",
    "TrelloResourceComponent": "resources/trello_resource/component.py",
    "TriggerJobAssetComponent": "assets/infrastructure/trigger_job_asset/component.py",
    "TrinoIOManagerComponent": "io_managers/trino_io_manager/component.py",
    "TrinoQueryComponent": "assets/sources/trino_query/component.py",
    "TrinoResource": "resources/trino_resource/component.py",
    "TrinoResourceComponent": "resources/trino_resource/component.py",
    "TsCompareComponent": "assets/analytics/ts_compare/component.py",
    "TsFillerComponent": "assets/transforms/ts_filler/component.py",
    "TsForecastComponent": "assets/analytics/ts_forecast/component.py",
    "TsModelFactoryComponent": "assets/analytics/ts_model_factory/component.py",
    "TwilioNotificationSensor": "sensors/twilio_notification/component.py",
    "TwilioResourceComponent": "resources/twilio_resource/component.py",
    "TwilioSmsJobComponent": "jobs/twilio_sms_job/component.py",
    "TwilioSmsSendComponent": "assets/reverse_etl/twilio_sms_send/component.py",
    "TwitterAdsIngestionComponent": "assets/ingestion/twitter_ads_ingestion/component.py",
    "TwitterAdsResourceComponent": "resources/twitter_ads_resource/component.py",
    "TwitterAdsTailoredAudienceUpsertComponent": "assets/reverse_etl/twitter_ads_tailored_audience_upsert/component.py",
    "TypeCoercerComponent": "assets/transforms/type_coercer/component.py",
    "TypeformIngestionComponent": "assets/ingestion/typeform_ingestion/component.py",
    "TypesenseIndexUpsertComponent": "assets/reverse_etl/typesense_index_upsert/component.py",
    "TypesenseResourceComponent": "resources/typesense_resource/component.py",
    "UiPathOrchestratorIntegrationComponent": "integrations/uipath_orchestrator_integration/component.py",
    "UniqueDedupComponent": "assets/transforms/unique_dedup/component.py",
    "UnleashIngestionComponent": "assets/ingestion/unleash_ingestion/component.py",
    "UnpivotComponent": "transforms/unpivot/component.py",
    "UserpilotIngestionComponent": "assets/ingestion/userpilot_ingestion/component.py",
    "VantaControlsIngestionComponent": "assets/ingestion/vanta_controls_ingestion/component.py",
    "VantaEvidenceResponseAgentComponent": "assets/ai/vanta_evidence_response_agent/component.py",
    "VantaEvidenceUploadComponent": "assets/reverse_etl/vanta_evidence_upload/component.py",
    "VantaResource": "resources/vanta_resource/component.py",
    "VantaResourceComponent": "resources/vanta_resource/component.py",
    "VaultAssetComponent": "assets/infrastructure/hashicorp_vault/component.py",
    "VaultResource": "assets/infrastructure/hashicorp_vault/component.py",
    "VectorIndexSnapshotComponent": "assets/ai/vector_index_snapshot/component.py",
    "VectorStoreQueryComponent": "assets/ai/vector_store_query/component.py",
    "VectorStoreWriterComponent": "assets/ai/vector_store_writer/component.py",
    "VercelAIGatewayAgentComponent": "assets/ai/vercel_ai_gateway_agent/component.py",
    "VercelDeploymentSensorComponent": "sensors/vercel_deployment_sensor/component.py",
    "VercelIngestionComponent": "assets/ingestion/vercel_ingestion/component.py",
    "VertexAITextEmbeddingsAssetComponent": "assets/ai/vertex_ai_text_embeddings_asset/component.py",
    "VerticaResourceComponent": "resources/vertica_resource/component.py",
    "VespaResourceComponent": "resources/vespa_resource/component.py",
    "VictoriaMetricsCardinalitySensorComponent": "sensors/victoriametrics_cardinality_sensor/component.py",
    "VictoriaMetricsQueryAssetComponent": "assets/sources/victoriametrics_query_asset/component.py",
    "VictoriaMetricsResource": "resources/victoriametrics_resource/component.py",
    "VictoriaMetricsResourceComponent": "resources/victoriametrics_resource/component.py",
    "VictoriaMetricsSnapshotJobComponent": "jobs/victoriametrics_snapshot_job/component.py",
    "VideoAudioExtractAssetComponent": "assets/transforms/video_audio_extract_asset/component.py",
    "VideoFrameExtractAssetComponent": "assets/transforms/video_frame_extract_asset/component.py",
    "VideoMetadataExtractorComponent": "assets/transforms/video_metadata_extractor/component.py",
    "VideoSceneSummarizerComponent": "assets/ai/video_scene_summarizer/component.py",
    "VifComponent": "assets/analytics/vif/component.py",
    "VisionApiAssetComponent": "assets/ai/vision_api_asset/component.py",
    "VisionModelComponent": "assets/ai/vision_model/component.py",
    "VitallyAccountsIngestionComponent": "assets/ingestion/vitally_ingestion/component.py",
    "VitallyResourceComponent": "resources/vitally_resource/component.py",
    "VoyageEmbeddingBatchComponent": "assets/ai/voyage_embedding_batch/component.py",
    "WaitUntilAssetComponent": "assets/infrastructure/wait_until_asset/component.py",
    "WandbAssetComponent": "assets/analytics/wandb_asset/component.py",
    "WandbReaderComponent": "assets/sources/wandb_reader/component.py",
    "WandbResource": "resources/wandb_resource/component.py",
    "WandbResourceComponent": "resources/wandb_resource/component.py",
    "WandbWorkspaceComponent": "integrations/wandb_workspace/component.py",
    "WarehouseDedupComponent": "assets/transforms/warehouse_dedup/component.py",
    "WarehouseFilterComponent": "assets/transforms/warehouse_filter/component.py",
    "WarehouseFormulaComponent": "assets/transforms/warehouse_formula/component.py",
    "WarehouseJoinComponent": "assets/transforms/warehouse_join/component.py",
    "WarehouseMaintenanceJobComponent": "jobs/warehouse_maintenance_job/component.py",
    "WarehouseMultiFieldFormulaComponent": "assets/transforms/warehouse_multi_field_formula/component.py",
    "WarehouseMultiRowFormulaComponent": "assets/transforms/warehouse_multi_row_formula/component.py",
    "WarehousePipelineComponent": "assets/transforms/warehouse_pipeline/component.py",
    "WarehouseSchemaAssetsComponent": "assets/analytics/warehouse_schema_assets/component.py",
    "WarehouseSummarizeComponent": "assets/transforms/warehouse_summarize/component.py",
    "WarehouseTopNPerGroupComponent": "assets/transforms/warehouse_top_n_per_group/component.py",
    "WarehouseUnionComponent": "assets/transforms/warehouse_union/component.py",
    "WarmScheduledJobComponent": "assets/infrastructure/warm_scheduled_job/component.py",
    "WeaviateResourceComponent": "resources/weaviate_resource/component.py",
    "WebexIngestionComponent": "assets/ingestion/webex_ingestion/component.py",
    "WebflowIngestionComponent": "assets/ingestion/webflow_ingestion/component.py",
    "WebhookInboxSensorComponent": "sensors/webhook_inbox_sensor/component.py",
    "WebhookLineageExportJobComponent": "jobs/webhook_lineage_export_job/component.py",
    "WeightedAverageComponent": "assets/transforms/weighted_average/component.py",
    "WindowCalculationComponent": "transforms/window_calculation/component.py",
    "WooCommerceIngestionComponent": "assets/ingestion/woocommerce_ingestion/component.py",
    "WooCommerceProductUpsertComponent": "assets/reverse_etl/woocommerce_product_upsert/component.py",
    "WooCommerceResourceComponent": "resources/woocommerce_resource/component.py",
    "WordCloudComponent": "assets/ai/word_cloud/component.py",
    "WorkOSIngestionComponent": "assets/ingestion/workos_ingestion/component.py",
    "WorkableCandidateUpsertComponent": "assets/reverse_etl/workable_candidate_upsert/component.py",
    "WorkableIngestionComponent": "assets/ingestion/workable_ingestion/component.py",
    "WorkableResourceComponent": "resources/workable_resource/component.py",
    "WorkdayIngestionComponent": "assets/ingestion/workday_ingestion/component.py",
    "WorkdayResource": "resources/workday_resource/component.py",
    "WorkdayResourceComponent": "resources/workday_resource/component.py",
    "WrikeIngestionComponent": "assets/ingestion/wrike_ingestion/component.py",
    "WrikeResourceComponent": "resources/wrike_resource/component.py",
    "WrikeTaskUpsertComponent": "assets/reverse_etl/wrike_task_upsert/component.py",
    "X12EdiParserComponent": "assets/transforms/x12_edi_parser/component.py",
    "XeroContactUpsertComponent": "assets/reverse_etl/xero_contact_upsert/component.py",
    "XeroIngestionComponent": "assets/ingestion/xero_ingestion/component.py",
    "XeroResourceComponent": "resources/xero_resource/component.py",
    "XmlParser": "assets/transforms/xml_parser/component.py",
    "ZendeskIngestionComponent": "assets/ingestion/zendesk_ingestion/component.py",
    "ZendeskResource": "resources/zendesk_resource/component.py",
    "ZendeskResourceComponent": "resources/zendesk_resource/component.py",
    "ZendeskTicketSensorComponent": "sensors/zendesk_ticket_sensor/component.py",
    "ZendeskUserUpsertComponent": "assets/reverse_etl/zendesk_user_upsert/component.py",
    "ZeroShotClassifierComponent": "assets/ai/zero_shot_classifier/component.py",
    "ZocdocAppointmentsIngestionComponent": "assets/ingestion/zocdoc_appointments_ingestion/component.py",
    "ZocdocAvailabilityUpsertComponent": "assets/reverse_etl/zocdoc_availability_upsert/component.py",
    "ZocdocResourceComponent": "resources/zocdoc_resource/component.py",
    "ZohoCrmIngestionComponent": "assets/ingestion/zoho_crm_ingestion/component.py",
    "ZohoCrmRecordUpsertComponent": "assets/reverse_etl/zoho_crm_record_upsert/component.py",
    "ZohoCrmResourceComponent": "resources/zoho_crm_resource/component.py",
    "ZohoDeskIngestionComponent": "assets/ingestion/zoho_desk_ingestion/component.py",
    "ZoomInfoIngestionComponent": "assets/ingestion/zoominfo_ingestion/component.py",
    "ZoomIngestionComponent": "assets/ingestion/zoom_ingestion/component.py",
    "ZuoraAccountUpsertComponent": "assets/reverse_etl/zuora_account_upsert/component.py",
    "ZuoraIngestionComponent": "assets/ingestion/zuora_ingestion/component.py",
    "ZuoraResourceComponent": "resources/zuora_resource/component.py",

}

_loaded: dict[str, object] = {}
_stubs: dict[str, type] = {}


class _MissingDepsPlaceholder:
    """Returned by __getattr__ when a component's optional deps aren't installed.

    Lacks PACKAGE_ENTRY_ATTR so dagster's plugin discovery skips it silently.
    Raises on any real use so users see a clear error.
    """

    def __init__(self, component_name: str, cause: str) -> None:
        self._component_name = component_name
        self._cause = cause

    def __call__(self, *args, **kwargs):
        raise ImportError(
            f"Component '{self._component_name}' cannot be used — missing "
            f"optional dependency: {self._cause}"
        )

    def __repr__(self) -> str:
        return f"<MissingDeps {self._component_name}: {self._cause}>"


_missing_deps_attributes_model: type | None = None


def _get_missing_deps_attributes_model() -> type:
    """A permissive pydantic model (extra="allow", no required fields) used as
    `get_model_cls()` for a component whose optional deps aren't installed.

    Falling back to the real `Component` base's `get_model_cls()` instead (as every
    OTHER delegate does) returns dagster's `EmptyAttributesModel`. Dagster's own YAML
    loader special-cases that type: `issubclass(model_cls, EmptyAttributesModel)` with
    non-empty YAML `attributes` raises its own generic "Component is not resolvable
    from YAML, but attributes were provided" BEFORE `.load()` is ever called — so our
    `_MissingDepsPlaceholder`'s clear "missing optional dependency: ..." message (raised
    from `.load()`/`.__call__()`) never has a chance to surface. A permissive model
    accepts any YAML attributes without validation, so dagster proceeds to `.load()`,
    where the real, specific error is raised instead.
    """
    global _missing_deps_attributes_model
    if _missing_deps_attributes_model is None:
        from pydantic import BaseModel, ConfigDict

        class _MissingDepsAttributesModel(BaseModel):
            model_config = ConfigDict(extra="allow")

        _missing_deps_attributes_model = _MissingDepsAttributesModel
    return _missing_deps_attributes_model


class _UnavailablePlaceholder(_MissingDepsPlaceholder):
    """A registry entry that can't be loaded for a reason OTHER than a missing
    optional dependency: its source file is gone, the class was renamed/removed
    without updating `_CLASS_PATHS`, or the module raised while importing.

    One bad entry must never take down the whole library -- every `dg dev` /
    `dg list components` / `dg check defs` walks and snapshots ALL ~1,400
    entries, and an exception from any single one used to abort the walk
    (0.10.109/0.10.110 shipped with exactly that after a class rename).
    Behaves like the missing-deps placeholder: discovery skips it, snapshot
    builders fall back to the Component base defaults, and only real USE of the
    component raises -- with the actual reason.
    """

    def __call__(self, *args, **kwargs):
        raise ImportError(
            f"Component '{self._component_name}' is unavailable: {self._cause}"
        )

    def __repr__(self) -> str:
        return f"<Unavailable {self._component_name}: {self._cause}>"


def _unavailable(name: str, cause: str):
    import warnings

    warnings.warn(
        f"dagster_community_components: skipping '{name}': {cause}",
        RuntimeWarning,
        stacklevel=3,
    )
    placeholder = _UnavailablePlaceholder(name, cause)
    _loaded[name] = placeholder
    return placeholder


# ── Lazy stub mechanism (import-tax fix) ──────────────────────────────
#
# Dagster's component discovery walks `dir(pkg)` and calls
# `getattr(pkg, name)` on every entry, checking `hasattr(cls,
# "__dg_package_entry__") and not inspect.isabstract(cls)`. If our
# `__getattr__` returned the REAL class, that check triggered the
# full component-module import (+ transitive deps like polars, mlflow,
# sklearn, xgboost, wandb, ...) for every one of 1000+ components — a
# ~7 second tax on cold interpreters, ~15-20s on Dagster+ Serverless
# slow storage. That was 25%+ of every non-isolated run's wall time.
#
# Fix: return a lightweight STUB class that satisfies the discovery
# check without importing the real module. The stub has
# `__dg_package_entry__` set (so hasattr passes) and isn't abstract.
# When a YAML file actually references the component and Dagster
# tries to instantiate it, the stub's metaclass `__call__` triggers
# the real import + delegates.
#
# Result: discovery pays ONE tiny lookup per component (no imports);
# only components actually referenced in defs.yaml pay their real
# import cost.


def _load_real_class(name: str):
    """Import the component's real module + return the real class.

    Cached in `_loaded` so subsequent lookups are O(1)."""
    if name in _loaded:
        return _loaded[name]
    if name not in _CLASS_PATHS:
        raise AttributeError(f"Unknown component: {name!r}")
    rel = _CLASS_PATHS[name]
    path = _PACKAGE_ROOT / rel
    if not path.exists():
        return _unavailable(
            name,
            f"component file missing at {path} (the package may be incomplete — try reinstalling)",
        )
    rel_no_ext = rel[:-3] if rel.endswith(".py") else rel
    mod_name = "dagster_community_components." + rel_no_ext.replace("/", ".")
    try:
        mod = importlib.import_module(mod_name)
    except ImportError as e:
        placeholder = _MissingDepsPlaceholder(name, str(e))
        _loaded[name] = placeholder
        return placeholder
    except Exception as e:  # SyntaxError, a module-level bug, ... in ONE component
        return _unavailable(name, f"importing {mod_name} raised {type(e).__name__}: {e}")
    cls = getattr(mod, name, None)
    if cls is None:
        return _unavailable(
            name, f"class not found in {path} — registry/source mismatch (renamed or removed?)"
        )
    _loaded[name] = cls
    return cls


class _LazyComponentMeta(type):
    """Metaclass for stub classes. Delegates class-level access + instantiation
    to the real component class, imported lazily on first use.

    Discovery-safe attributes (`__dg_package_entry__`, `__scaffolder_cls__`,
    `__abstractmethods__`, `__name__`, `__module__`) live on the stub itself
    and never trigger a real load. Everything else routes through
    `_resolve_real()`.

    Note: `__instancecheck__` and `__subclasscheck__` are what make
    `issubclass(stub, Component)` return True WITHOUT the stub actually
    inheriting from `Component`. We can't inherit (that would pull the real
    class's method resolution order in, defeating the metaclass __getattr__
    delegation for inherited methods like `get_model_cls`).
    """

    def _resolve_real(cls):  # noqa: N805 — metaclass method uses `cls` conventionally
        # `cls.__dcc_stub_for__` (set on the stub itself, inherited by any subclass via
        # ordinary attribute lookup -- not metaclass __getattr__, so no extra load is
        # triggered to read it) names which _CLASS_PATHS entry this stub represents.
        # `cls.__name__` is WRONG the moment anyone subclasses a stub (`class My(dcc.
        # ShellCommandAssetComponent): ...`): `type(My)` is still this same composed
        # metaclass (inherited), but `My.__name__` is `"My"`, not `"ShellCommandAssetComponent"`
        # -- every metaclass-mediated operation on `My` used to raise `AttributeError:
        # Unknown component: 'My'` before this existed. Falls back to `cls.__name__` only
        # as a defensive no-op for the (impossible in practice) case a stub was built
        # without this attribute.
        return _load_real_class(getattr(cls, "__dcc_stub_for__", cls.__name__))

    def __call__(cls, *args, **kwargs):
        return cls._resolve_real()(*args, **kwargs)

    def __instancecheck__(cls, instance):
        real = cls._resolve_real()
        # A missing/broken registry entry resolves to a non-class placeholder; nothing is an
        # instance of it. (Raising here would break every isinstance/issubclass against Component
        # in the process, since ABCs consult every registered subclass.)
        return isinstance(real, type) and isinstance(instance, real)

    def __subclasscheck__(cls, subclass):
        # `issubclass(SOMETHING, stub)` — answer True if SOMETHING is a
        # subclass of the real class this stub represents.
        real = cls._resolve_real()
        return isinstance(real, type) and issubclass(subclass, real)

    def __getattr__(cls, attr):
        # Fires for names NOT set on the stub class itself. This is where
        # `.get_model_cls()`, `.get_schema()`, `.model_fields`, `.model_json_schema()`
        # etc. route back to the real class after a lazy load.
        return getattr(cls._resolve_real(), attr)


def _get_component_base():
    """Import + cache the real `dagster.components.Component` base class.

    Dagster's YAML type resolver does `issubclass(cls, Component)`, so our
    stubs MUST inherit from the real base. Dagster is already imported by
    the time our discovery runs (Dagster loads code locations), so this is
    a one-time cost that doesn't add to the tax we're eliminating.
    """
    global _COMPONENT_BASE
    if _COMPONENT_BASE is None:
        from dagster.components import Component as _RealComponentBase
        _COMPONENT_BASE = _RealComponentBase
    return _COMPONENT_BASE


_COMPONENT_BASE = None


def _make_stub(name: str) -> type:
    """Build a per-component stub class. Cached in `_stubs`.

    Stubs INHERIT from `dagster.components.Component` (so
    `issubclass(stub, Component)` returns True via Python's normal MRO —
    metaclass `__subclasscheck__` doesn't fire on that direction). We
    override the specific class methods Dagster calls between discovery
    and instantiation (`get_model_cls`, `get_schema`, `get_spec`) to
    delegate to the real class. All other attribute access falls through
    to the metaclass `__getattr__` (also delegates).
    """
    if name in _stubs:
        return _stubs[name]

    _ComponentBase = _get_component_base()

    # Delegating classmethods. Each triggers a real-class load on first
    # call — but ONLY for the component(s) actually referenced in defs.yaml.
    def _delegate(method_name: str):
        def _fn(cls):
            real = _load_real_class(getattr(cls, "__dcc_stub_for__", cls.__name__))
            # Missing-deps placeholder — fall back to the real Component
            # base's default so snapshot builders don't crash on components
            # whose optional deps aren't installed. Real use raises via
            # the placeholder's __call__.
            if isinstance(real, _MissingDepsPlaceholder):
                if method_name == "get_model_cls":
                    return _get_missing_deps_attributes_model()
                return getattr(_ComponentBase, method_name)()
            # Some `_CLASS_PATHS` entries are non-Component submodels (e.g.
            # pydantic Field types used inside other components). They don't
            # implement Component's classmethods. Fall back to the base
            # default so `dg list` / snapshot builders can iterate the full
            # registry without KeyError'ing on non-Component names.
            m = getattr(real, method_name, None)
            if m is None or not callable(m):
                return getattr(_ComponentBase, method_name)()
            return m()
        return classmethod(_fn)

    def _load(cls, attributes, context):
        # `Component.load`'s default impl does `issubclass(cls, Resolvable)` —
        # against the STUB, which never inherits from the real class (that's
        # the whole point: avoid pulling in its MRO). That check is always
        # False for a stub, so the default falls through to `cls()` with NO
        # arguments instead of `cls.resolve_from_model(attributes)` — every
        # real component gets built with none of its configured attributes,
        # surfacing as "Field required" on every required field. Delegate
        # explicitly so the REAL class's `load` (and its real Resolvable
        # check) runs instead.
        real = _load_real_class(getattr(cls, "__dcc_stub_for__", cls.__name__))
        if isinstance(real, _MissingDepsPlaceholder):
            return real(attributes, context)
        load_fn = getattr(real, "load", None)
        if load_fn is None or not callable(load_fn):
            return _ComponentBase.load(attributes, context)
        return load_fn(attributes, context)

    ns: dict = {
        "__module__": "dagster_community_components",
        "__qualname__": name,
        # Which _CLASS_PATHS entry this stub represents -- read by _resolve_real/_delegate/_load
        # instead of cls.__name__, so a SUBCLASS of this stub (whose __name__ is its own name,
        # not this one) still resolves correctly. A plain class attribute set directly in this
        # namespace, found by ordinary MRO attribute lookup on any subclass -- never touches
        # metaclass __getattr__, so reading it never triggers a real-class load by itself.
        "__dcc_stub_for__": name,
        "__abstractmethods__": frozenset(),
        "__repr__": lambda self: f"<lazy {name} — real class loads on use>",
        # Delegate the classmethods Dagster calls during schema-building.
        # `Component.get_model_cls` returns EmptyAttributesModel by default
        # unless overridden — we NEED delegation so we get the real subclass's model.
        "get_model_cls": _delegate("get_model_cls"),
        "get_schema": _delegate("get_schema"),
        "get_spec": _delegate("get_spec"),
        "load": classmethod(_load),
    }
    # Dynamic metaclass composition to avoid conflict with Component's own
    # metaclass (typically pydantic's ModelMetaclass or ABCMeta).
    _base_meta = type(_ComponentBase)
    if issubclass(_LazyComponentMeta, _base_meta):
        composed = _LazyComponentMeta
    else:
        composed = type(
            "_LazyComponentComposedMeta",
            (_LazyComponentMeta, _base_meta),
            {},
        )
    stub = composed(name, (_ComponentBase,), ns)
    # ABC / pydantic sets __abstractmethods__ automatically based on
    # inherited abstract methods; clear it post-creation so
    # inspect.isabstract() returns False (discovery filter).
    stub.__abstractmethods__ = frozenset()
    _stubs[name] = stub
    return stub


# Small registry of top-level helper *functions* (not component classes).
# These resolve eagerly the first time they're imported — cheap because they
# live in the applicator module alongside `AutomationConditionApplicatorComponent`,
# and that module has no heavy transitive deps.
_HELPERS = {
    "rerank_with_priors":
        "dagster_community_components.resources.context_receipt_store.component:rerank",
    "context_asset":
        "dagster_community_components.resources.context_receipt_store.component:context_asset",
    "context_consumer":
        "dagster_community_components.resources.context_receipt_store.component:context_consumer",
    "check_context_consumption":
        "dagster_community_components.resources.context_receipt_store.component:check_context_consumption",
    "validate_context_consumption":
        "dagster_community_components.resources.context_receipt_store.component:validate_context_consumption",
    "context_health":
        "dagster_community_components.resources.context_receipt_store.component:context_health",
    "context_policies":
        "dagster_community_components.resources.context_receipt_store.component:context_policies",
    "receipts_impacted_by":
        "dagster_community_components.resources.context_receipt_store.component:impacted_receipts",
    "new_receipt_id":
        "dagster_community_components.resources.context_receipt_store.component:new_receipt_id",
    "ReceiptMiddleware":
        "dagster_community_components.resources.context_receipt_store.examples.fastmcp_receipt_middleware:ReceiptMiddleware",
    "KnowledgeSearch":
        "dagster_community_components.resources.context_receipt_store.component:KnowledgeSearch",
    "apply_rules":
        "dagster_community_components.assets.infrastructure.automation_condition_applicator.component:apply_rules",
    "defs_with_automation_rules":
        "dagster_community_components.assets.infrastructure.automation_condition_applicator.component:defs_with_automation_rules",
    "smart_retry":
        "dagster_community_components.assets.infrastructure.smart_retry.component:smart_retry",
    "lifecycle":
        "dagster_community_components.assets.infrastructure.lifecycle_wap.component:lifecycle",
    "data_contract":
        "dagster_community_components.assets.infrastructure.data_contract.component:data_contract",
    "check_specs_for_contract":
        "dagster_community_components.assets.infrastructure.data_contract.component:check_specs_for_contract",
    "requires_contract":
        "dagster_community_components.assets.infrastructure.data_contract.component:requires_contract",
    "contract_from_json_schema":
        "dagster_community_components.assets.infrastructure.data_contract.component:contract_from_json_schema",
    "profile_mapping_for_connection":
        "dagster_community_components.resources.dbt_command_resource.component:profile_mapping_for_connection",
    "cached":
        "dagster_community_components.assets.infrastructure.cached_asset.component:cached",
    "input_hash_cache_key_fn":
        "dagster_community_components.assets.infrastructure.cached_asset.component:input_hash_cache_key_fn",
    "profile":
        "dagster_community_components.assets.infrastructure.profile_asset.component:profile",
    "sla":
        "dagster_community_components.assets.infrastructure.sla_asset.component:sla",
    "timeout":
        "dagster_community_components.assets.infrastructure.timeout_asset.component:timeout",
    "log_prints":
        "dagster_community_components.assets.infrastructure.log_prints_asset.component:log_prints",
    "on_hooks":
        "dagster_community_components.assets.infrastructure.hooks_asset.component:on_hooks",
    "get_upstream_value":
        "dagster_community_components.assets.infrastructure.python_callable_asset.component:get_upstream_value",
    "af_gate":
        "dagster_community_components.assets.infrastructure.conditional_asset.component:af_gate",
    "af_guard":
        "dagster_community_components.assets.infrastructure.conditional_asset.component:af_guard",
    "af_finish":
        "dagster_community_components.assets.infrastructure.conditional_asset.component:af_finish",
    "AfSkip":
        "dagster_community_components.assets.infrastructure.conditional_asset.component:AfSkip",
    "StepOutcome":
        "dagster_community_components.assets.infrastructure.conditional_asset.component:StepOutcome",
    "throttle":
        "dagster_community_components.assets.infrastructure.throttle_asset.component:throttle",
    "dry_run":
        "dagster_community_components.assets.infrastructure.dry_run_asset.component:dry_run",
    "shadow":
        "dagster_community_components.assets.infrastructure.shadow_asset.component:shadow",
    "sensitive":
        "dagster_community_components.assets.infrastructure.sensitive_asset.component:sensitive",
    "snapshot":
        "dagster_community_components.assets.infrastructure.snapshot_asset.component:snapshot",
    "load_snapshot":
        "dagster_community_components.assets.infrastructure.snapshot_asset.component:load_snapshot",
    "partition_lock":
        "dagster_community_components.assets.infrastructure.partition_lock_asset.component:partition_lock",
    "budget":
        "dagster_community_components.assets.infrastructure.budget_asset.component:budget",
    "task":
        "dagster_community_components.assets.infrastructure.task_asset.component:task",
    "task_asset":
        "dagster_community_components.assets.infrastructure.task_asset.component:task_asset",
    "child_step":
        "dagster_community_components.assets.infrastructure.task_asset.component:child_step",
    "TaskCache":
        "dagster_community_components.assets.infrastructure.task_asset.component:TaskCache",
    "FilesystemTaskCache":
        "dagster_community_components.assets.infrastructure.task_asset.component:FilesystemTaskCache",
    "IOManagerBackedTaskCache":
        "dagster_community_components.assets.infrastructure.task_asset.component:IOManagerBackedTaskCache",
    "CachePolicy":
        "dagster_community_components.assets.infrastructure.task_asset.component:CachePolicy",
    "INPUTS":
        "dagster_community_components.assets.infrastructure.task_asset.component:INPUTS",
    "TASK_SOURCE":
        "dagster_community_components.assets.infrastructure.task_asset.component:TASK_SOURCE",
    "ROOT_RUN":
        "dagster_community_components.assets.infrastructure.task_asset.component:ROOT_RUN",
    "RUN_ONLY":
        "dagster_community_components.assets.infrastructure.task_asset.component:RUN_ONLY",
    "CROSS_RUN":
        "dagster_community_components.assets.infrastructure.task_asset.component:CROSS_RUN",
    "NO_CACHE":
        "dagster_community_components.assets.infrastructure.task_asset.component:NO_CACHE",
    "DEFAULT_CACHE_POLICY":
        "dagster_community_components.assets.infrastructure.task_asset.component:DEFAULT_CACHE_POLICY",
    "gather_async":
        "dagster_community_components.assets.infrastructure.task_asset.component:gather_async",
}


def __getattr__(name: str):
    """Return a lazy stub for `name`. Real class loads only on first use.

    See the `_LazyComponentMeta` docstring above for the design rationale
    (Dagster discovery walks `dir()` + `getattr` on every entry — returning
    real classes here would cost ~7 seconds of imports at every code-location
    load). The stub satisfies discovery cheaply; real load happens later.

    Helper functions in `_HELPERS` bypass the stub path and eagerly import,
    since they're called (not just discovered) and stub-wrapping a function
    would break the call site.
    """
    # Already-loaded real classes short-circuit — no stub wrapping needed
    # once the module has been imported. A cached _MissingDepsPlaceholder (e.g. from an
    # earlier discovery-time walk that already hit the missing-deps ImportError) is NOT a
    # real class — a caller doing dagster's own `isinstance(obj, type) and issubclass(obj,
    # Component)` type-resolution check (as `_get_component_class` does when actually
    # loading a YAML component of this type) would see a bare instance and raise its own
    # opaque "must be a subclass of dagster.Component" error before our placeholder's own
    # clear "missing optional dependency: ..." message ever gets a chance to raise. Return
    # the stub instead — it already knows how to delegate every classmethod/`.load()`/
    # `__call__` to the cached placeholder correctly.
    if name in _loaded:
        if isinstance(_loaded[name], _MissingDepsPlaceholder):
            return _make_stub(name)
        return _loaded[name]
    if name in _HELPERS:
        module_path, attr = _HELPERS[name].split(":")
        import importlib
        real = getattr(importlib.import_module(module_path), attr)
        _loaded[name] = real
        return real
    if name in _CLASS_PATHS:
        return _make_stub(name)
    raise AttributeError(
        f"module 'dagster_community_components' has no attribute {name!r}. "
        f"See https://dagster-component-ui.vercel.app/ for available components."
    )


# Opt-in escape hatch for LOCAL tooling (Dagster Designer sets it for its own
# `dg list defs` / `dg launch` subprocesses; nothing sets it in a deployed code
# location). When set, `dir()` reports nothing, so Dagster's entry-point
# discovery (`get_package_objects_in_module` walks `dir()`) finds no component
# types and skips building the "library JSON" -- a JSON schema for every one of
# the ~1,400 component types, imported and generated on EVERY definitions load
# (measured ~5.6s of a ~10s `dg list defs` on a 9-component project).
# `__getattr__` is untouched, so `type: dagster_community_components.X` in a
# defs.yaml still resolves. Leave it UNSET anywhere the component library
# should be advertised (Dagster+ code locations, `dg list components`).
SKIP_LIBRARY_JSON_ENV = "DAGSTER_COMMUNITY_COMPONENTS_SKIP_LIBRARY_JSON"


def __dir__() -> list[str]:
    import os

    if os.environ.get(SKIP_LIBRARY_JSON_ENV, "").strip().lower() in ("1", "true", "yes", "on"):
        return []
    return sorted(set(_CLASS_PATHS) | set(_loaded))


# `__all__` is intentionally EMPTY.
#
# Historically we listed every component class here (1000+ names) — but
# Dagster's plugin discovery walked `__all__` on code-location load and did
# `getattr(pkg, name)` for each entry, which triggered our lazy loader
# for EVERY component. That imported every component's module +
# transitive deps (pandas, polars, sklearn, litellm, mlflow, wandb,
# xgboost, ...) and cost ~7 seconds on cold interpreters. On Dagster+
# Serverless with non-isolated runs this was 25%+ of every run's wall
# time.
#
# Emptying `__all__` blocks the discovery walk. The lazy `__getattr__`
# below still resolves any class by name — from YAML (`type:
# dagster_community_components.PolarsPipelineComponent`) or from an
# explicit Python import (`from dagster_community_components import
# PolarsPipelineComponent`). Only star-imports break, which no sane
# code uses on a 1000-class registry anyway.
#
# `__dir__` (defined above) still returns the full list of registered
# class names so IDE completion + `dir()` in the REPL still work — that
# path does NOT trigger the lazy load.
__all__: list[str] = []
