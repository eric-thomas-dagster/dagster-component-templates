# Sentiment Analyzer Component

> **🔑 API key required.** This component calls an LLM provider. Set `OPENAI_API_KEY` for OpenAI (default), or configure an alternate provider (Anthropic / Azure OpenAI / Ollama / etc.) via the component's `provider`, `model`, and `api_key_env_var` fields. See the schema for the exact field names this component exposes.

Analyze sentiment using LLMs (GPT/Claude) or transformer models (DistilBERT, RoBERTa). Supports aspect-based sentiment, emotion detection, and custom sentiment categories.

## Purpose

The Sentiment Analyzer Component analyzes the emotional tone and sentiment of text. It supports both local transformer models (no API required) and LLM-based analysis for more nuanced, customizable sentiment detection.

## Features

- **Dual Methods**: Transformer-based (fast, local) or LLM-based (flexible, nuanced)
- **Custom Categories**: Define your own sentiment categories
- **Aspect-Based Sentiment**: Analyze sentiment for specific aspects (LLM only)
- **Emotion Detection**: Detect specific emotions beyond positive/negative (LLM only)
- **Confidence Scores**: Get confidence scores for predictions
- **Batch Processing**: Efficient processing of large datasets
- **Multi-language Support**: With appropriate models
- **Reasoning**: Get explanations for sentiment classifications (LLM only)

## Use Cases

1. **Customer Feedback Analysis**: Analyze reviews, surveys, support tickets
2. **Social Media Monitoring**: Track brand sentiment on social platforms
3. **Product Review Analysis**: Understand customer opinions
4. **Content Moderation**: Flag negative or toxic content
5. **Market Research**: Analyze consumer sentiment
6. **Employee Feedback**: Analyze employee satisfaction surveys

## Prerequisites

### Transformer Method (Local)
- **Python Packages**: `transformers>=4.30.0`, `torch>=2.0.0`, `pandas>=1.5.0`
- **No API Key Required**

### LLM Method
- **Python Packages**: `openai>=1.0.0` or `anthropic>=0.18.0`, `pandas>=1.5.0`
- **API Key**: OpenAI or Anthropic API key

## Configuration

### Transformer Method (Default, No API)

Fast, local sentiment analysis:

```yaml
type: dagster_community_components.SentimentAnalyzerComponent
attributes:
  asset_name: review_sentiment
  method: transformer
  model: distilbert-base-uncased-finetuned-sst-2-english
  input_column: review_text
  sentiment_label_column: sentiment
  sentiment_score_column: confidence
  sentiment_categories: "positive,negative"
  batch_size: 32
```

### LLM Method (GPT-4)

More flexible and customizable:

```yaml
type: dagster_community_components.SentimentAnalyzerComponent
attributes:
  asset_name: feedback_sentiment
  method: llm
  provider: openai
  model: gpt-4-turbo
  api_key: "${OPENAI_API_KEY}"

  input_column: feedback_text
  sentiment_label_column: sentiment
  sentiment_score_column: confidence

  sentiment_categories: "very positive,positive,neutral,negative,very negative"

  temperature: 0.0
  max_tokens: 100
```

### Aspect-Based Sentiment (LLM Only)

Analyze sentiment for specific aspects:

```yaml
type: dagster_community_components.SentimentAnalyzerComponent
attributes:
  asset_name: product_sentiment
  method: llm
  provider: openai
  model: gpt-4-turbo
  api_key: "${OPENAI_API_KEY}"

  input_column: review_text

  sentiment_categories: "positive,negative,neutral"

  # Aspect-based analysis
  aspect_based: true
  aspects: "quality,price,design,customer_service,shipping"

  temperature: 0.0
```

Output includes `aspect_sentiments` column:
```json
{
  "quality": "positive",
  "price": "negative",
  "design": "positive",
  "customer_service": "neutral",
  "shipping": "positive"
}
```

### Emotion Detection (LLM Only)

Detect specific emotions:

```yaml
type: dagster_community_components.SentimentAnalyzerComponent
attributes:
  asset_name: emotion_analysis
  method: llm
  provider: anthropic
  model: claude-3-5-sonnet-20241022
  api_key: "${ANTHROPIC_API_KEY}"

  input_column: text

  sentiment_categories: "positive,negative,neutral"

  # Emotion detection
  detect_emotions: true
  emotion_categories: "joy,anger,sadness,fear,surprise,disgust,trust"

  # Get reasoning
  return_reasoning: true
```

### Custom Sentiment Categories

Define your own categories:

```yaml
type: dagster_community_components.SentimentAnalyzerComponent
attributes:
  asset_name: custom_sentiment
  method: llm
  provider: openai
  model: gpt-4-turbo
  api_key: "${OPENAI_API_KEY}"

  input_column: text

  # Custom categories for your domain
  sentiment_categories: "enthusiastic,satisfied,neutral,disappointed,angry"
```

### With Confidence Threshold

Filter uncertain predictions:

```yaml
type: dagster_community_components.SentimentAnalyzerComponent
attributes:
  asset_name: high_confidence_sentiment
  method: transformer
  model: cardiffnlp/twitter-roberta-base-sentiment

  input_column: tweet_text

  sentiment_categories: "positive,negative,neutral"

  # Only keep predictions with confidence > 0.7
  confidence_threshold: 0.7  # Below this = "uncertain"
```

## Model Recommendations

### Transformer Models (Local)

| Model | Best For | Speed | Quality |
|-------|----------|-------|---------|
| distilbert-base-uncased-finetuned-sst-2-english | General sentiment | Fast | Good |
| cardiffnlp/twitter-roberta-base-sentiment | Social media | Medium | Very Good |
| nlptown/bert-base-multilingual-uncased-sentiment | Multi-language | Medium | Good |

### LLM Models

| Model | Best For | Cost |
|-------|----------|------|
| GPT-4-turbo | Complex, nuanced analysis | High |
| GPT-3.5-turbo | Fast, cost-effective | Low |
| Claude 3.5 Sonnet | Detailed reasoning | Medium |
| Claude 3 Haiku | Fast, cheap | Very Low |

## Configuration Options

### Required Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `asset_name` | string | Name of output asset |

### Method Selection

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `method` | string | `transformer` | Method: transformer, llm |
| `model` | string | `None` | Model name |
| `provider` | string | `None` | LLM provider (openai, anthropic) |
| `api_key` | string | `None` | API key for LLM |

### Input/Output

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `input_column` | string | `text` | Column with text |
| `sentiment_label_column` | string | `sentiment_label` | Column for label |
| `sentiment_score_column` | string | `sentiment_score` | Column for confidence |
| `sentiment_categories` | string | `positive,negative,neutral` | Sentiment categories |

### Advanced Features

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `aspect_based` | bool | `false` | Enable aspect-based sentiment (LLM only) |
| `aspects` | string | `None` | Comma-separated aspects |
| `detect_emotions` | bool | `false` | Detect emotions (LLM only) |
| `emotion_categories` | string | `joy,anger,sadness...` | Emotions to detect |
| `return_reasoning` | bool | `false` | Return explanation (LLM only) |
| `confidence_threshold` | float | `None` | Min confidence (0.0-1.0) |

### Performance

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `batch_size` | int | `32` | Processing batch size |
| `temperature` | float | `0.0` | LLM temperature |
| `max_tokens` | int | `100` | Max LLM tokens |

## VADER (`method: vader`)

`method: vader` scores each text with the VADER lexicon (the `vaderSentiment` package). It is deterministic, offline and needs no model download. `sentiment_score` is the compound score in [-1, 1], and `sentiment_label` is `positive` at >= 0.05, `negative` at <= -0.05, else `neutral`. A Null text scores 0. Alteryx Intelligence Suite's Sentiment Analysis tool is VADER-based.

## Choosing a Method

### Use Transformer When:
- You need fast processing
- You want no API costs
- You have standard sentiment categories
- You're processing large volumes

### Use LLM When:
- You need custom sentiment categories
- You want aspect-based sentiment
- You need emotion detection
- You want reasoning/explanations
- You need nuanced analysis

## Integration with Other Components

### Upstream Components

Works with any component producing text:
- CSV File Ingestion
- Database Query
- API Ingestion components
- OpenAI/Anthropic LLM outputs

### Downstream Components

Use sentiment results with:
- **DataFrame Transformer**: Filter by sentiment, aggregate
- **Database Writer**: Store results
- **Visualization**: Chart sentiment distribution
- **Alerting**: Alert on negative sentiment

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset that will hold the sentiment analysis results |
| `upstream_asset_key` | `Union[str, List[str]]` | Upstream asset key providing a DataFrame with text to analyze |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here. |
| `api_key` | `str` | — | API key for LLM method. Use ${OPENAI_API_KEY} or ${ANTHROPIC_API_KEY} |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `batch_size` | `int` | `32` | Batch size for processing |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | `"sentiment_analysis"` | Asset group for organization |
| `owners` | `List[str]` | — | Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set. |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']} |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in ONE run: the component processes each partition key in the range in turn (filtering upstream rows by partition_da… _(full docs in schema.json + component README)_ |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime). |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am). |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter upstream DataFrame to the current date partition key. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b,customer_c'. |
| `partition_static_dim` | `str` | — | Dimension name for the static axis in multi-partitioning, e.g. 'customer' or 'region'. |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter upstream DataFrame to the current static partition dimension (e.g. 'customer_id'). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `model` | `str` | — | Model name. LLM: gpt-4, claude-3-5-sonnet. Transformer: distilbert-base-uncased-finetuned-sst-2-english, cardiffnlp/twitter-roberta-base-sentiment |
| `input_column` | `Union[str, int]` | `"text"` | Column name containing text to analyze |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `method` | `str` | `"transformer"` | Analysis method: llm (GPT/Claude), transformer (local models), or vader (the VADER lexicon from the vaderSentiment package: deterministic, no model download; score = the compound score in [-1, 1], label positive at >= 0… _(full docs in schema.json + component README)_ |
| `provider` | `str` | — | LLM provider: openai, anthropic (only for method=llm) |
| `sentiment_label_column` | `Union[str, int]` | `"sentiment_label"` | Column name for sentiment label (e.g., positive, negative) |
| `sentiment_score_column` | `Union[str, int]` | `"sentiment_score"` | Column name for sentiment confidence score (0.0-1.0) |
| `sentiment_categories` | `str` | `"positive,negative,neutral"` | Comma-separated sentiment categories |
| `aspect_based` | `bool` | `false` | Enable aspect-based sentiment analysis (LLM only) |
| `aspects` | `str` | — | Comma-separated aspects to analyze (e.g., 'quality,price,service') |
| `detect_emotions` | `bool` | `false` | Detect specific emotions (joy, anger, sadness, etc.) - LLM only |
| `emotion_categories` | `str` | `"joy,anger,sadness,fear,surprise"` | Comma-separated emotion categories to detect |
| `return_reasoning` | `bool` | `false` | Return reasoning/explanation for sentiment (LLM only) |
| `confidence_threshold` | `float` | — | Minimum confidence threshold (0.0-1.0). Below this = 'uncertain' |
| `temperature` | `float` | `0.0` | Temperature for LLM (0.0 = deterministic). With Anthropic, ignored on current Claude models (Fable, Opus 5.x / 4.7 / 4.8, Sonnet 5.x, Haiku 5.x) and by Anthropic SDK 2.x, which reject sampling parameters. |
| `max_tokens` | `int` | `100` | Max tokens for LLM response |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when `include_preview_metadata` is True. For long DataFrames (>10x preview_rows), a random sample is used so the preview reflects the data distribution; otherwise head() is used. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |

[//]: # (FIELDS:END)

## Example Pipelines

### Customer Feedback Pipeline

```yaml
# 1. Load feedback
- type: dagster_community_components.CSVFileIngestionComponent
  attributes:
    asset_name: customer_feedback
    file_path: "data/feedback.csv"

# 2. Analyze sentiment
- type: dagster_community_components.SentimentAnalyzerComponent
  attributes:
    asset_name: sentiment_analyzed
    method: transformer
    model: distilbert-base-uncased-finetuned-sst-2-english
    input_column: feedback_text
    sentiment_categories: "positive,negative,neutral"
    confidence_threshold: 0.7

# 3. Store results
- type: dagster_community_components.DuckDBTableWriterComponent
  attributes:
    asset_name: feedback_stored
    table_name: analyzed_feedback
```

### Product Review Analysis with Aspects

```yaml
# 1. Load reviews
- type: dagster_community_components.DatabaseQueryComponent
  attributes:
    asset_name: product_reviews
    query: "SELECT id, product_id, review_text FROM reviews WHERE created_at > NOW() - INTERVAL '7 days'"

# 2. Aspect-based sentiment
- type: dagster_community_components.SentimentAnalyzerComponent
  attributes:
    asset_name: review_sentiment
    method: llm
    provider: openai
    model: gpt-4-turbo
    api_key: "${OPENAI_API_KEY}"
    input_column: review_text
    aspect_based: true
    aspects: "quality,price,performance,design,value_for_money"
    return_reasoning: true
```

## Best Practices

1. **Start with Transformers**: Use transformer models for prototyping (free, fast)
2. **Use LLMs for Complex Cases**: Switch to LLMs when you need customization
3. **Set Confidence Thresholds**: Filter low-confidence predictions
4. **Batch Processing**: Use appropriate batch sizes for your hardware/API
5. **Monitor Sentiment Trends**: Track sentiment over time
6. **Custom Categories**: Define categories that match your business needs
7. **Aspect-Based for Details**: Use aspect-based analysis for product feedback

## Troubleshooting

### Low Confidence Scores

- Use more specific sentiment categories
- Try a better model (e.g., GPT-4 instead of GPT-3.5)
- Increase training data for transformer models
- Check if text is ambiguous

### Incorrect Classifications

- Review sentiment categories (too broad/narrow?)
- Add examples in LLM prompts (few-shot learning)
- Try a different model
- Check for sarcasm or context-dependent language

### Slow Processing

- Use transformer method instead of LLM
- Increase `batch_size`
- Use faster models (DistilBERT, Claude Haiku)
- Process in parallel

### High Costs (LLM)

- Switch to transformer method
- Use GPT-3.5-turbo or Claude Haiku
- Reduce `max_tokens`
- Process only high-priority items

## Metadata

The component provides:

- `method`: Method used (transformer/llm)
- `model`: Model name
- `num_analyzed`: Number of texts analyzed
- `sentiment_distribution`: Count by sentiment
- `average_confidence`: Average confidence score
- `categories`: Sentiment categories used
- `aspect_based`: Whether aspect-based (if enabled)
- `emotion_detection`: Whether emotions detected (if enabled)

## Support

For issues or questions:
- Transformers Documentation: https://huggingface.co/docs/transformers
- OpenAI Documentation: https://platform.openai.com/docs
- Anthropic Documentation: https://docs.anthropic.com
- Dagster Documentation: https://docs.dagster.io

## Asset Dependencies & Lineage

This component supports a `deps` field for declaring upstream Dagster asset dependencies:

```yaml
attributes:
  # ... other fields ...
  deps:
    - raw_orders              # simple asset key
    - raw/schema/orders       # asset key with path prefix
```

`deps` draws lineage edges in the Dagster asset graph without loading data at runtime. Use it to express that this asset depends on upstream tables or assets produced by other components.

Dependencies can also be wired externally via `map_resolved_asset_specs()` in `definitions.py` — the same approach used by [Dagster Designer](https://github.com/eric-thomas-dagster/dagster_designer).

## Reasoning models (Qwen3, DeepSeek-R1, ...)

Reasoning models inline their chain of thought as `<think>...</think>`. The component strips it from the model's reply *before* parsing/storing, so the output is the clean answer (non-reasoning models are unaffected). Set `include_reasoning: true` to keep the thinking: The model's `<think>` block is stripped before JSON parsing, so reasoning models (Qwen3, DeepSeek-R1 via Ollama's OpenAI-compatible endpoint, e.g. `OPENAI_BASE_URL=http://localhost:11434/v1`) work; the thinking itself is discarded here.
