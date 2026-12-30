# Pick the Best Moments of a Video

Finds the parts of a video worth sharing, from what is said in it. One row comes out per moment: when it starts and
ends, a title, and why it was picked.

The model only names lines of the transcript. The times are read from the transcript, so a clip starts and ends with
whole sentences and is never longer than `longest_seconds`. Moments don't overlap, and you get fewer than
`moments_per_video` when there aren't that many good ones.

## What it needs

- A transcript with times. Set `segments_column: segments` on `litellm_audio_transcription` (with `whisper-1`) or on
  `audio_transcriber` (on your own computer, no key). `audio_diarized_transcriber` writes one by default.
- A language model. Any that LiteLLM can reach: use `resource_key` for a LiteLLM connection in the project, or
  `model` with `api_key_env_var`.

It can't judge a video nobody speaks in: those are counted in `videos_without_speech` and give no rows.

## Shorts from long videos

```yaml
type: dagster_community_components.LiteLLMAudioTranscriptionComponent
attributes: {asset_name: talk_transcripts, upstream_asset_key: talks, audio_path_column: local_path, model: whisper-1, segments_column: segments, api_key_env_var: OPENAI_API_KEY}
---
type: dagster_community_components.VideoMomentPickerComponent
attributes: {asset_name: talk_moments, upstream_asset_key: talk_transcripts, model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY}
---
type: dagster_community_components.VideoClipMakerComponent
attributes: {asset_name: talk_shorts, upstream_asset_key: talk_moments, output_dir: shorts}
```

## Fields

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_name` | string | required | Output asset name. |
| `upstream_asset_key` | string | required | The transcripts, one row per video. |
| `segments_column` | string | `segments` | Column with what was said and when: a list of {start_seconds, end_seconds, text}, as the transcription steps write it. |
| `looking_for` | string | `Moments that make sense on their own and would make someone stop scrolling: a surprising fact, a strong opinion, a good story, a useful tip or a funny line.` | What makes a good moment, in your own words. |
| `moments_per_video` | integer | `3` | The most moments to pick from one video. You get fewer when there aren't that many good ones. |
| `shortest_seconds` | number | `15` | No moment is shorter than this. |
| `longest_seconds` | number | `60` | No moment is longer than this. |
| `model` | string | `gpt-5.4-mini` | The language model, the way LiteLLM names it, e.g. 'gpt-5.4-mini', 'claude-sonnet-5-6', 'mistral/mistral-large-latest' or 'nvidia_nim/meta/llama-3.3-70b-instruct'. |
| `resource_key` | string | - | Name (resource_key) of a LiteLLM connection in this project. Its login is used instead of the connection settings here. |
| `api_key_env_var` | string | - | Env var with the model provider's API key, e.g. OPENAI_API_KEY. |
| `api_base_env_var` | string | - | Env var with a custom API address, for a proxy, a gateway or a model on this computer. |
| `on_error` | string | `skip` | When one video can't be done: 'skip' goes on with the others (it still fails when none worked). 'fail' stops at the first one. |
| `group_name` | string | - | Asset group name. |
| `description` | string | - | Asset description. |
