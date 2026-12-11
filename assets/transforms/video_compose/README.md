# Video Compose

Join per-scene clips, voice-overs and captions into one MP4, and write a page that plays it.

Upstream is a DataFrame with one row per scene and a clip path column (`video_path`, as `veo_video_generation`
writes). The voice-over can sit in the same rows (`audio_path`) or come from a second asset joined by position
(`audio_asset_key`, e.g. `litellm_text_to_speech`). For each scene the component:

1. scales and crops the clip to the output frame (`9:16` 720x1280, `16:9` 1280x720, `1:1` 1080x1080),
2. lays the narration over it, holding the last frame when the narration runs longer than the clip (`extend_to_audio`),
3. burns in the caption (`caption_column`), drawn with Pillow so no font file has to exist on the machine,

then joins the scenes into one H.264/AAC MP4 (`video.mp4`). Rows without a clip file are skipped and counted.

It also writes `index.html` (player + storyboard), `storyboard.json` and, with `keep_history`, `archive/<date>.mp4`,
and returns `{output_dir, files, video_path, duration_seconds, scenes}`: the same shape as `html_dashboard`, so
`static_site_publish` can publish the page as-is.

## ffmpeg

`ffmpeg_path`, else the `ffmpeg` on PATH, else the static binary bundled with `imageio-ffmpeg` (in
`requirements.txt`), so Dagster+ Serverless needs no system install.

## Example: weekly release video

```yaml
type: dagster_community_components.VideoComposeComponent
attributes:
  asset_name: release_video
  upstream_asset_key: release_clips
  audio_asset_key: release_voiceover
  caption_column: caption
  aspect_ratio: "9:16"
  output_dir: out/release_video/site
  title: This week in Dagster and Prefect
---
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: release_video_published
  upstream_asset_key: release_video
  target: github_pages
  repo: your-org/release-video
  github_token_env_var: GITHUB_TOKEN
```
