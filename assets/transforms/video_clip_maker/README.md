# Cut and Caption Videos

Cuts a clip out of a video for every row, shapes it for phones and shows the words on screen as they are said.

- **Shape.** `9:16` for Shorts, Reels and TikTok, `1:1` or `4:5` for feeds, `16:9` for wide, `same` to leave it.
- **Fit.** `fill` cuts off the sides (`keep_side` says which part stays). `whole` keeps the whole picture over a blurred
  background, which suits screen recordings and slides.
- **Captions.** From a transcript with times (`segments_column`): a few words at a time, in white with a dark edge. An
  `.srt` file is saved next to each clip.
- **Title.** `title_seconds: 3` shows the clip's title at the top for the first three seconds.
- **Whole videos.** Without `start_seconds` and `end_seconds` it takes the whole video, so with `shape: same` it simply
  adds subtitles.

A row that can't be done keeps its place and says why in `clip_error`. The step fails only when no clip could be made.

## ffmpeg

Uses the ffmpeg on this machine when there is one, else the one that comes with `imageio-ffmpeg` (in
`requirements.txt`), so there is nothing to install by hand and it works on Dagster+ Serverless. There, files saved in
`output_dir` are gone after the run unless a later step sends them somewhere.

## Letters

Captions use a bold font from the machine that has every letter in the text. If there is none, set `caption_font`.
Scripts written right to left, such as Arabic, need Pillow with Raqm to be joined up properly.

## Fields

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_name` | string | required | Output asset name. |
| `upstream_asset_key` | string | required | One row per clip: which video, and from when to when (e.g. from video_moment_picker). |
| `video_column` | string | `local_path` | Column with the path of the video on this machine. |
| `start_column` | string | `start_seconds` | Column with where the clip starts, in seconds. Empty, or no such column: the start of the video. |
| `end_column` | string | `end_seconds` | Column with where the clip ends, in seconds. Empty, or no such column: the end of the video. |
| `title_column` | string | `title` | Column with the clip's title, used in its file name. |
| `shape` | string | `9:16` | The shape of the clip: 9:16 for Shorts, Reels and TikTok, 1:1 or 4:5 for feeds, 16:9 for wide, or 'same' as the video. |
| `fit` | string | `fill` | When the shape is different: 'fill' cuts off the sides, 'whole' keeps the whole picture over a blurred background (better for screen recordings and slides). |
| `keep_side` | string | `center` | With 'fill', which part of the picture to keep. |
| `captions` | boolean | `True` | Show the words on screen as they are said. |
| `segments_column` | string | `segments` | Column with what was said and when: a list of {start_seconds, end_seconds, text}, as the transcription steps write it. No such column: no captions. |
| `caption_position` | string | `bottom` | Where the words go. |
| `caption_size` | integer | `80` | Size of the words, in pixels on a 1080 wide video. |
| `caption_max_letters` | integer | `22` | About how many letters to show at once. |
| `caption_font` | string | - | Path of a font file (.ttf or .otf). Empty: a bold font from this machine. |
| `title_seconds` | number | `0` | Show the clip's title at the top for this many seconds at the start. 0: don't show it. |
| `output_dir` | string | required | Folder to save the clips in. |
| `ffmpeg_binary` | string | `ffmpeg` | ffmpeg to use. Leave as it is to use this machine's, or the one that comes with this step. |
| `group_name` | string | - | Asset group name. |
| `description` | string | - | Asset description. |
