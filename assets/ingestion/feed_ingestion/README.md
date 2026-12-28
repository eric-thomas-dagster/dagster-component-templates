# Read News Feeds

Reads what is new from blogs, news sites, podcasts, YouTube channels and release pages into one table. No key needed.

They all publish a feed (RSS or Atom). Give the feed's address, or the address of the page itself: most pages say where
their feed is, and this looks it up.

| To follow | Give it |
|---|---|
| A blog or news site | Its address |
| A YouTube channel | `https://www.youtube.com/@name` (the titles and descriptions of its videos) |
| A project's releases on GitHub | `https://github.com/owner/name/releases.atom` |

One row comes out per item, newest first: `feed`, `title`, `link`, `text`, `author`, `published`, `id` and `feed_url`.
Many feeds only carry the start of an article, so `text` can be short.

One feed that can't be read doesn't stop the others. The number that failed is on the run, and it fails when none
could be read.

## A daily digest

```yaml
type: dagster_community_components.FeedIngestionComponent
attributes:
  asset_name: news
  feeds: [https://dagster.io/blog, https://github.com/dagster-io/dagster/releases.atom]
  newer_than_days: 1
```

To start a run as soon as something is published, use `rss_feed_sensor`.

## Google News

Give it subjects in `news_about`. It takes up to 100 articles for each, with the paper in `author` and the article's own
address in `link`. Everything a Google News search takes works: `"Acme Coffee" -recipe`, `site:reuters.com buses`.

```yaml
type: dagster_community_components.FeedIngestionComponent
attributes:
  asset_name: bus_news
  news_about: [electric buses]
  news_language: en-US
  newer_than_days: 7
  read_articles: true
```

Google News only gives headlines. `read_articles` opens each article for its text. Google has no official way to ask where
its links go, and it limits how often it is asked; when it doesn't answer, `link` keeps the Google News address and the log says how many. Addresses of Google
News or Bing News feeds in `feeds` get the same treatment.

## Fields

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_name` | string | required | Output asset name. |
| `feeds` | array | - | The feeds to read (RSS or Atom), or the pages they belong to: a blog, a YouTube channel, a podcast. When a page says where its feed is, that feed is read. Leave empty to only follow news_about. |
| `news_about` | array | - | Subjects to follow in Google News, e.g. 'electric buses' or '"Acme Coffee" -recipe'. Up to 100 articles each, with the paper's name and the article's own address. |
| `news_language` | string | `en-US` | Language and country of the news, like en-US, en-GB, de-DE or da-DK. |
| `read_articles` | boolean | `false` | Also open each article and take its text, when the feed only has a line or none. Google News has none. Articles that can't be read, like those behind a paywall, keep what the feed says. |
| `max_items_per_feed` | integer | `20` | The most items to take from each feed or subject, newest first. |
| `newer_than_days` | number | - | Only items from the last so many days. Items without a date are kept. Leave empty for everything the feed has. |
| `keywords` | array | - | Only items that mention one of these, in the title or the text. Leave empty for all of them. |
| `max_text_characters` | integer | `5000` | Cut each item's text after this many characters. 0 keeps all of it. |
| `on_error` | string | `skip` | When one feed can't be read: 'skip' goes on with the others (it still fails when none could be read). 'fail' stops at the first one. |
| `timeout_seconds` | number | `30` | Seconds to wait for each address to answer. |
| `group_name` | string | - | Asset group name. |
| `description` | string | - | Asset description. |
