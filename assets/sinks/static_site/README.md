# StaticSiteComponent

Builds a small, good-looking static **website** from your data, with **the same design every run**. Only the content changes.

One component covers five kinds of site, picked with `site_type`:

| `site_type` | What you get | Good for |
|---|---|---|
| `blog` | An index of posts, one page per post, `feed.xml` (RSS) and an archive that grows from run to run (`keep_posts`). | A weekly newsletter or recipe post, a research digest, AI-written articles. |
| `directory` | A searchable card grid with filter chips, a sort menu, optional `#1, #2…` ranks (`rank_by`) and optional detail pages. | Vendor or tool catalogs, camp or listing finders, "Hot or Not" leaderboards, house hunts. |
| `landing` | A hero, stats, features, sections, testimonials, an FAQ, a call to action and an optional **sign-up / registration form**. | Camp registration, an event page, a product launch. |
| `changelog` | Releases with typed changes (added / fixed / changed / removed / security), plus `feed.xml`. | Release notes built from merged PRs or a tickets table. |
| `map` | Points on an interactive Leaflet + OpenStreetMap map, with a clickable side list. | Incidents, listings, store sites, shipwrecks. |

Content comes from two inputs; set at least one:

- **`upstream_asset_key`**: a DataFrame (or list of dicts) with one row per post / item / change / point. Map your column names with `columns`, e.g. `{title: name, image: photo_url, lat: latitude}`.
- **`content_asset_key`**: a **site document**, usually an `agentic_pipeline` step with `op: extract`. A dict or JSON string works too. The model writes words, never HTML. A landing page needs this input.

Each run writes these files to `output_dir`:

- `index.html`, plus `posts/<slug>.html` (blog) or `items/<slug>.html` (directory with `detail_pages`).
- `feed.xml` (blog, changelog) and `sitemap.xml` (when `base_url` is set).
- `data.json`, and `posts.json` for the blog archive.

The asset value, `{output_dir, index_path, files, pages}`, feeds **`static_site_publish`**, which hosts the site on GitHub Pages, Netlify, Vercel, S3/CloudFront, GCS, Azure or a folder.

Text fields allow light markdown: `**bold**`, `*italic*`, `` `code` `` and `[links](https://…)`. Post and detail bodies also allow `##` headings, lists and `>` quotes. Everything else is HTML-escaped. Links must be http(s), mailto or relative; `javascript:` URLs are dropped.

## Site document shapes

Every key is optional. `site_title`, `tagline`, `intro`, `page_title`, `description` and `footer` override the matching fields for any site type.

```yaml
# landing
hero: {eyebrow, headline, subhead, image, cta: {label, href}, secondary: {label, href}}
stats: [{value, label}]
features_title: ...
features_intro: ...
features: [{icon, title, body}]          # icon: an emoji
sections: [{heading, body}]              # body: markdown
testimonials: [{quote, name, role}]
form:
  action: https://formspree.io/f/xxxx    # a form endpoint you own; https only
  title: Register
  intro: ...
  submit_label: Reserve a spot
  note: ...
  fields: [{name, label, type: text|email|tel|number|date|select|textarea|checkbox, options, required, full}]
faq_title: ...
faq: [{q, a}]
cta: {headline, body, label, href}

# blog:      posts: [{title, date, author, summary, body, image, tags, slug, sources: [{title, url}]}]
#            or a single post: {title, body, ...}
# directory: items: [{title, subtitle, summary, body, image, url, badge, score, tags, ...}]
# changelog: entries: [{version, date, title, summary, changes: [{type, text}]}]
# map:       points: [{title, subtitle, summary, lat, lon, url, color}]
```

Rows and document entries are combined: posts, items, changes and points from both inputs all appear.

## Recipes

**A camp finder with filters and detail pages, refreshed daily:**

```yaml
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: camp_directory_site
  site_type: directory
  output_dir: out/camps_site
  upstream_asset_key: camps
  columns: {title: name, image: photo_url, url: website}
  site_title: Bay Area Summer Camps
  noun: camps
  filters: [category, city]
  sort_by: [rating, price]
  fields: [price, weeks, rating]
  detail_pages: true
```

**A leaderboard ("Hot or Not"):** a `directory` with `rank_by: votes`, `columns: {score: votes}` and `sort_by: [votes]`.

**A weekly AI-written post:** an `agentic_pipeline` step writes `{title, summary, body, tags}`. Point `content_asset_key` at it with `site_type: blog`. Keep `output_dir` on persistent storage, or publish with `static_site_publish` and restore `posts.json`, so last week's posts stay listed.

**Camp registration:** a `landing` document with a `form` block. The page is static, so the form posts to a form service you own (Formspree, Tally, Basin, a Supabase or Airtable webhook). Dagster can ingest those submissions on a schedule. Without `form.action`, the submit button stays disabled.

**Shipwrecks on a map:** `site_type: map` with `columns: {lat: latitude, lon: longitude}`. `fields: [depth_m]` adds values to each popup, and a `color` column (hex) colors each marker.

## Make it look the way you want

- `theme: light | dark | auto`. `auto` follows each visitor's system setting. `theme_toggle: true` adds a header switch, and the choice is saved per browser.
- `accent`, plus `colors` to override `accent, bg, surface, card, border, text, muted`.
- `font_family`, `custom_css`, `logo_url` and `nav` links.

## Your own template, e.g. hosted on GitHub

Copy [`template.html.j2`](template.html.j2), change it, commit it, and set `template_url` to its raw URL. It is fetched every run. For a private repo, set `template_token_env_var` to an env var holding a token. The template gets `kind` (`blog_index`, `article`, `directory`, `detail`, `landing`, `changelog` or `map`), `site`, `page`, the style fields and the kind's data. The filters are `md`, `rich`, `host` and `json`. The built-in template sticks to syntax that both Jinja2 and Nunjucks render, which is what lets the DCC agent show a live preview of it.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset this component creates. |
| `site_type` | `Literal['blog', 'directory', 'landing', 'changelog', 'map']` | blog (posts + RSS), directory (searchable cards), landing (hero, features, form), changelog (releases + RSS) or map (Leaflet). |
| `output_dir` | `str` | Folder to write the site into (index.html, pages, feed.xml, sitemap.xml, data.json). |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `base_url` | `str` | — | Public URL of the site, e.g. https://acme.github.io/news/ -- used for absolute links in feed.xml and sitemap.xml. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group name. |
| `description` | `str` | — | Asset description. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `filters` | `List[str]` | — | directory: columns to offer as filter chips, e.g. [category, city]. |
| `sort_by` | `List[str]` | — | directory: columns offered in the sort menu (numbers sort high to low). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `str` | — | DataFrame (or list of dicts) with one row per post / item / change / point. |
| `content_asset_key` | `str` | — | Document asset (dict / JSON / agentic_pipeline op: extract): landing page content, posts, entries, points, or intro text. Shapes are in the README. |
| `columns` | `Dict[str, str]` | — | Map page fields to your column names, e.g. {title: name, image: photo_url, lat: latitude}. Fields: title, subtitle, summary, body, image, url, date, author, tags, badge, score, slug, lat, lon, color, version, type, text. |
| `site_title` | `str` | `"My site"` | Site name in the header and browser tab. |
| `tagline` | `str` | — | Small line above page titles. |
| `page_title` | `str` | — | Heading of the main page (defaults to the site title). |
| `intro` | `str` | — | Intro text under the heading (markdown; the document's intro wins). |
| `nav` | `List[NavLink]` | — | Header links: [{label, href}]. |
| `footer` | `str` | — | Footer text (markdown links allowed). |
| `logo_url` | `str` | — | Logo image URL shown next to the site title. |
| `noun` | `str` | — | directory: what the items are, e.g. 'camps' ('Search 42 camps…'). |
| `fields` | `List[str]` | — | directory/map: extra columns shown on each card as label/value. |
| `rank_by` | `str` | — | directory: rank items by this column, highest first, and show #1, #2 ... (leaderboards). |
| `detail_pages` | `bool` | `false` | directory: write a page per item (items/<slug>.html) and link cards to it. |
| `max_items` | `int` | `500` | Most rows / posts / points rendered. |
| `keep_posts` | `bool` | `true` | blog: remember posts across runs in output_dir/posts.json, so a weekly post builds up an archive. Keep output_dir on persistent storage for this. |
| `theme` | `Literal['light', 'dark', 'auto']` | `"light"` | Color theme; auto follows each visitor's system setting. |
| `theme_toggle` | `bool` | `false` | Add a light/dark switch to the header (choice saved per browser). |
| `accent` | `str` | `"#4f46e5"` | Accent color (CSS hex). |
| `colors` | `Dict[str, str]` | — | Override colors: accent, bg, surface, card, border, text, muted. |
| `font_family` | `str` | — | CSS font-family, e.g. 'Georgia, serif'. |
| `custom_css` | `str` | — | Extra CSS appended to the built-in styles. |
| `template_url` | `str` | — | Fetch the template from this https URL every run (e.g. a raw GitHub link to your copy of template.html.j2). |
| `template_token_env_var` | `str` | — | template_url in a private repo: env var with a token sent as a Bearer header. |
| `timezone` | `str` | `"UTC"` | IANA timezone for the 'Updated' stamp. |

[//]: # (FIELDS:END)
