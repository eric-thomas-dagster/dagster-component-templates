# StaticSitePublishComponent

Publishes a folder of static files so people can open them in a browser. Usually the folder is `html_dashboard`'s output, but any static site works.

| `target` | Needs | Notes |
|---|---|---|
| `s3` | `bucket`, AWS credentials (default chain) | Turn on the bucket's static website hosting, or put CloudFront in front. Set `cloudfront_distribution_id` to invalidate the changed paths. |
| `gcs` | `bucket`, Google credentials (ADC) | Make the objects public, or serve them through a load balancer. |
| `azure_blob` | `AZURE_STORAGE_CONNECTION_STRING` | Turn on the storage account's static website; `$web` is the default container. |
| `github_pages` | `repo`, `GITHUB_TOKEN` (contents: write) | Commits all the files to `branch` (default `gh-pages`) in one commit, creating the repository (public) if it doesn't exist (`create_repo`) and turning on Pages for that branch. |
| `netlify` | `site_id`, `NETLIFY_AUTH_TOKEN` | Deploys the whole folder as a zip. Each run is one atomic deploy. |
| `vercel` | `vercel_project`, `VERCEL_TOKEN` (+ `vercel_team_id` for team projects) | One deployment per run with the whole folder: production by default, or a preview with `vercel_production: false`. Vercel creates the project on the first deploy. `vercel_env` sets the project's env vars from Dagster env vars before deploying (secrets for functions such as a `static_site` chat page's `api/ask.js`); `vercel_protection` makes the site require a Vercel login (your Vercel team); `vercel_signin` instead puts a company sign-in on the site itself (see below). Vercel is the only target that runs `api/*.js` functions; the others refuse a folder that has them. |
| `notion` | `notion_page_id` (ID or URL), `NOTION_API_KEY` | Converts the HTML into Notion pages: `index.html` replaces that page's content, and every other page becomes a child page under it. See **Publishing to Notion** below. |
| `local` | `dest_dir` | Copies the files into a web server's docroot or a mounted share. |

- **Which files:** `only_changed` (default) uploads only the files the upstream wrote this run, e.g. `index.html`, today's archive page and `data.json`. Netlify and Vercel always deploy the whole folder, because each deploy replaces the site.
- **Where the files go:** `prefix` puts them under a sub-path.
- **Where people open it:** `public_url` is shown in the asset metadata.
- **Testing:** `dry_run: true` lists what would be published without uploading anything.

**Company sign-in on Vercel (`vercel_signin`):** open a Vercel site to everyone with an email at your company's domain, on any Vercel plan (Vercel's own login only lets in members of your Vercel team).
- **How it works:** the deployment gets a `middleware.js` that checks a signed session cookie on every request: a page sends people to sign in, anything else (`api/*`, data files) answers 401. `api/auth/login`, `api/auth/callback` and `api/auth/logout` run the OpenID Connect sign-in. The callback accepts only a verified email at `allowed_email_domains` (or one of `allowed_emails`).
- **Provider:** Google by default (`issuer: https://accounts.google.com`, which also hints the domain at the account picker). Okta, Microsoft Entra, Auth0, Clerk or any OpenID Connect issuer works the same way.
- **Set up once:** create an OAuth client (Google Cloud > APIs & Services > Credentials > OAuth client ID, type Web application). Add `https://<project>.vercel.app/api/auth/callback` as an authorized redirect URI for each site. Put its ID and secret, plus a long random session secret (`openssl rand -hex 32`), in the env vars the block names. The publisher copies them to the Vercel project as `SIGNIN_CLIENT_ID`, `SIGNIN_CLIENT_SECRET` and `SIGNIN_SESSION_SECRET`. They never go in the YAML or the site files.
- **Google's consent screen** asks for a homepage and a privacy policy URL before an External app can go to production: use `https://<project>.vercel.app` and `https://<project>.vercel.app/api/auth/privacy`, a public page the sign-in adds that says what it keeps (the email, in a signed cookie). Add each `<project>.vercel.app` under Authorized domains.
- **Turn off Vercel's login for production** with `vercel_protection: "off"` (or `previews`), or people would be asked to log in twice.

```yaml
target: vercel
vercel_project: my-monitor
vercel_protection: "off"
vercel_signin:
  allowed_email_domains: [example.com]
```

**Publishing to Notion:** a blog, changelog, directory, landing page or report reads well in Notion, even without a web server.
- **What carries over:** headings, paragraphs, bold/italic/code/links, lists (one level nested), tables, code blocks, quotes, dividers, `<details>` toggles and images. Links between pages point at the matching Notion pages. Relative images need `public_url` to become absolute.
- **What doesn't:** scripts, maps, charts and search can't run in Notion. A page that had them starts with a note linking to its web version at `public_url`, so publish the site to a web target as well. The site's header, navigation and footer are left out (only `<main>` is converted). A `static_site` chat page is refused, because it needs its `api/` functions.
- **Updates in place:** each publish rewrites the pages' content but keeps the pages, their URLs and comments. The asset remembers which file went to which page in its metadata (`notion_pages`); if that is lost, child pages are matched by title. Child pages that already sit under the home page are never deleted.
- **Setup:** create an integration at notion.so/profile/integrations, put its secret in `NOTION_API_KEY`, and share the home page with it (page **...** menu → **Connections**).
- **Other Notion components:** `notion_brief_page` (a new page per run from extracted fields), `notion_page_sync` (one page's properties from a row) and `notion_database_upsert` (rows into a database) write data, not whole sites.

```yaml
type: dagster_community_components.StaticSitePublishComponent
attributes:
  asset_name: changelog_in_notion
  upstream_asset_key: changelog_site
  target: notion
  notion_page_id: https://www.notion.so/acme/Changelog-0123456789abcdef0123456789abcdef
  public_url: https://acme.github.io/changelog/   # the web version, for maps/charts
```

**Other hosts:**
- **Cloudflare Pages:** publish to a local folder and run `wrangler pages deploy`, or put Cloudflare in front of S3, GCS or GitHub Pages.
- **Google Sites:** it has no API for uploading pages. Host with any target above, then add the URL to the site with **Insert → Embed → By URL**. That keeps the Sites page current every day.

Credentials come from env vars or each cloud SDK's default chain, never from YAML. Install only the SDK for your target: `boto3`, `google-cloud-storage` or `azure-storage-blob`.

See `html_dashboard`'s README for a complete daily stock-dashboard recipe that ends with this component.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)


**Dagster+ Serverless:** each run starts in a fresh container, so the upstream's folder may be gone by the time this asset runs in a later run. `static_site` and `html_dashboard` put a copy of every file (up to 25 MB) in their asset value as `snapshot`, and publish rebuilds the folder from it when the folder is missing. A bigger site has to be built and published in the same run.

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset this component creates (one row per published file). |
| `target` | `Literal['s3', 'gcs', 'azure_blob', 'github_pages', 'netlify…` | Where to publish: s3, gcs, azure_blob, github_pages, netlify, vercel, or local (copy to dest_dir). |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `connection_string_env_var` | `str` | `"AZURE_STORAGE_CONNECTION_STRING"` | azure_blob: env var with the storage connection string. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group name. |
| `description` | `str` | — | Asset description. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_dir` | `str` | — | Folder to publish when there is no upstream asset (or to override it). |
| `prefix` | `str` | — | Path inside the bucket / container / repo / folder, e.g. dashboards/stocks. |
| `bucket` | `str` | — | s3 / gcs: bucket name. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `str` | — | Asset whose value is html_dashboard's {output_dir, files} or a folder path. |
| `only_changed` | `bool` | `true` | Publish only the files the upstream wrote this run (ignored by netlify and vercel, which deploy the whole folder). |
| `public_url` | `str` | — | Where people open the page, shown in metadata (e.g. https://stocks.example.com/). |
| `cache_control` | `str` | `"max-age=300"` | Cache-Control for uploaded objects (s3, gcs, azure_blob). |
| `dry_run` | `bool` | `false` | List what would be published without uploading anything. |
| `region` | `str` | — | s3: AWS region (default: the SDK's). |
| `cloudfront_distribution_id` | `str` | — | s3: CloudFront distribution to invalidate after upload. |
| `container` | `str` | `"$web"` | azure_blob: container ($web serves the static website). |
| `repo` | `str` | — | github_pages: owner/name of the repository. |
| `branch` | `str` | `"gh-pages"` | github_pages: branch Pages serves from. |
| `github_token_env_var` | `str` | `"GITHUB_TOKEN"` | github_pages: env var with a token that can write contents. |
| `commit_message` | `str` | `"Update dashboard"` | github_pages: commit message. |
| `create_repo` | `bool` | `true` | github_pages: create the repository (public, empty) when it doesn't exist yet; the token then needs permission to create repositories. |
| `site_id` | `str` | — | netlify: site ID (or name.netlify.app). |
| `netlify_token_env_var` | `str` | `"NETLIFY_AUTH_TOKEN"` | netlify: env var with a personal access token. |
| `vercel_project` | `str` | — | vercel: project name (created on first deploy if it doesn't exist). |
| `vercel_team_id` | `str` | — | vercel: team ID, when the project belongs to a team. |
| `vercel_token_env_var` | `str` | `"VERCEL_TOKEN"` | vercel: env var with an access token. |
| `vercel_production` | `bool` | `true` | vercel: deploy to production (the project's domain); false makes a preview deployment. |
| `vercel_env` | `Dict[str, str]` | — | vercel: env vars to set on the project before deploying, as {NAME_ON_VERCEL: ENV_VAR_HERE}; each value is read from this run's environment and stored encrypted for production and preview. Use it for a function's secrets… _(full docs in schema.json + component README)_ |
| `vercel_protection` | `Literal['all', 'previews', 'off']` | — | vercel: require Vercel login (your team) to open the site: 'all' deployments including production (needs a plan that allows it), 'previews' only, or 'off'. Unset leaves the project's setting alone. |
| `vercel_signin` | `VercelSignIn` | — | vercel: sign-in on the site itself, open to people with an email at your company's domains (Google Workspace or any OpenID Connect provider), on any Vercel plan. See Company sign-in on Vercel above. |
| `dest_dir` | `str` | — | local: folder to copy into (e.g. a web server's docroot or a mounted share). |

[//]: # (FIELDS:END)
