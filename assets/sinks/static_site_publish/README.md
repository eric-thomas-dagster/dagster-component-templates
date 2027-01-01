# StaticSitePublishComponent

Publishes a folder of static files so people can open them in a browser. Usually the folder is `html_dashboard`'s output, but any static site works.

| `target` | Needs | Notes |
|---|---|---|
| `s3` | `bucket`, AWS credentials (default chain) | Turn on the bucket's static website hosting, or put CloudFront in front. Set `cloudfront_distribution_id` to invalidate the changed paths. |
| `gcs` | `bucket`, Google credentials (ADC) | Make the objects public, or serve them through a load balancer. |
| `azure_blob` | `AZURE_STORAGE_CONNECTION_STRING` | Turn on the storage account's static website; `$web` is the default container. |
| `github_pages` | `repo`, `GITHUB_TOKEN` (contents: write) | Commits all the files to `branch` (default `gh-pages`) in one commit, creating the repository if it doesn't exist (`create_repo`; **public** by default, `repo_visibility: private` for a private one) and turning on Pages for that branch. Creating a repo needs a token that may create repositories (classic `repo` scope, or fine-grained with 'All repositories' + Administration: write); otherwise create the repo first. |
| `netlify` | `site_id`, `NETLIFY_AUTH_TOKEN` | Deploys the whole folder as a zip. Each run is one atomic deploy. A site with functions (or `protection: password`) is deployed with the Netlify CLI instead, so it can bundle them (needs Node.js). |
| `vercel` | `vercel_project`, `VERCEL_TOKEN` (+ `vercel_team_id` for team projects) | One deployment per run with the whole folder: production by default, or a preview with `vercel_production: false`. Vercel creates the project on the first deploy. `vercel_env` sets the project's env vars from Dagster env vars before deploying (secrets for functions such as a `static_site` chat page's `api/ask.js`); `vercel_protection` makes the site require a Vercel login (your Vercel team); `vercel_signin` instead puts a company sign-in on the site itself (see below). Vercel runs the `api/*.js` functions as they are; `netlify`, `cloudflare_pages`, `aws_lambda`, `azure_static_web_apps` and `cloud_run` run them through an adapter (see below); the other targets refuse a folder that has them. |
| `cloudflare_pages` | `cloudflare_project`, `CLOUDFLARE_API_TOKEN`, `CLOUDFLARE_ACCOUNT_ID` (or `cloudflare_account_id`) | Deploys with `wrangler pages deploy` (needs Node.js), creating the project on the first run. The site is `https://<project>.pages.dev`. |
| `aws_lambda` | `lambda_function_name`, AWS credentials (default chain), `lambda_role_arn` the first time | One Node Lambda behind a function URL serves the whole site, pages and functions. Created on the first run, updated after. No CDK, no S3 bucket. |
| `azure_static_web_apps` | `azure_static_web_app`, and `azure_resource_group` + Azure credentials, or just `AZURE_STATIC_WEB_APPS_API_TOKEN` | Pages plus managed Azure Functions, deployed with the Static Web Apps CLI (needs Node.js). With a resource group the app is created on the first run. |
| `cloud_run` | `cloud_run_service`, the `gcloud` CLI (+ `gcp_project`) | One container (Node server) serves pages and functions, built by Cloud Build from the generated Dockerfile. Created on the first run. |
| `notion` | `notion_page_id` (ID or URL), `NOTION_API_KEY` | Converts the HTML into Notion pages: `index.html` replaces that page's content, and every other page becomes a child page under it. See **Publishing to Notion** below. |
| `local` | `dest_dir` | Copies the files into a web server's docroot or a mounted share. |

- **Which files:** `only_changed` (default) uploads only the files the upstream wrote this run, e.g. `index.html`, today's archive page and `data.json`. Netlify, Vercel, Cloudflare Pages, Lambda, Azure Static Web Apps and Cloud Run always deploy the whole folder, because each deploy replaces the site.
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

**Functions on Netlify, Cloudflare Pages, AWS Lambda, Azure Static Web Apps and Cloud Run:** any site with Vercel
functions (`api/*.js`, e.g. the `ingestion_monitor_site` and `asset_check_monitor_site` sites or a `static_site` chat page)
also runs on these hosts, unchanged.
- **How:** the publisher lays the folder out for the host. Static files go under `public/`. Every file under `api/` goes under `_src/api/`, where no host serves it as a file. Each function gets a few-line adapter: `netlify/functions/<name>.mjs`, `functions/api/<name>.js` (Cloudflare Pages Functions), `api/functions/<name>.js` (Azure Functions, Node v4 model, with `_src` and `_host` inside `api/`), one Lambda `index.js`, or one `server.js` + `Dockerfile` for Cloud Run. The last two route `/api/*` and serve the files. All of them share `_host/shim.js`, which turns the host's request into the `req`/`res` the handlers use: `req.query`, parsed `req.body`, `req.cookies`, `res.status().json()`, `res.send()`, `res.setHeader()`, `res.redirect()`, and `res.write()` streaming (streamed on Netlify, Cloudflare and Cloud Run; buffered on Lambda and Azure).
- **Secrets:** `function_env` (`{NAME_ON_HOST: ENV_VAR_HERE}`) copies values from the run's environment to the host: Netlify env vars, Cloudflare Pages secrets (on Cloudflare the adapter loads them from the `env` binding into `process.env`), the Lambda's environment, Static Web App settings (merged with what's there), or Cloud Run env vars (passed in a temp file, never on the command line). The YAML holds only env var names.
- **Tools on the machine that runs the asset:** Netlify, Cloudflare and Azure deploys run their CLIs through `npx` (`netlify-cli`, `wrangler`, `@azure/static-web-apps-cli`), and functions with npm dependencies get `npm install` first, so they need Node.js 18+. Cloud Run needs the `gcloud` CLI (Cloud Build builds the container, so no Docker or Node locally). Lambda needs Node only for npm dependencies.
- **Azure credentials:** with `azure_resource_group` the publisher uses Azure Resource Manager (`DefaultAzureCredential`: `AZURE_CLIENT_ID`/`AZURE_CLIENT_SECRET`/`AZURE_TENANT_ID`, `az login`, or a managed identity; `pip install azure-identity`). It creates the app if needed, sets `function_env` and protection, and fetches the deployment token itself. Without a resource group it only deploys, with the token in `AZURE_STATIC_WEB_APPS_API_TOKEN`.
- **Cloud Run credentials:** gcloud's own login, or a service account key in `GOOGLE_APPLICATION_CREDENTIALS` (passed to gcloud). It needs Cloud Run Admin, Cloud Build and Artifact Registry permissions (plus IAP Admin for `iap`).
- **Limits to know:** Netlify functions time out after 10 s by default (26 s at most), so a slow Dagster+ query can hit it. Cloudflare's free plan allows 10 ms of CPU per request (waiting on `fetch` doesn't count); big GraphQL responses may need Workers Paid. Azure's managed functions time out after 45 s. Lambda and Cloud Run take the longest `maxDuration` in `vercel.json` (up to 900 s and 3600 s).

**Protection is optional.** Without `protection`, anyone with the URL can open the site and call its functions. The publish still succeeds, but its metadata shows `protection: none` and the run logs a warning naming the functions. Sites whose functions launch runs or open pull requests, like the two monitor sites, should set one:

| `protection.mode` | netlify | cloudflare_pages | aws_lambda | azure_static_web_apps | cloud_run |
|---|---|---|---|---|---|
| `password` | Edge Function `site-gate.js` on every path (any plan) | Pages middleware on every path (any plan) | the Lambda checks it first (any plan) | Static Web Apps' built-in password protection (Standard plan) | `server.js` checks it first (any plan) |
| `signin` | company sign-in on the site (Google Workspace or any OpenID Connect provider, your email domains): Edge Function `site-gate.js` + `api/auth/*` (any plan) | — | the Lambda checks the session first, `api/auth/*` added (any plan) | — | `server.js` checks the session first, `api/auth/*` added (any plan) |
| `cloudflare_access` | — | an Access application for `<project>.pages.dev` and its previews, allowing `allowed_email_domains` / `allowed_emails` (Zero Trust, free up to 50 users; the token needs Access: Apps and Policies: Edit) | — | — | — |
| `azure_entra` | — | — | — | built-in sign-in limited to your Entra tenant (`azure_tenant_id`, plus an app registration's client ID/secret); every path needs a signed-in user (Standard plan) | — |
| `iap` | — | — | — | — | Identity-Aware Proxy on the service, allowing `allowed_email_domains` / `allowed_emails` (`gcp_project` needed) |
| `managed` | Netlify password protection or team login, set in the Netlify UI (Pro and up; no API for it) | Access or another gate you set up | function URL with `AWS_IAM` auth, with CloudFront + Cognito / Lambda@Edge in front | your own roles / invitations in Azure | service without unauthenticated access, with a load balancer + IAP or similar in front |

- **`password`** is a browser password prompt, checked on the host for pages, files and functions alike. The password comes from `password_env_var` (at least 12 characters) and is stored on the host as the secret `SITE_PASSWORD`. Set `user` to require a user name too (not on Azure, which asks for the password only). With no `SITE_PASSWORD` on the host the site answers 500 instead of opening up.
- **`signin`** is the same sign-in as `vercel_signin`, on Netlify, Lambda and Cloud Run: pages without a valid session redirect to `/api/auth/login`, functions answer 401, and only verified addresses at `signin.allowed_email_domains` (or in `allowed_emails`) get in. Settings go under `protection.signin`, with the same fields as `vercel_signin`. The client ID, client secret and session secret (at least 32 characters) are read from the env vars it names and stored on the host as `SIGNIN_CLIENT_ID`, `SIGNIN_CLIENT_SECRET` and `SIGNIN_SESSION_SECRET`. Register `https://<your site>/api/auth/callback` as the OAuth redirect URI (for Lambda, the function URL).
- **`managed`** records `managed_by` (what protects the site) in the asset metadata. The publisher can't check it, so make sure it's in place.
- **Vercel** keeps using `vercel_protection` and `vercel_signin`.

```yaml
target: cloudflare_pages
cloudflare_project: acme-ingestion-monitor
function_env: {DAGSTER_CHAT_API_TOKEN: DAGSTER_CHAT_API_TOKEN, GITHUB_TOKEN: GITHUB_TOKEN}
protection:
  mode: cloudflare_access
  allowed_email_domains: [example.com]
```

```yaml
target: aws_lambda
lambda_function_name: acme-ingestion-monitor
lambda_role_arn: arn:aws:iam::123456789012:role/site-lambda
function_env: {DAGSTER_CLOUD_API_TOKEN: DAGSTER_CLOUD_API_TOKEN}
protection:
  mode: signin
  signin:
    allowed_email_domains: [example.com]    # Google Workspace by default; set issuer for Okta, Entra, Auth0...
```

```yaml
target: azure_static_web_apps
azure_static_web_app: acme-ingestion-monitor
azure_resource_group: monitoring          # subscription from AZURE_SUBSCRIPTION_ID
azure_sku: Standard
function_env: {DAGSTER_CHAT_API_TOKEN: DAGSTER_CHAT_API_TOKEN}
protection:
  mode: azure_entra
  azure_tenant_id: 11111111-2222-3333-4444-555555555555
  # client_id_env_var / client_secret_env_var: an Entra app registration whose redirect URI is
  # https://<app>.azurestaticapps.net/.auth/login/aad/callback
```

```yaml
target: cloud_run
cloud_run_service: acme-ingestion-monitor
gcp_project: acme-data
cloud_run_region: us-central1
function_env: {DAGSTER_CHAT_API_TOKEN: DAGSTER_CHAT_API_TOKEN}
protection: {mode: iap, allowed_email_domains: [example.com]}
```

```yaml
target: aws_lambda
lambda_function_name: acme-ingestion-monitor
lambda_role_arn: arn:aws:iam::123456789012:role/site-lambda   # first run only
region: us-east-1
function_env: {DAGSTER_CHAT_API_TOKEN: DAGSTER_CHAT_API_TOKEN}
protection: {mode: password, password_env_var: MONITOR_SITE_PASSWORD}
```

AWS Amplify isn't a target: Amplify Hosting builds from a Git repository rather than taking a folder. Vite is a build tool, not a host; a Vite build's `dist/` folder publishes with any target here.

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

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset this component creates (one row per published file). |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `connection_string_env_var` | `str` | `"AZURE_STORAGE_CONNECTION_STRING"` | azure_blob: env var with the storage connection string. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group name. |
| `description` | `str` | — | Asset description. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `target` | `Literal['s3', 'gcs', 'azure_blob', 'github_pages', 'netlify…` | — | Where to publish (needed unless hosting_resource_key is set): s3, gcs, azure_blob, github_pages, netlify, vercel, cloudflare_pages, aws_lambda (one Lambda + function URL serves the site), azure_static_web_apps, cloud_run… _(full docs in schema.json + component README)_ |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_dir` | `str` | — | Folder to publish when there is no upstream asset (or to override it). |
| `prefix` | `str` | — | Path inside the bucket / container / repo / folder, e.g. dashboards/stocks. |
| `bucket` | `str` | — | s3 / gcs: bucket name. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `accent_color` | `str` | `"#4f46e5"` | Sign-in pages: color of the button. |
| `logo_url` | `str` | — | Sign-in pages: web address of a logo that anyone can open. |
| `logo_path` | `str` | — | Sign-in pages: picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the page. logo_url goes first. |
| `font_family` | `str` | — | Sign-in pages: font, such as 'Georgia, serif'. |
| `branding_key` | `str` | — | Name (resource_key) of the Branding in this project (a branding_resource component), for the sign-in pages. It fills in whichever of these are left empty: accent_color, logo_url, logo_path, font_family. The site itself g… _(full docs in schema.json + component README)_ |
| `hosting_resource_key` | `str` | — | Site hosting connection (site_hosting_resource) with the host, its key and who may open the pages, shared by every site. This step's own settings win. Then only what is this site's own is needed here, e.g. vercel_project. |
| `upstream_asset_key` | `Union[str, List[str]]` | — | Asset whose value is html_dashboard's {output_dir, files} or a folder path. |
| `only_changed` | `bool` | `true` | Publish only the files the upstream wrote this run (ignored by netlify, vercel, cloudflare_pages, aws_lambda, azure_static_web_apps and cloud_run, which deploy the whole folder). |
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
| `create_repo` | `bool` | `true` | github_pages: create the repository (empty; PUBLIC unless repo_visibility: private) when it doesn't exist yet. The token then needs permission to create repositories: a classic token with `repo` (or `public_repo`), or a… _(full docs in schema.json + component README)_ |
| `repo_visibility` | `Literal['public', 'private']` | `"public"` | github_pages with create_repo: visibility of a repository this component creates. Default 'public' (unchanged). 'private' keeps the source private; GitHub Pages from a private repo needs a paid plan (Pro / Team / Enterpr… _(full docs in schema.json + component README)_ |
| `site_id` | `str` | — | netlify: site ID (or name.netlify.app). |
| `netlify_token_env_var` | `str` | `"NETLIFY_AUTH_TOKEN"` | netlify: env var with a personal access token. |
| `cloudflare_project` | `str` | — | cloudflare_pages: Pages project name (created on first deploy); the site is https://<project>.pages.dev. |
| `cloudflare_account_id` | `str` | — | cloudflare_pages: account ID (default: env var CLOUDFLARE_ACCOUNT_ID). |
| `cloudflare_token_env_var` | `str` | `"CLOUDFLARE_API_TOKEN"` | cloudflare_pages: env var with an API token (Pages: Edit; plus Access: Apps and Policies: Edit for protection cloudflare_access). |
| `cloudflare_branch` | `str` | `"main"` | cloudflare_pages: branch to deploy as (the project's production branch). |
| `lambda_function_name` | `str` | — | aws_lambda: function name (created on first deploy). Credentials come from the standard AWS env vars / profile; region from region. |
| `lambda_role_arn` | `str` | — | aws_lambda: execution role ARN, needed when the function is created (e.g. one with AWSLambdaBasicExecutionRole). |
| `lambda_memory_mb` | `int` | `512` | aws_lambda: memory size in MB. |
| `lambda_runtime` | `str` | `"nodejs22.x"` | aws_lambda: Node runtime. |
| `azure_static_web_app` | `str` | — | azure_static_web_apps: the Static Web App's name. |
| `azure_resource_group` | `str` | — | azure_static_web_apps: its resource group. With it the publisher manages the app through Azure Resource Manager (DefaultAzureCredential: AZURE_CLIENT_ID/SECRET/TENANT_ID, az login, managed identity): creates it, sets fun… _(full docs in schema.json + component README)_ |
| `azure_subscription_id` | `str` | — | azure_static_web_apps: subscription ID (default: env var AZURE_SUBSCRIPTION_ID). |
| `azure_location` | `str` | `"eastus2"` | azure_static_web_apps: region for a new app. |
| `azure_sku` | `Literal['Free', 'Standard']` | `"Free"` | azure_static_web_apps: plan for a new app (protection password and azure_entra need Standard). |
| `azure_deployment_token_env_var` | `str` | `"AZURE_STATIC_WEB_APPS_API_TOKEN"` | azure_static_web_apps: env var with the app's deployment token, when there is no azure_resource_group. |
| `cloud_run_service` | `str` | — | cloud_run: service name (created on first deploy). Deploys with `gcloud run deploy --source` (gcloud on the machine; credentials from gcloud or GOOGLE_APPLICATION_CREDENTIALS). |
| `gcp_project` | `str` | — | cloud_run: Google Cloud project (default: gcloud's). |
| `cloud_run_region` | `str` | `"us-central1"` | cloud_run: region. |
| `cloud_run_memory` | `str` | `"512Mi"` | cloud_run: memory per instance, e.g. 512Mi or 1Gi. |
| `function_env` | `Dict[str, str]` | — | netlify / cloudflare_pages / aws_lambda / azure_static_web_apps / cloud_run: env vars the functions read, as {NAME_ON_HOST: ENV_VAR_HERE}; each value is read from this run's environment and stored on the host (Netlify en… _(full docs in schema.json + component README)_ |
| `protection` | `SiteProtection` | — | netlify / cloudflare_pages / aws_lambda / azure_static_web_apps / cloud_run: a login in front of the site. Optional; without it anyone with the URL can open the site and call its functions (the publish says so). password… _(full docs in schema.json + component README)_ |
| `vercel_project` | `str` | — | vercel: project name (created on first deploy if it doesn't exist). |
| `vercel_team_id` | `str` | — | vercel: team ID, when the project belongs to a team. |
| `vercel_token_env_var` | `str` | `"VERCEL_TOKEN"` | vercel: env var with an access token. |
| `vercel_production` | `bool` | `true` | vercel: deploy to production (the project's domain); false makes a preview deployment. |
| `vercel_env` | `Dict[str, str]` | — | vercel: env vars to set on the project before deploying, as {NAME_ON_VERCEL: ENV_VAR_HERE}; each value is read from this run's environment and stored encrypted for production and preview. Use it for a function's secrets… _(full docs in schema.json + component README)_ |
| `vercel_protection` | `Literal['all', 'previews', 'off']` | — | vercel: require Vercel login (your team) to open the site: 'all' deployments including production (needs a plan that allows it), 'previews' only, or 'off'. Unset leaves the project's setting alone. |
| `vercel_signin` | `VercelSignIn` | — | vercel: sign-in on the site itself, open to people with an email at your company's domains (Google Workspace or any OpenID Connect provider), on any Vercel plan. Adds middleware.js and api/auth/* to the deployment and se… _(full docs in schema.json + component README)_ |
| `notion_page_id` | `str` | — | notion: the page that becomes the site's home page (its ID or URL). index.html replaces its content and every other page becomes a child page under it. Share the page with your Notion integration first. |
| `notion_token_env_var` | `str` | `"NOTION_API_KEY"` | notion: env var with the integration's secret. |
| `notion_page_map` | `Dict[str, str]` | — | notion: {file path: page ID} from an earlier publish, so pages update in place. The asset fills this in from its last materialization automatically; set it only to adopt pages made another way. |
| `dest_dir` | `str` | — | local: folder to copy into (e.g. a web server's docroot or a mounted share). |

[//]: # (FIELDS:END)
