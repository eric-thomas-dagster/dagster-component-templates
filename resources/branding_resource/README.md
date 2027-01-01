# Branding

Your colors, logo, font and templates, set once and shared by every email, page, report, chart and slide deck in the project.

```yaml
type: dagster_community_components.BrandingResourceComponent
attributes:
  resource_key: branding
  company_name: Copper & Clay
  accent_color: "#b4532a"
  font_family: Georgia, serif
  footer: Copper & Clay, handmade since 2012
  logo_path: branding/logo.png
  pptx_template_path: branding/deck.pptx
  docx_template_path: branding/letter.docx
```

Point a step at it, and it takes what it doesn't say itself:

```yaml
type: dagster_community_components.SmtpSendAssetComponent
attributes:
  asset_name: weekly_orders_email
  upstream_asset_key: weekly_orders
  branding_key: branding
  text_format: markdown
```

| Step | What it takes |
|---|---|
| `smtp_send_asset`, `scheduled_report_delivery` | color, logo, font, footer; `smtp_send_asset` shows the company name where there is no logo |
| `static_site`, `html_dashboard` | color, chart colors, logo, font, footer |
| `pdf_report` | color, logo, font, footer |
| `asset_check_monitor_site`, `ingestion_monitor_site` | color, logo, font |
| `static_site_publish` (its sign-in pages) | color, logo, font |
| `report_tools_server` (charts and files an agent makes) | color, chart colors, logo, font, footer, and the PowerPoint, Word, Excel and PDF templates |

- **Light colors stay readable**: words on a button turn black, and links get a darker tone of the color.
- **Chart colors** you choose go first; a chart with more series gets lighter and darker ones of them. With only a main color, the
  others are made from it.
- **Fonts**: pages and PDF files carry `font_files` with them. An email can only name the font; readers who don't have it see one of
  the same kind.
- **A logo file that isn't there** is left out with a warning in the log. One you name on the step itself is still an error.

Keep the files next to this component in the project's `defs` folder (`defs/branding/logo.png` is `branding/logo.png`), so
they go along when the project is deployed. What each template can hold is in the
[report tools' README](../../assets/ai/report_tools_server/README.md#your-own-templates).

## From a Git repository

Name a repository in `git_url` and this branding follows it, so a new logo reaches every project that uses it:

```yaml
type: dagster_community_components.BrandingResourceComponent
attributes:
  resource_key: branding
  git_url: https://github.com/acme/brand.git
  logo_path: branding/logo.png   # the copy in this project, until the repository has been reached once
```

- **When it is fetched.** `dagster dev` fetches the newest settings and files when it starts. For Dagster+ or your own servers, run
  `dg utils refresh-defs-state` as part of the deploy. A running deployment keeps what it was deployed with until the next deploy.
- **When the repository can't be reached**, the last copy that was fetched is used, and before there is one, the settings and files in
  this project. The log says which. The same goes for a setting there that isn't right, such as a color that isn't one.
- **What the repository holds.** A folder with the `defs.yaml` of a branding and its files: its settings then replace the ones here. Or
  only files: those with the same names as here, such as `logo.png`, take the place of the ones in this project.
- **A private repository** uses the Git sign-in of the computer. Where there is none, name an environment variable with a token that may
  read it in `git_token_env_var`.
- Settings there can't read this project's environment variables, and only files inside the repository are taken.

## Files from Notion, Google Drive or the web

`file_links` says where the newest version of a file is, so a logo that changes there reaches the project by itself:

```yaml
attributes:
  logo_path: branding/logo.png
  file_links:
    branding/logo.png: https://www.notion.so/0123456789abcdef0123456789abcdef
```

They are fetched at the same moments as a repository. Each file stands by itself: one that can't be fetched, or that turned into something
else, stays as it was, and the log says so.

- **In Notion**, link to the block with the file or the link (its menu has "Copy link to block"). For a row of a database, use the row's
  own link and add `?property=Files`, and with more than one file there, `&name=Logo.png`. The key comes from `NOTION_TOKEN`, or the
  variable in `notion_token_env_var`, and the page has to be shared with that connection.
  Without a key, a Notion sign-in works too: set `notion_oauth_dir` to the folder of the sign-in (the `oauth_dir` of your
  `notion_mcp_server`), and on Dagster+ `notion_state_key` to the name it is stored under, which an `mcp_token_refresher` keeps fresh.
  It sees what the person who signed in sees, and it gets files of up to 5 MB from Notion itself. This needs the package `mcp`.
- **Google files** have to be open to anybody with the link, or to the person whose Google Drive sign-in `google_oauth_dir` (and on
  Dagster+ `google_state_key`) points to: the one of your `hosted_mcp_server` for Google Drive. Slides, Docs and Sheets come as
  PowerPoint, Word and Excel files.
- **On the web**, any https address of a file up to 40 MB.

It is an ordinary Dagster resource, so your own assets can read it too: `context.resources.branding.accent_color`.

## Fields

| Field | What it is |
|---|---|
| `resource_key` | Name other steps use for this branding. |
| `company_name` | Your company's name. |
| `accent_color` | Your main color, such as #4136d1: links and lines in emails and pages, the first color in charts, title slides. |
| `chart_colors` | More colors for charts, in order, such as ['#4136d1', '#f2a600']. Left empty, they are picked to go with the main color. |
| `logo_path` | Your logo as a PNG or JPG file, such as branding/logo.png in the project's defs folder. Files, pages and emails carry it with them. |
| `logo_url` | Web address of the logo, for pages and emails that should load it from there instead. |
| `font_family` | Font for pages and files, such as 'Georgia, serif'. Use one your readers have. |
| `font_files` | The font's own files (.ttf), so charts and PDF files look right wherever the project runs. Word, Excel and PowerPoint only name the font. |
| `footer` | Small line at the bottom of emails, pages and reports. |
| `pptx_template_path` | Your PowerPoint template (.pptx or .potx). Its own slides can be picked and filled in. |
| `pptx_templates` | More PowerPoint templates by name, {name: path}. |
| `pictures` | Pictures for slides by name, {name: path}, such as {workshop: branding/workshop.jpg}. |
| `docx_template_path` | Your Word template (.docx or .dotx). Write {{title}}, {{content}} or your own {{names}} in it to say where things go. |
| `docx_templates` | More Word templates by name, {name: path}. |
| `xlsx_templates` | Excel workbooks to fill in, by name, {name: path}. |
| `letterhead_path` | Your letterhead for PDF reports: a PNG, a JPG or a PDF. |
| `letterhead_top` | Inches kept free at the top of the letterhead (1.6 when empty). |
| `letterhead_bottom` | Inches kept free at the bottom of the letterhead (1.0 when empty). |
| `git_url` | A Git repository this branding follows. |
| `git_branch` | The repository's branch. Its main one when empty. |
| `git_folder` | The folder in the repository that has the branding. Found by itself when empty. |
| `git_token_env_var` | Environment variable with a token that may read the repository, for a private one. |
| `file_links` | Where the newest version of a file is, {file: link}. |
| `notion_token_env_var` | Environment variable with the key of your Notion connection. `NOTION_TOKEN` when empty. |
| `notion_oauth_dir` | Folder with a Notion sign-in, used when there is no key. |
| `notion_state_key` | The name the sign-in is stored under in Dagster's own storage, where that folder isn't there. |
| `google_oauth_dir`, `google_state_key` | The same for a Google Drive sign-in, for files that not everybody can open. |
