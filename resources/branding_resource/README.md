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
| `smtp_send_asset` | color, logo, footer |
| `static_site`, `pdf_report` | color, logo, font, footer |
| `html_dashboard` | color, font, footer |
| `asset_check_monitor_site`, `ingestion_monitor_site` | color |
| `report_tools_server` (charts and files an agent makes) | color, chart colors, logo, font, footer, and the PowerPoint, Word, Excel and PDF templates |

Keep the files next to this component in the project's `defs` folder (`defs/branding/logo.png` is `branding/logo.png`), so
they go along when the project is deployed. What each template can hold is in the
[report tools' README](../../assets/ai/report_tools_server/README.md#your-own-templates).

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
