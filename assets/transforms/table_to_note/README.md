# Table to Note

Writes the rows of a table as a short text, ready to send to Slack, Teams, email or Notion. It uses no AI, so it costs nothing, and the same rows always give the same text.

Use it when the table already says what matters. Use an agent (`agentic_pipeline`) when someone has to read, judge or sum up.

## Usage

```yaml
type: dagster_community_components.TableToNoteComponent
attributes:
  asset_name: late_orders_note
  upstream_asset_key: late_orders
  title: "{rows} orders are late"
  group_by: country
  line_template: "{customer}: order {order_id}, {days_late} days late"
```

`group_by` makes a heading of each value in a column, in the order of `group_order`. `group_line_templates` gives the rows under one heading another line.

## Output

`{"text": <the same as JSON>, "extracted": {"title": ..., "body": ...}}`, the shape an agent's answer has. Put `agent_result_to_dataframe` with `mode: extract` after it to get a table with `title` and `body` for the steps that send messages.
