# schema.json form hints

Dagster Designer renders each component's config form from its `schema.json`. Besides standard JSON Schema keys
(`type`, `enum`, `default`, `properties`, `items`, `additionalProperties`), a field can carry these hints.

## `x-dagster-visible-when`: show a field only for certain values of another field

```json
"bucket": {
  "type": "string",
  "description": "s3 / gcs: bucket name.",
  "x-dagster-visible-when": {"field": "target", "values": ["s3", "gcs"]}
}
```

- `field` names a **sibling**: a top-level attribute for a top-level field, or a field of the same object for a field
  inside `properties` (e.g. `protection.password_env_var` is shown when `protection.mode` is `password`).
- `values` lists the trigger values that show the field. Strings, numbers and `true`/`false` all work
  (`{"field": "create_repo", "values": [true]}`).
- When the trigger field is unset, its `default` is used; with no default the field stays hidden until one is picked.
- A list of rules means all of them must hold:
  `[{"field": "target", "values": ["github_pages"]}, {"field": "create_repo", "values": [true]}]`.
- A field with no rule always shows.
- When the form is saved, values of hidden fields are dropped, so switching `target` doesn't leave another target's
  settings behind (which the component's validator may reject).

Examples: `assets/sinks/static_site_publish/schema.json` (fields per `target`, `protection` sub-fields per `mode`),
`assets/sinks/static_site/schema.json` (blocks per `site_type`), the ingestion components (`bucket_url` per
`destination`).

## `x-dagster-resource-service`: a login for one service

`service_login_resource` holds the login of any service without a connection type of its own. A setting that takes one says which service it has to be for, so a form offers only those logins:

```json
"resource_key": {"type": "string", "ui:widget": "resource-picker", "x-dagster-resource-type": ["ServiceLoginResource"], "x-dagster-resource-service": "Zoom"}
```

The component passes the same name to `_use_connection(..., service="Zoom")`, which refuses a login for another service. Run `python tools/gen_service_login_schema.py` after adding a service.

A setting that takes several connections says it on the items of its list. A form then shows the ones the project has to tick, with a way to add another. For a sign-in (`hosted_mcp_server`), the service is the one it signs in to, and `x-dagster-resource-access: change` says that only looking is not enough:

```json
"connections": {"type": "array", "items": {"type": "string", "x-dagster-resource-type": ["HostedMcpServer"], "x-dagster-resource-service": "Google Calendar", "x-dagster-resource-access": "change"}}
```

## Objects and maps

- An object with `properties` renders as nested fields (recursively; `enum`, booleans, numbers and `ui:widget: env_var`
  work inside it too).
- A free-form map, such as `{NAME_ON_HOST: ENV_VAR_HERE}`, should declare `"additionalProperties": {"type": "string"}`;
  it renders as key/value rows. An object with neither falls back to a JSON editor.

## Others

`x-dagster-label-by` (label per trigger value), `x-dagster-required-unless`, `x-dagster-widget`, `x-dagster-group`,
`x-dagster-destination-fields` and `x-dagster-io` are read by Designer as well; see the components that use them.
