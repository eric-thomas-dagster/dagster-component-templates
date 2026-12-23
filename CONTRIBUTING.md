# Contributing to Dagster Component Templates

Thank you for contributing! This guide will help you add new components to the repository.

## Quick Start

1. Fork the repository
2. Create a new branch for your component
3. Add your component following the structure below
4. Update `manifest.json`
5. Submit a pull request

## Component Checklist

Before submitting, ensure your component includes:

- [ ] `component.py` - Python component implementation
- [ ] `schema.json` - JSON schema for UI rendering
- [ ] `README.md` - Documentation
- [ ] `example.yaml` - Working example configuration
- [ ] Updated `manifest.json` with your component entry
- [ ] Tests (optional but recommended)

## Step-by-Step Guide

### 1. Choose the Right Category

Determine which category your component fits into:

- **sensors/** - Event-driven triggers (webhooks, file watchers, etc.)
- **assets/** - Data transformation assets
- **resources/** - Shared resources (API clients, database connections)
- **factories/** - Patterns for generating multiple similar assets

### 2. Create Component Directory

```bash
mkdir -p sensors/my_component_name
cd sensors/my_component_name
```

### 3. Write component.py

Create the Python component class:

```python
"""My Component - Brief description."""

from typing import Optional
from dagster import (
    Component,
    Resolvable,
    Definitions,
    SensorDefinition,
    RunRequest,
    SkipReason,
    SensorEvaluationContext,
    ComponentLoadContext,
    DefaultSensorStatus,
)
from pydantic import BaseModel, Field


class MyComponent(Component, Resolvable, BaseModel):
    """
    Detailed description of what this component does.

    This component monitors X and triggers Y when Z happens.
    """

    # Configuration fields
    sensor_name: str = Field(description="Name of the sensor")
    webhook_url: str = Field(description="Webhook URL to monitor")
    job_name: str = Field(description="Job to trigger")
    minimum_interval_seconds: int = Field(
        default=30,
        description="Check interval in seconds"
    )

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions from this component."""

        # Capture fields for closure
        webhook_url = self.webhook_url
        job_name = self.job_name

        def sensor_fn(sensor_context: SensorEvaluationContext):
            """Sensor evaluation function."""
            # Your sensor logic here
            # Use cursor for state: sensor_context.cursor
            # Update cursor: sensor_context.update_cursor(new_value)
            # Yield RunRequest or return SkipReason

            return SkipReason("No events to process")

        sensor = SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            job_name=job_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=DefaultSensorStatus.RUNNING,
        )

        return Definitions(sensors=[sensor])
```

**Best Practices:**

- Use type hints for all parameters
- Add clear docstrings
- Capture Pydantic fields in closures for sensor/asset functions
- Handle errors gracefully
- Use `sensor_context.cursor` for stateful tracking
- Log informative messages with `sensor_context.log.info()`
- Support environment variables with `os.getenv()`

### 4. Create schema.json

Define the component schema for UI rendering:

```json
{
  "type": "dagster_community_components.MyComponent",
  "name": "My Component Name",
  "category": "sensors",
  "description": "One-line description of what this component does",
  "version": "1.0.0",
  "author": "Your Name or Organization",
  "attributes": {
    "sensor_name": {
      "type": "string",
      "required": true,
      "label": "Sensor Name",
      "description": "Unique identifier for this sensor",
      "default": "my_sensor",
      "placeholder": "my_webhook_sensor"
    },
    "webhook_url": {
      "type": "string",
      "required": true,
      "label": "Webhook URL",
      "description": "Full URL of the webhook to monitor",
      "placeholder": "https://example.com/webhook",
      "sensitive": false
    },
    "api_token": {
      "type": "string",
      "required": false,
      "label": "API Token",
      "description": "Authentication token (use ${TOKEN} for env vars)",
      "placeholder": "${MY_API_TOKEN}",
      "sensitive": true
    },
    "interval_seconds": {
      "type": "number",
      "required": false,
      "label": "Check Interval",
      "description": "How often to check for events (seconds)",
      "default": 30,
      "min": 10,
      "max": 3600
    },
    "enable_feature": {
      "type": "boolean",
      "required": false,
      "label": "Enable Feature X",
      "description": "Whether to enable this optional feature",
      "default": false
    }
  },
  "outputs": [],
  "dependencies": {
    "pip": ["requests>=2.28.0", "pydantic>=2.0.0"]
  },
  "tags": ["webhook", "notification", "http"]
}
```

**Field Types:**

- `string` - Text input
- `number` - Numeric input
- `boolean` - Checkbox
- `array` - List of values
- `object` - Nested configuration

**Field Properties:**

- `required` (boolean) - Is this field mandatory?
- `label` (string) - Display label in UI
- `description` (string) - Help text
- `default` - Default value
- `placeholder` (string) - Placeholder text
- `sensitive` (boolean) - Hide value in UI (for passwords/tokens)
- `min/max` (number) - For numeric fields
- `enum` (array) - List of allowed values

### 5. Write README.md

Document your component:

```markdown
# My Component Name

Brief description of what this component does and when to use it.

## Features

- Feature 1
- Feature 2
- Feature 3

## Configuration

### Required Parameters

- **sensor_name** (string) - Description
- **webhook_url** (string) - Description

### Optional Parameters

- **api_token** (string) - Description (default: none)
- **interval_seconds** (number) - Description (default: 30)

## Usage Example

\`\`\`yaml
type: dagster_community_components.MyComponent
attributes:
  sensor_name: my_webhook_sensor
  webhook_url: https://api.example.com/webhook
  api_token: ${MY_API_TOKEN}
  interval_seconds: 60
\`\`\`

## Environment Variables

This component uses the following environment variables:

- `MY_API_TOKEN` - API authentication token

## Requirements

### Python Packages

- requests >= 2.28.0
- pydantic >= 2.0.0

### External Services

- Access to webhook endpoint
- Valid API credentials

## How It Works

Detailed explanation of the component's behavior:

1. Step 1
2. Step 2
3. Step 3

## Limitations

- Limitation 1
- Limitation 2

## Troubleshooting

### Issue: Connection timeout

**Solution:** Check network connectivity and firewall rules.

### Issue: Authentication failed

**Solution:** Verify API token is correct and has required permissions.

## Contributing

Found a bug or have a feature request? Open an issue or submit a PR!

## License

MIT
```

### 6. Create example.yaml

Provide a working example configuration:

```yaml
type: dagster_community_components.MyComponent
attributes:
  sensor_name: my_webhook_sensor
  webhook_url: https://api.example.com/webhook
  api_token: ${MY_API_TOKEN}
  job_name: process_webhook_job
  interval_seconds: 60
```

### 7. Update manifest.json

Add your component to the manifest:

```json
{
  "version": "1.0.0",
  "components": [
    {
      "id": "my_component",
      "name": "My Component Name",
      "category": "sensors",
      "description": "Brief description",
      "version": "1.0.0",
      "author": "Your Name",
      "path": "sensors/my_component",
      "tags": ["webhook", "http"],
      "dependencies": {
        "pip": ["requests>=2.28.0"]
      }
    }
  ]
}
```

**Manifest Fields:**

- `id` - Unique identifier (snake_case)
- `name` - Display name
- `category` - Category (sensors, assets, resources, factories) — component family, for browse/filter grouping
- `description` - Brief description
- `version` - Semantic version (e.g., "1.0.0")
- `author` - Your name or organization
- `path` - Relative path to component directory
- `tags` - Searchable keywords
- `dependencies` - Python package requirements

**Optional shape fields — recommended:**

- `produces` — list of Dagster primitives the component creates when loaded. Enum values: `asset`, `multi_asset`, `asset_check`, `job`, `schedule`, `sensor`, `resource`, `io_manager`, `partitions_def`, `other`. `multi_asset` is distinct from `asset` because tools care about the fanout shape (dbt / workspace components) vs. one Python asset. Always a list — a component may produce several (e.g. `ScheduledJobComponent` → `[schedule, job]`). List everything the component MAY emit, even if some outputs are config-gated.
- `consumes` — list of primitives the component reads from. Enum: `asset`, `asset_check`, `resource`. Omit when nothing external is consumed.
- `stateful` — `true` when the component holds state beyond its YAML (defs_state cache, live-refreshed workspace catalog, etc.). Matches `StateBackedComponent` subclasses 1:1 today.
- `ui_editable` — `true` when the component ships a `get_form_config()` classmethod returning `ComponentFormConfig(editable=True)`. Signals to downstream tooling (Dagster+ workspace UI, Dagster Designer, catalog site) that the component can be created, edited, and deleted through Dagster+'s schema-driven form under Components → Instances (feature-flagged behind `flagComponentInstanceUI`). Omit or set `false` when the component isn't UI-authorable — resources / io_managers / sensors / infrastructure components typically shouldn't ship `get_form_config`, since they represent system wiring rather than app-managed instances. See "Backwards-compatible opt-in for UI editing" below for the code pattern.
- `capabilities` — optional list of `"<object>.<action>"` strings declaring **additional** actions the component performs beyond `<primitive>.add`. Enables fine-grained RBAC gating in downstream tooling (Dagster Designer, Dagster+ workspace permissions, catalog policy checks). Every entry in `produces` implicitly grants `<primitive>.add`; use `capabilities` when the component ALSO triggers external systems, deletes objects, invokes functions, runs queries against remote services, etc. Examples:

  ```json
  "produces": ["asset"],
  "capabilities": ["cloud_function.invoke", "gcs_object.read"]
  ```

  ```json
  "produces": ["job", "schedule"],
  "capabilities": ["airbyte_sync.trigger"]
  ```

  Format is `snake_case_object.action_verb`. Suggested verbs: `add` (implicit from `produces`), `trigger`, `invoke`, `delete`, `read`, `write`, `query`, `pause`, `resume`. Use the object name customers would recognize (`airbyte_sync`, not `saas_api`) so RBAC policies read naturally. Omit entirely when the component only creates definitions and does no side-effect work at runtime.

Example:

```json
"produces": ["multi_asset", "asset_check"]
```

Downstream consumers (Dagster Designer UI, docs generators, AI assistants) use `produces` to route users to the right authoring surface — "Add schedule" from the Schedules tab picks components whose `produces` includes `schedule`, rather than showing the full 900+ list. Omit if you don't know; consumers fall back to schema-field heuristics.

### 7b. Backwards-compatible opt-in for UI editing (`ui_editable: true`)

Dagster+ ships an "App Managed Components" editor (feature flag `flagComponentInstanceUI`) that renders a schema-driven form for any component that overrides `get_form_config()` to return `ComponentFormConfig(editable=True)`. This makes the component **creatable, editable, and deletable through the Dagster+ UI** rather than only through YAML/code — the state is stored in Dagster+'s defs-state storage and a code-location reload picks it up.

Support was added in `dagster >= 1.13.8`. To avoid breaking users on older Dagster, gate both the import AND the method definition behind a `try/except ImportError`:

```python
from dagster import Component, Model, Resolvable
# ... other imports ...

# Backwards-compatible opt-in for Dagster+'s UI editor.
# On dagster < 1.13.8 the import fails and _HAS_FORM_CONFIG stays False;
# the component keeps working as a normal code-authored component.
try:
    from dagster.components.resolved.form_config import ComponentFormConfig
    _HAS_FORM_CONFIG = True
except ImportError:
    _HAS_FORM_CONFIG = False


class MyComponent(Component, Model, Resolvable):
    """..."""

    # Opt-in to Dagster+'s UI editor. Guarded by the flag above.
    if _HAS_FORM_CONFIG:
        @classmethod
        def get_form_config(cls) -> "ComponentFormConfig":  # noqa: F821
            return ComponentFormConfig(editable=True)

    # ... normal fields + build_defs() ...
```

**Behavior matrix:**

| Dagster version | `_HAS_FORM_CONFIG` | Class has `get_form_config`? | Effect |
|---|---|---|---|
| < 1.13.8 | `False` | No | Component loads normally; not visible in Dagster+ UI editor. **Silent, no error.** |
| ≥ 1.13.8 | `True` | Yes → `ComponentFormConfig(editable=True)` | Component registers as `isAppManaged`; appears in the type picker; creatable/editable/deletable through the form. |

**Do NOT** put a hard `dagster >= 1.13.8` in `requirements.txt` just to add UI editing — the conditional pattern above keeps installs working across all Dagster versions. Advertise the intent via `"ui_editable": true` in the manifest entry so downstream tooling can filter without introspecting the Dagster version.

**Which components should opt in?** Rough guidance:

| Category | UI-editable candidate? |
|---|---|
| `source`, `ingestion`, `sink` | Yes — natural "add a new X" flow |
| `transformation`, `analytics`, `ai` extractors | Yes if the config is meaningful standalone (not "requires 5 upstream schema constraints") |
| Scheduled-job wrappers | Yes — clear form-based authoring |
| `resource`, `io_manager` | No — system wiring, not app-managed |
| `sensor` | Rarely — sensors are typically runtime code, not form-authored |
| `infrastructure`, `integration` | Depends — multi-service ones are hard to form-author |

### 8. Add Tests (Optional)

Create `test_component.py`:

```python
from dagster import build_sensor_context
from .component import MyComponent


def test_my_component():
    """Test component instantiation."""
    component = MyComponent(
        sensor_name="test_sensor",
        webhook_url="https://example.com",
        job_name="test_job"
    )
    assert component.sensor_name == "test_sensor"


def test_sensor_evaluation():
    """Test sensor evaluation logic."""
    component = MyComponent(
        sensor_name="test_sensor",
        webhook_url="https://example.com",
        job_name="test_job"
    )

    defs = component.build_defs(None)
    assert len(defs.sensors) == 1

    sensor = defs.sensors[0]
    context = build_sensor_context()
    result = sensor.evaluate_tick(context)
    # Assert expected behavior
```

## Pull Request Guidelines

### PR Title Format

```
[Category] Component Name - Brief description
```

Examples:
- `[Sensors] Slack Notification - Add Slack webhook sensor`
- `[Assets] CSV Ingestion - Add CSV file loader`

### PR Description Template

```markdown
## Component Name

Brief description of what this component does.

## Category

- [ ] Sensors
- [ ] Assets
- [ ] Resources
- [ ] Factories

## Checklist

- [ ] Added component.py
- [ ] Added schema.json
- [ ] Added README.md
- [ ] Added example.yaml
- [ ] Updated manifest.json
- [ ] Tested component locally
- [ ] Added tests (optional)

## Testing

Describe how you tested this component:

1. Created test project
2. Configured component with example.yaml
3. Verified sensor triggers correctly

## Screenshots (if applicable)

Add screenshots showing the component in action.

## Additional Notes

Any other relevant information.
```

## Review Process

1. Maintainer reviews code for quality and safety
2. Maintainer tests component functionality
3. Feedback provided via PR comments
4. Once approved, component is merged

## Code Quality Standards

- Follow PEP 8 style guide
- Type hints for all functions
- Never use `from __future__ import annotations` (anywhere in the repo, tools and tests included): Dagster resolves type hints at runtime, and postponed annotations break ops, components and resolvable models. `tests/test_no_future_annotations.py` enforces this.
- Always pass `encoding="utf-8"` to text file I/O (`open`, `Path.read_text`/`write_text`/`open`, `io.open`, text-mode `tempfile`) and to text-mode subprocess calls (`text=True` → add `encoding="utf-8"`): the platform default is cp1252 on Windows. `tests/test_utf8_io.py` enforces this (mark a justified exception with `# utf8-ok: <reason>`).
- Clear, descriptive variable names
- Comprehensive error handling
- No hardcoded credentials
- Support environment variables for sensitive data

## Security Considerations

- Never commit secrets or credentials
- Use environment variables for sensitive data
- Validate all user inputs
- Document required permissions
- Be mindful of rate limits and API quotas

## Questions?

Open an issue or reach out to the maintainers!
