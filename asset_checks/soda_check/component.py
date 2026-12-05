"""Soda Check Component.

Runs a Soda scan and surfaces EACH SodaCL check as its own Dagster asset
check. Pre-parses the SodaCL YAML at build_defs time to enumerate checks
so they're individually alertable, retriable, and visible in the catalog UI.

This is a community alternative to the official `dagster-soda` package.
It's a single file you copy into your project — easy to fork, easy to
customize (edit the parser, swap the runtime, change naming, etc.).
For the maintained, packaged path, use `dagster-soda` instead.
"""
import os
from pathlib import Path
from typing import Dict, List, Optional, Union
import re

import dagster as dg
from pydantic import Field


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


class SodaCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a Soda scan as N Dagster asset checks (one per SodaCL check).

    Example:
        ```yaml
        type: dagster_community_components.SodaCheckComponent
        attributes:
          asset_key: warehouse/orders
          data_source_name: my_postgres
          checks_yaml_paths:
            - ./soda/orders_checks.yaml
            - ./soda/customers_checks.yaml
          soda_configuration_path: ./soda/configuration.yaml
          # Optional — route per-dataset checks to different assets.
          # Keys are SodaCL dataset names; values are slash-separated asset keys.
          # asset_key_map:
          #   orders: warehouse/orders
          #   customers: warehouse/customers
          # severity_override: WARN
        ```

    Per-check severity is read from the SodaCL `attributes.severity` field
    (or `warn:`/`fail:` thresholds in the SodaCL grammar). Pass
    `severity_override` to force the same severity across every check.
    """

    asset_key: str = Field(
        description="Default asset key for checks not routed via asset_key_map"
    )
    data_source_name: str = Field(
        description="Soda data source name (defined in configuration.yaml)"
    )
    checks_yaml_paths: Union[str, List[str]] = Field(
        description="Path(s) to SodaCL YAML files. Accepts a single path or a list."
    )
    soda_configuration_path: str = Field(
        default="./soda/configuration.yaml",
        description="Path to the Soda configuration YAML file",
    )
    asset_key_map: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Optional map from SodaCL dataset name → slash-separated Dagster asset "
            "key. Lets a single scan attach checks to multiple assets. Datasets "
            "not in the map fall back to the component-level `asset_key`."
        ),
    )
    severity_override: Optional[str] = Field(
        default=None,
        description=(
            "Optional — 'WARN' or 'ERROR'. When unset (default), severity is read "
            "from each SodaCL check's attributes, defaulting to ERROR."
        ),
    )
    variables: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Scan variables, e.g. {MIN_ROWS: '1'} for a SodaCL check referencing "
            "${MIN_ROWS}. Equivalent to `soda scan ... -v MIN_ROWS=1`. An unquoted "
            "numeric/boolean YAML scalar (e.g. {MIN_ROWS: 1}) is coerced to its string "
            "form, since Soda's own `add_variables()` requires string values. Typed "
            "`Dict[str, Any]` (not `Dict[str, str]`) so Dagster's own Resolver-derived "
            "schema doesn't reject a bare numeric/boolean YAML scalar before this "
            "component's `model_validator` ever runs -- confirmed live: the Resolver "
            "builds its own pydantic model straight from the field's type annotation and "
            "validates raw YAML against THAT model first, independently of this class's "
            "own `model_validator(mode='before')`, which only matters once that first "
            "pass lets the value through."
        ),
    )
    working_directory: Optional[str] = Field(
        default=None,
        description=(
            "Directory the scan runs in. Resolves relative paths INSIDE the Soda "
            "configuration (e.g. a DuckDB `path: wh.duckdb`) and checks files the same "
            "way a shell `cd /soda && soda scan ...` would — without it, those paths "
            "resolve against the Dagster process's own working directory, which is "
            "usually not where the Soda project lives."
        ),
    )
    blocking: bool = Field(
        default=False,
        description=(
            "AssetCheckSpec(blocking=True) on every emitted check — a failed check "
            "fails the step, matching `soda scan`'s own non-zero exit code on a "
            "failed/errored check (exit 2/3)."
        ),
    )
    blocking_by_asset_key: Optional[Dict[str, bool]] = Field(
        default=None,
        description=(
            "Override `blocking` per asset key (slash-separated, matching "
            "asset_key_map's values or the default asset_key) — e.g. "
            "{'warehouse/orders': true} blocks only that asset's checks, leaving "
            "every other routed asset at the plain `blocking` default."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, strs=('variables',))

    @classmethod
    def get_description(cls) -> str:
        return "Run a Soda scan — one Dagster asset check per SodaCL check (community)."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Soda Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster import (
            AssetCheckResult,
            AssetCheckSeverity,
            AssetCheckSpec,
            AssetKey,
            asset_check,
            multi_asset_check,
        )

        raw_paths = (
            [self.checks_yaml_paths]
            if isinstance(self.checks_yaml_paths, str)
            else list(self.checks_yaml_paths)
        )
        default_asset_key = AssetKey(self.asset_key.split("/"))
        akmap = {
            ds: AssetKey(k.split("/"))
            for ds, k in (self.asset_key_map or {}).items()
        }
        _self = self

        # Pre-parse every SodaCL file to enumerate checks. If we can't, fall
        # back to one aggregate asset_check. build_defs runs at code-location-load
        # time -- before any Scan object exists -- so working_directory must be
        # applied here too (confirmed live: with checks_yaml_paths relative to
        # working_directory, _expand_sodacl_paths/_parse_sodacl_files resolved
        # them against the process's own cwd, found nothing, and silently fell
        # back to the single aggregate check).
        old_cwd = os.getcwd()
        try:
            if self.working_directory:
                os.chdir(self.working_directory)
            paths = _expand_sodacl_paths(raw_paths)
            parsed = _parse_sodacl_files(
                paths, default_asset_key, akmap,
                blocking=self.blocking, blocking_by_asset_key=self.blocking_by_asset_key,
            )
        finally:
            os.chdir(old_cwd)

        if parsed:
            specs = [p["spec"] for p in parsed]
            # Soda resolves ${VAR} placeholders into a check's own `name` field before
            # execution (confirmed via a real scan: get_scan_results()["checks"][i]["name"]
            # is the substituted text, while ["definition"] keeps the original template) --
            # so matching a pre-parsed spec back to its scan result by check string needs
            # the same substitution, or any check using a variable always reports "no result
            # returned by Soda scan" below.
            #
            # A check with an explicit SodaCL `name:` attribute reports THAT name verbatim
            # in get_scan_results()["checks"][i]["name"] instead of the check string or its
            # substituted form (confirmed live against soda-core 3.5.6) -- so a named check
            # must be matched by its explicit name, not by check_str, or it always falls
            # into the "no result returned by Soda scan" branch below.
            check_str_to_name = {
                (p["explicit_name"] or _substitute_scan_variables(p["check_str"], self.variables)): p["spec"].name
                for p in parsed
            }
            name_to_meta_severity = {p["spec"].name: p["meta_severity"] for p in parsed}

            @multi_asset_check(
                specs=specs,
                description=f"Soda scan — {len(specs)} checks across {len(paths)} file(s)",
            )
            def soda_checks(context):
                try:
                    from soda.scan import Scan
                except ImportError:
                    for spec in specs:
                        yield AssetCheckResult(
                            check_name=spec.name,
                            asset_key=spec.asset_key,
                            passed=False,
                            severity=AssetCheckSeverity.ERROR,
                            metadata={"error": "soda-core not installed"},
                        )
                    return

                old_cwd = os.getcwd()
                try:
                    if _self.working_directory:
                        os.chdir(_self.working_directory)
                    scan = Scan()
                    scan.set_data_source_name(_self.data_source_name)
                    if _self.variables:
                        scan.add_variables(_self.variables)
                    scan.add_configuration_yaml_file(_self.soda_configuration_path)
                    for p in paths:
                        scan.add_sodacl_yaml_file(p)
                    scan.execute()
                    scan_results = scan.get_scan_results()
                except Exception as e:
                    for spec in specs:
                        yield AssetCheckResult(
                            check_name=spec.name,
                            asset_key=spec.asset_key,
                            passed=False,
                            severity=AssetCheckSeverity.ERROR,
                            metadata={"error": f"Soda scan failed: {e}"},
                        )
                    return
                finally:
                    os.chdir(old_cwd)

                # Best-effort: detect Soda Cloud configuration so we can deep-link
                # per-check results into the Cloud UI.
                cloud_host, cloud_scan_url = _resolve_soda_cloud(
                    scan, _self.soda_configuration_path
                )

                # soda-core 3.5.6 has no get_checks_pass() (only get_checks_fail/_warn
                # exist) -- confirmed by inspecting the installed Scan class directly.
                # get_scan_results()["checks"] is the real, version-stable source: a
                # list of dicts with name/outcome/table/dataSource/definition/identity,
                # confirmed by running a real scan. "name" is the SodaCL line as written,
                # same string _name_for_soda_check already keys specs by.
                results_by_name = {}
                all_checks = scan_results.get("checks") or []

                for ch in all_checks:
                    name = check_str_to_name.get((ch.get("name") or "").strip())
                    if name is None:
                        continue
                    outcome = (ch.get("outcome") or "").lower()
                    results_by_name[name] = {
                        "passed": outcome == "pass",
                        "outcome": outcome,
                        "check_str": ch.get("name") or "",
                        "check_obj": ch,
                    }

                for spec in specs:
                    res = results_by_name.get(spec.name)
                    if res is None:
                        # Soda didn't return a result for this spec — likely the
                        # scan errored on this individual check.
                        yield AssetCheckResult(
                            check_name=spec.name,
                            asset_key=spec.asset_key,
                            passed=False,
                            severity=AssetCheckSeverity.ERROR,
                            metadata={"error": "no result returned by Soda scan"},
                        )
                        continue
                    md = {
                        "check": res["check_str"],
                        "outcome": res["outcome"],
                    }
                    # If Soda Cloud is configured, surface the per-check
                    # incident / scan URL as a clickable link in the Dagster
                    # catalog. Best-effort: prefer a per-check URL if Soda
                    # exposes one on the Check object, otherwise fall back to
                    # the scan-level URL.
                    if cloud_scan_url:
                        from dagster import MetadataValue
                        per_check_url = _per_check_cloud_url(
                            res.get("check_obj"), cloud_host, cloud_scan_url
                        )
                        md["soda_cloud_url"] = MetadataValue.url(per_check_url)
                    yield AssetCheckResult(
                        check_name=spec.name,
                        asset_key=spec.asset_key,
                        passed=res["passed"],
                        severity=_resolve_severity(
                            override=_self.severity_override,
                            meta_severity=name_to_meta_severity.get(spec.name),
                            outcome=res["outcome"],
                        ),
                        metadata=md,
                    )

            return dg.Definitions(asset_checks=[soda_checks])

        # Fallback: SodaCL not parseable.
        @asset_check(
            asset=default_asset_key,
            description=f"Run Soda scan (aggregate): {paths}",
            blocking=_resolve_blocking(default_asset_key, self.blocking, self.blocking_by_asset_key),
        )
        def soda_check_aggregate(context):
            severity = _resolve_severity(
                override=_self.severity_override, meta_severity=None, outcome=None
            )
            try:
                from soda.scan import Scan
            except ImportError:
                return AssetCheckResult(
                    passed=False,
                    severity=severity,
                    metadata={"error": "soda-core not installed"},
                )
            old_cwd = os.getcwd()
            try:
                if _self.working_directory:
                    os.chdir(_self.working_directory)
                scan = Scan()
                scan.set_data_source_name(_self.data_source_name)
                if _self.variables:
                    scan.add_variables(_self.variables)
                scan.add_configuration_yaml_file(_self.soda_configuration_path)
                for p in paths:
                    scan.add_sodacl_yaml_file(p)
                scan.execute()
                # soda-core 3.5.6 has no has_errors()/get_checks_pass() -- confirmed
                # against the installed Scan class directly. get_scan_results() is the
                # version-stable source for both the error flag and per-outcome counts.
                scan_results = scan.get_scan_results()
                checks = scan_results.get("checks") or []
                has_errors = bool(scan_results.get("hasErrors")) or scan.has_check_fails()
                checks_passed = sum(1 for c in checks if (c.get("outcome") or "").lower() == "pass")
                checks_failed = sum(1 for c in checks if (c.get("outcome") or "").lower() == "fail")
                checks_warned = sum(1 for c in checks if (c.get("outcome") or "").lower() == "warn")
            except Exception as e:
                return AssetCheckResult(
                    passed=False, severity=severity, metadata={"error": str(e)}
                )
            finally:
                os.chdir(old_cwd)

            return AssetCheckResult(
                passed=not has_errors,
                severity=severity,
                metadata={
                    "checks_passed": checks_passed,
                    "checks_failed": checks_failed,
                    "checks_warned": checks_warned,
                    "checks_yaml_paths": str(paths),
                    "note": "SodaCL couldn't be pre-parsed at build_defs time — running as one aggregate check.",
                },
            )

        return dg.Definitions(asset_checks=[soda_check_aggregate])


# ── helpers ────────────────────────────────────────────────────────────────


_DATASET_HEADER = re.compile(r"^checks\s+for\s+(\S+)\s*$", re.IGNORECASE)


def _substitute_scan_variables(text: str, variables: Optional[Dict[str, str]]) -> str:
    """Plain ${KEY} -> value substitution, matching Soda's own resolution of scan variables
    (confirmed live: Scan.add_variables + a SodaCL check referencing ${VAR} reports the
    SUBSTITUTED text as that check's `name` in get_scan_results(), not the template)."""
    if not variables:
        return text
    for k, v in variables.items():
        text = text.replace("${" + k + "}", str(v))
    return text


def _expand_sodacl_paths(paths: List[str]) -> List[str]:
    """`soda scan -c configuration.yml checks_dir` expands a directory argument to every
    *.yml/*.yaml file in it -- confirmed, this is what the real `soda` CLI does, and what a
    converted BashOperator command relies on. Scan.add_sodacl_yaml_file takes a single
    file_path (confirmed via the installed soda-core 3.5.6 signature), so passing a bare
    directory string straight through would silently read no checks at all. Non-directory
    paths pass through unchanged."""
    out: List[str] = []
    for p in paths:
        path = Path(p).expanduser()
        if path.is_dir():
            out.extend(sorted(str(f) for f in path.glob("*.yml")))
            out.extend(sorted(str(f) for f in path.glob("*.yaml")))
        else:
            out.append(p)
    return out


def _name_for_soda_check(check_str: str) -> str:
    """Build a stable, readable name for one SodaCL check line."""
    # Strip threshold/operator suffix so "missing_count(customer_id) = 0"
    # collapses to "missing_count(customer_id)".
    s = re.split(r"[<>=!]|\sbetween\s|\sin\s|\snot\s", check_str, maxsplit=1)[0].strip()
    s = re.sub(r"[^A-Za-z0-9_]+", "_", s).strip("_")
    return s or "soda_check"


def _resolve_blocking(asset_key, default_blocking: bool, blocking_by_asset_key: Optional[Dict[str, bool]]) -> bool:
    key_str = "/".join(asset_key.path)
    return (blocking_by_asset_key or {}).get(key_str, default_blocking)


def _parse_sodacl_files(
    paths: List[str],
    default_asset_key,
    asset_key_map: Dict[str, "AssetKey"],  # noqa: F821
    *,
    blocking: bool = False,
    blocking_by_asset_key: Optional[Dict[str, bool]] = None,
) -> List[Dict]:
    """Walk every SodaCL file and emit one parsed entry per check.

    Returns a list of dicts: {spec, check_str, meta_severity}.
    Returns [] if nothing could be parsed (caller falls back to aggregate).
    """
    try:
        import yaml
    except ImportError:
        return []
    from dagster import AssetCheckSpec

    out = []
    seen_names = set()

    for p in paths:
        path = Path(p).expanduser()
        if not path.exists():
            return []
        try:
            data = yaml.safe_load(path.read_text())
        except Exception:
            return []
        if not isinstance(data, dict):
            return []

        for header, items in data.items():
            if not isinstance(header, str):
                continue
            m = _DATASET_HEADER.match(header.strip())
            if not m:
                continue
            dataset = m.group(1)
            asset_key = asset_key_map.get(dataset, default_asset_key)
            if not isinstance(items, list):
                continue

            for item in items:
                check_str, meta_severity, explicit_name = _normalize_check_item(item)
                if not check_str:
                    continue
                base = _name_for_soda_check(check_str)
                # dataset prefix avoids collisions across blocks
                base = f"{dataset}__{base}"
                name = base
                i = 1
                while name in seen_names:
                    i += 1
                    name = f"{base}__{i}"
                seen_names.add(name)
                out.append({
                    "spec": AssetCheckSpec(
                        name=name,
                        asset=asset_key,
                        description=f"Soda: {check_str}",
                        blocking=_resolve_blocking(asset_key, blocking, blocking_by_asset_key),
                    ),
                    "check_str": check_str.strip(),
                    "meta_severity": meta_severity,
                    "explicit_name": explicit_name,
                })

    return out


def _normalize_check_item(item) -> tuple:
    """Pull the check string + (optional) severity + (optional) explicit name out of a
    SodaCL list item.

    SodaCL allows two shapes per check:
      - `missing_count(x) = 0`                 (str)
      - `missing_count(x) = 0:` with attrs     (single-key dict) -- attrs may include a
        top-level `name:` (confirmed live: get_scan_results()["checks"][i]["name"] reports
        this explicit name verbatim, not the check string, when one is set).
    """
    if isinstance(item, str):
        return item.strip(), None, None
    if isinstance(item, dict) and len(item) == 1:
        check_str, attrs = next(iter(item.items()))
        if not isinstance(check_str, str):
            return None, None, None
        meta_severity = None
        explicit_name = None
        if isinstance(attrs, dict):
            # Soda allows `attributes.severity` or top-level `warn:` / `fail:` thresholds.
            attributes = attrs.get("attributes") or {}
            meta_severity = attributes.get("severity") if isinstance(attributes, dict) else None
            if meta_severity is None and "warn" in attrs:
                meta_severity = "WARN"
            raw_name = attrs.get("name")
            if isinstance(raw_name, str) and raw_name.strip():
                explicit_name = raw_name.strip()
        return check_str.strip(), meta_severity, explicit_name
    return None, None, None


def _resolve_severity(
    *,
    override: Optional[str],
    meta_severity: Optional[str],
    outcome: Optional[str],
):
    """Resolve severity for a single Soda check.

    Priority:
      1. `severity_override` on the component.
      2. SodaCL `attributes.severity` (or a `warn:` threshold).
      3. If the runtime outcome was "warn", treat as WARN.
      4. Default: ERROR.
    """
    from dagster import AssetCheckSeverity

    raw = override or meta_severity
    if raw and str(raw).upper() == "WARN":
        return AssetCheckSeverity.WARN
    if raw and str(raw).upper() == "ERROR":
        return AssetCheckSeverity.ERROR
    if outcome == "warn":
        return AssetCheckSeverity.WARN
    return AssetCheckSeverity.ERROR


def _resolve_soda_cloud(scan, configuration_path: str) -> tuple:
    """Best-effort detection of Soda Cloud config + scan URL.

    Returns (host, scan_url). Either may be None if Cloud isn't configured
    or the scan didn't post to it.

    Soda's public API for this isn't fully stable — soda-core stores the
    Cloud config under various paths across versions. We try a few common
    spots and fall back gracefully.
    """
    host = None
    scan_id = None

    # 1. Try the scan's own configuration object first (avoids parsing YAML).
    for attr_path in (
        ("_configuration", "soda_cloud", "host"),
        ("configuration", "soda_cloud", "host"),
        ("_data_source_manager", "data_source_properties", "soda_cloud", "host"),
    ):
        try:
            obj = scan
            for a in attr_path:
                obj = getattr(obj, a, None) if not isinstance(obj, dict) else obj.get(a)
                if obj is None:
                    break
            if isinstance(obj, str) and obj:
                host = obj
                break
        except Exception:
            continue

    # 2. Fall back to grepping the configuration.yaml.
    if host is None:
        try:
            import yaml
            with open(configuration_path) as f:
                cfg = yaml.safe_load(f) or {}
            sc = cfg.get("soda_cloud") if isinstance(cfg, dict) else None
            if isinstance(sc, dict):
                host = sc.get("host") or "cloud.soda.io"
        except Exception:
            pass

    if not host:
        return None, None

    # 3. Try to recover the scan ID from the scan object — soda-core sets
    # scan._scan_results['scanId'] or similar after a Cloud-enabled execute().
    for attr_path in (
        ("_scan_results", "scanId"),
        ("scan_results", "scanId"),
        ("_scan_results", "scan_id"),
    ):
        try:
            obj = scan
            for a in attr_path:
                obj = getattr(obj, a, None) if not isinstance(obj, dict) else obj.get(a)
                if obj is None:
                    break
            if isinstance(obj, str) and obj:
                scan_id = obj
                break
        except Exception:
            continue

    if scan_id:
        return host, f"https://{host}/scan/{scan_id}"
    # Without a scan ID we can still link to the host's scans page.
    return host, f"https://{host}/scans"


def _per_check_cloud_url(check_obj, host, scan_url: str) -> str:
    """Build a per-check Cloud URL when possible, else fall back to the scan URL.

    check_obj is one entry of get_scan_results()["checks"] -- a plain dict (confirmed via
    a real scan against soda-core 3.5.6), not a Check object. soda-core may attach a
    `cloud_dict` or `id`/`checkId` key to it after a Cloud-enabled scan; we try both
    before falling back. Best-effort and unverified against a real Soda Cloud account --
    the fallback (the scan-level URL) is always safe.
    """
    if not isinstance(check_obj, dict) or not host:
        return scan_url
    d = check_obj.get("cloud_dict")
    if isinstance(d, dict):
        cid = d.get("id") or d.get("checkId")
        if cid:
            return f"https://{host}/check/{cid}"
    cid = check_obj.get("id") or check_obj.get("checkId")
    if cid:
        return f"https://{host}/check/{cid}"
    return scan_url
