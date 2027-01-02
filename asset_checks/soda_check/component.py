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
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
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
    fail_on_warn: bool = Field(
        default=False,
        description=(
            "Treat a 'warn' outcome as a failure: ERROR severity instead of WARN (so a blocking "
            "check fails the step), overriding severity_override and a SodaCL warn: severity. "
            "Default false: a warn outcome is a WARN-severity non-pass, as before."
        ),
    )
    strict_outcomes: bool = Field(
        default=False,
        description=(
            "A 'fail' / 'error' outcome is ERROR even when the SodaCL check's "
            "`attributes: severity: warn` would make it WARN -- the way `soda scan` treats it "
            "(exit code 2 fails a shell task). severity_override still wins when set. Default "
            "false: the attribute's severity applies, as before."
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
    description: Optional[str] = Field(
        default=None,
        description=(
            "Optional catalog description for this scan as a whole (mirrors a DAG's own "
            "description, for someone browsing the catalog) — prepended to the catch-all "
            "check's own description (static pre-parse succeeded) or the aggregate check's "
            "description (pre-parse failed, whole scan runs as one check). Individual "
            "per-SodaCL-check descriptions ('Soda: <check text>') are left untouched — those "
            "already carry meaningful, check-specific content this field isn't meant to replace."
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
            # Catch-all for any SodaCL block shape the static pre-parse above can't
            # enumerate -- a filter-scoped `checks for <dataset> [<filter_name>]:` block, a
            # partition-filtered header, or a `for each dataset` block with a wildcard/
            # include-exclude pattern. Those blocks run for real inside the SAME Scan (the
            # whole file is still handed to Scan.add_sodacl_yaml_file -- only the static
            # per-check enumeration skips them), so get_scan_results()["checks"] DOES contain
            # their outcome; without this, a real failing result there had no AssetCheckSpec
            # to attach to and was silently dropped, while the step still reported success.
            # Confirmed live against soda-core 3.5.6: a `filter orders [positive]:` +
            # `checks for orders [positive]:` block mixed with a plain `checks for orders:`
            # block produces scan exit code 2, but the filter-scoped check's header never
            # matches _DATASET_HEADER (it has a trailing "[positive]" token), so it was never
            # enumerated and its failing result vanished.
            _seen_spec_names = {p["spec"].name for p in parsed}
            _catch_all_name = "_unenumerated_soda_results"
            _n = 1
            while _catch_all_name in _seen_spec_names:
                _n += 1
                _catch_all_name = f"_unenumerated_soda_results__{_n}"
            catch_all_spec = AssetCheckSpec(
                name=_catch_all_name,
                asset=default_asset_key,
                description=(
                    (f"{self.description} — " if self.description else "") +
                    "Catches any Soda scan result that the static SodaCL pre-parse couldn't "
                    "individually enumerate (e.g. a filter-scoped 'checks for <dataset> "
                    "[<filter>]:' block, a partition-filtered header, or a wildcard/"
                    "include-exclude 'for each dataset' block). Fails if soda-core reports a "
                    "non-pass outcome for any such result, so it can never be silently dropped."
                ),
                blocking=_resolve_blocking(default_asset_key, self.blocking, self.blocking_by_asset_key),
            )
            specs = specs + [catch_all_spec]
            # Matching a scan result back to the exact pre-parsed spec it came from used to
            # be done by reconstructing the check's literal TEXT (the check string, optionally
            # ${VAR}-substituted, or an explicit `name:`). That collapsed under several real
            # SodaCL shapes, confirmed live against soda-core 3.5.6 + DuckDB:
            #   - `warn:`/`fail:` threshold checks (e.g. `row_count:\n warn: when < 10\n fail:
            #     when < 1`) report a SYNTHESIZED name like "row_count warn when < 10 fail when
            #     < 1" -- not the check string -- so they never matched and always fell into
            #     "no result returned by Soda scan".
            #   - `schema:` checks all report the SAME literal name, "Schema Check", regardless
            #     of their actual config -- two schema checks on the same table are
            #     indistinguishable by name alone.
            #   - identical check text across two datasets (or twice in one file) collides on
            #     the same text key, silently dropping one of the two results.
            #   - a `for each dataset X:` block (bug fixed below too) generates one real check
            #     per iteration, all reporting the SAME literal name -- disambiguated only by
            #     which table they ran against.
            # Soda's own get_scan_results()["checks"][i] instead carries `location.filePath` +
            # `location.line` -- the EXACT file and 1-indexed source line the check was
            # declared on -- plus `table`, the dataset it ran against. That triple is a stable,
            # version-independent identity for every shape above (confirmed live: two "schema:"
            # checks on one table report the same name but different lines; two for-each
            # iterations of the same check report the same name and line but different tables).
            # So specs are now matched by (file_path, source_line, table) instead of by text --
            # _parse_sodacl_files below records that triple per spec via a line-number-aware
            # YAML parse (yaml.compose-style node walk, not yaml.safe_load, since safe_load
            # discards line information).
            match_key_to_spec_name = {p["match_key"]: p["spec"].name for p in parsed}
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
                # list of dicts with name/outcome/table/location/dataSource/definition/
                # identity, confirmed by running a real scan. Matched by (file, line, table)
                # -- see the comment above match_key_to_spec_name for why text-based matching
                # (by "name") doesn't work for several real SodaCL shapes.
                results_by_name = {}
                unmatched_checks = []
                all_checks = scan_results.get("checks") or []

                for ch in all_checks:
                    loc = ch.get("location") or {}
                    match_key = (loc.get("filePath"), loc.get("line"), ch.get("table"))
                    name = match_key_to_spec_name.get(match_key)
                    if name is None:
                        unmatched_checks.append(ch)
                        continue
                    outcome = (ch.get("outcome") or "").lower()
                    results_by_name[name] = {
                        "passed": outcome == "pass",
                        "outcome": outcome,
                        "check_str": ch.get("name") or "",
                        "check_obj": ch,
                    }

                for spec in specs:
                    if spec.name == catch_all_spec.name:
                        continue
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
                            override=_self.severity_override, fail_on_warn=_self.fail_on_warn,
                            strict_outcomes=_self.strict_outcomes,
                            meta_severity=name_to_meta_severity.get(spec.name),
                            outcome=res["outcome"],
                        ),
                        metadata=md,
                    )

                # See the long comment above catch_all_spec's construction: anything Soda
                # reported that this parser couldn't statically enumerate must never be
                # silently dropped -- a non-"pass" outcome here fails the catch-all check and
                # names exactly which block(s) it came from.
                failing_unmatched = [
                    ch for ch in unmatched_checks if (ch.get("outcome") or "").lower() != "pass"
                ]
                # A scan-level ERROR (soda-core exit code 3 -- a config problem like a
                # `checks for <dataset> [<filter>]:` header whose `filter <dataset> [<filter>]:`
                # definition is missing entirely) produces NO check result at all for the
                # affected block -- confirmed live against soda-core 3.5.6: get_scan_results()
                # ["checks"] simply omits it, so it never reaches unmatched_checks/
                # failing_unmatched above, yet the scan plainly failed (hasErrors=True,
                # get_scan_results()["logs"] carries the real "Filter not declared: ..." ERROR
                # log). Without this, that case had zero failing_unmatched entries and the
                # catch-all reported a clean pass despite a real soda scan error.
                scan_has_errors = bool(scan_results.get("hasErrors"))
                if failing_unmatched or scan_has_errors:
                    has_hard_failure = scan_has_errors or any(
                        (ch.get("outcome") or "").lower() in ("fail", "error")
                        for ch in failing_unmatched
                    )
                    # severity_override must apply here exactly the same way it applies to
                    # every per-check result above -- it previously only ever considered the
                    # raw fail/error-vs-warn split and ignored severity_override entirely, so a
                    # WARN-severity result landing in the catch-all couldn't be escalated (or a
                    # hard failure downgraded) the way severity_override is documented to do.
                    severity = _resolve_severity(
                        override=_self.severity_override, fail_on_warn=_self.fail_on_warn,
                            strict_outcomes=_self.strict_outcomes,
                        meta_severity=None,
                        outcome="fail" if has_hard_failure else "warn",
                    )
                    metadata = {
                        "unenumerated_non_pass_count": len(failing_unmatched),
                        "unenumerated_checks": [
                            {
                                "check": ch.get("name"),
                                "table": ch.get("table"),
                                "filter": ch.get("filter"),
                                "outcome": ch.get("outcome"),
                                "file": (ch.get("location") or {}).get("filePath"),
                                "line": (ch.get("location") or {}).get("line"),
                            }
                            for ch in failing_unmatched
                        ],
                    }
                    if scan_has_errors:
                        metadata["scan_errors"] = [
                            log.get("message")
                            for log in (scan_results.get("logs") or [])
                            if (log.get("level") or "").upper() == "ERROR"
                        ]
                    yield AssetCheckResult(
                        check_name=catch_all_spec.name,
                        asset_key=catch_all_spec.asset_key,
                        passed=False,
                        severity=severity,
                        metadata=metadata,
                    )
                else:
                    yield AssetCheckResult(
                        check_name=catch_all_spec.name,
                        asset_key=catch_all_spec.asset_key,
                        passed=True,
                        severity=AssetCheckSeverity.ERROR,
                        metadata={"unenumerated_total": len(unmatched_checks)},
                    )

            return dg.Definitions(asset_checks=[soda_checks])

        # Fallback: SodaCL not parseable.
        @asset_check(
            asset=default_asset_key,
            description=(f"{self.description} — " if self.description else "") + f"Run Soda scan (aggregate): {paths}",
            blocking=_resolve_blocking(default_asset_key, self.blocking, self.blocking_by_asset_key),
        )
        def soda_check_aggregate(context):
            severity = _resolve_severity(
                override=_self.severity_override, fail_on_warn=_self.fail_on_warn,
                            strict_outcomes=_self.strict_outcomes, meta_severity=None, outcome=None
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
                scan_has_errors = bool(scan_results.get("hasErrors"))
                checks_passed = sum(1 for c in checks if (c.get("outcome") or "").lower() == "pass")
                checks_failed = sum(1 for c in checks if (c.get("outcome") or "").lower() == "fail")
                checks_warned = sum(1 for c in checks if (c.get("outcome") or "").lower() == "warn")
            except Exception as e:
                return AssetCheckResult(
                    passed=False, severity=severity, metadata={"error": str(e)}
                )
            finally:
                os.chdir(old_cwd)

            # Confirmed live (soda-core 3.5.6): `scan.has_check_fails()` and
            # `scan_results["hasErrors"]` both ignore WARN-outcome checks entirely -- a
            # wildcard/unparseable block containing only a warn: threshold check reported
            # has_errors=False here, so `passed=not has_errors` passed the aggregate outright
            # and swallowed the warn completely. A hard failure (a real "fail" outcome or a
            # scan-level error) must still always fail; a warn-only result must still show as
            # not-passed (matching every per-check/catch-all result's own treatment of a warn
            # outcome: passed=False, severity=WARN) rather than vanish. severity_override is
            # now resolved from the REAL outcome (fail/warn/pass) via the same _resolve_severity
            # every other check path uses, instead of the outcome-blind value computed before
            # the scan even ran.
            has_hard_issue = scan_has_errors or checks_failed > 0
            final_severity = _resolve_severity(
                override=_self.severity_override, fail_on_warn=_self.fail_on_warn,
                            strict_outcomes=_self.strict_outcomes,
                meta_severity=None,
                outcome="fail" if has_hard_issue else ("warn" if checks_warned > 0 else "pass"),
            )
            return AssetCheckResult(
                passed=not (has_hard_issue or checks_warned > 0),
                severity=final_severity,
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
_FOR_EACH_DATASET_HEADER = re.compile(r"^for\s+each\s+dataset\s+(\S+)\s*$", re.IGNORECASE)
_WILDCARD_CHARS = set("%*?")


def _expand_sodacl_paths(paths: List[str]) -> List[str]:
    """A directory argument expands to every *.yml/*.yaml file in it -- recursively.
    Confirmed by reading the installed soda-core 3.5.6 source directly: Scan's own
    add_sodacl_yaml_files(path, recursive=True) -- what `soda scan sodacl_dir` itself calls
    for a directory CLI argument -- defaults `recursive=True` and walks nested subdirectories.
    A one-level glob here used to miss files in a nested folder, silently skipping their
    checks. Scan.add_sodacl_yaml_file (singular, what this component calls per resolved file)
    takes only one file_path, so a bare directory string passed straight through would
    silently read no checks at all. Non-directory paths pass through unchanged."""
    out: List[str] = []
    for p in paths:
        path = Path(p).expanduser()
        if path.is_dir():
            out.extend(sorted(str(f) for f in path.rglob("*.yml")))
            out.extend(sorted(str(f) for f in path.rglob("*.yaml")))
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
    """Walk every SodaCL file and emit one parsed entry per check (including per-iteration
    entries for a `for each dataset X:` block with a literal `datasets:` list).

    Returns a list of dicts: {spec, check_str, meta_severity, match_key}. match_key is
    (file_path, source_line, table) -- see the long comment above match_key_to_spec_name in
    build_defs for why matching is keyed on source position rather than check text.

    Returns [] if nothing could be parsed, or a block uses a shape this parser can't
    statically enumerate (e.g. a wildcarded `for each dataset` dataset-name pattern, which
    can only be resolved against a live datasource at scan time) -- the caller falls back to
    one aggregate check, which still runs every configured check for real via Soda itself,
    just without individual per-check attribution.

    Uses a line-number-aware YAML parse (node composition via yaml.SafeLoader, not
    yaml.safe_load) because get_scan_results()["checks"][i]["location"]["line"] -- the key
    this component matches scan results against -- is a 1-indexed source line, and
    yaml.safe_load discards line information entirely.
    """
    try:
        import yaml
    except ImportError:
        return []

    out = []
    seen_names = set()

    for p in paths:
        path = Path(p).expanduser()
        if not path.exists():
            return []
        try:
            text = path.read_text(encoding="utf-8")
            loader = yaml.SafeLoader(text)
            root_node = loader.get_single_node()
        except Exception:
            return []
        if root_node is None or not isinstance(root_node, yaml.MappingNode):
            return []

        for key_node, value_node in root_node.value:
            header = _node_scalar_str(key_node)
            if header is None:
                continue
            header = header.strip()

            m = _DATASET_HEADER.match(header)
            if m:
                dataset = m.group(1)
                if not isinstance(value_node, yaml.SequenceNode):
                    continue
                for item_node in value_node.value:
                    entry = _parse_check_item_node(item_node, loader)
                    if entry is None:
                        continue
                    check_str, meta_severity, line = entry
                    _append_parsed_check(
                        out, seen_names, dataset=dataset, check_str=check_str,
                        meta_severity=meta_severity, file_path=p, line=line,
                        asset_key=asset_key_map.get(dataset, default_asset_key),
                        blocking=blocking, blocking_by_asset_key=blocking_by_asset_key,
                    )
                continue

            m = _FOR_EACH_DATASET_HEADER.match(header)
            if m:
                # `for each dataset X:` with a `datasets:` list and a `checks:` list expands
                # to one real Soda check per (dataset, check) pair at scan time (confirmed
                # live) -- all silently invisible to the old text-matching logic, since it
                # had no concept of this block at all. Only a LITERAL datasets list can be
                # statically enumerated here; a wildcard/regex pattern (e.g. 'cust%') is only
                # resolvable against a live datasource at scan time, so that whole file bails
                # to the aggregate fallback instead of silently under-enumerating.
                if not isinstance(value_node, yaml.MappingNode):
                    return []
                datasets_node = None
                checks_node = None
                for fk_node, fv_node in value_node.value:
                    fk = _node_scalar_str(fk_node)
                    if fk is None:
                        continue
                    fk = fk.strip().lower()
                    if fk == "datasets":
                        datasets_node = fv_node
                    elif fk == "checks":
                        checks_node = fv_node
                if (
                    datasets_node is None or checks_node is None
                    or not isinstance(datasets_node, yaml.SequenceNode)
                    or not isinstance(checks_node, yaml.SequenceNode)
                ):
                    return []
                dataset_names = []
                for dn_node in datasets_node.value:
                    dn = _node_scalar_str(dn_node)
                    if dn is None:
                        return []
                    dn = dn.strip()
                    if not dn or any(c in dn for c in _WILDCARD_CHARS) or dn.startswith("/"):
                        return []
                    dataset_names.append(dn)
                for item_node in checks_node.value:
                    entry = _parse_check_item_node(item_node, loader)
                    if entry is None:
                        continue
                    check_str, meta_severity, line = entry
                    for dataset in dataset_names:
                        _append_parsed_check(
                            out, seen_names, dataset=dataset, check_str=check_str,
                            meta_severity=meta_severity, file_path=p, line=line,
                            asset_key=asset_key_map.get(dataset, default_asset_key),
                            blocking=blocking, blocking_by_asset_key=blocking_by_asset_key,
                        )
                continue

            # Unrecognized header shape -- skip just this block, matching the existing
            # permissive behavior (a file can mix a supported block with one this parser
            # doesn't yet understand).

    return out


def _append_parsed_check(
    out: List[Dict], seen_names: set, *, dataset: str, check_str: str,
    meta_severity: Optional[str], file_path: str, line: int, asset_key,
    blocking: bool, blocking_by_asset_key: Optional[Dict[str, bool]],
) -> None:
    base = f"{dataset}__{_name_for_soda_check(check_str)}"  # dataset prefix avoids name collisions
    name = base
    i = 1
    while name in seen_names:
        i += 1
        name = f"{base}__{i}"
    seen_names.add(name)
    out.append({
        "spec": dg.AssetCheckSpec(
            name=name,
            asset=asset_key,
            description=f"Soda: {check_str}",
            blocking=_resolve_blocking(asset_key, blocking, blocking_by_asset_key),
        ),
        "check_str": check_str.strip(),
        "meta_severity": meta_severity,
        # (file, source line, dataset/table) -- matches get_scan_results()["checks"][i]'s
        # location.filePath / location.line / table for this exact check (confirmed live).
        "match_key": (file_path, line, dataset),
    })


def _node_scalar_str(node) -> Optional[str]:
    import yaml

    if isinstance(node, yaml.ScalarNode):
        return node.value
    return None


def _parse_check_item_node(item_node, loader) -> Optional[tuple]:
    """Pull (check_str, meta_severity, source_line) out of one SodaCL list-item node.

    SodaCL allows two shapes per check:
      - `missing_count(x) = 0`                 (bare scalar)
      - `missing_count(x) = 0:` with attrs     (single-key mapping) -- attrs may include
        `attributes.severity`, a top-level `warn:` threshold, and/or a `name:` (an explicit
        name no longer needs special handling here -- see match_key above; Soda reports it
        verbatim as that result's own "name" field regardless of how we match it).

    source_line is the mapping key's (or the bare scalar's) 1-indexed start line -- the same
    value get_scan_results()["checks"][i]["location"]["line"] reports for this check
    (confirmed live against soda-core 3.5.6).
    """
    import yaml

    if isinstance(item_node, yaml.ScalarNode):
        check_str = item_node.value
        if not isinstance(check_str, str) or not check_str.strip():
            return None
        return check_str.strip(), None, item_node.start_mark.line + 1

    if isinstance(item_node, yaml.MappingNode) and len(item_node.value) == 1:
        check_key_node, attrs_node = item_node.value[0]
        check_str = _node_scalar_str(check_key_node)
        if check_str is None:
            return None
        meta_severity = None
        if isinstance(attrs_node, yaml.MappingNode):
            attrs = loader.construct_mapping(attrs_node, deep=True)
            attributes = attrs.get("attributes") or {}
            meta_severity = attributes.get("severity") if isinstance(attributes, dict) else None
            if meta_severity is None and "warn" in attrs:
                meta_severity = "WARN"
        return check_str.strip(), meta_severity, check_key_node.start_mark.line + 1

    return None


def _resolve_severity(
    *,
    override: Optional[str],
    meta_severity: Optional[str],
    outcome: Optional[str],
    fail_on_warn: bool = False,
    strict_outcomes: bool = False,
):
    """Resolve severity for a single Soda check.

    fail_on_warn: a "warn" outcome is ERROR, whatever else is set.

    Priority:
      1. `severity_override` on the component.
      2. SodaCL `attributes.severity` (or a `warn:` threshold).
      3. If the runtime outcome was "warn", treat as WARN.
      4. Default: ERROR.
    """
    from dagster import AssetCheckSeverity

    if fail_on_warn and outcome == "warn":
        return AssetCheckSeverity.ERROR
    if strict_outcomes and not override and outcome in ("fail", "error"):
        return AssetCheckSeverity.ERROR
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
            with open(configuration_path, encoding="utf-8") as f:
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
