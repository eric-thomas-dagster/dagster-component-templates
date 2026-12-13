"""skill_run: run a skill's own script on inputs a person hands over, as one Dagster asset per request.

A "skill" here is a folder in a git repo (Anthropic Agent Skills layout: SKILL.md plus scripts). Many skills ship a
deterministic script that does the real work: a migration converter, a transcoder, a report builder. This component
runs that script the way a person following the skill would, but inside a Dagster run, so long jobs get Dagster's run
history, logs, retries and alerting:

1. fetches the skill repo at `skill_ref` (default `main`, so every run uses the latest published skill) and records the
   exact commit,
2. makes a fresh virtualenv with `uv` and installs `packages` (the work never touches the code location's own
   environment, and code it imports never sees the run's secrets),
3. downloads the request's input (an uploaded file in a private Vercel Blob store, or a URL such as a GitHub repo),
4. runs `commands` in order with a scrubbed environment (the form's fields and decrypted secrets only),
5. uploads the result file to the Blob store and records the report and the result's location as metadata.

A request arrives as run config (the static_site `site_type: tool` page launches it; the Dagster UI launchpad works
too). Every request is one run of this asset.
"""
import base64
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field, field_validator

PLACEHOLDER = re.compile(r"\{(python|repo|skill|input|input_url|work|run_id)\}")
KEEP_ENV = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "TEMP", "TMP", "SYSTEMROOT", "COMSPEC", "PATHEXT", "UV_CACHE_DIR",
            "UV_PYTHON_INSTALL_DIR", "XDG_CACHE_HOME", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")


class SkillRunConfig(dg.Config):
    """One request. The page fills these in; from the launchpad, set input to a URL and fields as JSON."""
    input: str = Field(default="", description="What to work on: a Blob pathname the page uploaded (tool/in/...), or an "
                                               "http(s) URL (a GitHub repo URL is fetched as an archive).")
    fields: str = Field(default="{}", description="The form's other fields as a JSON object of strings.")
    secrets: str = Field(default="", description="Credentials the form collected, encrypted by the page with the shared key "
                                                 "(never plain text: run config is visible in the Dagster UI).")
    requested_by: str = Field(default="", description="Who asked (the signed-in email), for the run's record.")


def decrypt_secrets(token: str, key_material: str) -> Dict[str, str]:
    """AES-256-GCM, key = sha256(key_material); token = base64url(iv[12] + ciphertext + tag[16]). The page encrypts."""
    if not token:
        return {}
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
    key = hashlib.sha256(key_material.encode()).digest()
    data = AESGCM(key).decrypt(raw[:12], raw[12:], None)
    out = json.loads(data.decode())
    return {str(k): str(v) for k, v in out.items()}


def encrypt_secrets(values: Dict[str, str], key_material: str) -> str:
    """The inverse of decrypt_secrets (the page does this in JavaScript; kept here for tests and Python callers)."""
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    iv = os.urandom(12)
    key = hashlib.sha256(key_material.encode()).digest()
    return base64.urlsafe_b64encode(iv + AESGCM(key).encrypt(iv, json.dumps(values).encode(), None)).decode().rstrip("=")


_SKIP_FS = {"proc", "sysfs", "devtmpfs", "devpts", "cgroup", "cgroup2", "mqueue", "securityfs", "debugfs", "tracefs",
            "pstore", "bpf", "configfs", "fusectl", "hugetlbfs", "binfmt_misc", "autofs", "nsfs", "squashfs"}


def pick_work_dir(log=None) -> str:
    """The writable place with the most room for one run's files (virtualenv, caches, input, result).

    A container can have a small volume where /tmp or HOME lives and a big scratch volume elsewhere: Dagster+ Serverless
    gives a run a 1 GiB `dagster-home` volume and a much larger ephemeral disk. Mount points come from /proc/mounts;
    DAGSTER_HOME and read-only or kernel filesystems are skipped. SKILL_RUN_WORK_DIR overrides the choice.
    """
    forced = os.environ.get("SKILL_RUN_WORK_DIR")
    if forced:
        return forced
    cands = {tempfile.gettempdir()}
    try:
        for line in open("/proc/mounts", encoding="utf-8"):
            parts = line.split()
            if len(parts) >= 4 and parts[2] not in _SKIP_FS and "ro" not in parts[3].split(","):
                cands.add(parts[1].replace("\\040", " "))
    except OSError:
        pass
    home = os.path.realpath(os.environ["DAGSTER_HOME"]) if os.environ.get("DAGSTER_HOME") else None
    try:  # a volume mounted at DAGSTER_HOME may also back /tmp: skip anything on the same device
        home_dev = os.stat(home).st_dev if home else None
    except OSError:
        home_dev = None
    best, best_free = tempfile.gettempdir(), -1
    for c in cands:
        rc = os.path.realpath(c)
        if rc in ("/", "/proc", "/sys", "/dev") or rc.startswith(("/proc/", "/sys/", "/dev/", "/etc/")):
            continue
        if home and (rc == home or rc.startswith(home + os.sep)):
            continue
        if not (os.path.isdir(rc) and os.access(rc, os.W_OK)):
            continue
        if home_dev is not None and os.stat(rc).st_dev == home_dev:
            continue
        try:
            free = shutil.disk_usage(rc).free
        except OSError:
            continue
        if free > best_free:
            best, best_free = rc, free
    if log:
        log.info(f"work dir {best} ({best_free // 2**30 if best_free >= 0 else '?'} GiB free)")
    return best


def _field_env(name: str) -> str:
    return re.sub(r"[^A-Z0-9]", "_", name.upper())


class SkillRunComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a skill's script on a request (an upload, a URL, form fields, credentials) in a Dagster run; upload the result."""

    asset_name: str = Field(description="Asset each request materializes, e.g. airflow_migration.")
    skill_repo: Optional[str] = Field(default=None, description="GitHub repo holding the skill (or any scripts), owner/name, e.g. "
                                                                "eric-thomas-dagster/dagster-community-components-cli. Leave unset for a job that needs no "
                                                                "repo: commands from `packages` (a converter CLI, an analyzer) or a script shipped with the "
                                                                "code location.")
    skill_path: str = Field(default="", description="The skill's folder in that repo, e.g. skills/migrating-airflow-to-dagster ({skill} in commands).")
    skill_ref: str = Field(default="main", description="Branch, tag or commit to fetch on every run. A branch means every run uses the latest "
                                                       "published skill; the commit it resolved to is recorded on the run.")
    github_token_env_var: Optional[str] = Field(default=None, description="Env var with a GitHub token, for a private skill repo (and private repo URLs as input).",
                                                json_schema_extra={"ui:widget": "env_var"})
    packages: List[str] = Field(default_factory=list, description="Packages installed with uv into a fresh virtualenv for this run ({python} in commands). "
                                                                  "Empty: commands run on a bare virtualenv of python_version.")
    python_version: str = Field(default="3.12", description="Python for that virtualenv (uv downloads it if missing).")
    commands: List[List[str]] = Field(description="Commands run in order, as argument lists. Placeholders: {python} (the run's virtualenv), {repo} "
                                                  "(the fetched repo), {skill} (repo + skill_path), {input} (the downloaded input folder), {input_url} (the request's URL, if it gave one), {work} "
                                                  "(an empty folder for outputs), {run_id}. Each field arrives as env SKILL_FIELD_<NAME>, each secret as "
                                                  "SKILL_SECRET_<NAME>; the commit as SKILL_COMMIT.")
    env: Dict[str, str] = Field(default_factory=dict, description="Extra literal env vars for the commands (no secrets: use the form's secret fields "
                                                                  "or pass_env_vars).")
    pass_env_vars: List[str] = Field(default_factory=list, description="Names of the run's env vars to pass through to the commands (everything else "
                                                                       "of the run's environment is withheld from them).")
    timeout_seconds: int = Field(default=3600, description="Longest one command may run.")
    work_dir: Optional[str] = Field(default=None, description="Where the run's files go (virtualenv, caches, input, result). Unset: the "
                                                             "writable disk with the most room (env SKILL_RUN_WORK_DIR overrides).")
    status_file: Optional[str] = Field(default="{work}/status.json", description="JSON file the commands update with {phase, message, progress, log: [...]}: "
                                                                                 "new log lines and phase changes go to the run's log as they happen; progress "
                                                                                 "(0-100, or {done, total}) is logged as a `progress: ...` line the tool page draws as a bar.")
    report_file: Optional[str] = Field(default="{work}/report.json", description="JSON report the commands write; recorded as the 'report' metadata "
                                                                                 "entry the page shows. With {counts, rows: [{status, ...}]} the page draws a table.")
    result_file: Optional[str] = Field(default="{work}/result.zip", description="File to hand back. Uploaded to the Blob store; the page offers it as a download.")
    blob_token_env_var: str = Field(default="BLOB_READ_WRITE_TOKEN", description="Env var with the Vercel Blob store's read-write token (the same store "
                                                                                 "the page uploads to). Private store.",
                                    json_schema_extra={"ui:widget": "env_var"})
    blob_prefix: str = Field(default="tool", description="Folder in the Blob store: inputs under <prefix>/in/, results under <prefix>/out/<run_id>/.")
    delete_input: bool = Field(default=True, description="Delete the uploaded input from the Blob store as soon as it is downloaded.")
    retention_hours: int = Field(default=24, description="Results (and any inputs left behind) older than this are deleted from the Blob store at "
                                                         "the start of each run.")
    secret_key_env_var: str = Field(default="SKILL_RUN_SECRET_KEY", description="Env var with the key shared with the page, to decrypt the "
                                                                               "request's secrets. Same value on the page's host.",
                                    json_schema_extra={"ui:widget": "env_var"})
    max_input_mb: int = Field(default=200, description="Largest input downloaded.")
    fetch_url_input: bool = Field(default=True, description="Download a URL input into {input} before the commands run. False: the commands get the "
                                                            "URL itself as {input_url} (and env SKILL_INPUT_URL) and fetch it their own way, e.g. yt-dlp "
                                                            "for a video page, or an API client. Uploads are always downloaded.")
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")

    @field_validator("python_version", mode="before")
    @classmethod
    def _version_as_text(cls, v):
        # YAML (and dg's template pass) reads 3.12 as a number; 3.10 would become 3.1.
        return str(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v

    # --- helpers ---------------------------------------------------------------------------------------------------

    def _gh_headers(self) -> Dict[str, str]:
        h = {"Accept": "application/vnd.github+json", "User-Agent": "dagster-skill-run"}
        tok = os.environ.get(self.github_token_env_var or "") if self.github_token_env_var else None
        if tok:
            h["Authorization"] = f"Bearer {tok}"
        return h

    def _fetch_github(self, repo: str, ref: str, dest: Path, headers: Dict[str, str]) -> str:
        import requests
        r = requests.get(f"https://api.github.com/repos/{repo}/commits/{ref}", headers=headers, timeout=30)
        r.raise_for_status()
        sha = r.json()["sha"]
        r = requests.get(f"https://api.github.com/repos/{repo}/tarball/{sha}", headers=headers, timeout=300, stream=True)
        r.raise_for_status()
        buf = io.BytesIO()
        size = 0
        for chunk in r.iter_content(1 << 20):
            size += len(chunk)
            if size > self.max_input_mb * (1 << 20) * 5:
                raise dg.Failure(f"{repo} is larger than {self.max_input_mb * 5} MB")
            buf.write(chunk)
        buf.seek(0)
        dest.mkdir(parents=True, exist_ok=True)
        with tarfile.open(fileobj=buf, mode="r:gz") as tf:
            members = [m for m in tf.getmembers() if m.isfile() or m.isdir()]
            root = members[0].name.split("/")[0] if members else ""
            for m in members:
                rel = m.name[len(root) + 1:] if m.name.startswith(root + "/") else ""
                if not rel or rel.startswith("/") or ".." in Path(rel).parts:
                    continue
                target = dest / rel
                if m.isdir():
                    target.mkdir(parents=True, exist_ok=True)
                else:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with tf.extractfile(m) as src, open(target, "wb") as out:
                        shutil.copyfileobj(src, out)
        return sha

    def _blob(self):
        from vercel.blob import sync as blob
        token = os.environ.get(self.blob_token_env_var)
        if not token:
            raise dg.Failure(f"{self.blob_token_env_var} is not set: the Blob store's read-write token is needed for uploads and results.")
        os.environ.setdefault("BLOB_READ_WRITE_TOKEN", token)
        return blob

    def _download_input(self, spec: str, dest: Path, secrets: Dict[str, str], log) -> Dict[str, Any]:
        dest.mkdir(parents=True, exist_ok=True)
        spec = spec.strip()
        if not spec:
            return {"kind": "none"}
        m = re.match(r"^https://github\.com/([\w.-]+/[\w.-]+?)(?:\.git)?(?:/tree/([^?#]+))?/?$", spec)
        if m:
            headers = dict(self._gh_headers())
            tok = secrets.get("github_token") or secrets.get("GITHUB_TOKEN")
            if tok:
                headers["Authorization"] = f"Bearer {tok}"
            ref = m.group(2) or "HEAD"
            sha = self._fetch_github(m.group(1), ref, dest / m.group(1).split("/")[1], headers)
            log.info(f"fetched {m.group(1)} at {sha[:12]}")
            return {"kind": "github", "repo": m.group(1), "commit": sha}
        if spec.startswith(f"{self.blob_prefix}/in/") or ".blob.vercel-storage.com/" in spec:
            blob = self._blob()
            got = blob.get_blob(spec, access="private")
            body = got.body
            if len(body) > self.max_input_mb * (1 << 20):
                raise dg.Failure(f"input larger than {self.max_input_mb} MB")
            name = re.sub(r"[^\w.-]", "_", spec.rsplit("/", 1)[-1]) or "upload"
            (dest / name).write_bytes(body)
            log.info(f"downloaded the upload ({len(body)} bytes)")
            if self.delete_input:
                blob.delete_blob(spec)
                log.info("deleted the upload from the Blob store")
            return {"kind": "upload", "name": name, "bytes": len(body)}
        if spec.startswith(("http://", "https://")):
            import requests
            r = requests.get(spec, timeout=300, stream=True)
            r.raise_for_status()
            name = re.sub(r"[^\w.-]", "_", spec.split("?")[0].rstrip("/").rsplit("/", 1)[-1]) or "download"
            size = 0
            with open(dest / name, "wb") as out:
                for chunk in r.iter_content(1 << 20):
                    size += len(chunk)
                    if size > self.max_input_mb * (1 << 20):
                        raise dg.Failure(f"input larger than {self.max_input_mb} MB")
                    out.write(chunk)
            return {"kind": "url", "name": name, "bytes": size}
        raise dg.Failure(f"input is neither an upload nor an http(s) URL: {spec[:100]}")

    def _cleanup(self, log) -> None:
        try:
            blob = self._blob()
            cutoff = time.time() - self.retention_hours * 3600
            old = []
            for b in blob.query_blobs(prefix=f"{self.blob_prefix}/"):
                up = getattr(b, "uploaded_at", None)
                ts = up.timestamp() if hasattr(up, "timestamp") else None
                if ts is not None and ts < cutoff:
                    old.append(b.url)
            if old:
                blob.delete_blob(old)
                log.info(f"deleted {len(old)} expired file(s) from the Blob store")
        except Exception as e:  # noqa: BLE001  cleanup never fails a request
            log.warning(f"Blob cleanup skipped: {e}")

    def _expand(self, s: str, values: Dict[str, str]) -> str:
        return PLACEHOLDER.sub(lambda m: values[m.group(1)], s)

    def _run(self, cmd: List[str], env: Dict[str, str], cwd: Path, status: Optional[Path], log) -> int:
        log.info("$ " + " ".join(cmd)[:500])
        proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
        tail: List[str] = []

        def pump():
            for line in proc.stdout:
                tail.append(line.rstrip())
                del tail[:-200]

        t = threading.Thread(target=pump, daemon=True)
        t.start()
        seen, phase, start, seen_progress = 0, None, time.time(), {}
        while proc.poll() is None:
            if time.time() - start > self.timeout_seconds:
                proc.kill()
                raise dg.Failure(f"command timed out after {self.timeout_seconds}s: {cmd[:3]}")
            seen, phase = self._relay(status, seen, phase, log, seen_progress)
            time.sleep(2)
        t.join(timeout=5)
        self._relay(status, seen, phase, log, seen_progress)
        if proc.returncode != 0:
            log.warning("last output:\n" + "\n".join(tail[-40:]))
        return proc.returncode

    def _relay(self, status: Optional[Path], seen: int, phase, log, seen_progress: Dict[str, Any]):
        if not status or not status.exists():
            return seen, phase
        try:
            st = json.loads(status.read_text())
        except (OSError, ValueError):
            return seen, phase
        lines = st.get("log") or []
        if len(lines) < seen:
            seen = 0
        for line in lines[seen:]:
            log.debug(line)
        if st.get("phase") != phase or seen == 0 and st.get("message"):
            log.info(f"[{st.get('phase')}] {st.get('message', '')}")
        prog = self._progress_line(st.get("progress"))
        if prog and prog != seen_progress.get("last"):
            seen_progress["last"] = prog
            log.info(prog)
        return len(lines), st.get("phase")

    @staticmethod
    def _progress_line(p) -> Optional[str]:
        """status.json `progress`: a number 0-100, or {done, total}. Logged as `progress: N%` / `progress: done/total`,
        the line the static_site tool page (or anything reading the run's log) turns into a progress bar."""
        if isinstance(p, (int, float)) and not isinstance(p, bool):
            return f"progress: {max(0, min(100, round(p)))}%"
        if isinstance(p, dict) and isinstance(p.get("done"), int) and isinstance(p.get("total"), int) and p["total"] > 0:
            return f"progress: {p['done']}/{p['total']}"
        return None

    # --- the asset -------------------------------------------------------------------------------------------------

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        comp = self
        if not self.skill_repo and any("{repo}" in c or "{skill}" in c for cmd in self.commands for c in cmd):
            raise ValueError("commands use {repo} or {skill}, but skill_repo is not set")

        @dg.asset(name=self.asset_name, group_name=self.group_name, owners=self.owners, kinds={"python"},
                  description=self.description or (f"Runs {self.skill_repo}/{self.skill_path or ''} on one request; result in the Blob store."
                                                   if self.skill_repo else "Runs its commands on one request; result in the Blob store."))
        def _skill_run(context: dg.AssetExecutionContext, config: SkillRunConfig) -> dg.MaterializeResult:
            log = context.log
            comp._cleanup(log)
            fields = json.loads(config.fields or "{}")
            if not isinstance(fields, dict):
                raise dg.Failure("fields must be a JSON object")
            key = os.environ.get(comp.secret_key_env_var, "")
            if config.secrets and not key:
                raise dg.Failure(f"the request carries secrets but {comp.secret_key_env_var} is not set")
            secrets = decrypt_secrets(config.secrets, key) if config.secrets else {}
            root = Path(tempfile.mkdtemp(prefix="skill_run_", dir=comp.work_dir or pick_work_dir(log)))
            # Caches, the downloaded Python and temp files live under root too, so they never fill a small /tmp or HOME.
            disk_env = {"UV_CACHE_DIR": str(root / "cache" / "uv"), "UV_PYTHON_INSTALL_DIR": str(root / "python"),
                        "TMPDIR": str(root / "tmp"), "XDG_CACHE_HOME": str(root / "cache"), "PIP_CACHE_DIR": str(root / "cache" / "pip")}
            (root / "tmp").mkdir()
            try:
                repo, inp, work = root / "repo", root / "input", root / "work"
                work.mkdir()
                t0 = time.time()
                sha = ""
                if comp.skill_repo:
                    sha = comp._fetch_github(comp.skill_repo, comp.skill_ref, repo, comp._gh_headers())
                    log.info(f"skill {comp.skill_repo}@{comp.skill_ref} -> {sha[:12]}")
                else:
                    repo.mkdir()
                spec = (config.input or "").strip()
                url = spec if spec.startswith(("http://", "https://")) else ""
                if url and not comp.fetch_url_input:
                    inp.mkdir(parents=True, exist_ok=True)
                    got = {"kind": "url_passed", "url": url}
                else:
                    got = comp._download_input(config.input, inp, secrets, log)
                venv = root / "venv"
                uv = shutil.which("uv") or "uv"
                # The run's own virtualenv, not the code location's: a code-location image may forbid Python downloads
                # (UV_PYTHON_DOWNLOADS=0) or point uv at its own project env, which must not apply here.
                uv_env = {k: v for k, v in os.environ.items() if k not in ("UV_PROJECT_ENVIRONMENT", "VIRTUAL_ENV", "UV_PYTHON")}
                uv_env["UV_PYTHON_DOWNLOADS"] = "automatic"
                uv_env.update(disk_env)
                r = subprocess.run([uv, "venv", "-q", "-p", comp.python_version, str(venv)], capture_output=True, text=True, env=uv_env)
                if r.returncode != 0:
                    raise dg.Failure(f"creating the run's Python {comp.python_version} virtualenv failed:\n" + (r.stderr or r.stdout)[-2000:])
                py = str(venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python"))
                if comp.packages:
                    log.info(f"installing {len(comp.packages)} package(s) into the run's virtualenv")
                    r = subprocess.run([uv, "pip", "install", "-q", "--python", py, *comp.packages], capture_output=True, text=True, env=uv_env)
                    if r.returncode != 0:
                        raise dg.Failure("installing packages failed:\n" + (r.stderr or r.stdout)[-2000:])
                values = {"python": py, "repo": str(repo), "skill": str(repo / comp.skill_path) if comp.skill_path else str(repo),
                          "input": str(inp), "input_url": url, "work": str(work), "run_id": context.run.run_id}
                env = {k: os.environ[k] for k in KEEP_ENV if k in os.environ}
                env.update(disk_env)
                env.update({k: os.environ[k] for k in comp.pass_env_vars if k in os.environ})
                env.update({k: comp._expand(v, values) for k, v in comp.env.items()})
                env.update({f"SKILL_FIELD_{_field_env(k)}": str(v) for k, v in fields.items()})
                env.update({f"SKILL_SECRET_{_field_env(k)}": v for k, v in secrets.items()})
                env.update(SKILL_INPUT_URL=url, SKILL_COMMIT=sha, SKILL_REPO=comp.skill_repo or "", VIRTUAL_ENV=str(venv),
                           PATH=str(Path(py).parent) + os.pathsep + env.get("PATH", ""))
                status = Path(comp._expand(comp.status_file, values)) if comp.status_file else None
                codes = []
                for cmd in comp.commands:
                    code = comp._run([comp._expand(c, values) for c in cmd], env, work, status, log)
                    codes.append(code)
                    if code != 0:
                        break
                report = None
                if comp.report_file:
                    rp = Path(comp._expand(comp.report_file, values))
                    if rp.exists():
                        report = json.loads(rp.read_text())
                meta: Dict[str, Any] = {"input": dg.MetadataValue.json(got), "requested_by": config.requested_by or "",
                                        "seconds": round(time.time() - t0, 1), "exit_codes": dg.MetadataValue.json(codes)}
                if comp.skill_repo:
                    meta.update(skill_commit=sha, skill=f"{comp.skill_repo}/{comp.skill_path}".rstrip("/"))
                if report is not None:
                    meta["report"] = dg.MetadataValue.json(report)
                    if isinstance(report.get("counts"), dict):
                        meta.update({f"count_{k}": v for k, v in report["counts"].items() if isinstance(v, (int, float))})
                if comp.result_file:
                    res = Path(comp._expand(comp.result_file, values))
                    if res.exists():
                        blob = comp._blob()
                        pathname = f"{comp.blob_prefix}/out/{context.run.run_id}/{res.name}"
                        blob.put_blob(pathname, res.read_bytes(), access="private", allow_overwrite=True)
                        meta.update(result_pathname=pathname, result_bytes=res.stat().st_size)
                        log.info(f"result uploaded ({res.stat().st_size} bytes)")
                if any(codes) and "result_pathname" not in meta:
                    raise dg.Failure(f"a command failed (exit codes {codes}) and there is no result", metadata=meta)
                return dg.MaterializeResult(metadata=meta)
            finally:
                shutil.rmtree(root, ignore_errors=True)

        return dg.Definitions(assets=[_skill_run])
