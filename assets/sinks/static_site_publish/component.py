"""StaticSitePublishComponent -- publish a folder of static files (a dashboard, a report site) to where people can
open it: an S3 static website (optionally invalidating CloudFront), a GCS bucket, Azure Storage's $web container,
GitHub Pages, Netlify, Vercel, or a local/mounted folder.

Upstream is usually html_dashboard (its value is {output_dir, files}); any asset whose value is a folder path, or
`source_dir`, works too. `only_changed` uploads just the files the upstream wrote this run (e.g. index.html, today's
archive page, data.json) instead of the whole folder; Netlify always deploys the whole folder (a deploy replaces the
site; the same for Vercel). Credentials come from env vars or each cloud SDK's default chain, never from YAML.
"""
import base64
import io
import mimetypes
import os
import shutil
import zipfile
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from pydantic import Field, model_validator


def _http(method: str, url: str, **kwargs):
    """The one HTTP call -- tests monkeypatch this."""
    import requests
    return requests.request(method, url, timeout=kwargs.pop("timeout", 60), **kwargs)


def content_type(path: str) -> str:
    if path.endswith(".html"):
        return "text/html; charset=utf-8"
    if path.endswith(".json"):
        return "application/json"
    return mimetypes.guess_type(path)[0] or "application/octet-stream"


def resolve_source(upstream: Any, source_dir: Optional[str], only_changed: bool) -> Tuple[str, List[str]]:
    """(folder, relative file paths to publish)."""
    folder, listed = source_dir, None
    if isinstance(upstream, dict):
        folder = folder or upstream.get("output_dir") or upstream.get("path")
        listed = upstream.get("files")
    elif isinstance(upstream, str):
        folder = folder or upstream
    elif upstream is not None and folder is None:
        raise ValueError(f"upstream must be a dict with output_dir (html_dashboard) or a folder path, got {type(upstream).__name__}")
    if not folder or not os.path.isdir(folder):
        raise ValueError(f"source folder not found: {folder!r}")
    if only_changed and listed:
        files = [f.replace("\\", "/") for f in listed]
    else:
        files = sorted(os.path.relpath(os.path.join(root, n), folder).replace("\\", "/")
                       for root, _, names in os.walk(folder) for n in names)
    missing = [f for f in files if not os.path.isfile(os.path.join(folder, f))]
    if missing:
        raise ValueError(f"files listed by upstream are missing from {folder}: {missing}")
    return folder, files


class StaticSitePublishComponent(dg.Component, dg.Model, dg.Resolvable):
    """Publish a folder of static files (e.g. html_dashboard's output) to S3, GCS, Azure $web, GitHub Pages, Netlify or a folder."""

    asset_name: str = Field(description="Name of the asset this component creates (one row per published file).")
    target: Literal["s3", "gcs", "azure_blob", "github_pages", "netlify", "vercel", "local"] = Field(
        description="Where to publish: s3, gcs, azure_blob, github_pages, netlify, vercel, or local (copy to dest_dir).")
    upstream_asset_key: Optional[str] = Field(default=None, description="Asset whose value is html_dashboard's {output_dir, files} or a folder path.")
    source_dir: Optional[str] = Field(default=None, description="Folder to publish when there is no upstream asset (or to override it).")
    only_changed: bool = Field(default=True, description="Publish only the files the upstream wrote this run (ignored by netlify and vercel, which deploy the whole folder).")
    prefix: str = Field(default="", description="Path inside the bucket / container / repo / folder, e.g. dashboards/stocks.")
    public_url: Optional[str] = Field(default=None, description="Where people open the page, shown in metadata (e.g. https://stocks.example.com/).")
    cache_control: Optional[str] = Field(default="max-age=300", description="Cache-Control for uploaded objects (s3, gcs, azure_blob).")
    dry_run: bool = Field(default=False, description="List what would be published without uploading anything.")
    # s3
    bucket: Optional[str] = Field(default=None, description="s3 / gcs: bucket name.")
    region: Optional[str] = Field(default=None, description="s3: AWS region (default: the SDK's).")
    cloudfront_distribution_id: Optional[str] = Field(default=None, description="s3: CloudFront distribution to invalidate after upload.")
    # azure
    container: str = Field(default="$web", description="azure_blob: container ($web serves the static website).")
    connection_string_env_var: str = Field(default="AZURE_STORAGE_CONNECTION_STRING", description="azure_blob: env var with the storage connection string.", json_schema_extra={"ui:widget": "env_var"})
    # github pages
    repo: Optional[str] = Field(default=None, description="github_pages: owner/name of the repository.")
    branch: str = Field(default="gh-pages", description="github_pages: branch Pages serves from.")
    github_token_env_var: str = Field(default="GITHUB_TOKEN", description="github_pages: env var with a token that can write contents.", json_schema_extra={"ui:widget": "env_var"})
    commit_message: str = Field(default="Update dashboard", description="github_pages: commit message.")
    create_repo: bool = Field(default=True, description="github_pages: create the repository (public, empty) when it doesn't exist yet; the token then needs permission to create repositories.")
    # netlify
    site_id: Optional[str] = Field(default=None, description="netlify: site ID (or name.netlify.app).")
    netlify_token_env_var: str = Field(default="NETLIFY_AUTH_TOKEN", description="netlify: env var with a personal access token.", json_schema_extra={"ui:widget": "env_var"})
    # vercel
    vercel_project: Optional[str] = Field(default=None, description="vercel: project name (created on first deploy if it doesn't exist).")
    vercel_team_id: Optional[str] = Field(default=None, description="vercel: team ID, when the project belongs to a team.")
    vercel_token_env_var: str = Field(default="VERCEL_TOKEN", description="vercel: env var with an access token.", json_schema_extra={"ui:widget": "env_var"})
    vercel_production: bool = Field(default=True, description="vercel: deploy to production (the project's domain); false makes a preview deployment.")
    vercel_env: Optional[Dict[str, str]] = Field(
        default=None,
        description="vercel: env vars to set on the project before deploying, as {NAME_ON_VERCEL: ENV_VAR_HERE}; each value is read "
                    "from this run's environment and stored encrypted for production and preview. Use it for a function's secrets, "
                    "e.g. a chat site's {DAGSTER_API_TOKEN: DAGSTER_CHAT_API_TOKEN}. Values never appear in YAML or the site files.")
    vercel_protection: Optional[Literal["all", "previews"]] = Field(
        default=None,
        description="vercel: require Vercel login (your team) to open the site: 'all' deployments including production "
                    "(needs a plan that allows it) or 'previews' only. Unset leaves the project's setting alone.")
    # local
    dest_dir: Optional[str] = Field(default=None, description="local: folder to copy into (e.g. a web server's docroot or a mounted share).")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="after")
    def _check(self):
        if not (self.upstream_asset_key or self.source_dir):
            raise ValueError("set upstream_asset_key or source_dir")
        need = {"s3": "bucket", "gcs": "bucket", "github_pages": "repo", "netlify": "site_id", "vercel": "vercel_project", "local": "dest_dir"}.get(self.target)
        if need and not getattr(self, need):
            raise ValueError(f"target {self.target} needs {need}")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Static Site Publish", editable=True)

    def _key(self, rel: str) -> str:
        return "/".join(p for p in (self.prefix.strip("/"), rel) if p)

    def _env(self, name: str) -> str:
        value = os.environ.get(name)
        if not value:
            raise RuntimeError(f"target {self.target} needs env var {name}")
        return value

    # -- targets ---------------------------------------------------------------------------------------------
    def _s3(self, folder: str, files: List[str]) -> Dict[str, Any]:
        import boto3
        s3 = boto3.client("s3", region_name=self.region) if self.region else boto3.client("s3")
        for rel in files:
            extra = {"ContentType": content_type(rel)}
            if self.cache_control:
                extra["CacheControl"] = self.cache_control
            with open(os.path.join(folder, rel), "rb") as f:
                s3.put_object(Bucket=self.bucket, Key=self._key(rel), Body=f.read(), **extra)
        info: Dict[str, Any] = {}
        if self.cloudfront_distribution_id:
            import time
            cf = boto3.client("cloudfront")
            paths = ["/" + self._key(rel) for rel in files]
            r = cf.create_invalidation(DistributionId=self.cloudfront_distribution_id, InvalidationBatch={
                "Paths": {"Quantity": len(paths), "Items": paths}, "CallerReference": str(time.time())})
            info["invalidation_id"] = r.get("Invalidation", {}).get("Id")
        return info

    def _gcs(self, folder: str, files: List[str]) -> Dict[str, Any]:
        from google.cloud import storage
        bucket = storage.Client().bucket(self.bucket)
        for rel in files:
            blob = bucket.blob(self._key(rel))
            if self.cache_control:
                blob.cache_control = self.cache_control
            blob.upload_from_filename(os.path.join(folder, rel), content_type=content_type(rel))
        return {}

    def _azure(self, folder: str, files: List[str]) -> Dict[str, Any]:
        from azure.storage.blob import BlobServiceClient, ContentSettings
        client = BlobServiceClient.from_connection_string(self._env(self.connection_string_env_var)).get_container_client(self.container)
        for rel in files:
            with open(os.path.join(folder, rel), "rb") as f:
                client.upload_blob(self._key(rel), f.read(), overwrite=True, content_settings=ContentSettings(
                    content_type=content_type(rel), cache_control=self.cache_control))
        return {}

    def _github(self, folder: str, files: List[str]) -> Dict[str, Any]:
        """All files in ONE commit via the Git Data API (one tree, one commit, one Pages build), so a site with
        thousands of pages publishes in seconds instead of one commit per file."""
        headers = {"Authorization": f"Bearer {self._env(self.github_token_env_var)}", "Accept": "application/vnd.github+json",
                   "X-GitHub-Api-Version": "2022-11-28"}
        api = f"https://api.github.com/repos/{self.repo}"
        self._github_repo_ready(headers)

        def ok(r, what):
            if r.status_code not in (200, 201):
                raise RuntimeError(f"GitHub {what} failed: HTTP {r.status_code} {r.text[:300]}")
            return r.json()

        ref = _http("GET", f"{api}/git/ref/heads/{self.branch}", headers=headers)
        if ref.status_code != 200:
            # The Git Data API refuses an empty repository: start the branch with .nojekyll (serve files as-is).
            r = _http("PUT", f"{api}/contents/.nojekyll", headers=headers,
                      json={"message": "Start Pages branch", "branch": self.branch, "content": ""})
            ok(r, "creating the branch")
            ref = _http("GET", f"{api}/git/ref/heads/{self.branch}", headers=headers)
        parent = ok(ref, "reading the branch")["object"]["sha"]
        tree = ok(_http("GET", f"{api}/git/commits/{parent}", headers=headers), "reading the last commit")["tree"]["sha"]

        entries = []
        for rel in files:
            with open(os.path.join(folder, rel), "rb") as f:
                data = f.read()
            entry = {"path": self._key(rel), "mode": "100644", "type": "blob"}
            try:
                entry["content"] = data.decode("utf-8")
            except UnicodeDecodeError:
                blob = ok(_http("POST", f"{api}/git/blobs", headers=headers,
                                json={"content": base64.b64encode(data).decode("ascii"), "encoding": "base64"}), f"uploading {rel}")
                entry["sha"] = blob["sha"]
            entries.append(entry)
        for i in range(0, len(entries), 400):  # keep each request a few MB
            tree = ok(_http("POST", f"{api}/git/trees", headers=headers,
                            json={"base_tree": tree, "tree": entries[i:i + 400]}), "building the tree")["sha"]
        commit = ok(_http("POST", f"{api}/git/commits", headers=headers,
                          json={"message": self.commit_message, "tree": tree, "parents": [parent]}), "committing")["sha"]
        ok(_http("PATCH", f"{api}/git/refs/heads/{self.branch}", headers=headers, json={"sha": commit}), "moving the branch")
        return {"commits": [commit], "pages": self._github_pages_ready(headers)}

    def _github_repo_ready(self, headers: Dict[str, str]) -> None:
        """Create the repository when it's missing (create_repo). Empty, so the first upload starts `branch`."""
        if _http("GET", f"https://api.github.com/repos/{self.repo}", headers=headers).status_code != 404:
            return
        if not self.create_repo:
            raise RuntimeError(f"GitHub repository {self.repo} doesn't exist (create it, or set create_repo: true)")
        owner, name = self.repo.split("/", 1)
        me = _http("GET", "https://api.github.com/user", headers=headers)
        login = me.json().get("login", "") if me.status_code == 200 else ""
        url = "https://api.github.com/user/repos" if owner.lower() == login.lower() else f"https://api.github.com/orgs/{owner}/repos"
        r = _http("POST", url, headers=headers, json={"name": name, "private": False, "auto_init": False,
                                                      "description": f"Published by Dagster ({self.asset_name})"})
        if r.status_code not in (201, 422):  # 422: created meanwhile
            raise RuntimeError(f"Creating GitHub repository {self.repo} failed: HTTP {r.status_code} {r.text[:300]}")

    def _github_pages_ready(self, headers: Dict[str, str]) -> str:
        """Make sure Pages serves the branch, then ask for one build of the final state (a new repo's first
        automatic build can end 'errored'). Best effort: a token without Pages permission still publishes the files."""
        api = f"https://api.github.com/repos/{self.repo}/pages"
        status = "enabled"
        if _http("GET", api, headers=headers).status_code == 404:
            r = _http("POST", api, headers=headers, json={"source": {"branch": self.branch, "path": "/"}})
            if r.status_code not in (201, 409):
                return f"files published; enabling Pages failed (HTTP {r.status_code}) - turn it on in the repo's Settings > Pages"
            status = "enabled now"
        r = _http("POST", api + "/builds", headers=headers)
        return f"{status}; build requested" if r.status_code in (200, 201) else f"{status}; build request HTTP {r.status_code}"

    def _netlify(self, folder: str, files: List[str]) -> Dict[str, Any]:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for rel in files:
                z.write(os.path.join(folder, rel), rel)
        r = _http("POST", f"https://api.netlify.com/api/v1/sites/{self.site_id}/deploys", data=buf.getvalue(),
                  headers={"Authorization": f"Bearer {self._env(self.netlify_token_env_var)}", "Content-Type": "application/zip"})
        if r.status_code not in (200, 201):
            raise RuntimeError(f"Netlify deploy failed: HTTP {r.status_code} {r.text[:300]}")
        d = r.json()
        return {"deploy_id": d.get("id"), "url": d.get("ssl_url") or d.get("url"), "deploy_url": d.get("deploy_ssl_url")}

    def _vercel_project_setup(self, headers: Dict[str, str], params: Optional[Dict[str, str]]) -> Dict[str, Any]:
        """Create the project if needed, then set env vars and protection, so the deployment that follows uses them."""
        api = "https://api.vercel.com"
        name = self.vercel_project
        if _http("GET", f"{api}/v9/projects/{name}", params=params, headers=headers).status_code == 404:
            r = _http("POST", f"{api}/v11/projects", params=params, headers=headers, json={"name": name, "framework": None})
            if r.status_code not in (200, 201, 409):
                raise RuntimeError(f"Vercel project create failed: HTTP {r.status_code} {r.text[:300]}")
        out: Dict[str, Any] = {}
        if self.vercel_env:
            q = dict(params or {}, upsert="true")
            for key, src in self.vercel_env.items():
                r = _http("POST", f"{api}/v10/projects/{name}/env", params=q, headers=headers,
                          json={"key": key, "value": self._env(src), "type": "encrypted", "target": ["production", "preview"]})
                if r.status_code not in (200, 201):
                    raise RuntimeError(f"Vercel env {key} failed: HTTP {r.status_code} {r.text[:300]}")
            out["env_set"] = sorted(self.vercel_env)
        if self.vercel_protection:
            kind = "all" if self.vercel_protection == "all" else "preview"
            r = _http("PATCH", f"{api}/v9/projects/{name}", params=params, headers=headers, json={"ssoProtection": {"deploymentType": kind}})
            out["protection"] = kind if r.status_code == 200 else f"not set (HTTP {r.status_code}: {r.text[:160]})"
        return out

    def _vercel(self, folder: str, files: List[str]) -> Dict[str, Any]:
        payload_files = []
        for rel in files:
            with open(os.path.join(folder, rel), "rb") as f:
                payload_files.append({"file": rel, "data": base64.b64encode(f.read()).decode("ascii"), "encoding": "base64"})
        body = {"name": self.vercel_project, "project": self.vercel_project, "files": payload_files,
                "projectSettings": {"framework": None}}
        if self.vercel_production:
            body["target"] = "production"
        params = {"teamId": self.vercel_team_id} if self.vercel_team_id else None
        headers = {"Authorization": f"Bearer {self._env(self.vercel_token_env_var)}"}
        setup = self._vercel_project_setup(headers, params) if (self.vercel_env or self.vercel_protection) else {}
        r = _http("POST", "https://api.vercel.com/v13/deployments", params=params, json=body, headers=headers)
        if r.status_code not in (200, 201):
            raise RuntimeError(f"Vercel deploy failed: HTTP {r.status_code} {r.text[:300]}")
        d = r.json()
        url = d.get("url")
        return {"deploy_id": d.get("id"), "url": (f"https://{url}" if url and not url.startswith("http") else url),
                "production_url": f"https://{self.vercel_project}.vercel.app" if self.vercel_production else None, **setup}

    def _local(self, folder: str, files: List[str]) -> Dict[str, Any]:
        for rel in files:
            dest = os.path.join(self.dest_dir, *self._key(rel).split("/"))
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            shutil.copy2(os.path.join(folder, rel), dest)
        return {}

    def publish(self, upstream: Any = None) -> Dict[str, Any]:
        """Publish and return {target, files, url, ...}. Usable without Dagster."""
        folder, files = resolve_source(upstream, self.source_dir, self.only_changed and self.target not in ("netlify", "vercel"))
        if not files:
            raise ValueError(f"nothing to publish in {folder}")
        functions = [f for f in files if f.replace("\\", "/").startswith("api/") and f.endswith(".js")]
        if functions and self.target != "vercel":
            raise ValueError(f"{functions} are serverless functions (e.g. a static_site chat page's api/ask.js) that {self.target} "
                             "can't run; publish this site with target: vercel")
        info: Dict[str, Any] = {}
        if not self.dry_run:
            info = {"s3": self._s3, "gcs": self._gcs, "azure_blob": self._azure, "github_pages": self._github,
                    "netlify": self._netlify, "vercel": self._vercel, "local": self._local}[self.target](folder, files)
        return {"target": self.target, "source_dir": folder, "files": [self._key(f) for f in files], "dry_run": self.dry_run,
                "url": self.public_url or info.get("url"), **{k: v for k, v in info.items() if k != "url"}}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        ins = {"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))} if self.upstream_asset_key else {}

        @dg.asset(name=self.asset_name, ins=ins, group_name=self.group_name, kinds={self.target.replace("_", "")},
                  description=self.description or f"Static files published to {self.target}.")
        def _publish(context: dg.AssetExecutionContext, **kwargs):
            import pandas as pd
            result = component.publish(kwargs.get("upstream"))
            meta = {"target": result["target"], "files": dg.MetadataValue.json(result["files"]), "dry_run": result["dry_run"]}
            if result.get("url"):
                meta["url"] = dg.MetadataValue.url(result["url"])
            for k in ("deploy_id", "invalidation_id"):
                if result.get(k):
                    meta[k] = result[k]
            context.add_output_metadata(meta)
            if result["dry_run"]:
                context.log.info(f"dry_run: would publish {result['files']} to {result['target']}")
            return pd.DataFrame([{"file": f, "target": result["target"], "published": not result["dry_run"],
                                  "url": result.get("url")} for f in result["files"]])

        return dg.Definitions(assets=[_publish])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
