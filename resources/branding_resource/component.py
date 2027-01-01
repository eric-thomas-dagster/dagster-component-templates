"""Branding: colors, logo, font and templates, set up once and shared by everything the project sends or shows.

With `git_url` the branding follows a repository: `dagster dev` and `dg utils refresh-defs-state` (run it when you deploy) fetch
the newest settings and files. When the repository can't be reached, the last copy that was fetched is used, and before there is
one, the settings and files in the project itself."""
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Dict, List, Optional

import dagster as dg
import yaml
from pydantic import Field, PrivateAttr, field_validator

try:
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.utils.defs_state import DefsStateConfig, DefsStateConfigArgs
    from dagster.components.utils.project_paths import get_local_state_dir
except ImportError:  # an older Dagster: the copy in the project is the one that counts
    StateBackedComponent, get_local_state_dir = dg.Component, None

_log = logging.getLogger(__name__)


class BrandingResource(dg.ConfigurableResource):
    """What the branding says, for your own assets too: context.resources.branding.accent_color."""

    company_name: Optional[str] = None
    accent_color: Optional[str] = None
    chart_colors: Optional[List[str]] = None
    logo_path: Optional[str] = None
    logo_url: Optional[str] = None
    font_family: Optional[str] = None
    font_files: Optional[List[str]] = None
    footer: Optional[str] = None
    pptx_template_path: Optional[str] = None
    pptx_templates: Optional[Dict[str, str]] = None
    pictures: Optional[Dict[str, str]] = None
    docx_template_path: Optional[str] = None
    docx_templates: Optional[Dict[str, str]] = None
    xlsx_templates: Optional[Dict[str, str]] = None
    letterhead_path: Optional[str] = None
    letterhead_top: Optional[float] = None
    letterhead_bottom: Optional[float] = None


_FILE, _LIST, _NAMED = "file", "list", "named"
_FILES = {"logo_path": _FILE, "pptx_template_path": _FILE, "docx_template_path": _FILE, "letterhead_path": _FILE, "font_files": _LIST,
          "pptx_templates": _NAMED, "pictures": _NAMED, "docx_templates": _NAMED, "xlsx_templates": _NAMED}


def _git(*args, token=None, timeout=120):
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    if token:  # in the environment, where a list of running programs doesn't show it
        import base64

        login = base64.b64encode(f"x-access-token:{token}".encode()).decode()
        env.update(GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="http.extraHeader", GIT_CONFIG_VALUE_0=f"Authorization: Basic {login}")
    done = subprocess.run(["git", *args], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout, env=env)
    if done.returncode:
        raise ValueError(re.sub(r"//[^/@\s]+@", "//", done.stderr.strip())[-300:] or "git didn't work")
    return done.stdout.strip()


def _plain(path, root):
    """An ordinary file inside `root`, not a link to somewhere else."""
    return path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(root.resolve())


class BrandingResourceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Your colors, logo, font and templates, set once and shared by every email, page, report, chart and slide deck in the project.
    A step uses it through branding_key, and its own settings go first."""

    resource_key: str = Field(default="branding", description="Name other steps use for this branding.")
    company_name: Optional[str] = Field(default=None, description="Your company's name.")
    accent_color: Optional[str] = Field(default=None, description="Your main color, such as #4136d1: links and lines in emails and pages, the first color in charts, title slides.")
    chart_colors: Optional[List[str]] = Field(default=None, description="More colors for charts, in order, such as ['#4136d1', '#f2a600']. Left empty, they are picked to go with the main color.")
    logo_path: Optional[str] = Field(default=None, description="Your logo as a PNG or JPG file, such as branding/logo.png in the project's defs folder. Files, pages and emails carry it with them.")
    logo_url: Optional[str] = Field(default=None, description="Web address of the logo, for pages and emails that should load it from there instead.")
    font_family: Optional[str] = Field(default=None, description="Font for pages and files, such as 'Georgia, serif'. Use one your readers have.")
    font_files: Optional[List[str]] = Field(default=None, description="The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so charts and PDF files look right wherever the project runs. Word, Excel and PowerPoint only name the font.")
    footer: Optional[str] = Field(default=None, description="Small line at the bottom of emails, pages and reports.")
    pptx_template_path: Optional[str] = Field(default=None, description="Your PowerPoint template (.pptx or .potx). Its own slides can be picked and filled in.")
    pptx_templates: Optional[Dict[str, str]] = Field(default=None, description="More PowerPoint templates by name, {name: path}.")
    pictures: Optional[Dict[str, str]] = Field(default=None, description="Pictures for slides by name, {name: path}, such as {workshop: branding/workshop.jpg}.")
    docx_template_path: Optional[str] = Field(default=None, description="Your Word template (.docx or .dotx). Write {{title}}, {{content}} or your own {{names}} in it to say where things go.")
    docx_templates: Optional[Dict[str, str]] = Field(default=None, description="More Word templates by name, {name: path}.")
    xlsx_templates: Optional[Dict[str, str]] = Field(default=None, description="Excel workbooks to fill in, by name, {name: path}.")
    letterhead_path: Optional[str] = Field(default=None, description="Your letterhead for PDF reports: a PNG, a JPG or a PDF.")
    letterhead_top: Optional[float] = Field(default=None, description="Inches kept free at the top of the letterhead (1.6 when empty).")
    letterhead_bottom: Optional[float] = Field(default=None, description="Inches kept free at the bottom of the letterhead (1.0 when empty).")
    git_url: Optional[str] = Field(default=None, description="A Git repository this branding follows, such as https://github.com/acme/brand.git. Its newest settings and files are fetched when the project loads on your computer and when it is deployed. If it can't be reached, the last copy is used.")
    git_branch: Optional[str] = Field(default=None, description="The repository's branch. Its main one when empty.")
    git_folder: Optional[str] = Field(default=None, description="The folder in the repository that has the branding. Found by itself when empty.")
    git_token_env_var: Optional[str] = Field(default=None, description="Environment variable with a token that may read the repository, for a private one. Your computer's own Git sign-in is used when empty.")

    _here: Optional[Path] = PrivateAttr(default=None)

    @field_validator("accent_color", "chart_colors")
    @classmethod
    def _colors(cls, value):
        for color in [value] if isinstance(value, str) else value or []:
            if not re.fullmatch(r"#[0-9a-fA-F]{6}", color):  # a typo shows when the project loads, not in an email
                raise ValueError(f"{color!r} isn't a color; write it as # and six digits, such as #4136d1")
        return value

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""

    @classmethod
    def load(cls, attributes, context):
        loading = super() if attributes is not None and getattr(attributes, "git_url", None) else super(StateBackedComponent, cls)
        component = loading.load(attributes, context)  # one that follows no repository has nothing to fetch
        component._here = Path(context.path)
        return component

    @property
    def defs_state_config(self):
        # The steps that use this branding look for its newest copy under this name.
        return DefsStateConfig.from_args(DefsStateConfigArgs.local_filesystem(), default_key=f"Branding_{self.resource_key}")

    def _own(self):
        return {k: v for k in BrandingResource.model_fields if (v := getattr(self, k, None)) is not None}

    def _own_file(self, path):
        full = Path(os.path.expanduser(path))
        if full.is_absolute() or not self._here:
            return full if full.is_file() else None
        return next((p / full for p in (self._here, *self._here.parents) if (p / full).is_file()), None)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self._here = Path(context.path)
        if self.git_url and get_local_state_dir:
            return super().build_defs(context)
        return dg.Definitions(resources={self.resource_key: BrandingResource(**self._own())})

    def build_defs_from_state(self, context, state_path):
        values = self._own()
        if state_path is not None:
            at = Path(state_path).parent / "copies" / Path(state_path).read_text(encoding="utf-8").strip() / "defs" / "branding"
            if (at / "defs.yaml").is_file():
                values = {k: v for k, v in yaml.safe_load((at / "defs.yaml").read_text(encoding="utf-8"))["attributes"].items() if k in BrandingResource.model_fields}
        return dg.Definitions(resources={self.resource_key: BrandingResource(**values)})

    def write_state_to_path(self, state_path: Path) -> None:
        """Writes the name of the copy to use. Copies stay next to it, so a repository that is away costs nobody their logo."""
        state_path = Path(state_path)
        if not self.git_url:
            state_path.write_text("", encoding="utf-8")
            return
        copies = state_path.parent / "copies"
        try:
            name = self._fetch(copies)
        except Exception as e:  # noqa: BLE001 - whatever went wrong, the last copy is as good as it was
            made = sorted((p for p in copies.glob("*") if (p / "defs" / "branding" / "defs.yaml").is_file()), key=lambda p: p.stat().st_mtime)
            _log.warning("The branding in %s can't be fetched (%s). Using %s.", self.git_url, e, "the last copy" if made else "the one in this project")
            name = made[-1].name if made else ""
        state_path.write_text(name, encoding="utf-8")

    def _fetch(self, copies):
        url = (self.git_url or "").strip()
        token = os.environ.get(self.git_token_env_var) if self.git_token_env_var else None
        if self.git_token_env_var and not token:
            raise ValueError(f"{self.git_token_env_var} isn't set")
        at = _git("ls-remote", "--", url, f"refs/heads/{self.git_branch}" if self.git_branch else "HEAD", token=token, timeout=20).split()
        if not at:
            raise ValueError("the repository has nothing in it, or the branch is gone")
        own = self._own()
        files = [f for k in _FILES for p in self._paths(own.get(k)) if (f := self._own_file(p))]
        seen = json.dumps([at[0], url, self.git_folder, own, [[str(f), f.stat().st_size, f.stat().st_mtime_ns] for f in files]], sort_keys=True)
        name = hashlib.sha256(seen.encode()).hexdigest()[:16]
        if (copies / name / "defs" / "branding" / "defs.yaml").is_file():
            os.utime(copies / name)
            return name
        copies.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory(dir=copies.parent, prefix=".new-") as made:
            repo, new = Path(tmp) / "repo", Path(made) / "copy"
            _git("clone", "-q", "--depth", "1", *(["-b", self.git_branch] if self.git_branch else []), "--", url, str(repo), token=token)
            folder, said = self._branding_in(repo)
            self._write_copy(new / "defs" / "branding", folder, said)
            shutil.rmtree(copies / name, ignore_errors=True)
            new.rename(copies / name)
        for old in sorted(copies.glob("*"), key=lambda p: p.stat().st_mtime)[:-3]:
            shutil.rmtree(old, ignore_errors=True)  # a run that is still going may use the one before this
        return name

    def _branding_in(self, repo):
        """The repository's folder with the branding, and the settings written there, if any."""
        folder = repo / (self.git_folder or "").strip("/")
        if not folder.is_dir() or not folder.resolve().is_relative_to(repo.resolve()):
            raise ValueError(f"there is no folder {self.git_folder!r} in it")
        for f in sorted(folder.rglob("*.yaml"), key=lambda p: (len(p.parts), str(p))):
            if f.name in ("defs.yaml", "component.yaml") and _plain(f, repo):
                for doc in yaml.safe_load_all(f.read_text(encoding="utf-8")):
                    if isinstance(doc, dict) and str(doc.get("type", "")).endswith("BrandingResourceComponent"):
                        # {{ }} is for this project's own secrets, which a file from elsewhere has no business reading.
                        said = {k: v for k, v in (doc.get("attributes") or {}).items() if k in BrandingResource.model_fields and v is not None and "{{" not in json.dumps(v)}
                        type(self)(**said)  # a setting that isn't right is refused here, and the last copy stays
                        return f.parent, said
        return folder, None

    @staticmethod
    def _paths(value):
        return [str(v) for v in (value.values() if isinstance(value, dict) else value if isinstance(value, list) else [value] if value else [])]

    def _write_copy(self, into, folder, said):
        """The settings and files to use: the repository's, or with only files there, this project's settings and the files it has under the same names."""
        into.mkdir(parents=True)
        values = dict(said if said is not None else self._own())
        names = {}

        def take(path):
            name = Path(str(path).replace("\\", "/")).name
            there = [folder / name] + sorted(folder.rglob(name), key=lambda p: (len(p.parts), str(p))) if said is None else [folder / name]
            source = next((f for f in there if _plain(f, folder)), None) or (self._own_file(str(path)) if said is None else None)
            if not source:
                return None
            while names.get(name, source) != source:
                name = f"_{name}"
            names[name] = source
            shutil.copyfile(source, into / name)
            return f"branding/{name}"

        for key, kind in _FILES.items():
            value = values.pop(key, None)
            if kind == _NAMED and isinstance(value, dict):
                value = {n: f for n, p in value.items() if (f := take(p))}
            elif kind == _LIST and isinstance(value, list):
                value = [f for p in value if (f := take(p))]
            else:
                value = take(value) if value else None
            if value:
                values[key] = value
        said_type = "dagster_community_components.BrandingResourceComponent"
        (into / "defs.yaml").write_text(yaml.safe_dump({"type": said_type, "attributes": {**values, "resource_key": self.resource_key}}, sort_keys=False, allow_unicode=True), encoding="utf-8")
