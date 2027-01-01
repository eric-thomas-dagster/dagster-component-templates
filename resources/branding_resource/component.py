"""Branding: colors, logo, font and templates, set up once and shared by everything the project sends or shows.

With `git_url` the branding follows a repository: `dagster dev` and `dg utils refresh-defs-state` (run it when you deploy) fetch
the newest settings and files. When the repository can't be reached, the last copy that was fetched is used, and before there is
one, the settings and files in the project itself. `file_links` does the same for single files that live in Notion, in Google Drive
or on the web."""
import hashlib
import io
import ipaddress
import json
import logging
import os
import re
import shutil
import socket
import subprocess
import tempfile
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import parse_qs, unquote, urljoin, urlparse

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


# A file behind a link: a file Notion keeps or links to, a Google file anybody with the link can open, or a file on the web.

_LARGEST = 40_000_000
_GOOGLE = {"presentation": "presentation/d/{}/export/pptx", "document": "document/d/{}/export?format=docx", "spreadsheets": "spreadsheets/d/{}/export?format=xlsx"}
_OFFICE = {".pptx": "ppt/", ".potx": "ppt/", ".docx": "word/", ".dotx": "word/", ".xlsx": "xl/", ".xltx": "xl/"}


def _notion_place(link):
    """(the id of a block or row, its property, the name of the file there) of a Notion link, or None."""
    at = urlparse(link)
    if not re.fullmatch(r"(.+\.)?notion\.(so|com|site)", at.hostname or ""):
        return None
    found = re.search(r"([0-9a-f]{32})$", at.path.replace("-", "").rstrip("/").lower())
    if not found:
        raise ValueError("that Notion link names no page or block")
    asked = parse_qs(at.query)
    return found[1], asked.get("property", [""])[0], asked.get("name", [""])[0]


def _notion_file(place, token):
    """The address a file or link in Notion has right now: Notion gives its own files a new one every hour."""
    import requests

    block, prop, name = place
    for wait in (1, 3, 0):
        answer = requests.get(f"https://api.notion.com/v1/{'pages' if prop else 'blocks'}/{block}", timeout=30,
                              headers={"Authorization": f"Bearer {token}", "Notion-Version": "2025-09-03"})
        if answer.status_code != 429 or not wait:
            break
        time.sleep(wait)
    if answer.status_code >= 400:
        raise ValueError({401: "Notion turned down the key", 403: "the Notion connection can't see it", 404: "it is gone, or the Notion connection can't see it"}.get(answer.status_code, f"Notion answered {answer.status_code}"))
    what = answer.json()
    what = (what.get("properties") or {}).get(prop) or {} if prop else what
    kind = what.get("type") or ""
    value = what.get(kind)
    there = []  # (what it is called, its address)

    def add(file):
        url = (file.get(file.get("type") or "") or {}).get("url") or ""
        there.append((file.get("name") or unquote(Path(urlparse(url).path).name), url))

    if kind == "url":
        there.append(("", value))
    elif kind == "files":
        for file in value or []:
            add(file)
    elif kind in ("image", "file", "pdf"):
        add(value or {})
    elif kind in ("bookmark", "embed", "link_preview"):
        there.append(("", (value or {}).get("url")))
    else:
        cells = (value or {}).get("cells") if isinstance(value, dict) else None
        for texts in cells or [value if isinstance(value, list) else (value or {}).get("rich_text") or []]:
            there += [(t.get("plain_text") or "", t["href"]) for t in texts if t.get("href")]
    there = [(n, u) for n, u in there if u]
    same = [u for n, u in there if n == name] or ([there[0][1]] if len(there) == 1 else [])
    if not same:
        raise ValueError(f"{name or 'the file'} isn't there any more")
    return same[0]


def _address_of(link, token):
    """Where to get the file that a link stands for."""
    place = _notion_place(link)
    if place:
        if not token:
            raise ValueError("reading Notion needs a key")
        link = _notion_file(place, token)
        if _notion_place(link):
            raise ValueError("it links to another Notion page, not to a file")
    at = urlparse(link)
    if at.hostname in ("docs.google.com", "drive.google.com"):
        found = re.search(r"/(presentation|document|spreadsheets)/(?:u/\d+/)?d/([\w-]{15,})", at.path)
        if found:
            return "https://docs.google.com/" + _GOOGLE[found[1]].format(found[2])
        found = re.search(r"/file/(?:u/\d+/)?d/([\w-]{15,})", at.path) or re.search(r"(?:^|&)id=([\w-]{15,})", at.query)
        if not found:
            raise ValueError("that Google link isn't one file")
        return f"https://drive.usercontent.google.com/download?id={found[1]}&export=download&confirm=t"
    return link


def _public(url):
    at = urlparse(url)
    if at.scheme != "https" or not at.hostname:
        raise ValueError("only https links can be used")
    if any(not ipaddress.ip_address(f[4][0].split("%")[0]).is_global for f in socket.getaddrinfo(at.hostname, at.port or 443, type=socket.SOCK_STREAM)):
        raise ValueError("that address is on a private network")


def _download(url, mark=None):
    """(what is in it, how this version is marked), or (None, mark) when it is still the version with that mark."""
    import requests

    for _hop in range(6):
        _public(url)
        with requests.get(url, headers={"User-Agent": "dagster", **({"If-None-Match": mark} if mark else {})}, stream=True, allow_redirects=False, timeout=60) as answer:
            if answer.is_redirect:
                url = urljoin(url, answer.headers["location"])
                if urlparse(url).hostname == "accounts.google.com":
                    raise ValueError("only people who are signed in to Google can open it")
                continue
            if answer.status_code == 304 and mark:
                return None, mark
            if answer.status_code >= 400:
                raise ValueError(f"it answered {answer.status_code}")
            data = b""
            for part in answer.iter_content(1 << 16):
                data += part
                if len(data) > _LARGEST:
                    raise ValueError("it is larger than 40 MB")
            return data, answer.headers.get("etag")
    raise ValueError("the link goes round in circles")


def _ending(data, now, letterhead=False):
    """The ending for what was fetched, when it can take the place of a file that ends in `now`."""
    is_now = next((end for start, end in ((b"\x89PNG", ".png"), (b"\xff\xd8\xff", ".jpg"), (b"%PDF", ".pdf"), (b"\x00\x01\x00\x00", ".ttf"), (b"true", ".ttf")) if data.startswith(start)), None)
    now = now.lower()
    if now in _OFFICE and data.startswith(b"PK"):
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as inside:
                if any(n.startswith(_OFFICE[now]) for n in inside.namelist()):
                    return now
        except zipfile.BadZipFile:
            pass
    elif is_now == now or (is_now in (".png", ".jpg") and (now in (".png", ".jpg", ".jpeg") or letterhead)) or (is_now == ".pdf" and letterhead):
        return is_now
    raise ValueError(f"what is there now isn't a {now} file")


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

    file_links: Optional[Dict[str, str]] = Field(default=None, description="Where the newest version of a file is, {file: link}, such as {branding/logo.png: 'https://www.notion.so/…'}: a file in Notion, a Google file anybody with the link can open, or a file on the web. They are fetched when the project loads on your computer and when it is deployed. What can't be fetched stays as it was. Not used together with git_url.")
    notion_token_env_var: Optional[str] = Field(default=None, description="Environment variable with the key of your Notion connection, for links to Notion. NOTION_TOKEN when empty.")

    _here: Optional[Path] = PrivateAttr(default=None)

    @field_validator("accent_color", "chart_colors")
    @classmethod
    def _colors(cls, value):
        for color in [value] if isinstance(value, str) else value or []:
            if not re.fullmatch(r"#[0-9a-fA-F]{6}", color):  # a typo shows when the project loads, not in an email
                raise ValueError(f"{color!r} isn't a color; write it as # and six digits, such as #4136d1")
        return value

    @field_validator("file_links")
    @classmethod
    def _links(cls, value):
        for link in (value or {}).values():
            if not link.startswith("https://"):
                raise ValueError(f"{link!r} isn't a link that starts with https://")
        return value

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""

    @classmethod
    def load(cls, attributes, context):
        follows = attributes is not None and (getattr(attributes, "git_url", None) or getattr(attributes, "file_links", None))
        component = (super() if follows else super(StateBackedComponent, cls)).load(attributes, context)  # others have nothing to fetch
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
        if (self.git_url or self.file_links) and get_local_state_dir:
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
        if not self.git_url and not self.file_links:
            state_path.write_text("", encoding="utf-8")
            return
        copies = state_path.parent / "copies"
        try:
            name = self._fetch(copies) if self.git_url else self._fetch_files(copies)
        except Exception as e:  # noqa: BLE001 - whatever went wrong, the last copy is as good as it was
            made = sorted((p for p in copies.glob("*") if (p / "defs" / "branding" / "defs.yaml").is_file()), key=lambda p: p.stat().st_mtime)
            _log.warning("The branding in %s can't be fetched (%s). Using %s.", self.git_url or "its links", e, "the last copy" if made else "the one in this project")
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

        def write(into):
            with tempfile.TemporaryDirectory() as tmp:
                repo = Path(tmp) / "repo"
                _git("clone", "-q", "--depth", "1", *(["-b", self.git_branch] if self.git_branch else []), "--", url, str(repo), token=token)
                self._write_copy(into, *self._branding_in(repo))

        return self._copy(copies, [at[0], url, self.git_folder, own], write)

    def _copy(self, copies, seen, write):
        """The name of the copy made from what was `seen`. `write` makes it when there is none yet."""
        files = [f for k in _FILES for p in self._paths(self._own().get(k)) if (f := self._own_file(p))]
        seen = json.dumps([*seen, [[str(f), f.stat().st_size, f.stat().st_mtime_ns] for f in files]], sort_keys=True)
        name = hashlib.sha256(seen.encode()).hexdigest()[:16]
        if (copies / name / "defs" / "branding" / "defs.yaml").is_file():
            os.utime(copies / name)
            return name
        copies.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=copies.parent, prefix=".new-") as made:
            new = Path(made) / "copy"
            write(new / "defs" / "branding")
            shutil.rmtree(copies / name, ignore_errors=True)
            new.rename(copies / name)
        for old in sorted(copies.glob("*"), key=lambda p: p.stat().st_mtime)[:-3]:
            shutil.rmtree(old, ignore_errors=True)  # a run that is still going may use the one before this
        return name

    def _fetch_files(self, copies):
        """Each file by itself: one that can't be fetched stays as it was last time, or as it is in the project."""
        kept = copies.parent / "files"
        kept.mkdir(parents=True, exist_ok=True)
        try:
            known = json.loads((kept / "index.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            known = {}
        token = os.environ.get(self.notion_token_env_var or "NOTION_TOKEN")

        def newest(path, link):
            last = known.get(link) or {}
            had = kept / last["file"] if last.get("file") and (kept / last["file"]).is_file() else None
            try:
                data, mark = _download(_address_of(link, token), last.get("mark") if had else None)
                if data is not None:
                    name = hashlib.sha256(data).hexdigest()[:20] + _ending(data, Path(path).suffix, path == self.letterhead_path)
                    (kept / f"{name}.new").write_bytes(data)
                    (kept / f"{name}.new").replace(kept / name)
                    last, had = {"file": name, "mark": mark}, kept / name
            except Exception as e:  # noqa: BLE001 - the others go on
                said = re.sub(r"https?://\S+", "its address", str(e))  # Notion's own addresses open the file for anybody
                _log.warning("The newest %s can't be fetched (%s). Using %s.", Path(path).name, said, "the last one" if had else "the one in this project")
            return path, link, last if had else None, had

        with ThreadPoolExecutor(4) as pool:
            got = list(pool.map(lambda item: newest(*item), (self.file_links or {}).items()))
        (kept / "index.json").write_text(json.dumps({link: last for _path, link, last, _had in got if last}), encoding="utf-8")
        new = {path: had for path, _link, _last, had in got if had}
        name = self._copy(copies, [self._own(), {p: f.name for p, f in new.items()}], lambda into: self._write_copy(into, None, None, new))
        for old in kept.iterdir():
            if old.name != "index.json" and old not in new.values():
                old.unlink()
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

    def _write_copy(self, into, folder, said, new=None):
        """The settings and files to use: the repository's, or with only files there, this project's settings and the files it has under the same names.
        `new` has files that take the place of this project's, by their path here."""
        into.mkdir(parents=True)
        values = dict(said if said is not None else self._own())
        names = {}

        def take(path):
            name = Path(str(path).replace("\\", "/")).name
            there = [] if folder is None else [folder / name] + sorted(folder.rglob(name), key=lambda p: (len(p.parts), str(p))) if said is None else [folder / name]
            source = (new or {}).get(str(path)) or next((f for f in there if _plain(f, folder)), None) or (self._own_file(str(path)) if said is None else None)
            if not source:
                return None
            if new and str(path) in new:
                name = Path(name).with_suffix(source.suffix).name  # a PNG can become a JPG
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
