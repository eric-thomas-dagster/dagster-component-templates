"""files_source='archive' reads the whole tree from one tarball download; include_issue_comments appends each
issue's discussion (from the repo-wide comments listing) to its text. Fakes only the HTTP session."""
import importlib.util
import io
import pathlib
import sys
import tarfile

_COMPONENT_PY = pathlib.Path(__file__).resolve().parent.parent / "component.py"
_spec = importlib.util.spec_from_file_location("github_documents_component_archive", _COMPONENT_PY)
_mod = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _mod
_spec.loader.exec_module(_mod)


class Resp:
    def __init__(self, content=b"", json_body=None, headers=None):
        self.content, self._json, self.headers = content, json_body, headers or {}

    def raise_for_status(self):
        pass

    def json(self):
        return self._json


def _tarball(files):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(f"dagster-io-dagster-abc123/{name}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def test_archive_reads_matching_files_in_one_request():
    calls = []
    blob = _tarball({"docs/a.md": b"# A", "python_modules/x.py": b"print(1)", "big.md": b"x" * 50,
                     "img.png": b"\x89PNG", "bad.md": b"\xff\xfe\xfa"})

    class S:
        def get(self, url, **kw):
            calls.append(url)
            return Resp(content=blob)

    out = _mod._github_archive_files(S(), "https://api.github.com", "dagster-io", "dagster", "master", {}, None,
                                     (".md", ".py"), 40)
    assert calls == ["https://api.github.com/repos/dagster-io/dagster/tarball/master"]
    got = {p: d["content"] for p, d in out}
    assert got == {"docs/a.md": "# A", "python_modules/x.py": "print(1)"}
    out2 = _mod._github_archive_files(S(), "https://api.github.com", "dagster-io", "dagster", "master", {}, None,
                                      (".md", ".py"), 40, ["python_modules/*"])
    assert [p for p, _ in out2] == ["docs/a.md"]
    assert dict(out)["docs/a.md"]["html_url"] == "https://github.com/dagster-io/dagster/blob/master/docs/a.md"


def test_issue_comments_are_grouped_and_appended():
    pages = [
        Resp(json_body=[{"issue_url": "https://api.github.com/repos/o/r/issues/7", "user": {"login": "ann"}, "body": "try X"},
                        {"issue_url": "https://api.github.com/repos/o/r/issues/9", "user": {"login": "bo"}, "body": "dup"}],
             headers={"Link": '<https://api.github.com/repos/o/r/issues/comments?page=2>; rel="next"'}),
        Resp(json_body=[{"issue_url": "https://api.github.com/repos/o/r/issues/7", "user": {"login": "cy"}, "body": "fixed"}]),
    ]
    seen = []

    class S:
        def get(self, url, params=None, **kw):
            seen.append((url, params))
            return pages[len(seen) - 1]

    by_issue = _mod._github_fetch_issue_comments(S(), "https://api.github.com", "o", "r", {}, "2025-01-01T00:00:00Z", 100)
    assert seen[0][1]["since"] == "2025-01-01T00:00:00Z" and seen[1] == ("https://api.github.com/repos/o/r/issues/comments?page=2", None)
    assert [c["body"] for c in by_issue[7]] == ["try X", "fixed"]

    row, is_pr = _mod._row_from_github_issue({"id": 1, "number": 7, "title": "T", "body": "Q?", "html_url": "u"})
    row2 = _mod._with_comments(row, by_issue[7], 1)
    assert row2["content"] == "Q?\n\n---\n**ann** commented:\ntry X"
    assert row2["comment_count"] == 2 and row2["content_hash"] != row["content_hash"]
    assert _mod._with_comments(row, None, 5) is row
