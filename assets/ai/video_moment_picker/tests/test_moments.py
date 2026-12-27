import sys
import types

import dagster as dg
import pandas as pd
import pytest


def segs(n=12, each=5.0):
    return [{"start_seconds": k * each, "end_seconds": (k + 1) * each, "text": f"Line {k}.", "words": []} for k in range(n)]


def test_times_come_from_the_transcript_and_fit_the_length(mod):
    picks = [
        {"first_line": 0, "last_line": 11, "title": "Too long", "score": 90},
        {"first_line": 8, "last_line": 8, "title": "Too short", "score": "80"},
        {"first_line": 1, "last_line": 2, "title": "Overlaps the best", "score": 70},
        {"first_line": "x", "last_line": 2, "score": 99},
        "nonsense",
    ]
    got = mod.settle_moments(picks, segs(), 3, 15, 30)
    assert [m["title"] for m in got] == ["Too long", "Too short"]
    assert (got[0]["start_seconds"], got[0]["end_seconds"]) == (0.0, 30.0)  # cut back to six lines, no next word in it
    assert got[1]["duration_seconds"] >= 15 and len(got[1]["segments"]) == 3
    assert all("_a" not in m for m in got)


def test_finishes_the_sentence(mod):
    s = segs(4)
    s[1]["text"] = "and this goes"
    s[2]["text"] = "on until here."
    assert mod.settle_moments([{"first_line": 0, "last_line": 1, "score": 1}], s, 1, 5, 60)[0]["text"].endswith("on until here.")


def test_a_video_shorter_than_the_shortest_clip_gives_nothing(mod):
    assert mod.settle_moments([{"first_line": 0, "last_line": 1}], segs(2), 3, 15, 60) == []


def _run(mod, monkeypatch, answers, df, **kw):
    asked = []

    def completion(**call):
        asked.append(call)
        a = answers.pop(0)
        if isinstance(a, Exception):
            raise a
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=types.SimpleNamespace(content=a))])

    monkeypatch.setitem(sys.modules, "litellm", types.SimpleNamespace(completion=completion))

    @dg.asset
    def said():
        return df

    d = mod.VideoMomentPickerComponent(asset_name="picked", upstream_asset_key="said", **kw).build_defs(None)
    return dg.materialize([said, *d.assets]).output_for_node("picked"), asked


GOOD = 'Sure! ```json\n{"moments": [{"first_line": 0, "last_line": 3, "title": "Start", "score": 50}]}\n```'


def test_one_row_per_moment_asks_again_and_skips_what_fails(mod, monkeypatch):
    df = pd.DataFrame({"local_path": ["a.mp4", "b.mp4", "silent.mp4"], "transcription": "x", "segments": [segs(), segs(), []]})
    out, asked = _run(mod, monkeypatch, ["I can't", GOOD, RuntimeError("no credit")], df)
    assert len(asked) == 3 and len(asked[1]["messages"]) == 3
    assert out[["local_path", "moment", "title"]].values.tolist() == [["a.mp4", 1, "Start"]]
    assert "transcription" not in out and out.segments[0][0]["text"] == "Line 0."


def test_fails_when_no_video_could_be_done(mod, monkeypatch):
    with pytest.raises(RuntimeError, match="no credit"):
        _run(mod, monkeypatch, [RuntimeError("no credit")], pd.DataFrame({"local_path": ["a.mp4"], "segments": [segs()]}))


def test_says_how_to_get_the_times(mod, monkeypatch):
    with pytest.raises(ValueError, match="set segments_column"):
        _run(mod, monkeypatch, [], pd.DataFrame({"local_path": ["a.mp4"]}))
