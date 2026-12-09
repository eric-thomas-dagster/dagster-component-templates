"""TimescaleDBResource.add_continuous_aggregate -- real reported roadmap item: creates a
continuous aggregate (CREATE MATERIALIZED VIEW ... WITH (timescaledb.continuous)) and sets up
its refresh policy (add_continuous_aggregate_policy) in one idempotent call. Exact SQL confirmed
against TimescaleDB's own real docs (tigerdata.com), not guessed."""
from .conftest import install_fake_sqlalchemy


def _resource(mod):
    return mod.TimescaleDBResource(host="h", database="d", username="u", password="p")


def test_creates_the_continuous_aggregate_when_it_does_not_exist_yet(mod, monkeypatch):
    executed = install_fake_sqlalchemy(monkeypatch, matview_exists=False)
    _resource(mod).add_continuous_aggregate(
        "events_hourly",
        "SELECT time_bucket('1 hour', ts) AS bucket, avg(value) FROM events GROUP BY bucket",
    )
    create_stmts = [s for s in executed if "CREATE MATERIALIZED VIEW" in s]
    assert len(create_stmts) == 1
    assert "events_hourly" in create_stmts[0]
    assert "WITH (timescaledb.continuous)" in create_stmts[0]
    assert "time_bucket('1 hour', ts)" in create_stmts[0]


def test_skips_create_when_the_matview_already_exists(mod, monkeypatch):
    executed = install_fake_sqlalchemy(monkeypatch, matview_exists=True)
    _resource(mod).add_continuous_aggregate("events_hourly", "SELECT 1")
    assert not any("CREATE MATERIALIZED VIEW" in s for s in executed)


def test_always_adds_the_refresh_policy_with_if_not_exists(mod, monkeypatch):
    executed = install_fake_sqlalchemy(monkeypatch, matview_exists=True)
    _resource(mod).add_continuous_aggregate(
        "events_hourly", "SELECT 1", refresh_interval="30 minutes", start_offset="1 day", end_offset="10 minutes",
    )
    policy_stmts = [s for s in executed if "add_continuous_aggregate_policy" in s]
    assert len(policy_stmts) == 1
    stmt = policy_stmts[0]
    assert "'events_hourly'" in stmt
    assert "start_offset => INTERVAL '1 day'" in stmt
    assert "end_offset => INTERVAL '10 minutes'" in stmt
    assert "schedule_interval => INTERVAL '30 minutes'" in stmt
    assert "if_not_exists => TRUE" in stmt


def test_default_offsets_match_the_documented_sample(mod, monkeypatch):
    """Defaults mirror TimescaleDB's own documented add_continuous_aggregate_policy example
    shape (an interval-based refresh window), not arbitrary values."""
    executed = install_fake_sqlalchemy(monkeypatch, matview_exists=True)
    _resource(mod).add_continuous_aggregate("v", "SELECT 1")
    stmt = next(s for s in executed if "add_continuous_aggregate_policy" in s)
    assert "start_offset => INTERVAL '3 days'" in stmt
    assert "end_offset => INTERVAL '1 hour'" in stmt
    assert "schedule_interval => INTERVAL '1 hour'" in stmt
