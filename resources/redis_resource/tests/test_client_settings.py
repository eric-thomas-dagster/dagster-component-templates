"""client_settings: the whole connection (address, login, TLS) for code that opens its own client."""
import importlib.util
import pathlib

import pytest

redis = pytest.importorskip("redis")
spec = importlib.util.spec_from_file_location("redis_resource_component", pathlib.Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


@pytest.mark.parametrize("given", [
    {"host": "h", "port": 7, "db": 2, "password": "p"},
    {"host": "h", "ssl": True},
    {"url": "redis://me:p@h:7/2"},
    {"url": "rediss://:p@h:7/2?ssl_cert_reqs=none"},
    {"url": "unix:///tmp/redis.sock"},
])
def test_an_own_client_connects_the_same_way(given):
    resource = mod.RedisResource(**given)
    ours, own = resource.get_client().connection_pool, redis.StrictRedis(**resource.client_settings()).connection_pool
    assert own.connection_class is ours.connection_class

    def same(pool):
        k = pool.connection_kwargs
        return {n: k.get(n) for n in ("host", "username", "password", "path")} | {"db": k.get("db") or 0, "cert": str(k.get("ssl_cert_reqs") or "required")}
    assert same(own) == same(ours)
    assert own.connection_kwargs.get("port") == ours.connection_kwargs.get("port")


def test_user_and_certificates():
    given = dict(host="h", ssl=True, username="me", password="p", ssl_ca_file="ca.pem", ssl_cert_file="c.pem", ssl_key_file="c.key")
    k = mod.RedisResource(**given).client_settings()
    assert (k["username"], k["ssl_ca_certs"], k["ssl_certfile"], k["ssl_keyfile"]) == ("me", "ca.pem", "c.pem", "c.key")
    assert mod.RedisResource(url="rediss://h:1", ssl_ca_file="ca.pem").client_settings()["ssl_ca_certs"] == "ca.pem"
    assert "ssl_ca_certs" not in mod.RedisResource(url="redis://h:1", ssl_ca_file="ca.pem").client_settings()


def test_cluster(monkeypatch):
    made = []
    monkeypatch.setattr(mod.redis, "RedisCluster", lambda **k: made.append(k))
    resource = mod.RedisResource(host="h", port=7, password="p", db=3, cluster=True)
    resource.get_client()
    assert made[0]["host"] == "h" and "db" not in made[0] and "db" not in resource.client_settings()
