from .conftest import install_fake_smbclient


def _make_resource(mod, **overrides):
    kwargs = dict(host="fileserver.example.com", port=445, share_name="finance", username="deploy", password="secret")
    kwargs.update(overrides)
    return mod.SambaResource(**kwargs)


def test_upload_then_list_then_download_round_trip(mod, monkeypatch, tmp_path):
    fake = install_fake_smbclient(monkeypatch)
    resource = _make_resource(mod)

    local_src = tmp_path / "src.txt"
    local_src.write_text("hello samba", encoding="utf-8")
    resource.upload_file(str(local_src), "reports/out.txt")

    assert "out.txt" in resource.list_files("reports")

    local_dst = tmp_path / "dst.txt"
    resource.download_file("reports/out.txt", str(local_dst))
    assert local_dst.read_text(encoding="utf-8") == "hello samba"


def test_exists_true_and_false(mod, monkeypatch, tmp_path):
    install_fake_smbclient(monkeypatch)
    resource = _make_resource(mod)
    assert resource.exists("nope.txt") is False

    local_src = tmp_path / "src.txt"
    local_src.write_text("data", encoding="utf-8")
    resource.upload_file(str(local_src), "present.txt")
    assert resource.exists("present.txt") is True


def test_delete_file_removes_it(mod, monkeypatch, tmp_path):
    install_fake_smbclient(monkeypatch)
    resource = _make_resource(mod)
    local_src = tmp_path / "src.txt"
    local_src.write_text("content", encoding="utf-8")
    resource.upload_file(str(local_src), "todelete.txt")
    assert resource.exists("todelete.txt") is True
    resource.delete_file("todelete.txt")
    assert resource.exists("todelete.txt") is False


def test_make_dir_is_idempotent(mod, monkeypatch):
    install_fake_smbclient(monkeypatch)
    resource = _make_resource(mod)
    resource.make_dir("archive")
    resource.make_dir("archive")  # no error on repeat


def test_connection_kwargs_include_real_host_and_port(mod, monkeypatch):
    fake = install_fake_smbclient(monkeypatch)
    resource = _make_resource(mod, port=1445)
    resource.list_files()
    name, path, kwargs = fake.calls[-1]
    assert kwargs["port"] == 1445
    assert kwargs["username"] == "deploy"
    assert kwargs["password"] == "secret"
    assert path == "\\\\fileserver.example.com\\finance"


def test_domain_qualifies_username(mod, monkeypatch):
    fake = install_fake_smbclient(monkeypatch)
    resource = _make_resource(mod, domain="CORP")
    resource.list_files()
    _, _, kwargs = fake.calls[-1]
    assert kwargs["username"] == "CORP\\deploy"


def test_component_build_defs_registers_resource_under_resource_key(mod):
    component = mod.SambaResourceComponent(
        resource_key="my_samba",
        host="fileserver.example.com",
        share_name="finance",
        username="deploy",
    )
    defs = component.build_defs(context=None)
    assert "my_samba" in defs.resources
    assert isinstance(defs.resources["my_samba"], mod.SambaResource)
