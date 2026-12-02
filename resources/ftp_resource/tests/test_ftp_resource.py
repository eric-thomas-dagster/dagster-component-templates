def test_upload_list_download_delete_round_trip(mod, fake_ftp_factory, tmp_path):
    r = mod.FTPResource(host="ftp.example.com", username="u", password="p")

    local_src = tmp_path / "src.txt"
    local_src.write_bytes(b"hello ftp world")
    r.upload_file(str(local_src), "remote.txt")

    assert r.list_files(".") == ["remote.txt"]
    assert r.file_exists("remote.txt") is True
    assert r.file_exists("missing.txt") is False

    local_dst = tmp_path / "dst.txt"
    r.download_file("remote.txt", str(local_dst))
    assert local_dst.read_bytes() == b"hello ftp world"

    r.delete_file("remote.txt")
    assert r.list_files(".") == []


def test_connect_uses_configured_host_port_and_credentials(mod, fake_ftp_factory):
    r = mod.FTPResource(host="ftp.internal", port=2121, username="deploy", password="secret", timeout_seconds=45)
    r.list_files(".")
    inst = fake_ftp_factory.FTP.instances[-1]
    assert inst.connected == ("ftp.internal", 2121, 45)
    assert inst.logged_in == ("deploy", "secret")
    assert inst.quit_called is True


def test_passive_mode_default_true(mod, fake_ftp_factory):
    r = mod.FTPResource(host="h", username="u", password="p")
    r.list_files(".")
    assert fake_ftp_factory.FTP.instances[-1].pasv is True


def test_passive_mode_can_be_disabled(mod, fake_ftp_factory):
    r = mod.FTPResource(host="h", username="u", password="p", passive_mode=False)
    r.list_files(".")
    assert fake_ftp_factory.FTP.instances[-1].pasv is False


def test_use_tls_calls_prot_p(mod, fake_ftp_factory):
    r = mod.FTPResource(host="h", username="u", password="p", use_tls=True)
    r.list_files(".")
    assert fake_ftp_factory.FTP.instances[-1].prot_p_called is True


def test_use_tls_false_does_not_call_prot_p(mod, fake_ftp_factory):
    r = mod.FTPResource(host="h", username="u", password="p", use_tls=False)
    r.list_files(".")
    assert fake_ftp_factory.FTP.instances[-1].prot_p_called is False


def test_component_build_defs_registers_resource_under_resource_key(mod):
    component = mod.FTPResourceComponent(
        resource_key="my_ftp", host="ftp.example.com", username="deploy", password_env_var="FTP_PW",
    )
    defs = component.build_defs(context=None)
    assert "my_ftp" in defs.resources
    resource = defs.resources["my_ftp"]
    assert resource.host == "ftp.example.com"
    assert resource.resource_key == "my_ftp"


def test_component_username_env_var_resolves_when_username_literal_unset(mod, monkeypatch):
    import dagster as dg

    monkeypatch.setenv("FTP_USER", "env-user")
    component = mod.FTPResourceComponent(
        resource_key="ftp_resource", host="h", username_env_var="FTP_USER",
    )
    defs = component.build_defs(context=None)
    with dg.build_resources({"r": defs.resources["ftp_resource"]}) as resources:
        assert resources.r.username == "env-user"


def test_component_literal_username_wins_over_env_var(mod, monkeypatch):
    import dagster as dg

    monkeypatch.setenv("FTP_USER", "env-user")
    component = mod.FTPResourceComponent(
        resource_key="ftp_resource", host="h", username="literal-user", username_env_var="FTP_USER",
    )
    defs = component.build_defs(context=None)
    with dg.build_resources({"r": defs.resources["ftp_resource"]}) as resources:
        assert resources.r.username == "literal-user"
