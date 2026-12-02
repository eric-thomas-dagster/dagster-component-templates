"""HDFSResource tests -- mock only requests' HTTP layer via a fake in-memory
WebHDFS server (conftest.py); exercise the resource's real two-step OPEN/CREATE
redirect handling and the {"boolean": ...} response shape for MKDIRS/DELETE."""


def test_make_dir_returns_boolean_true(mod, fake_webhdfs):
    r = mod.HDFSResource(webhdfs_url="http://namenode:9870", username="root")
    assert r.make_dir("/testdir") is True
    assert "/testdir" in fake_webhdfs.dirs


def test_upload_then_list_shows_the_file(mod, fake_webhdfs):
    r = mod.HDFSResource(webhdfs_url="http://namenode:9870", username="root")
    fake_webhdfs.files["/testdir/.keep"] = b""  # ensure dir has a sibling for LISTSTATUS prefix logic
    import tempfile
    with tempfile.NamedTemporaryFile() as f:
        f.write(b"hello hdfs")
        f.flush()
        r.upload_file(f.name, "/testdir/hello.txt")
    names = [e["pathSuffix"] for e in r.list_files("/testdir")]
    assert "hello.txt" in names


def test_download_file_roundtrips_bytes(mod, fake_webhdfs, tmp_path):
    r = mod.HDFSResource(webhdfs_url="http://namenode:9870", username="root")
    fake_webhdfs.files["/a/b.txt"] = b"round trip content"
    out = tmp_path / "out.txt"
    r.download_file("/a/b.txt", str(out))
    assert out.read_bytes() == b"round trip content"


def test_file_exists_true_and_false(mod, fake_webhdfs):
    r = mod.HDFSResource(webhdfs_url="http://namenode:9870", username="root")
    fake_webhdfs.files["/present.txt"] = b"x"
    assert r.file_exists("/present.txt") is True
    assert r.file_exists("/absent.txt") is False


def test_delete_file_returns_boolean(mod, fake_webhdfs):
    r = mod.HDFSResource(webhdfs_url="http://namenode:9870", username="root")
    fake_webhdfs.files["/to_delete.txt"] = b"x"
    assert r.delete_file("/to_delete.txt") is True
    assert "/to_delete.txt" not in fake_webhdfs.files
    # deleting again (already gone) returns False, not an exception
    assert r.delete_file("/to_delete.txt") is False


def test_upload_uses_real_two_step_create_not_auto_redirect(mod, fake_webhdfs):
    """CREATE must hit the NameNode first (noredirect=true JSON response), then PUT
    the actual bytes to the returned datanode Location -- not rely on requests'
    automatic redirect-following, which would replay the bodyless first PUT."""
    r = mod.HDFSResource(webhdfs_url="http://namenode:9870", username="root")
    import tempfile
    with tempfile.NamedTemporaryFile() as f:
        f.write(b"two-step content")
        f.flush()
        r.upload_file(f.name, "/two_step.txt")
    assert fake_webhdfs.files["/two_step.txt"] == b"two-step content"


def test_build_defs_registers_resource_under_resource_key(mod):
    component = mod.HDFSResourceComponent(resource_key="my_hdfs", webhdfs_url="http://namenode:9870")
    defs = component.build_defs(context=None)
    assert "my_hdfs" in defs.resources
    assert defs.resources["my_hdfs"].webhdfs_url == "http://namenode:9870"
