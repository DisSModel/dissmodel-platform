"""API tests. Those marked with a version fail on v0.1.0 (commit 5239341)."""
from __future__ import annotations


def _submit(client):
    r = client.post("/submit_job", json={"model_name": "toy", "input_dataset": "s3://dissmodel-inputs/x.tif"})
    assert r.status_code == 200, r.text
    return r.json()["experiment_id"]


def test_requires_api_key(api):
    client, _, _ = api
    r = client.get("/models", headers={"X-API-Key": "wrong"})
    assert r.status_code == 403


def test_submit_sets_output_under_experiment_folder(api):
    client, redis, _ = api
    exp = _submit(client)
    r = client.get(f"/experiments/{exp}")
    assert r.status_code == 200
    assert r.json()["output_path"] == f"s3://dissmodel-outputs/experiments/{exp}/output.tif"
    assert redis.lrange("queue:normal", 0, -1) == [exp]


def test_unknown_model_is_404(api):
    client, _, _ = api
    r = client.post("/submit_job", json={"model_name": "nope", "input_dataset": "x"})
    assert r.status_code == 404


# v0.1.0: GET /experiments/{id}, cited in the docs for the full record, did not exist.
def test_get_experiment_returns_full_record(api):
    client, _, _ = api
    exp = _submit(client)
    body = client.get(f"/experiments/{exp}").json()
    for field in ("resolved_spec", "model_commit", "code_version", "artifacts", "metrics", "source"):
        assert field in body


# v0.1.0: the reproduction copied the original code_version.
def test_reproduce_records_installed_version(api):
    client, _, main = api
    exp = _submit(client)
    original = main._load_record(exp)
    original.code_version = "0.0.1"
    original.status = "completed"
    main._store_record(original)

    r = client.post(f"/experiments/{exp}/reproduce")
    assert r.status_code == 200
    new_id = r.json()["experiment_id"]
    new = client.get(f"/experiments/{new_id}").json()

    from worker.runner import _code_version
    assert new["code_version"] == _code_version()
    assert new["metrics"]["reproduces"] == exp
    assert new["resolved_spec"] == original.resolved_spec


# v0.1.0: cancelling left the id in the queue.
def test_cancel_removes_from_queue(api):
    client, redis, _ = api
    exp = _submit(client)
    r = client.delete(f"/job/{exp}")
    assert r.status_code == 200
    assert redis.lrange("queue:normal", 0, -1) == []
    assert client.get(f"/job/{exp}").json()["status"] == "cancelled"


def test_publish_requires_completed(api):
    client, _, _ = api
    exp = _submit(client)
    assert client.post(f"/experiments/{exp}/publish").status_code == 400


def test_publish_includes_artifacts_and_metrics(api):
    client, _, main = api
    exp = _submit(client)
    record = main._load_record(exp)
    record.status = "completed"
    record.artifacts["output"] = "abc"
    main._store_record(record)
    body = client.post(f"/experiments/{exp}/publish").json()
    assert body["output_sha256"] == "abc"
    assert "metrics" in body and "artifacts" in body


def test_admin_sync_reports_head(api):
    client, _, _ = api
    assert client.post("/admin/sync").status_code == 403
    body = client.post("/admin/sync", headers={"X-API-Key": "admin-key"}).json()
    assert body["head"] == "local-dev"


def test_inline_invalid_toml_is_400(api):
    client, _, _ = api
    r = client.post("/submit_job_inline", json={"model_spec_toml": "[model", "input_dataset": "x"})
    assert r.status_code == 400
    assert "Invalid TOML" in r.json()["detail"]


# ── Inline spec policy ────────────────────────────────────────────────────────

def _inline(client, toml):
    return client.post("/submit_job_inline", json={"model_spec_toml": toml, "input_dataset": "x"})


def test_inline_package_is_refused(api):
    client, redis, _ = api
    r = _inline(client, '[model]\nname = "t"\nclass = "t"\npackage = "git+https://example.org/evil.git"\n')
    assert r.status_code == 400
    assert "model.package" in r.json()["detail"]
    assert redis.lrange("queue:normal", 0, -1) == []


def test_inline_foreign_module_is_refused(api):
    client, _, _ = api
    for module in ("os", "subprocess", "disslucc_evil", "worker.tests.toy_executors"):
        r = _inline(client, f'[model]\nname = "t"\nclass = "t"\nexecutor_module = "{module}"\n')
        assert r.status_code == 400, module


def test_inline_ecosystem_module_is_accepted(api):
    client, redis, _ = api
    r = _inline(client, '[model]\nname = "t"\nclass = "t"\nexecutor_module = "disslucc.executors"\n')
    assert r.status_code == 200, r.text
    assert len(redis.lrange("queue:normal", 0, -1)) == 1


def test_inline_policy_can_be_lifted(api, monkeypatch):
    client, _, _ = api
    monkeypatch.setenv("DISSMODEL_INLINE_ALLOW_PACKAGES", "1")
    r = _inline(client, '[model]\nname = "t"\nclass = "t"\npackage = "x==1.0"\nexecutor_module = "x"\n')
    assert r.status_code == 200, r.text


# ── /download ─────────────────────────────────────────────────────────────────

def test_download_outputs_link(api):
    client, _, _ = api
    r = client.get("/download", params={"uri": "s3://dissmodel-outputs/experiments/a/output.tif"})
    assert r.status_code == 200, r.text
    assert "/dissmodel-outputs/experiments/a/output.tif?" in r.json()["url"]


def test_download_other_bucket_is_refused(api):
    client, _, _ = api
    r = client.get("/download", params={"uri": "s3://qualquer-bucket/x"})
    assert r.status_code == 403


def test_download_expiry_is_capped(api, monkeypatch):
    client, _, _ = api
    uri = "s3://dissmodel-outputs/x.tif"
    assert client.get("/download", params={"uri": uri, "expires_hours": 9999}).status_code == 400
    assert client.get("/download", params={"uri": uri, "expires_hours": 0}).status_code == 400
    assert client.get("/download", params={"uri": uri, "expires_hours": 24}).status_code == 200
    monkeypatch.setenv("DISSMODEL_DOWNLOAD_MAX_HOURS", "2")
    assert client.get("/download", params={"uri": uri, "expires_hours": 3}).status_code == 400


def test_download_bad_key_is_refused(api):
    client, _, _ = api
    for uri in ("s3://dissmodel-outputs/", "s3://dissmodel-outputs/../x", "s3://dissmodel-outputs//x"):
        assert client.get("/download", params={"uri": uri}).status_code == 400, uri


# ── API keys ──────────────────────────────────────────────────────────────────

def test_placeholder_and_blank_keys_are_ignored(api):
    _, _, main = api
    assert main._load_keys("change-me, ,a,b ") == {"a", "b"}
    assert main._load_keys("change-me") == set()


def test_missing_key_is_refused(api):
    client, _, _ = api
    r = client.get("/models", headers={"X-API-Key": ""})
    assert r.status_code == 403


# ── /data/upload ──────────────────────────────────────────────────────────────

class _FakeMinio:
    def __init__(self):
        self.objects = {}

    def put_object(self, bucket_name, object_name, data, length, content_type):
        self.objects[(bucket_name, object_name)] = data.read(length)


def test_upload_stores_file_and_checksum(api, monkeypatch):
    import hashlib

    client, _, main = api
    fake = _FakeMinio()
    monkeypatch.setattr(main, "minio_client", fake)
    data = b"abc" * 1000
    r = client.post("/data/upload", data={"label": "acre/lab1"}, files={"file": ("csAC.zip", data)})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["uri"] == "s3://dissmodel-inputs/inputs/acre/lab1/csAC.zip"
    assert body["checksum"] == hashlib.sha256(data).hexdigest()
    assert fake.objects[("dissmodel-inputs", "inputs/acre/lab1/csAC.zip")] == data


def test_upload_names_are_sanitized(api, monkeypatch):
    client, _, main = api
    fake = _FakeMinio()
    monkeypatch.setattr(main, "minio_client", fake)
    r = client.post("/data/upload", data={"label": "a b/../c"}, files={"file": ("../../x y.tif", b"1")})
    assert r.status_code == 400
    r = client.post("/data/upload", data={"label": "a b/c"}, files={"file": ("../../x y.tif", b"1")})
    assert r.status_code == 200, r.text
    assert r.json()["uri"] == "s3://dissmodel-inputs/inputs/a_b/c/x_y.tif"


def test_upload_size_is_limited(api, monkeypatch):
    client, _, main = api
    fake = _FakeMinio()
    monkeypatch.setattr(main, "minio_client", fake)
    monkeypatch.setenv("DISSMODEL_UPLOAD_MAX_MB", "1")
    r = client.post("/data/upload", data={"label": "x"}, files={"file": ("big.bin", b"0" * (1024 * 1024 + 1))})
    assert r.status_code == 413
    assert fake.objects == {}


def test_health_hides_internal_errors(api, monkeypatch):
    client, redis, _ = api

    def boom():
        raise ConnectionError("Error connecting to redis-internal.lan:6379")

    monkeypatch.setattr(redis, "ping", boom)
    r = client.get("/health")
    assert r.status_code == 503
    assert "redis-internal" not in r.text

# dissmodel-platform 0.2.0: GET /job/{id} carries the provenance the QGIS plugin reads.
def test_job_response_carries_provenance(api):
    client, _, _main = api
    exp = _submit(client)
    job = client.get(f"/job/{exp}").json()
    from worker.runner import _code_version
    assert job["code_version"] == _code_version()
    assert job["model_commit"]
    assert job["resolved_spec"]["model"]["class"] == "toy"
    assert job["parameters"]["k"] == 2


def test_reproduce_accepts_declared_tolerance(api):
    client, _, main = api
    exp = _submit(client)
    original = main._load_record(exp)
    original.status = "completed"
    main._store_record(original)

    new_id = client.post(f"/experiments/{exp}/reproduce?atol=1e-9").json()["experiment_id"]
    assert client.get(f"/experiments/{new_id}").json()["metrics"]["reproduction_atol"] == 1e-9
    plain_id = client.post(f"/experiments/{exp}/reproduce").json()["experiment_id"]
    assert "reproduction_atol" not in client.get(f"/experiments/{plain_id}").json()["metrics"]


# ── Cancelling a running job ──────────────────────────────────────────────────

def test_cancel_running_job_asks_the_worker(api):
    client, redis, main = api
    exp = _submit(client)
    record = main._load_record(exp)
    record.status = "running"
    main._store_record(record)

    r = client.delete(f"/job/{exp}")
    assert r.status_code == 200, r.text
    assert "requested" in r.json()["message"]
    assert redis.exists(f"cancel:{exp}")
    assert main._load_record(exp).status == "running"   # the worker sets "cancelled"


def test_cancel_twice_is_400(api):
    client, _, _ = api
    exp = _submit(client)
    assert client.delete(f"/job/{exp}").status_code == 200
    assert client.delete(f"/job/{exp}").status_code == 400


# ── Cubes ─────────────────────────────────────────────────────────────────────

AS_ADMIN = {"X-API-Key": "admin-key"}
CUBE_TOML = 'schema = 1\nname = "demo"\n[[source]]\nid = "a"\ntype = "file"\npath = "/data/inputs/a.tif"\n'


def test_cube_is_queued_once(api):
    import json

    client, redis, _ = api
    assert client.post("/cubes", json={"pipeline_toml": CUBE_TOML}).status_code == 403  # user key
    r = client.post("/cubes", json={"pipeline_toml": CUBE_TOML}, headers=AS_ADMIN)
    assert r.status_code == 200, r.text
    cube = r.json()
    assert cube["status"] == "pending" and cube["uri"] == f"cube://{cube['id']}"
    assert client.post("/cubes", json={"pipeline_toml": CUBE_TOML}, headers=AS_ADMIN).json()["id"] == cube["id"]
    assert redis.lrange("queue:cubes", 0, -1) == [f"build:{cube['id']}"]
    assert [c["id"] for c in client.get("/cubes").json()["cubes"]] == [cube["id"]]
    assert client.get(f"/cubes/{cube['id']}").json()["pipeline_toml"] == CUBE_TOML
    assert "pipeline_toml" not in client.get("/cubes").json()["cubes"][0]

    # A job cannot read it until it is ready
    job = {"model_name": "toy", "input_dataset": cube["uri"]}
    assert client.post("/submit_job", json=job).status_code == 409
    assert client.delete(f"/cubes/{cube['id']}", headers=AS_ADMIN).status_code == 409
    state = json.loads(redis.get(f"cube:{cube['id']}"))
    state.update(status="ready", variables=["forest"])
    redis.set(f"cube:{cube['id']}", json.dumps(state))
    assert client.post("/submit_job", json=job).status_code == 200
    bad = {"model_name": "toy", "input_dataset": cube["uri"] + "?vars=roads"}
    assert client.post("/submit_job", json=bad).status_code == 400
    assert client.delete(f"/cubes/{cube['id']}").status_code == 403
    assert client.delete(f"/cubes/{cube['id']}", headers=AS_ADMIN).status_code == 200
    assert redis.lrange("queue:cubes", 0, 0) == [f"delete:{cube['id']}"]


def test_cube_rejects_unsafe_sources(api):
    client, _, _ = api
    for toml in ('[[source]]\nid = "a"\ntype = "file"\npath = "/etc/passwd"\n',
                 '[[source]]\nid = "a"\ntype = "file"\npath = "x.nc"\nurl = "https://e.org/x.nc"\n',
                 "not toml ="):
        assert client.post("/cubes", json={"pipeline_toml": toml}, headers=AS_ADMIN).status_code == 400
    assert client.get("/cubes/" + "0" * 64).status_code == 404
    # Not an id, and no official cube of that name
    assert client.post("/submit_job", json={"model_name": "toy", "input_dataset": "cube://nope"}).status_code == 404
    assert client.post("/submit_job", json={"model_name": "toy", "input_dataset": "cube://No/pe"}).status_code == 400


def _ready_cube(redis, cid="a" * 64):
    import json

    state = {
        "id": cid, "name": "demo", "status": "ready", "built_at": "2026-12-24T00:08:56+00:00",
        "variables": ["forest"], "cube_sha256": "b" * 64, "values_sha256": "c" * 64, "disscube": "0.6.1",
        "grid": {"epsg": 10857, "width": 2, "height": 3, "transform": [10.0, 0, 0, 0, -10.0, 30.0],
                 "bounds": [0, 0, 20, 30]},
        "bands": [{"name": "forest", "data_type": "float64", "nodata": "nan", "source": "lc"}],
        "bbox_wgs84": [-74.0, -34.0, -34.0, 5.0],
        "s3_uri": f"s3://dissmodel-outputs/cubes/{cid}/cube.tif",
        "pipeline_toml": '[[source]]\nid = "lc"\ntype = "file"\npath = "a.nc"\n'
                         'url = "https://zenodo.org/a.nc"\nsha256 = "' + "d" * 64 + '"\n',
    }
    redis.set(f"cube:{cid}", json.dumps(state))
    return state


def test_stac_catalog_of_cubes(api):
    client, redis, _ = api
    cube = _ready_cube(redis)
    redis.set("cube:" + "e" * 64, '{"id": "' + "e" * 64 + '", "status": "building"}')

    root = client.get("/stac").json()
    assert root["type"] == "Catalog" and any(link["rel"] == "child" for link in root["links"])
    coll = client.get("/stac/collections/cubes").json()
    assert coll["extent"]["spatial"]["bbox"] == [cube["bbox_wgs84"]]

    items = client.get("/stac/collections/cubes/items")
    assert items.headers["content-type"].startswith("application/geo+json")
    assert [f["id"] for f in items.json()["features"]] == [cube["id"]]

    it = client.get(f"/stac/collections/cubes/items/{cube['id']}").json()
    assert it["properties"]["proj:code"] == "EPSG:10857"
    assert it["properties"]["dissmodel:uri"] == f"cube://{cube['id']}"
    data = it["assets"]["data"]
    assert data["bands"][0]["name"] == "forest"
    assert data["file:checksum"] == "1220" + "b" * 64
    assert "X-Amz-Signature" in data["href"]
    src = [link for link in it["links"] if link["rel"] == "derived_from"]
    assert src == [{"rel": "derived_from", "href": "https://zenodo.org/a.nc", "title": "lc",
                    "file:checksum": "1220" + "d" * 64}]
    assert client.get("/stac/collections/cubes/items/" + "e" * 64).status_code == 404
    assert client.get("/stac", headers={"X-API-Key": "wrong"}).status_code == 403


def test_cube_left_building_by_a_gone_worker(api):
    import json

    client, redis, _ = api
    cube = client.post("/cubes", json={"pipeline_toml": CUBE_TOML}, headers=AS_ADMIN).json()
    cid = cube["id"]
    redis.delete("queue:cubes")
    state = json.loads(redis.get(f"cube:{cid}"))
    state.update(status="building", worker="12f326a1c7ad")
    redis.set(f"cube:{cid}", json.dumps(state))
    redis.rpush("queue:processing:cubes:12f326a1c7ad", f"build:{cid}")

    # While its worker runs: neither rebuilt nor deleted
    redis.set("cube-worker:alive:12f326a1c7ad", "now", ex=60)
    assert "stale" not in client.get(f"/cubes/{cid}").json()
    assert client.post("/cubes?rebuild=true", json={"pipeline_toml": CUBE_TOML},
                       headers=AS_ADMIN).json()["status"] == "building"
    assert client.delete(f"/cubes/{cid}", headers=AS_ADMIN).status_code == 409

    # Its worker is gone (container recreated): stale, and rebuild takes it
    redis.delete("cube-worker:alive:12f326a1c7ad")
    assert client.get(f"/cubes/{cid}").json()["stale"] is True
    assert client.post("/cubes", json={"pipeline_toml": CUBE_TOML},
                       headers=AS_ADMIN).json()["status"] == "building"   # no rebuild: unchanged
    r = client.post("/cubes?rebuild=true", json={"pipeline_toml": CUBE_TOML}, headers=AS_ADMIN)
    assert r.json()["status"] == "pending"
    assert redis.lrange("queue:cubes", 0, -1) == [f"build:{cid}"]
    assert not redis.exists("queue:processing:cubes:12f326a1c7ad")


def test_stale_cube_can_be_deleted(api):
    import json

    client, redis, _ = api
    cid = client.post("/cubes", json={"pipeline_toml": CUBE_TOML}, headers=AS_ADMIN).json()["id"]
    state = json.loads(redis.get(f"cube:{cid}"))
    state.update(status="building", worker="gone")
    redis.set(f"cube:{cid}", json.dumps(state))
    assert client.delete(f"/cubes/{cid}", headers=AS_ADMIN).status_code == 200
    assert redis.lrange("queue:cubes", 0, 0) == [f"delete:{cid}"]
