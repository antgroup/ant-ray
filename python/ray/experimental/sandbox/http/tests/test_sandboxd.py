import asyncio
import json
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import grpc
import pytest
from fastapi.testclient import TestClient

from ray.experimental.sandbox.backend import (
    sandboxd as sd,
    sandboxd_lifecycle as leases,
    sandboxd_wire_pb2 as wire,
)
from ray.experimental.sandbox.backend.base import BaseSandboxBackend, SandboxStatus
from ray.experimental.sandbox.config import SandboxConfig
from ray.experimental.sandbox.exceptions import (
    SandboxFileTooLargeError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.http import host as host_module
from ray.experimental.sandbox.http.app import build_app, create_app
from ray.experimental.sandbox.http.schemas import SandboxAPISettings
from ray.experimental.sandbox.runtime import SandboxRuntime

ID = "sb-" + "a" * 22
NODE = "1" * 56
SPEC = {
    "image": "registry.test/python:3",
    "network": "none",
    "cpu_limit": 1,
    "memory_limit_mb": 96,
    "env": {"X": "value"},
    "start_timeout_seconds": 10,
    "ttl_seconds": 60,
}


class Unavailable(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.UNAVAILABLE


@pytest.fixture
def store(monkeypatch):
    entries = {}

    def put(key, value, *, namespace, overwrite):
        assert not overwrite
        pair = namespace, key
        exists = pair in entries
        entries.setdefault(pair, value)
        return exists

    monkeypatch.setattr(leases.kv, "_internal_kv_put", put)
    monkeypatch.setattr(
        leases.kv,
        "_internal_kv_get",
        lambda key, namespace: entries.get((namespace, key)),
    )
    monkeypatch.setattr(
        leases.kv,
        "_internal_kv_del",
        lambda key, namespace: entries.pop((namespace, key), None),
    )
    return entries


@pytest.fixture
def node(monkeypatch, store, tmp_path):
    fake = Mock(root=tmp_path)
    monkeypatch.setattr(sd, "image_workdir", lambda root, instance: str(tmp_path))
    monkeypatch.setattr(sd, "NodeClient", lambda: fake)
    ctx = SimpleNamespace(get_actor_id=lambda: "actor", get_node_id=lambda: NODE)
    monkeypatch.setattr(leases.ray, "get_runtime_context", lambda: ctx)
    return fake


CONFIG = SandboxConfig(
    image=SPEC["image"],
    network="none",
    cpu=1,
    memory="96Mi",
    env=SPEC["env"],
    timeout_seconds=10,
)
INSTANCE = sd.instance_id(ID, "test")


def managed_backend():
    return sd.SandboxdSandboxBackend(lease=leases.Lease("test", ID), host_ttl=60)


def test_start_reconciles_lost_ack_and_gates_readiness(node, monkeypatch):
    backend = managed_backend()
    node.rpc.side_effect = Unavailable()
    node.lookup.return_value = wire.Status(id=INSTANCE, labels={sd.OWNER: "actor"})
    probe = AsyncMock(return_value=b"ready\n")
    monkeypatch.setattr(sd.Guest, "call", probe)
    assert backend.create_sandbox(CONFIG) == INSTANCE
    method, req, response, timeout = node.rpc.call_args.args
    assert (method, response, timeout) == ("Start", wire.StartResponse, 10)
    assert req.runtime == "runsc" and req.sandbox_id == INSTANCE
    assert req.rootfs.type == 1 and req.rootfs.image_url == SPEC["image"]
    assert dict(req.resources) == {"CPU": 1000, "Memory": 96}
    assert (
        req.network_policy.traffic.default_action
        == req.network_policy.dns.default_action
        == 2
    )
    assert dict(req.labels) == {sd.OWNER: "actor"} and dict(req.envs) == SPEC["env"]
    node.verify_limits.assert_called_once_with(INSTANCE, CONFIG)
    probe.assert_awaited_once()
    with pytest.raises(RuntimeError, match="already claimed"):
        managed_backend().create_sandbox(CONFIG)
    node.rpc.assert_called_once()


def test_delete_races_start_then_original_node_recovers(node, monkeypatch):
    backend = managed_backend()
    received, respond = threading.Event(), threading.Event()
    rows = []

    def rpc(method, req, response, timeout):
        if method == "Start":
            received.set()
            assert respond.wait(5)
            rows.append(
                wire.Status(id=req.sandbox_id, runtime="runsc", labels=req.labels)
            )
            raise Unavailable()
        assert method == "Delete" and req.id == INSTANCE
        rows.clear()

    node.rpc.side_effect = rpc
    node.lookup.side_effect = lambda *_: next(iter(rows), None)
    monkeypatch.setattr(
        sd.Guest, "call", AsyncMock(side_effect=RuntimeError("probe unavailable"))
    )

    async def run():
        start = asyncio.create_task(asyncio.to_thread(backend.create_sandbox, CONFIG))
        assert await asyncio.to_thread(received.wait, 5)
        lease = leases.Lease("test", ID)
        lease.stop()
        assert not sd.reclaim(node, lease, INSTANCE, "actor")
        assert lease.binding()["node"] == NODE
        respond.set()
        with pytest.raises(RuntimeError, match="probe unavailable"):
            await start
        assert sd.reclaim(node, lease, INSTANCE, "actor")
        assert not rows

    asyncio.run(run())


def test_cleanup_uses_claimed_namespace_and_supports_legacy_claims(node, monkeypatch):
    monkeypatch.setattr(leases, "NodeClient", lambda: node)
    node.lookup.return_value = None
    for namespace in ("test", "other"):
        lease = leases.Lease(namespace, ID)
        lease.claim(NODE, "actor", 60)
        lease.mark_known()
        binding = lease.binding()
        assert leases._cleanup._function(namespace, ID, binding)
        node.lookup.assert_called_with(sd.instance_id(ID, namespace), "actor")
    assert sd.instance_id(ID, "other") != INSTANCE
    del binding["instance"]
    assert leases._cleanup._function("other", ID, binding)
    node.lookup.assert_called_with("sbox-" + ID, "actor")


def test_missing_before_start_ack_is_not_cleanup_confirmation(node):
    lease = leases.Lease("test", ID)

    def old_list_result(*args):
        lease.mark_known()  # concurrent successful Start, after the List snapshot
        return None

    node.lookup.side_effect = old_list_result
    assert not sd.reclaim(node, lease, INSTANCE, "actor")


def test_cancel_before_dispatch(node):
    node.lookup.return_value = None
    backend = managed_backend()
    leases.Lease("test", ID).stop()
    with pytest.raises(sd.SandboxError, match="cancelled"):
        backend.create_sandbox(CONFIG)
    node.rpc.assert_not_called()


def test_wrong_owner_never_deleted(monkeypatch):
    client = object.__new__(sd.NodeClient)
    client.rpc = Mock(
        return_value=wire.ListResponse(
            sandboxes=[
                wire.Status(
                    id="sbox-" + ID, runtime="runsc", labels={sd.OWNER: "foreign"}
                )
            ]
        )
    )
    with pytest.raises(sd.SandboxError, match="ownership"):
        sd.reclaim(client, Mock(), "sbox-" + ID, "actor")
    assert client.rpc.call_args.args[0] == "List"
    client.rpc.assert_called_once()


def test_limit_verification_requires_live_quota_and_bytes(tmp_path, monkeypatch):
    client = object.__new__(sd.NodeClient)
    client.root = tmp_path
    bundle = tmp_path / "containers" / "sbox-unit"
    bundle.mkdir(parents=True)
    (bundle / "config.json").write_text(
        json.dumps({"linux": {"cgroupsPath": "/pool/slot"}})
    )
    group = tmp_path / "pool/slot"
    group.mkdir(parents=True)
    (group / "cpu.max").write_text("100000 100000")
    (group / "memory.max").write_text(str(96 * 1024**2))
    sentry = tmp_path / "proc/42"
    sentry.mkdir(parents=True)
    (sentry / "cgroup").write_text("0::/pool/slot")
    monkeypatch.setattr(
        sd.subprocess,
        "check_output",
        Mock(return_value=b'{"id":"sbox-unit","status":"running","pid":42}'),
    )
    client.verify_limits("sbox-unit", CONFIG, tmp_path, sentry.parent)
    (sentry / "cgroup").write_text("0::/pool/other")
    with pytest.raises(sd.SandboxError, match="outside"):
        client.verify_limits("sbox-unit", CONFIG, tmp_path, sentry.parent)
    (sentry / "cgroup").write_text("0::/pool/slot")
    for name, wrong in [("cpu.max", "max 100000"), ("memory.max", "96000000")]:
        path = group / name
        original = path.read_text()
        path.write_text(wrong)
        with pytest.raises(sd.SandboxError, match="cap differs"):
            client.verify_limits("sbox-unit", CONFIG, tmp_path, sentry.parent)
        path.write_text(original)


def test_http_worker_placement_and_unavailable_node(fake_resolver, monkeypatch, node):
    settings = SandboxAPISettings(backend="sandboxd")
    with pytest.raises(ValueError, match="bearer"):
        create_app(settings, handle_resolver=fake_resolver)
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", "test")
    monkeypatch.setattr(sd.Guest, "call", AsyncMock(return_value=b"ready\n"))
    node.rpc.side_effect = lambda method, req, *args: wire.StartResponse(
        id=req.sandbox_id
    )
    node.lookup.return_value = wire.Status(runtime="runsc", labels={sd.OWNER: "actor"})
    base = "/api/v1/sandboxes"
    body = {
        "image": SPEC["image"],
        "client_token": "token",
        "resources": {
            "cpu_request": 0.5,
            "cpu_limit": 1,
            "memory_request_mb": 32,
            "memory_limit_mb": 96,
            "custom": {"sandboxd_runsc": 0},
        },
        "labels": {sd.OWNER: "untrusted"},
    }
    with TestClient(
        create_app(settings, handle_resolver=fake_resolver),
        headers={"Authorization": "Bearer test"},
    ) as client:
        for override in (
            {"network": "public"},
            {"resources": {}},
            {"resources": {**body["resources"], "disk_limit_mb": 64}},
            {"capabilities": []},
            {"dns": ["8.8.8.8"]},
        ):
            assert client.post(base, json={**body, **override}).status_code == 400
        first = client.post(base, json=body)
        assert first.status_code == 202
        sandbox_id = first.json()["sandbox_id"]
        url = base + "/" + sandbox_id
        for _ in range(5):
            if (
                client.get(url, params={"wait_seconds": 1}).json()["status"]
                == "running"
            ):
                break
        else:
            pytest.fail("guest never ready")
        handle = fake_resolver.handles[sandbox_id]
        handle._actor_id = Mock()
        handle._actor_id.hex.return_value = "actor"
        assert client.post(base, json=body).status_code == 200
        # The first lookup races a winning create that claims between the
        # lookup and the KV read. Retry must resolve the same host.
        with monkeypatch.context() as patch:
            patch.setattr(fake_resolver, "get", Mock(side_effect=[None, handle]))
            retry = client.post(base, json=body)
            assert retry.status_code == 200
            assert retry.json()["sandbox_id"] == sandbox_id
        handle._actor_id.hex.return_value = "replacement"
        assert client.post(base, json=body).status_code == 409
        node.rpc.assert_called_once()
        (opts,) = fake_resolver.create_options
        assert opts["num_cpus"] == 0.5 and opts["memory"] == 32 * 1024**2
        assert opts["resources"]["sandboxd_runsc"] > 0
        assert not fake_resolver.runtimes  # No gVisor factory or pre-pull.
        fake_resolver.handles.clear()
        assert client.get(url).status_code == 503
        assert client.post(base, json=body).status_code == 409
        cleanup = Mock()
        monkeypatch.setattr(leases, "_cleanup", cleanup)
        cleanup.options.return_value.remote = AsyncMock(
            side_effect=[RuntimeError("node down"), True]
        )
        assert client.delete(url).json()["status"] == "terminating"
        strategy = cleanup.options.call_args.kwargs["scheduling_strategy"]
        assert strategy.node_id == NODE and not strategy.soft
        assert (
            leases.Lease(settings.namespace, sandbox_id).binding()["owner"] == "actor"
        )
        assert client.delete(url).json()["status"] == "terminated"
        assert client.post(base, json=body).status_code == 409
        assert len(fake_resolver.create_options) == 1


def test_default_backend():
    assert SandboxAPISettings().backend == "runtime"


def test_detached_actor_releases_reservation_without_boot(node, monkeypatch):
    monkeypatch.setattr(host_module, "_BOOT_DISPATCH_TIMEOUT_SECONDS", 0.01)

    async def run():
        settings = dict(backend="sandboxd", namespace="test")
        host = host_module.SandboxHost(ID, SPEC, settings)
        expired = asyncio.Event()
        monkeypatch.setattr(host, "_self_destruct", expired.set)
        await asyncio.wait_for(expired.wait(), 2)
        await host.boot()  # A delayed RPC cannot start a retired host.
        assert (await host.describe())["status"] == "terminated"
        node.rpc.assert_not_called()

    asyncio.run(run())


def test_delete_during_actor_registration(fake_resolver, monkeypatch, node):
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", "test")
    monkeypatch.setattr(leases.ray, "kill", fake_resolver.kill)
    base = "/api/v1/sandboxes"
    body = dict(
        image=SPEC["image"],
        client_token="registering",
        resources=dict(cpu_limit=1, memory_limit_mb=96),
    )
    app = create_app(
        SandboxAPISettings(backend="sandboxd"), handle_resolver=fake_resolver
    )
    with TestClient(app, headers={"Authorization": "Bearer test"}) as client:
        create = fake_resolver.create

        def delete_before_registration(name, *args, **kwargs):
            # A concurrent DELETE can arrive before the actor name is visible.
            assert client.delete(f"{base}/{name}").json()["status"] == "terminated"
            return create(name, *args, **kwargs)

        monkeypatch.setattr(fake_resolver, "create", delete_before_registration)
        assert client.post(base, json=body).status_code == 409
        assert client.post(base, json=body).status_code == 409
        assert len(fake_resolver.killed) == 1
        assert not fake_resolver.handles
        node.rpc.assert_not_called()


def test_sandboxd_service_requires_authenticated_rest(monkeypatch):
    from ray.experimental.sandbox.http import grpc_app
    from ray.experimental.sandbox.http.grpc_facade import RaySandboxFacade

    opts = {"backend": "sandboxd", "allow_unauthenticated": True}
    monkeypatch.delenv("RAY_SANDBOX_API_TOKEN", raising=False)
    with pytest.raises(ValueError, match="RAY_SANDBOX_API_TOKEN"):
        build_app(opts)
    with pytest.raises(ValueError, match="REST"):
        grpc_app.build_app(opts)
    with pytest.raises(ValueError, match="REST"):
        RaySandboxFacade(SandboxAPISettings(**opts))
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", "test")
    assert build_app(opts) is not None
    client = TestClient(create_app(SandboxAPISettings(**opts)))
    assert client.get("/api/v1/sandboxes").status_code == 401


@pytest.fixture
def guest_stdio(tmp_path, monkeypatch):
    # Validate the runsc boundary, then run the guest helper with the test interpreter.
    real_spawn = asyncio.create_subprocess_exec

    async def spawn(*args, **streams):
        assert args[:4] == (
            "/usr/local/bin/runsc",
            "--root",
            str(tmp_path / "runsc"),
            "exec",
        )
        assert args[4].startswith("sbox-") and args[5] == sd.PYTHON
        return await real_spawn(sys.executable, *args[6:], **streams)

    monkeypatch.delenv("RAY_SANDBOXD_RUNSC", raising=False)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)


@pytest.mark.parametrize("use_env", [False, True])
def test_public_runtime_round_trip(tmp_path, guest_stdio, node, monkeypatch, use_env):
    # Only sandboxd RPCs and the runsc boundary are replaced. Both entry
    # points go through the real runtime, image manager and backend registry.
    monkeypatch.setenv("RAY_SANDBOX_BACKEND", "sandboxd" if use_env else "gvisor")
    runtime = SandboxRuntime() if use_env else SandboxRuntime(backend="sandboxd")
    assert isinstance(runtime.backend, BaseSandboxBackend)
    assert isinstance(runtime.backend, sd.SandboxdSandboxBackend)
    assert runtime.pull_image(SPEC["image"]) == SPEC["image"]
    rows = {}

    def rpc(method, req, *_):
        if method == "Start":
            rows[req.sandbox_id] = wire.Status(
                id=req.sandbox_id, runtime="runsc", labels=req.labels
            )
            return wire.StartResponse(id=req.sandbox_id)
        assert method == "Delete"
        rows.pop(req.id)

    def lookup(sid, owner):
        row = rows.get(sid)
        if row is not None:
            assert row.labels[sd.OWNER] == owner
        return row

    node.rpc.side_effect = rpc
    node.lookup.side_effect = lookup
    sid = runtime.create(SPEC["image"], cpu=0.5, memory="96Mi", shell="/bin/sh")
    sid2 = runtime.create(SPEC["image"], cpu=1, memory="96Mi")
    assert sid != sid2 and runtime.get_status(sid) is SandboxStatus.RUNNING
    assert runtime.backend.get_config(sid).cpu == 0.5
    path = str(tmp_path / "guest path")
    runtime.write_file(sid, path, b"\x00\xff")
    runtime.write_file(sid, path, "test", append=True)
    assert runtime.read_file(sid, path) == b"\x00\xfftest"
    with pytest.raises(SandboxFileTooLargeError):
        runtime.backend.read_file(sid, "/dev/zero", max_bytes=3)
    result = runtime.exec(
        sid, 'printf "$MESSAGE"; printf x >&2; exit 7', env={"MESSAGE": "guest"}
    )
    assert (result.stdout, result.stderr, result.exit_code) == ("guest", "x", 7)
    result = runtime.exec(
        sid, "printf a; printf b >&2; printf c", combine_output=True, max_output_bytes=1
    )
    assert result.output == b"ab" and result.stdout == result.stderr == ""
    with pytest.raises(SandboxTimeoutError):
        runtime.exec(sid, "sleep 10", timeout=0.05)
    for operation in (runtime.pause, runtime.resume):
        with pytest.raises(NotImplementedError):
            operation(sid)
    runtime.delete(sid)
    runtime.delete(sid)
    assert runtime.get_status(sid) is SandboxStatus.TERMINATED
    assert runtime.get_status(sid2) is SandboxStatus.RUNNING
    runtime.delete(sid2)
    assert not rows


@pytest.mark.parametrize(
    "overrides",
    [
        {"cpu": 0},
        {"memory": 0},
        {"memory": "96000001"},
        {"network": "public"},
        {"capabilities": []},
        {"rootless": False},
        {"disk": "10Mi"},
        {"mounts": {"/data": "/data"}},
        {"gpu_ids": ["0"]},
        {"_ignore_cgroups": True},
        {"oom_score_adj": 5},
    ],
)
def test_direct_runtime_rejects_unsupported_limits_and_policy(node, overrides):
    runtime = SandboxRuntime(backend="sandboxd")
    with pytest.raises(sd.SandboxCreationError):
        runtime.create(SPEC["image"], **{"cpu": 1, "memory": "96Mi", **overrides})
    node.rpc.assert_not_called()


def test_unconfirmed_local_start_can_be_deleted_by_id(node, monkeypatch):
    runtime = SandboxRuntime(backend="sandboxd")
    node.rpc.side_effect = Unavailable()
    node.lookup.return_value = None
    monkeypatch.setattr(sd.time, "sleep", lambda _: None)
    with pytest.raises(sd.SandboxCreationError, match="Cleanup pending") as raised:
        runtime.create(SPEC["image"], cpu=1, memory="96Mi")
    sid = raised.value.sandbox_id
    request = node.rpc.call_args.args[1]
    assert sid == request.sandbox_id and node.rpc.call_count == 1
    row = wire.Status(id=sid, runtime="runsc", labels=request.labels)
    node.lookup.side_effect = [row, None]
    node.rpc.side_effect = None
    runtime.delete(sid)
    assert [call.args[0] for call in node.rpc.call_args_list] == ["Start", "Delete"]


def test_rejected_start_preserves_reason_and_finishes_cleanup(node):
    node.rpc.return_value = wire.StartResponse(code=-1, message="image rejected")
    node.lookup.return_value = None
    backend = managed_backend()
    with pytest.raises(sd.SandboxCreationError, match="image rejected") as exc:
        backend.create_sandbox(CONFIG)
    assert not hasattr(exc.value, "sandbox_id")
    assert leases.Lease("test", ID).known()
    assert not backend._instances
    node.rpc.assert_called_once()


@pytest.mark.parametrize(
    "response", [wire.StartResponse(), wire.StartResponse(id="other", code=1)]
)
def test_malformed_start_response_does_not_confirm_absence(node, response):
    node.rpc.return_value = response
    node.lookup.return_value = None
    backend = managed_backend()
    with pytest.raises(sd.SandboxCreationError, match="Cleanup pending"):
        backend.create_sandbox(CONFIG)
    assert not leases.Lease("test", ID).known()
    node.rpc.assert_called_once()


@pytest.mark.parametrize("reported", [True, False])
def test_start_deadline_trailer_distinguishes_lost_result(node, monkeypatch, reported):
    class Deadline(grpc.RpcError):
        def code(self):
            return grpc.StatusCode.DEADLINE_EXCEEDED

        def details(self):
            return "image pull timed out"

        def trailing_metadata(self):
            return (("sandboxd-start-failure", "true"),) if reported else ()

    monkeypatch.setattr(sd.time, "sleep", lambda _: None)
    node.rpc.side_effect = Deadline()
    node.lookup.return_value = None
    backend = managed_backend()
    reason = "image pull timed out" if reported else "Cleanup pending"
    with pytest.raises(sd.SandboxCreationError, match=reason):
        backend.create_sandbox(CONFIG)
    assert leases.Lease("test", ID).known() is reported
    assert bool(backend._instances) is not reported
    node.rpc.assert_called_once()


def test_late_start_is_reclaimed_without_another_call(node, monkeypatch):
    runtime = SandboxRuntime("sandboxd")
    monkeypatch.setattr(sd.time, "sleep", lambda _: None)
    gone = threading.Event()
    row = None

    def rpc(method, req, *_):
        nonlocal row
        if method == "Start":
            raise Unavailable()
        assert method == "Delete" and req.id == row.id
        row = None
        gone.set()

    node.rpc.side_effect = rpc
    node.lookup.side_effect = lambda *_: row
    with pytest.raises(sd.SandboxCreationError, match="Cleanup pending") as exc:
        runtime.create(SPEC["image"], cpu=1, memory="96Mi")
    row = wire.Status(id=exc.value.sandbox_id)
    assert gone.wait(5)
    assert [call.args[0] for call in node.rpc.call_args_list] == ["Start", "Delete"]


def test_sync_runtime_in_running_loop(node, guest_stdio, tmp_path):
    async def run():
        runtime = SandboxRuntime("sandboxd")
        node.rpc.side_effect = lambda method, req, *_: wire.StartResponse(
            id=req.sandbox_id
        )
        node.lookup.return_value = wire.Status()
        sid = runtime.create(SPEC["image"], cpu=1, memory="96Mi")
        assert node.rpc.call_args.args[1].inject_entrypoint == sd.IMAGE_PROCESS_PATH
        assert runtime.exec(sid, ["pwd"]).stdout.strip() == str(tmp_path)
        path = str(tmp_path / "inside-loop")
        runtime.write_file(sid, path, b"ok")
        assert runtime.read_file(sid, path) == b"ok"
        node.lookup.return_value = None
        runtime.delete(sid)

    asyncio.run(run())


@pytest.mark.parametrize("leave_running", [False, True])
def test_checkpoint_restore_round_trip(node, tmp_path, monkeypatch, leave_running):
    runtime = SandboxRuntime("sandboxd")
    monkeypatch.setattr(sd.Guest, "call", AsyncMock(return_value=b"ready\n"))
    rows = {}
    requests = []

    def rpc(method, req, response, timeout):
        requests.append(req)
        if method == "Start":
            rows[req.sandbox_id] = wire.Status(id=req.sandbox_id, labels=req.labels)
            return wire.StartResponse(id=req.sandbox_id)
        if method == "Checkpoint":
            assert req.leave_running == leave_running and req.compress
            assert req.timeout_seconds == 4 and timeout == 3.5
            (Path(req.checkpoint_dir) / "checkpoint.img").write_bytes(b"saved")
            return wire.Empty()
        assert method == "Delete"
        rows.pop(req.id)

    node.rpc.side_effect = rpc
    node.lookup.side_effect = lambda sid, owner: rows.get(sid)
    source = runtime.create(
        SPEC["image"], cpu=1, memory="96Mi", env=SPEC["env"], workdir="/app"
    )
    target = tmp_path / "checkpoint"
    checkpoint = runtime.checkpoint(
        source,
        str(target),
        leave_running=leave_running,
        timeout_seconds=3.5,
        compression="flate-best-speed",
    )
    assert checkpoint == str(target) and checkpoint.node_id
    assert (checkpoint.cpu, checkpoint.memory) == (1, "96Mi")
    assert (source in rows) == leave_running
    assert not requests[0].inject_entrypoint
    manifest = json.loads((target / "manifest.json").read_text())
    assert manifest["backend"] == "sandboxd"
    assert (target / "state" / "checkpoint.img").read_bytes() == b"saved"
    with pytest.raises(sd.SandboxError, match="Cannot restore"):
        runtime.restore(checkpoint, workdir="/elsewhere")
    monkeypatch.setattr(sd, "get_current_node_id", lambda: "another-node")
    with pytest.raises(sd.SandboxError, match="node-local"):
        runtime.restore(checkpoint)
    restored = runtime.restore(checkpoint, remote=True, cpu=2)
    assert restored != source
    request = requests[-1]
    assert request.checkpoint_info.checkpoint_dir == str(target / "state")
    assert request.cwd == "/app" and dict(request.envs) == SPEC["env"]
    assert request.resources["CPU"] == 2000
    assert request.labels[sd.OWNER] != requests[0].labels[sd.OWNER]
    assert node.verify_limits.call_count == 2
    runtime.delete(restored)
    runtime.delete(source)
    runtime.delete_checkpoint(checkpoint)
    assert not target.exists() and not rows


def test_checkpoint_failure_preserves_existing_bundle(node, tmp_path, monkeypatch):
    runtime = SandboxRuntime("sandboxd")
    monkeypatch.setattr(sd.Guest, "call", AsyncMock(return_value=b"ready\n"))
    node.rpc.side_effect = lambda method, req, *_: wire.StartResponse(id=req.sandbox_id)
    node.lookup.return_value = wire.Status()
    sid = runtime.create(SPEC["image"], cpu=1, memory="96Mi")
    with pytest.raises(sd.SandboxError, match="absolute"):
        runtime.checkpoint(sid, "relative", remote=True)
    path = tmp_path / "bundle"
    (path / "state").mkdir(parents=True)
    image = path / "state" / "checkpoint.img"
    image.write_bytes(b"old")
    (path / "manifest.json").write_text(
        json.dumps(
            dict(
                version="1.0",
                sandbox_id=sid,
                backend="sandboxd",
                config={},
            )
        )
    )
    node.rpc.side_effect = OSError("failed to save")
    with pytest.raises(OSError, match="failed to save"):
        runtime.checkpoint(sid, str(path))
    assert image.read_bytes() == b"old"
    assert not list(tmp_path.glob("bundle.tmp.*"))
    node.lookup.return_value = None
    runtime.delete(sid)


def test_published_checkpoint_survives_source_cleanup_failure(
    node, tmp_path, monkeypatch
):
    runtime = SandboxRuntime("sandboxd")
    monkeypatch.setattr(sd.Guest, "call", AsyncMock(return_value=b"ready\n"))
    rows = {}

    def rpc(method, req, *_):
        if method == "Checkpoint":
            (Path(req.checkpoint_dir) / "checkpoint.img").write_bytes(b"saved")
            return wire.Empty()
        if method == "Delete":
            if req.id == source and fail_cleanup:
                raise OSError("cleanup unavailable")
            del rows[req.id]
            return wire.Empty()
        assert method == "Start"
        assert req.inject_entrypoint == sd.IMAGE_PROCESS_PATH and not req.cwd
        rows[req.sandbox_id] = wire.Status(id=req.sandbox_id)
        return wire.StartResponse(id=req.sandbox_id)

    node.lookup.side_effect = lambda sid, owner: rows.get(sid)
    node.rpc.side_effect = rpc
    source = runtime.create(SPEC["image"], cpu=1, memory="96Mi")
    fail_cleanup = True
    with pytest.raises(sd.SandboxError, match="source cleanup is pending") as raised:
        runtime.checkpoint(source, str(tmp_path / "bundle"), leave_running=False)
    checkpoint = raised.value.checkpoint_path
    fail_cleanup = False
    runtime.delete(source)
    with sd._checkpoint_lock(checkpoint, shared=True):
        with pytest.raises(sd.SandboxError, match="in use"):
            runtime.delete_checkpoint(checkpoint)
        restored = runtime.restore(checkpoint)
    assert runtime.backend.get_config(restored).workdir == str(tmp_path)
    runtime.delete(restored)
    monkeypatch.setattr(sd, "image_workdir", lambda *_: "/changed")
    with pytest.raises(sd.SandboxCreationError, match="WORKDIR differs"):
        runtime.restore(checkpoint)
    assert not rows
    runtime.delete_checkpoint(checkpoint)


def test_checkpoint_timeout_keeps_unpublished_state(node, tmp_path, monkeypatch):
    class Deadline(grpc.RpcError):
        def code(self):
            return grpc.StatusCode.DEADLINE_EXCEEDED

        def details(self):
            return "reply lost"

    monkeypatch.setattr(sd.Guest, "call", AsyncMock(return_value=b"ready\n"))
    runtime = SandboxRuntime("sandboxd")
    node.rpc.side_effect = lambda method, req, *_: wire.StartResponse(id=req.sandbox_id)
    node.lookup.return_value = wire.Status()
    sid = runtime.create(SPEC["image"], cpu=1, memory="96Mi")
    target = tmp_path / "snapshot"
    node.rpc.side_effect = Deadline()
    with pytest.raises(SandboxTimeoutError, match="reply lost"):
        runtime.checkpoint(sid, str(target))
    assert not target.exists()
    (staging,) = tmp_path.glob("snapshot.tmp.*")
    assert (staging / "state").is_dir()
    node.lookup.return_value = None
    runtime.delete(sid)


def test_worker_env_cannot_bypass_managed_placement(monkeypatch):
    from ray.experimental.sandbox.http.host import SandboxHost

    monkeypatch.setenv("RAY_SANDBOX_BACKEND", "sandboxd")
    host = SandboxHost(ID, {"image": SPEC["image"]}, {})
    asyncio.run(host.boot())
    info = asyncio.run(host.describe())
    assert info["status"] == "error" and "service builder" in info["error"]


def test_http_guest_io(fake_resolver, monkeypatch, node, guest_stdio, tmp_path):
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", "test")
    node.rpc.side_effect = lambda method, req, *args: wire.StartResponse(
        id=req.sandbox_id
    )
    node.lookup.return_value = wire.Status(runtime="runsc", labels={sd.OWNER: "actor"})
    settings = SandboxAPISettings(
        backend="sandboxd", max_file_bytes=8, max_output_bytes=8
    )
    app = create_app(settings, handle_resolver=fake_resolver)
    with TestClient(app, headers={"Authorization": "Bearer test"}) as client:
        base = "/api/v1/sandboxes"
        info = (
            client.post(
                base,
                json={
                    "image": SPEC["image"],
                    "resources": {"cpu_limit": 1, "memory_limit_mb": 96},
                },
            )
            .raise_for_status()
            .json()
        )
        url = base + "/" + info["sandbox_id"]
        for _ in range(5):
            if (
                client.get(url, params={"wait_seconds": 2}).json()["status"]
                == "running"
            ):
                break
        else:
            pytest.fail("guest did not become ready")
        path = str(tmp_path / "guest-file")
        assert (
            client.put(
                url + "/files", params={"path": path}, content=b"one"
            ).status_code
            == 204
        )
        cmd = (
            client.post(
                url + "/execs",
                json={
                    "command": 'printf two >> "$FILE"; cat "$FILE"; exit 7',
                    "env": {"FILE": path},
                    "shell": "/bin/sh",
                },
            )
            .raise_for_status()
            .json()
        )
        result = (
            client.get(url + "/execs/" + cmd["exec_id"], params={"wait_seconds": 5})
            .raise_for_status()
            .json()
        )
        assert (result["stdout"], result["stderr"], result["exit_code"]) == (
            "onetwo",
            "",
            7,
        )
        assert client.get(url + "/files", params={"path": path}).content == b"onetwo"
        client.put(
            url + "/files", params={"path": path, "append": "true"}, content=b"extra"
        ).raise_for_status()
        assert client.get(url + "/files", params={"path": path}).status_code == 413


def test_sweep_orphan_after_start_before_publishing_running(store, monkeypatch):
    service = leases.Lifecycle("test", Mock())
    lease = service.lease(ID)
    owner = leases.ray.ActorID.from_random()
    lease.claim(NODE, owner.hex(), 600)
    lease.mark_known()

    monkeypatch.setattr(leases.ray, "get_actor", Mock(side_effect=ValueError("dead")))
    gcs = Mock()
    gcs.async_get_all_actor_info = AsyncMock(
        return_value={owner: leases.ActorTableData(state=leases.ActorTableData.DEAD)}
    )
    monkeypatch.setattr(leases.kv, "internal_kv_get_gcs_client", lambda: gcs)
    dispatch = Mock()
    dispatch.options.return_value.remote = AsyncMock(return_value=True)
    monkeypatch.setattr(leases, "_cleanup", dispatch)
    asyncio.run(service.reap(ID))
    gcs.async_get_all_actor_info.assert_awaited_once_with(actor_id=owner, timeout=3)
    strategy = dispatch.options.call_args.kwargs["scheduling_strategy"]
    assert strategy.node_id == NODE and not strategy.soft
    args = dispatch.options.return_value.remote.call_args.args
    assert args[:2] == ("test", ID) and args[2]["owner"] == owner.hex()
    assert lease.binding() is None and lease.stopped()


@pytest.mark.parametrize(
    "state",
    [None, "ALIVE", "RESTARTING", "PENDING_CREATION", "DEAD"],
)
def test_sweep_preserves_unconfirmed_or_restartable_owner(store, monkeypatch, state):
    service = leases.Lifecycle("test", Mock())
    lease = service.lease(ID)
    owner = leases.ray.ActorID.from_random()
    lease.claim(NODE, owner.hex(), 600)
    monkeypatch.setattr(
        leases.ray, "get_actor", Mock(side_effect=ValueError("missing"))
    )
    records = {}
    if state is not None:
        records[owner] = leases.ActorTableData(
            state=getattr(leases.ActorTableData, state),
            max_restarts=int(state == "DEAD"),
        )
    gcs = Mock(async_get_all_actor_info=AsyncMock(return_value=records))
    monkeypatch.setattr(leases.kv, "internal_kv_get_gcs_client", lambda: gcs)
    dispatch = Mock()
    monkeypatch.setattr(leases, "_cleanup", dispatch)
    asyncio.run(service.reap(ID))
    assert not lease.stopped() and lease.binding()["owner"] == owner.hex()
    dispatch.options.assert_not_called()


@pytest.mark.parametrize("other_replica_finished", [True, False])
def test_cleanup_finishes_after_poll_timeout(
    store, monkeypatch, other_replica_finished
):
    service = leases.Lifecycle("test", Mock())
    lease = service.lease(ID)
    lease.claim(NODE, "actor", 600)
    monkeypatch.setattr(leases, "_CLEANUP_WAIT_SECONDS", 0.01)
    dispatch = Mock()
    monkeypatch.setattr(leases, "_cleanup", dispatch)

    async def run():
        cleanup = asyncio.get_running_loop().create_future()
        dispatch.options.return_value.remote.return_value = cleanup
        assert not await service.delete(ID, None)
        assert not await service.delete(ID, None)
        dispatch.options.assert_called_once()
        assert not cleanup.cancelled()
        task = service.pending[ID]
        if other_replica_finished:
            lease.finish()
        cleanup.set_result(True)
        assert await task
        assert ID not in service.pending
        assert lease.binding() is None

    asyncio.run(run())


@pytest.mark.parametrize("expired", [False, True])
def test_sweep_honors_delete_and_ttl_for_live_hosts(store, monkeypatch, expired):
    resolver = Mock()
    handle = resolver.get.return_value
    handle._actor_id.hex.return_value = "actor"
    service = leases.Lifecycle("test", resolver)
    lease = service.lease(ID)
    lease.claim(NODE, "actor", -1 if expired else 60)
    if not expired:
        lease.stop()
    dispatch = Mock()
    dispatch.options.return_value.remote = AsyncMock(return_value=True)
    monkeypatch.setattr(leases, "_cleanup", dispatch)
    kill = Mock()
    monkeypatch.setattr(leases.ray, "kill", kill)
    asyncio.run(service.reap(ID))
    kill.assert_called_once_with(handle)
    assert lease.binding() is None and lease.stopped()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
