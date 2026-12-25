"""Opt-in acceptance against an already deployed sandboxd Serve application."""

import os
import sys
import time
from uuid import uuid4

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("TEST_SANDBOXD_LIVE") != "1",
    reason="requires a dedicated Linux Ray Worker",
)


def eventually(check, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.25)
    raise AssertionError(f"Timed out waiting for {check}")


def test_http_round_trip_and_host_death():
    import httpx

    import ray
    from ray._private.state import available_resources_per_node
    from ray.experimental import internal_kv as kv
    from ray.experimental.sandbox.backend.sandboxd import NodeClient, instance_id
    from ray.experimental.sandbox.backend.sandboxd_lifecycle import Lease
    from ray.experimental.sandbox.http.host import SandboxHost
    from ray.experimental.sandbox.http.resolver import _sandbox_name_for_token
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

    ns = os.environ["SANDBOXD_TEST_NAMESPACE"]
    image = os.environ.get("SANDBOXD_TEST_IMAGE", "docker.io/library/python:3.12-slim")
    ray.init(address="auto")
    nodes = [
        n["NodeID"]
        for n in ray.nodes()
        if n["Alive"] and n["Resources"].get("sandboxd_runsc")
    ]
    assert len(nodes) == 1, "Use one idle sandboxd Worker for resource accounting"
    (node,) = nodes
    pinned = NodeAffinitySchedulingStrategy(node_id=node, soft=False)

    @ray.remote(num_cpus=0)
    def direct_runtime_round_trip(image):
        from ray.experimental.sandbox import SandboxRuntime

        runtime = SandboxRuntime(backend="sandboxd")
        sid = runtime.create(image, cpu=1, memory="256Mi", timeout_seconds=120)
        try:
            runtime.write_file(sid, "/tmp/direct-check", "hello")
            result = runtime.exec(
                sid, ["/bin/sh", "-c", "cat /tmp/direct-check; exit 7"]
            )
            assert (result.stdout, result.exit_code) == ("hello", 7)
            assert runtime.read_file(sid, "/tmp/direct-check") == b"hello"
            checkpoint = runtime.checkpoint(
                sid, leave_running=False, timeout_seconds=120
            )
            try:
                restored = runtime.restore(checkpoint, timeout_seconds=120)
                try:
                    assert restored != sid
                    assert runtime.read_file(restored, "/tmp/direct-check") == b"hello"
                    result = runtime.exec(restored, ["cat", "/tmp/direct-check"])
                    assert (result.stdout, result.exit_code) == ("hello", 0)
                finally:
                    runtime.delete(restored)
            finally:
                runtime.delete_checkpoint(checkpoint)
        finally:
            runtime.delete(sid)
        client = NodeClient()
        try:
            # lookup checks ownership on presence. Any returned row (including
            # a foreign one) must fail this post-delete assertion.
            assert client.lookup(sid, "") is None
            assert client.lookup(restored, "") is None
        finally:
            client.channel.close()

    ray.get(
        direct_runtime_round_trip.options(scheduling_strategy=pinned).remote(image),
        timeout=420,
    )

    @ray.remote(num_cpus=0)
    def in_inventory(sandbox_id, owner):
        client = NodeClient()
        try:
            return client.lookup(instance_id(sandbox_id, ns), owner) is not None
        finally:
            client.channel.close()

    def present(sandbox_id, owner):
        return ray.get(
            in_inventory.options(scheduling_strategy=pinned).remote(sandbox_id, owner),
            timeout=10,
        )

    def available():
        resources = available_resources_per_node()[node]
        return tuple(
            resources.get(key, 0) for key in ("CPU", "memory", "sandboxd_runsc")
        )

    baseline = available()

    def reserved():
        cpu, memory, marker = available()
        return (
            cpu <= baseline[0] - 0.5
            and memory <= baseline[1] - 128 * 1024**2
            and marker < baseline[2]
        )

    base = (
        os.environ.get("SANDBOXD_TEST_URL", "http://127.0.0.1:8000").rstrip("/")
        + "/api/v1/sandboxes"
    )
    headers = {"Authorization": "Bearer " + os.environ["SANDBOXD_TEST_TOKEN"]}
    with httpx.Client(headers=headers, timeout=75) as client:
        created = client.post(
            base,
            json={
                "image": image,
                "client_token": uuid4().hex,
                "start_timeout_seconds": 120,
                "resources": {
                    "cpu_request": 0.5,
                    "cpu_limit": 1,
                    "memory_request_mb": 128,
                    "memory_limit_mb": 256,
                },
            },
        )
        assert created.status_code == 202, created.text
        sandbox_id = created.json()["sandbox_id"]
        url = base + "/" + sandbox_id
        try:

            def ready():
                info = (
                    client.get(url, params={"wait_seconds": 2})
                    .raise_for_status()
                    .json()
                )
                assert info["status"] not in ("error", "terminated"), info
                return info["status"] == "running"

            eventually(ready, timeout=150)
            binding = Lease(ns, sandbox_id).binding()
            assert binding["node"] == node and present(sandbox_id, binding["owner"])
            eventually(reserved)
            path = {"path": "/tmp/ray-check"}
            client.put(
                url + "/files", params=path, content=b"before\n"
            ).raise_for_status()
            started = (
                client.post(
                    url + "/execs",
                    json={
                        "command": "printf 'after\\n' >> /tmp/ray-check; cat /tmp/ray-check; exit 7",
                        "shell": "/bin/sh",
                    },
                )
                .raise_for_status()
                .json()
            )

            def completed():
                job = (
                    client.get(
                        url + "/execs/" + started["exec_id"], params={"wait_seconds": 2}
                    )
                    .raise_for_status()
                    .json()
                )
                assert job["status"] in ("running", "completed"), job
                return job if job["status"] == "completed" else None

            job = eventually(completed)
            assert (job["stdout"], job["stderr"], job["exit_code"]) == (
                "before\nafter\n",
                "",
                7,
            )
            assert (
                client.get(url + "/files", params=path).raise_for_status().content
                == b"before\nafter\n"
            )
        finally:
            eventually(
                lambda: (
                    client.delete(url).raise_for_status().json()["status"]
                    == "terminated"
                )
            )
    eventually(lambda: not present(sandbox_id, binding["owner"]))
    eventually(lambda: available() == baseline)

    # Pause the real SandboxHost exactly between successful guest readiness
    # and publication. This subclass exists only in the acceptance driver.
    token = uuid4().hex
    sandbox_id = _sandbox_name_for_token(token)
    signal_key = "ready/" + sandbox_id

    class PausedHost(SandboxHost):
        def _set_status(self, status):
            if status == "running":
                kv._internal_kv_put(signal_key, b"1", namespace=ns)
                time.sleep(120)
            super()._set_status(status)

    host = (
        ray.remote(PausedHost)
        .options(
            name=sandbox_id,
            namespace=ns,
            lifetime="detached",
            num_cpus=0.5,
            memory=128 * 1024**2,
            resources={"sandboxd_runsc": 0.001},
        )
        .remote(
            sandbox_id=sandbox_id,
            spec=dict(
                image=image,
                network="none",
                cpu_limit=1,
                memory_limit_mb=256,
                ttl_seconds=300,
                start_timeout_seconds=120,
            ),
            settings=dict(
                backend="sandboxd",
                namespace=ns,
                max_output_bytes=1024,
                max_file_bytes=1024,
                max_exec_timeout_seconds=30,
            ),
        )
    )
    with httpx.Client(headers=headers, timeout=75) as client:
        try:
            host.boot.remote()
            eventually(
                lambda: kv._internal_kv_get(signal_key, namespace=ns), timeout=150
            )
            owner = Lease(ns, sandbox_id).binding()["owner"]
            assert present(sandbox_id, owner)
            eventually(reserved)
            ray.kill(host)

            def actor_gone():
                try:
                    ray.get_actor(sandbox_id, namespace=ns)
                except ValueError:
                    return True
                return False

            eventually(actor_gone)
            retry = client.post(
                base,
                json=dict(
                    client_token=token,
                    image=image,
                    resources=dict(cpu_limit=1, memory_limit_mb=256),
                ),
            )
            assert retry.status_code == 409, retry.text
            eventually(lambda: not present(sandbox_id, owner))
            eventually(lambda: available() == baseline)
            assert actor_gone()
        finally:
            url = base + "/" + sandbox_id
            eventually(lambda: client.delete(url).json().get("status") == "terminated")
            kv._internal_kv_del(signal_key, namespace=ns)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
