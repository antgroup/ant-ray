"""Node-local sandboxd lifecycle adapter. Only a trusted Ray Worker may use it."""

import asyncio
import json
import os
import re
import stat
import subprocess
import sys
import time
from dataclasses import dataclass
from decimal import Decimal
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Union
from uuid import uuid4

import grpc

from ray.experimental.sandbox.backend import sandboxd_wire_pb2 as wire
from ray.experimental.sandbox.backend.base import (
    BaseSandboxBackend,
    PassthroughImageManager,
    SandboxStatus,
)
from ray.experimental.sandbox.backend.sandboxd_guest import PYTHON, Guest
from ray.experimental.sandbox.config import SandboxConfig, parse_memory_bytes
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxNotFoundError,
)

if TYPE_CHECKING:
    from ray.experimental.sandbox.backend.sandboxd_lifecycle import Lease

OWNER = "ray-sandbox-owner"


def instance_id(sandbox_id):
    if not re.fullmatch(r"sb-[0-9a-f]{22}", sandbox_id):
        raise ValueError("Invalid Ray sandbox ID")
    return "sbox-" + sandbox_id


def _memory_mib(memory):
    size = parse_memory_bytes(memory) or 0
    mib, remainder = divmod(size, 1024**2)
    if mib <= 0 or remainder:
        raise SandboxCreationError(
            "sandboxd requires a positive memory limit in whole MiB"
        )
    return mib


def start_request(instance, owner, config):
    request = wire.StartRequest(
        sandbox_id=instance,
        runtime="runsc",
        rootfs=wire.Rootfs(type=1, image_url=config.image),
        command=[PYTHON, "-I", "-S", "-c", "import signal; signal.pause()"],
        cwd=config.workdir or "/",
        envs=config.env,
        resources={
            "CPU": float(Decimal(str(config.cpu)) * 1000),
            "Memory": _memory_mib(config.memory),
        },
        labels={OWNER: owner},
    )
    request.network_policy.traffic.default_action = 2
    request.network_policy.dns.default_action = 2
    return request


class NodeClient:
    def __init__(self):
        if sys.platform != "linux":
            raise SandboxError("sandboxd requires a Linux Worker")
        socket = os.environ.get("RAY_SANDBOXD_SOCKET", "/run/sandboxd/sandboxd.sock")
        if not Path(socket).is_absolute():
            raise SandboxError("sandboxd requires an absolute Unix socket path")
        socket = Path(socket)
        mode = socket.stat().st_mode
        if not stat.S_ISSOCK(mode) or (
            mode & stat.S_IWOTH
            and all(p.stat().st_mode & stat.S_IXOTH for p in socket.parents)
        ):
            raise SandboxError("sandboxd requires a private Unix management socket")
        self.channel = grpc.insecure_channel(
            "unix:" + str(socket), options=[("grpc.enable_retries", 0)]
        )
        self.root = Path(os.environ.get("RAY_SANDBOXD_ROOT", "/var/lib/sandboxd/root"))

    def rpc(self, method, request, response, timeout):
        call = self.channel.unary_unary(
            "/runtime.v1.SandboxService/" + method,
            request_serializer=type(request).SerializeToString,
            response_deserializer=response.FromString,
        )
        return call(request, timeout=timeout)

    def lookup(self, instance, owner):
        try:
            rows = self.rpc(
                "List", wire.Id(id=instance), wire.ListResponse, 3
            ).sandboxes
        except grpc.RpcError as exc:
            if exc.code() == grpc.StatusCode.NOT_FOUND:
                return None
            raise
        if (
            len(rows) != 1
            or rows[0].id != instance
            or rows[0].runtime != "runsc"
            or rows[0].labels.get(OWNER) != owner
        ):
            raise SandboxError("Cannot establish sandboxd instance ownership")
        return rows[0]

    def verify_limits(
        self, instance, config, cgroups=Path("/sys/fs/cgroup"), proc=Path("/proc")
    ):
        # List does not populate SandboxStatus.resources in the pinned server.
        # The bundle records the allocated (possibly pooled) cgroup path.
        bundle = json.loads(
            (self.root / "containers" / instance / "config.json").read_bytes()
        )
        path = Path(bundle["linux"].get("cgroupsPath", ""))
        if not path.is_absolute() or path == Path("/") or ".." in path.parts:
            raise SandboxError("Missing per-sandbox cgroup")
        state = json.loads(
            subprocess.check_output(
                [
                    os.environ.get("RAY_SANDBOXD_RUNSC", "/usr/local/bin/runsc"),
                    "--root",
                    str(self.root / "runsc"),
                    "state",
                    instance,
                ],
                timeout=5,
            )
        )
        if (
            state["id"] != instance
            or state["status"] != "running"
            or int(state["pid"]) <= 1
        ):
            raise SandboxError("Could not identify the running runsc sentry")
        membership = (proc / str(int(state["pid"])) / "cgroup").read_text().splitlines()
        if not any(
            line.startswith("0::") and Path(line[3:]).is_relative_to(path)
            for line in membership
        ):
            raise SandboxError("runsc sentry is outside the allocated cgroup")
        group = cgroups / path.relative_to("/")
        quota, period = (group / "cpu.max").read_text().split()
        memory = (group / "memory.max").read_text().strip()
        if (
            quota == "max"
            or int(quota) != Decimal(str(config.cpu)) * int(period)
            or memory != str(parse_memory_bytes(config.memory))
        ):
            raise SandboxError(
                "Worker cgroup v2 CPU or memory cap differs from requested limit"
            )


def reclaim(client, lease, instance, owner):
    """A missing entry is conclusive only once Start's outcome is known."""
    for _ in range(3):
        known_before_list = lease.known()
        current = client.lookup(instance, owner)
        if current is None:
            return known_before_list
        lease.mark_known()
        try:
            client.rpc("Delete", wire.Id(id=instance), wire.Empty, 5)
        except grpc.RpcError as exc:
            if exc.code() not in (
                grpc.StatusCode.NOT_FOUND,
                grpc.StatusCode.UNAVAILABLE,
                grpc.StatusCode.DEADLINE_EXCEEDED,
            ):
                raise
    return client.lookup(instance, owner) is None


class _LocalStartOutcome:
    """A direct SandboxRuntime owns its instances within the calling process."""

    def __init__(self):
        self._known = False

    def known(self):
        return self._known

    def mark_known(self):
        self._known = True


@dataclass
class _Instance:
    guest: Guest
    owner: str
    outcome: Union[_LocalStartOutcome, "Lease"]
    ready: bool = False


class SandboxdSandboxBackend(BaseSandboxBackend):
    """Create runsc guests through the worker's private sandboxd daemon.

    A standalone runtime owns all the IDs it creates. A service host supplies
    a GCS lease so another process can reconcile Start and delete on its node.
    """

    checkpoint_format = "sandboxd"

    def __init__(self, *, lease=None, host_ttl=None):
        super().__init__(PassthroughImageManager())
        self._lease = lease
        self._host_ttl = host_ttl
        self._instances = {}

    @cached_property
    def client(self):
        return NodeClient()

    def check_resources(self, cpu=0.0, memory=0):
        if cpu <= 0:
            raise SandboxCreationError("sandboxd requires a positive CPU limit")
        _memory_mib(memory)

    def create_sandbox(self, config: SandboxConfig) -> str:
        self.check_resources(config.cpu, config.memory)
        if config.network != "none":
            raise SandboxCreationError("sandboxd requires network=none")
        if config.capabilities is not None or not config.rootless:
            raise SandboxCreationError(
                "sandboxd uses node-managed capabilities and credentials"
            )
        if (
            config.gpu_ids
            or config.mounts
            or parse_memory_bytes(config.disk)
            or config.oom_score_adj is not None
            or config._oci_spec_transform_fn
            or config._ignore_cgroups
        ):
            raise SandboxCreationError(
                "sandboxd does not support GPUs, mounts, disk limits, OOM adjustment or OCI/cgroup overrides"
            )
        if config.timeout_seconds <= 0:
            raise SandboxCreationError("sandboxd requires a positive start timeout")

        client = self.client
        if self._lease is None:
            instance = instance_id("sb-" + uuid4().hex[:22])
            owner = uuid4().hex
        else:
            import ray

            instance = instance_id(self._lease.id)
            ctx = ray.get_runtime_context()
            owner = ctx.get_actor_id()
            if not owner:
                raise SandboxCreationError(
                    "Managed sandboxd creation requires a host actor"
                )
        request = start_request(instance, owner, config)
        box = _Instance(
            Guest(instance, client.root, config),
            owner,
            self._lease or _LocalStartOutcome(),
        )
        if self._lease is not None:
            # Only the winner may dispatch or roll back this ID.
            self._lease.claim(ctx.get_node_id(), owner, self._host_ttl)
        self._instances[instance] = box
        try:
            self._start(box, request, config)
        except Exception as error:
            try:
                self.delete_sandbox(instance)
            except Exception as cleanup_error:
                # Retain the ID for a later delete on this same runtime.
                failure = SandboxCreationError(
                    f"Start failed for {instance}: {error}. Cleanup pending: {cleanup_error}"
                )
                failure.sandbox_id = instance
                raise failure from error
            raise
        return instance

    def _start(self, box, request, config):
        instance = request.sandbox_id
        deadline = time.monotonic() + config.timeout_seconds
        if self._lease and self._lease.stopped():
            box.outcome.mark_known()
            raise SandboxError("Sandbox creation cancelled")
        try:
            result = self.client.rpc(
                "Start", request, wire.StartResponse, config.timeout_seconds
            )
        except grpc.RpcError as exc:
            if exc.code() in (
                grpc.StatusCode.INVALID_ARGUMENT,
                grpc.StatusCode.FAILED_PRECONDITION,
            ):
                box.outcome.mark_known()
                raise SandboxError(exc.details()) from exc
            # An ambiguous Start may already have committed on the node.
            # Inspect by ID below. Never retry Start.
            if exc.code() not in (
                grpc.StatusCode.DEADLINE_EXCEEDED,
                grpc.StatusCode.UNAVAILABLE,
                grpc.StatusCode.UNKNOWN,
                grpc.StatusCode.CANCELLED,
            ):
                raise
        else:
            if result.code or result.id != instance:
                raise SandboxError("Unexpected sandboxd Start response")
            box.outcome.mark_known()

        for attempt in range(5):
            try:
                status = self.client.lookup(instance, box.owner)
            except grpc.RpcError as exc:
                if attempt == 4 or exc.code() not in (
                    grpc.StatusCode.UNAVAILABLE,
                    grpc.StatusCode.DEADLINE_EXCEEDED,
                ):
                    raise
                status = None
            if status is not None:
                box.outcome.mark_known()
                break
            time.sleep(0.2)
        else:
            raise SandboxError("sandboxd Start outcome unknown; cleanup pending")
        if status.state != 0:
            raise SandboxError("sandboxd instance exited during start")
        self.client.verify_limits(instance, config)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise SandboxError("sandboxd start deadline expired")
        probe = asyncio.run(
            box.guest.call("print('ready')", timeout=remaining, limit=16)
        )
        if self._lease and self._lease.stopped():
            raise SandboxError("Sandbox creation cancelled")
        if probe != b"ready\n":
            raise SandboxError("Guest readiness probe failed")
        box.ready = True

    def _guest(self, sandbox_id):
        box = self._instances.get(sandbox_id)
        if box is None or not box.ready:
            raise SandboxNotFoundError(f"No ready sandboxd guest {sandbox_id}")
        return box.guest

    def get_config(self, sandbox_id):
        return self._guest(sandbox_id).config

    def get_status(self, sandbox_id):
        box = self._instances.get(sandbox_id)
        if box is None:
            return SandboxStatus.TERMINATED
        row = self.client.lookup(sandbox_id, box.owner)
        if row is None or row.state == 1:
            return SandboxStatus.TERMINATED
        if row.state != 0:
            return SandboxStatus.ERROR
        return SandboxStatus.RUNNING if box.ready else SandboxStatus.PENDING

    def get_termination_reason(self, sandbox_id):
        if sandbox_id not in self._instances:
            return None
        if self.get_status(sandbox_id) in (
            SandboxStatus.TERMINATED,
            SandboxStatus.ERROR,
        ):
            return "sandboxd no longer reports a running guest"
        return None

    def exec_command(
        self,
        sandbox_id,
        command,
        timeout=None,
        cwd=None,
        env=None,
        shell=None,
        user=None,
        combine_output=False,
        max_output_bytes=None,
    ):
        return asyncio.run(
            self._guest(sandbox_id).exec_command(
                command,
                timeout,
                cwd,
                env,
                shell,
                user,
                combine_output,
                max_output_bytes,
            )
        )

    def write_file(self, sandbox_id, path, content, append=False):
        self._guest(sandbox_id).write_file(path, content, append)

    def read_file(self, sandbox_id, path, max_bytes=None):
        return self._guest(sandbox_id).read_file(path, max_bytes)

    def delete_sandbox(self, sandbox_id):
        box = self._instances.get(sandbox_id)
        if box is None:
            return
        try:
            if not reclaim(self.client, box.outcome, sandbox_id, box.owner):
                raise SandboxError(
                    "Start outcome unknown; original-node cleanup pending"
                )
        except Exception:
            if self._lease:
                self._lease.stop()
            raise
        self._instances.pop(sandbox_id, None)

    def checkpoint_sandbox(self, sandbox_id, **kwargs):
        raise NotImplementedError("sandboxd does not support checkpoint")

    def restore_sandbox(self, checkpoint_path, **kwargs):
        raise NotImplementedError("sandboxd does not support restore")

    def delete_checkpoint(self, checkpoint_path):
        raise NotImplementedError("sandboxd does not support checkpoints")

    def pause_sandbox(self, sandbox_id, timeout_seconds=None):
        raise NotImplementedError("sandboxd does not support pause")

    def resume_sandbox(self, sandbox_id, timeout_seconds=None):
        raise NotImplementedError("sandboxd does not support resume")
