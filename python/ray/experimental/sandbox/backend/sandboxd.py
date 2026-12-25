"""Node-local sandboxd lifecycle adapter. Only a trusted Ray Worker may use it."""

import asyncio
import hashlib
import json
import logging
import math
import os
import re
import stat
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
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
    refuse_unsafe_checkpoint_dir,
)
from ray.experimental.sandbox.backend.checkpoint_utils import (
    CheckpointPath,
    StagedCheckpoint,
    build_restored_config,
    create_manifest,
    get_current_node_id,
    load_checkpoint_manifest,
)
from ray.experimental.sandbox.backend.sandboxd_guest import (
    PYTHON,
    Guest,
    run_guest,
    submit_guest_cleanup,
    wait_for_cleanup_retry,
)
from ray.experimental.sandbox.backend.sandboxd_image import (
    IMAGE_PROCESS_PATH,
    image_workdir,
)
from ray.experimental.sandbox.config import SandboxConfig, parse_memory_bytes
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)

if TYPE_CHECKING:
    from ray.experimental.sandbox.backend.sandboxd_lifecycle import Lease

OWNER = "ray-sandbox-owner"
logger = logging.getLogger(__name__)


def instance_id(sandbox_id, namespace=None):
    if not re.fullmatch(r"sb-[0-9a-f]{22}", sandbox_id):
        raise ValueError("Invalid Ray sandbox ID")
    if namespace is not None:
        # Ray names are namespace-scoped, but the daemon has one ID space.
        digest = hashlib.sha256(f"{namespace}\0{sandbox_id}".encode()).hexdigest()
        return "sbox-sb-" + digest[:32]
    return "sbox-" + sandbox_id


def _memory_mib(memory):
    size = parse_memory_bytes(memory) or 0
    mib, remainder = divmod(size, 1024**2)
    if mib <= 0 or remainder:
        raise SandboxCreationError(
            "sandboxd requires a positive memory limit in whole MiB"
        )
    return mib


@contextmanager
def _checkpoint_lock(path, *, create=False, shared=False):
    import fcntl

    # A sibling lock survives replacing the whole bundle. In particular a
    # restore must read the manifest and open the same generation of state.
    if "://" in str(path) or not path or os.path.islink(path):
        raise SandboxError(f"Invalid sandboxd checkpoint directory: {path!r}")
    path = Path(refuse_unsafe_checkpoint_dir(str(path)))
    if create:
        path.parent.mkdir(mode=0o700, exist_ok=True, parents=True)
    elif not path.is_dir():
        raise SandboxError(f"Missing sandboxd checkpoint directory: {path}")
    # Parallel restores can read the same immutable snapshot. Never truncate
    # an existing sibling or follow a symlink when opening the lock.
    lock_path = path.with_name(f".{path.name}.sandboxd.lock")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise SandboxError(f"Invalid checkpoint lock: {lock_path}")
        mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        try:
            fcntl.flock(fd, mode | fcntl.LOCK_NB)
        except BlockingIOError as err:
            raise SandboxError(f"Checkpoint is in use: {path}") from err
        if (
            path.is_symlink()
            or (path / "manifest.json").is_symlink()
            or (path / "state").is_symlink()
        ):
            raise SandboxError(f"Invalid sandboxd checkpoint symlink: {path}")
        if create and (
            not path.exists() or (path.is_dir() and not any(path.iterdir()))
        ):
            yield str(path), None, None
            return
        manifest, state_dir = load_checkpoint_manifest(str(path))
        if (
            not isinstance(manifest, dict)
            or manifest.get("backend") != "sandboxd"
            or manifest.get("version") != "1.0"
            or not manifest.get("sandbox_id")
            or not isinstance(manifest.get("config"), dict)
        ):
            raise SandboxError(f"Invalid sandboxd checkpoint: {path}")
        yield str(path), manifest, state_dir
    finally:
        os.close(fd)


def start_request(instance, owner, config):
    request = wire.StartRequest(
        sandbox_id=instance,
        runtime="runsc",
        rootfs=wire.Rootfs(type=1, image_url=config.image),
        command=[PYTHON, "-I", "-S", "-c", "import signal; signal.pause()"],
        cwd=config.workdir or "",
        inject_entrypoint="" if config.workdir else IMAGE_PROCESS_PATH,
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
    uses_image_workdir: bool = False
    delete_lock: threading.Lock = field(default_factory=threading.Lock)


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
        return self._provision(config)

    def _provision(
        self, config: SandboxConfig, checkpoint_dir=None, *, uses_image_workdir=False
    ) -> str:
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
        if not math.isfinite(config.timeout_seconds) or config.timeout_seconds <= 0:
            raise SandboxCreationError("sandboxd requires a positive start timeout")

        client = self.client
        if self._lease is None:
            instance = instance_id("sb-" + uuid4().hex[:22])
            owner = uuid4().hex
        else:
            import ray

            instance = instance_id(self._lease.id, self._lease.ray_namespace)
            ctx = ray.get_runtime_context()
            owner = ctx.get_actor_id()
            if not owner:
                raise SandboxCreationError(
                    "Managed sandboxd creation requires a host actor"
                )
        # A restore must recreate the original OCI init cwd and metadata
        # mount, while retaining the recorded command cwd for validation.
        request = start_request(
            instance,
            owner,
            replace(config, workdir=None) if uses_image_workdir else config,
        )
        if checkpoint_dir is not None:
            request.checkpoint_info.checkpoint_dir = checkpoint_dir
        box = _Instance(
            Guest(instance, client.root, config),
            owner,
            self._lease or _LocalStartOutcome(),
            uses_image_workdir=bool(request.inject_entrypoint),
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
                if self._lease is None:
                    submit_guest_cleanup(self._retry_cleanup(instance))
                # Retain the ID for a later delete on this same runtime.
                failure = SandboxCreationError(
                    f"Start failed for {instance}: {error}. Cleanup pending: {cleanup_error}"
                )
                failure.sandbox_id = instance
                raise failure from error
            raise
        return instance

    async def _retry_cleanup(self, instance):
        # A lost Start reply can race the first List. A direct runtime has no
        # Serve sweeper, so retry locally while keeping explicit delete usable.
        for delay in (1, 2, 4, 8, 16, 30):
            await wait_for_cleanup_retry(delay)
            if instance not in self._instances:
                return
            try:
                await asyncio.to_thread(self.delete_sandbox, instance)
                return
            except Exception:
                logger.debug("Retrying sandboxd cleanup of %s", instance, exc_info=True)
        logger.warning("Unconfirmed sandboxd cleanup for %s", instance)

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
            code = exc.code()
            # The pinned daemon marks application-reported timeouts. A
            # transport deadline alone leaves Start's outcome unknown.
            reported_failure = code == grpc.StatusCode.DEADLINE_EXCEEDED and (
                "sandboxd-start-failure",
                "true",
            ) in (exc.trailing_metadata() or ())
            if reported_failure or code in (
                grpc.StatusCode.INVALID_ARGUMENT,
                grpc.StatusCode.FAILED_PRECONDITION,
                grpc.StatusCode.UNAUTHENTICATED,
                grpc.StatusCode.PERMISSION_DENIED,
                grpc.StatusCode.NOT_FOUND,
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                grpc.StatusCode.UNIMPLEMENTED,
            ):
                box.outcome.mark_known()
                raise SandboxCreationError(exc.details()) from exc
            # An ambiguous Start may already have committed on the node.
            # Inspect by ID below. Never retry Start.
            if code not in (
                grpc.StatusCode.DEADLINE_EXCEEDED,
                grpc.StatusCode.UNAVAILABLE,
                grpc.StatusCode.UNKNOWN,
                grpc.StatusCode.CANCELLED,
            ):
                raise
        else:
            if result.code and result.id in ("", instance):
                box.outcome.mark_known()
                raise SandboxCreationError(
                    f"sandboxd rejected Start ({result.code}): {result.message}"
                )
            if result.id != instance:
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
        if box.uses_image_workdir:
            # The daemon defaults its init process to /. Resolve the command
            # cwd from the metadata of the exact image it mounted.
            cwd = image_workdir(self.client.root, instance)
            if config.workdir and cwd != config.workdir:
                raise SandboxCreationError("Image WORKDIR differs from the checkpoint")
            box.guest.config = replace(config, workdir=cwd)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise SandboxError("sandboxd start deadline expired")
        probe = run_guest(
            box.guest.call(
                "import os, sys\n"
                "os.makedirs(sys.argv[1], exist_ok=True)\n"
                "os.chdir(sys.argv[1])\n"
                "print('ready')",
                args=[box.guest.config.workdir],
                timeout=remaining,
                limit=16,
            )
        )
        if self._lease and self._lease.stopped():
            raise SandboxError("Sandbox creation cancelled")
        if probe != b"ready\n":
            raise SandboxError("Guest readiness probe failed")
        box.ready = True

    def _ready_instance(self, sandbox_id):
        box = self._instances.get(sandbox_id)
        if box is None or not box.ready:
            raise SandboxNotFoundError(f"No ready sandboxd guest {sandbox_id}")
        return box

    def _guest(self, sandbox_id):
        return self._ready_instance(sandbox_id).guest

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
        return run_guest(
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
        with box.delete_lock:
            if self._instances.get(sandbox_id) is not box:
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

    def checkpoint_sandbox(
        self,
        sandbox_id,
        checkpoint_path=None,
        leave_running=True,
        timeout_seconds=30.0,
        remote=False,
        compression="none",
    ):
        """Save the daemon's runsc artifacts and a Ray manifest together."""
        if remote and (not checkpoint_path or not os.path.isabs(checkpoint_path)):
            raise SandboxError("remote=True requires an absolute checkpoint_path")
        if compression not in ("none", "flate-best-speed"):
            raise ValueError(f"Unsupported checkpoint compression: {compression!r}")
        if not 0 < timeout_seconds <= 2**32 - 1:
            raise ValueError("Checkpoint timeout must be positive and fit a uint32")
        if checkpoint_path is None:
            checkpoint_path = f"/tmp/ray/sandbox/checkpoints/{sandbox_id}-{uuid4().hex}"
        box = self._ready_instance(sandbox_id)
        config = box.guest.config
        manifest = create_manifest(
            sandbox_id,
            config,
            config.workdir,
            leave_running,
            remote,
            compression=compression,
        )
        manifest["backend"] = self.checkpoint_format
        manifest["uses_image_workdir"] = box.uses_image_workdir
        with (
            box.delete_lock,
            _checkpoint_lock(checkpoint_path, create=True) as (path, _, _),
        ):
            if (
                self._instances.get(sandbox_id) is not box
                or self.get_status(sandbox_id) != SandboxStatus.RUNNING
            ):
                raise SandboxError(
                    "Cannot checkpoint a guest that is no longer running"
                )
            with StagedCheckpoint(path) as stage:
                # Prepare metadata before asking the daemon to stop the source.
                stage.write_manifest(manifest)
                os.chmod(os.path.join(stage.staging_path, "manifest.json"), 0o600)
                request = wire.CheckpointRequest(
                    id=sandbox_id,
                    checkpoint_dir=stage.state_dir,
                    timeout_seconds=math.ceil(timeout_seconds),
                    compress=compression != "none",
                    leave_running=leave_running,
                )
                try:
                    self.client.rpc("Checkpoint", request, wire.Empty, timeout_seconds)
                except grpc.RpcError as err:
                    # A lost reply can leave a checkpoint still being written.
                    if err.code() in (
                        grpc.StatusCode.DEADLINE_EXCEEDED,
                        grpc.StatusCode.CANCELLED,
                        grpc.StatusCode.UNAVAILABLE,
                        grpc.StatusCode.UNKNOWN,
                    ):
                        stage.keep_staging = True
                    error = (
                        SandboxTimeoutError
                        if err.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                        else SandboxError
                    )
                    raise error(
                        f"sandboxd checkpoint of {sandbox_id} failed at "
                        f"{stage.staging_path}: {err.details()}"
                    ) from err
                image = Path(stage.state_dir) / "checkpoint.img"
                if image.is_symlink() or not image.is_file():
                    raise SandboxError("sandboxd did not write a runsc checkpoint.img")
        checkpoint = CheckpointPath(
            path,
            node_id=manifest["node_id"],
            remote=remote,
            cpu=config.cpu,
            memory=config.memory,
        )
        if not leave_running:
            # Checkpoint stops the source. Delete releases its daemon record
            # and cgroup only once the completed checkpoint is published.
            try:
                self.delete_sandbox(sandbox_id)
            except Exception as exc:
                if self._lease is None:
                    submit_guest_cleanup(self._retry_cleanup(sandbox_id))
                error = SandboxError(
                    f"Saved checkpoint at {path}, but source cleanup is pending for {sandbox_id}"
                )
                error.checkpoint_path = checkpoint
                raise error from exc
        return {"checkpoint_path": checkpoint}

    def restore_sandbox(
        self,
        checkpoint_path,
        cpu=None,
        memory=None,
        timeout_seconds=30.0,
        remote=None,
        **kwargs,
    ):
        """Restore through Start so admission and readiness match fresh guests."""
        with _checkpoint_lock(checkpoint_path, shared=True) as (_, manifest, state_dir):
            shared = manifest.get("remote", False) if remote is None else remote
            if not shared and manifest.get("node_id") != get_current_node_id():
                raise SandboxError(
                    "This node-local checkpoint belongs to a different node"
                )
            image = Path(state_dir) / "checkpoint.img"
            if image.is_symlink() or not image.is_file():
                raise SandboxError(
                    f"Missing or invalid runsc checkpoint image: {image}"
                )
            config = build_restored_config(
                manifest,
                cpu=cpu,
                memory=memory,
                timeout_seconds=timeout_seconds,
                **kwargs,
            )
            return self._provision(
                config,
                checkpoint_dir=state_dir,
                uses_image_workdir=manifest.get("uses_image_workdir", False),
            )

    def delete_checkpoint(self, checkpoint_path):
        with _checkpoint_lock(checkpoint_path) as (path, _, _):
            super().delete_checkpoint(path)

    def pause_sandbox(self, sandbox_id, timeout_seconds=None):
        raise NotImplementedError("sandboxd does not support pause")

    def resume_sandbox(self, sandbox_id, timeout_seconds=None):
        raise NotImplementedError("sandboxd does not support resume")
