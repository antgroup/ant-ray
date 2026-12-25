"""Stdio transport over sandboxd's runsc state root (as in sbox exec)."""

import asyncio
import atexit
import base64
import json
import os
import time

from ray.experimental.sandbox.backend.async_utils import BackgroundEventLoop
from ray.experimental.sandbox.backend.base import ExecResult
from ray.experimental.sandbox.exceptions import (
    SandboxError,
    SandboxFileTooLargeError,
    SandboxTimeoutError,
)

_guest_loop = BackgroundEventLoop("sandboxd")


def _after_fork_in_child():
    # The thread serving the parent's loop doesn't exist in the child.
    global _guest_loop
    _guest_loop = BackgroundEventLoop("sandboxd")


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


@atexit.register
def _shutdown():
    _guest_loop.shutdown()


def run_guest(coro):
    """Guest.call enforces deadlines while draining the runsc pipes."""
    return _guest_loop.run(coro)


def submit_guest_cleanup(coro):
    """Keep a compensating delete alive until it finishes or the process exits."""
    return _guest_loop.submit(coro, background=True)


async def wait_for_cleanup_retry(seconds):
    await _guest_loop.wait_for_retry(seconds)


# This interpreter and all code passed to it run INSIDE the target OCI rootfs.
PYTHON = "/usr/local/bin/python3"
_COMMAND = """
import base64, json, os, selectors, signal, subprocess, sys, time
req = json.load(sys.stdin)
end = None if req['timeout'] is None else time.monotonic() + req['timeout']
proc = subprocess.Popen(req['argv'], cwd=req['cwd'], env={**os.environ, **req['env']},
                        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT if req['combine'] else subprocess.PIPE, start_new_session=True)
out, err = bytearray(), bytearray()
try:
    with selectors.DefaultSelector() as sel:
        sel.register(proc.stdout, selectors.EVENT_READ, out)
        if proc.stderr is not None:
            sel.register(proc.stderr, selectors.EVENT_READ, err)
        while sel.get_map():
            remaining = None if end is None else end - time.monotonic()
            if remaining is not None and remaining <= 0:
                raise subprocess.TimeoutExpired(proc.args, req['timeout'])
            for key, _ in sel.select(remaining):
                chunk = os.read(key.fd, 65536)
                if chunk:
                    keep = None if req['cap'] is None else max(0, req['cap'] + 1 - len(key.data))
                    key.data.extend(chunk[:keep])
                else:
                    sel.unregister(key.fd)
    code = proc.wait(timeout=None if end is None else max(0, end - time.monotonic()))
except subprocess.TimeoutExpired:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()
    print(json.dumps({'timeout': True}))
else:
    print(json.dumps({'code': code, 'out': base64.b64encode(out).decode(),
                      'err': base64.b64encode(err).decode()}))
"""

_READ_FILE = """
import sys
cap = int(sys.argv[2])
remaining = cap + 1 if cap >= 0 else None
with open(sys.argv[1], 'rb') as src:
    while remaining is None or remaining > 0:
        chunk = src.read(65536 if remaining is None else min(remaining, 65536))
        if not chunk:
            break
        sys.stdout.buffer.write(chunk)
        if remaining is not None:
            remaining -= len(chunk)
"""


class Guest:
    def __init__(self, instance, root, config):
        self.instance = instance
        self.root = root
        self.config = config

    async def call(self, script, args=(), data=b"", *, timeout, limit):
        # Only the trusted executable, state root and stable ID are host arguments.
        proc = await asyncio.create_subprocess_exec(
            os.environ.get("RAY_SANDBOXD_RUNSC", "/usr/local/bin/runsc"),
            "--root",
            str(self.root / "runsc"),
            "exec",
            self.instance,
            PYTHON,
            "-I",
            "-S",
            "-c",
            script,
            *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        async def send():
            try:
                proc.stdin.write(data)
                await proc.stdin.drain()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                proc.stdin.close()

        async def read(stream, cap):
            chunks = bytearray()
            while True:
                chunk = await stream.read(65536)
                if not chunk:
                    return bytes(chunks)
                if cap is not None and len(chunks) + len(chunk) > cap:
                    raise SandboxError("Guest response exceeded its byte limit")
                chunks.extend(chunk)

        tasks = [
            asyncio.create_task(coro)
            for coro in (send(), read(proc.stdout, limit), read(proc.stderr, 65536))
        ]
        try:
            _, out, err = await asyncio.wait_for(asyncio.gather(*tasks), timeout)
            if await asyncio.wait_for(proc.wait(), 5):
                raise SandboxError(
                    "Guest operation failed: " + err[-1024:].decode(errors="replace")
                )
            return out
        finally:
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            # wait() alone can hang if a full output pipe paused its transport.
            # The local runsc process has exited or received SIGKILL above.
            await proc.communicate()

    async def exec_command(self, command, timeout, cwd, env, shell, user, combine, cap):
        if user is not None:
            raise SandboxError("sandboxd exec user overrides are unsupported")
        if timeout is not None and timeout <= 0:
            raise SandboxTimeoutError("Guest command timed out")
        if cap is not None and cap < 0:
            raise ValueError("max_output_bytes must be non-negative")
        argv = (
            [shell or self.config.shell, "-c", command]
            if isinstance(command, str)
            else command
        )
        req = dict(
            argv=argv,
            cwd=cwd or self.config.workdir,
            env=env or {},
            timeout=timeout,
            cap=cap,
            combine=combine,
        )
        start = time.monotonic()
        result = json.loads(
            await self.call(
                _COMMAND,
                data=json.dumps(req).encode(),
                timeout=None if timeout is None else timeout + 5,
                limit=None if cap is None else 3 * cap + 256,
            )
        )
        if result.get("timeout"):
            raise SandboxTimeoutError("Guest command timed out")
        code = result["code"]
        raw = base64.b64decode(result["out"])
        return ExecResult(
            code if code >= 0 else 128 - code,
            "" if combine else raw.decode(errors="replace"),
            base64.b64decode(result["err"]).decode(errors="replace"),
            time.monotonic() - start,
            output=raw if combine else None,
        )

    def write_file(self, path, data, append):
        if not path.startswith("/"):
            raise SandboxError("Guest file path must be absolute")
        script = "import sys, shutil\nwith open(sys.argv[1], sys.argv[2]) as f: shutil.copyfileobj(sys.stdin.buffer, f)"
        run_guest(
            self.call(
                script,
                [path, "ab" if append else "wb"],
                data.encode() if isinstance(data, str) else data,
                timeout=60,
                limit=0,
            )
        )

    def read_file(self, path, max_bytes):
        if not path.startswith("/"):
            raise SandboxError("Guest file path must be absolute")
        if max_bytes is not None and max_bytes < 0:
            raise ValueError("max_bytes must be non-negative")
        data = run_guest(
            self.call(
                _READ_FILE,
                [path, str(-1 if max_bytes is None else max_bytes)],
                timeout=60,
                limit=None if max_bytes is None else max_bytes + 1,
            )
        )
        if max_bytes is not None and len(data) > max_bytes:
            raise SandboxFileTooLargeError("Guest file exceeded its byte limit")
        return data
