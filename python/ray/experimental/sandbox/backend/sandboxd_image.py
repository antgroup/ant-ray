"""Read the image metadata sandboxd prepares alongside the OCI bundle."""

import json
from pathlib import Path

from ray.experimental.sandbox.exceptions import SandboxCreationError

# StartRequest.inject_entrypoint asks sandboxd to resolve the same image it
# actually mounted, including registry credentials and platform selection.
IMAGE_PROCESS_PATH = "/.ray-sandboxd-image-process.json"


def image_workdir(root: Path, instance: str) -> str:
    """Read sandboxd's private copy of the versioned image process spec."""
    if not instance.startswith("sbox-") or "/" in instance or "\0" in instance:
        raise SandboxCreationError("Invalid sandboxd instance ID")
    try:
        path = (
            root.resolve()
            / "containers"
            / instance
            / "sandbox-files"
            / "image-process.json"
        )
        if path.resolve(strict=True) != path or not path.is_file():
            raise SandboxCreationError("Invalid sandboxd image process path")
        spec = json.loads(path.read_bytes())
    except (OSError, RuntimeError, ValueError) as exc:
        raise SandboxCreationError(
            f"Could not read sandboxd image process metadata for {instance}"
        ) from exc
    if not isinstance(spec, dict) or spec.get("version") != 1:
        raise SandboxCreationError("Unsupported sandboxd image process metadata")
    # The daemon normalizes an image with no WORKDIR to "/".
    cwd = spec.get("cwd")
    if not isinstance(cwd, str) or not cwd.startswith("/") or "\0" in cwd:
        raise SandboxCreationError("Invalid sandboxd image working directory")
    return cwd
