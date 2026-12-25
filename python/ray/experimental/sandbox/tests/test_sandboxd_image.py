import json
import sys

import pytest

from ray.experimental.sandbox.backend.sandboxd_image import image_workdir
from ray.experimental.sandbox.exceptions import SandboxCreationError


@pytest.fixture
def process_file(tmp_path):
    files = tmp_path / "containers" / "sbox-unit" / "sandbox-files"
    files.mkdir(parents=True)
    return files / "image-process.json"


def test_image_workdir_reads_daemon_metadata(tmp_path, process_file):
    process_file.write_text(json.dumps({"version": 1, "cwd": "/app with spaces"}))
    assert image_workdir(tmp_path, "sbox-unit") == "/app with spaces"


@pytest.mark.parametrize(
    "metadata",
    [
        {"version": 2, "cwd": "/app"},
        {"version": 1, "cwd": "relative"},
        {"version": 1, "cwd": "/app\0bad"},
        {"version": 1},
    ],
)
def test_image_workdir_rejects_invalid_metadata(tmp_path, process_file, metadata):
    process_file.write_text(json.dumps(metadata))
    with pytest.raises(SandboxCreationError):
        image_workdir(tmp_path, "sbox-unit")


def test_image_workdir_requires_private_bundle_file(tmp_path, process_file):
    with pytest.raises(SandboxCreationError):
        image_workdir(tmp_path, "sbox-unit")
    other = tmp_path / "other"
    other.write_text(json.dumps({"version": 1, "cwd": "/other"}))
    process_file.symlink_to(other)
    with pytest.raises(SandboxCreationError):
        image_workdir(tmp_path, "sbox-unit")
    with pytest.raises(SandboxCreationError):
        image_workdir(tmp_path, "sbox-other/../sbox-unit")


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
