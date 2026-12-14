import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from stimela.backends import nix
from stimela.backends.slurm import SlurmOptions
from stimela.exceptions import BackendError, BackendSpecificationError

TEST_RECIPE = Path(__file__).with_name("test_nix.yml")
DEMO = Path(__file__).resolve().parents[1] / "examples" / "nix_wsclean.yml"
WSCLEAN = "github:phiadaarr/nixpkgs/959e1d63c733ad69b798a6b4dbe76ea777ef6471#wsclean"


@pytest.fixture
def nix_cli(tmp_path, monkeypatch):
    """Record the actual argv and environment sent to Nix by the CLI."""
    executable = tmp_path / "nix"
    executable.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        "if sys.argv[1:] == ['--version']:\n"
        "    print('nix (Nix) 2.20.6')\n"
        "else:\n"
        "    with open('nix-call.json', 'w') as stream:\n"
        "        json.dump([sys.argv[1:], os.environ.get('OPENBLAS_NUM_THREADS')], stream)\n"
    )
    executable.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    monkeypatch.setenv("OPENBLAS_NUM_THREADS", "4")

    def invoke(*args):
        return subprocess.run(
            ["stimela", *args], cwd=tmp_path, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )

    return invoke


def test_cli_run_pinned_cab(nix_cli, tmp_path):
    result = nix_cli("-b", "nix", "run", str(DEMO), "demo")
    assert result.returncode == 0, result.stdout
    args, threads = json.loads((tmp_path / "nix-call.json").read_text())
    assert args == [
        "--extra-experimental-features",
        "nix-command flakes",
        "shell",
        WSCLEAN,
        "--ignore-environment",
        "--keep",
        "OPENBLAS_NUM_THREADS",
        "--command",
        "wsclean",
        "--version",
    ]
    assert threads == "1"


def test_cli_run_inherits_environment(nix_cli, tmp_path):
    result = nix_cli(
        "-b",
        "nix",
        "run",
        str(DEMO),
        "demo",
        "-c",
        "opts.backend.nix.pure=false",
        "-c",
        "opts.backend.nix.flakes_feature=false",
    )
    assert result.returncode == 0, result.stdout
    args, threads = json.loads((tmp_path / "nix-call.json").read_text())
    assert args == ["shell", WSCLEAN, "--command", "wsclean", "--version"]
    assert threads == "1"


def test_cli_build_pinned_cab(nix_cli, tmp_path):
    result = nix_cli("-B", "-b", "nix", "build", str(DEMO), "demo")
    assert result.returncode == 0, result.stdout
    args, _ = json.loads((tmp_path / "nix-call.json").read_text())
    assert args == ["--extra-experimental-features", "nix-command flakes", "build", WSCLEAN, "--no-link"]


def test_cli_rejects_image_rebuild(nix_cli):
    result = nix_cli("-b", "nix", "build", "-r", str(DEMO), "demo")
    assert result.returncode != 0
    assert "omit --rebuild" in result.stdout


def test_build_uses_slurm_placement(monkeypatch):
    opts = SimpleNamespace(flake="nixpkgs", packages=["hello", "coreutils"], flakes_feature=False)
    wrapper = SlurmOptions(build_local=False, srun_opts_build={"partition": "build"})
    monkeypatch.setattr(wrapper, "get_executable", lambda: "/bin/srun")
    calls = []

    def fake_xrun(command, args, **kwargs):
        calls.append([command, *args])
        return 1

    monkeypatch.setattr(nix, "xrun", fake_xrun)
    with pytest.raises(BackendError, match="exit code 1"):
        nix.build(SimpleNamespace(name="hello"), SimpleNamespace(nix=opts), log=None, wrapper=wrapper)
    assert calls == [
        [
            "/bin/srun",
            "-J",
            "hello",
            "--partition",
            "build",
            "nix",
            "build",
            "nixpkgs#hello",
            "nixpkgs#coreutils",
            "--no-link",
        ]
    ]


def test_missing_cab_packages():
    with pytest.raises(BackendSpecificationError, match="backend.nix.packages"):
        nix.build(SimpleNamespace(name="mycab"), SimpleNamespace(nix=SimpleNamespace(packages=[])), log=None)


def test_cli_cab_path_override(nix_cli, tmp_path):
    result = nix_cli("run", str(DEMO), "demo", "-c", "opts.backend.nix.env.PATH=/cab/bin")
    assert result.returncode == 0, result.stdout
    args, _ = json.loads((tmp_path / "nix-call.json").read_text())
    assert ["--keep", "PATH"] == args[args.index("PATH") - 1 : args.index("PATH") + 1]


def test_cli_native_fallback_for_unconfigured_cab(nix_cli, tmp_path):
    result = nix_cli("run", str(TEST_RECIPE), "mixed")
    assert result.returncode == 0, result.stdout
    args, _ = json.loads((tmp_path / "nix-call.json").read_text())
    assert "nixpkgs#hello" in args
    assert (tmp_path / "native-output").exists()

    result = nix_cli("run", str(TEST_RECIPE), "mixed", "-c", "opts.backend.select=nix")
    assert result.returncode != 0
    assert "set backend.nix.packages for cab 'touch'" in " ".join(result.stdout.split())


def test_nested_step_provides_cab_packages(nix_cli, tmp_path):
    result = nix_cli("run", str(TEST_RECIPE), "outer", "-c", "opts.backend.select=nix")
    assert result.returncode == 0, result.stdout
    args, _ = json.loads((tmp_path / "nix-call.json").read_text())
    assert "nixpkgs#hello" in args
