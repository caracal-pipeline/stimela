import os
import subprocess
from dataclasses import dataclass
from functools import lru_cache
from shutil import which
from typing import Dict, List

from scabha.basetypes import EmptyDictDefault, EmptyListDefault

from stimela.backends.native import update_rlimits
from stimela.backends.native.run_native import run_command
from stimela.exceptions import BackendError, BackendSpecificationError
from stimela.utils.xrun_asyncio import xrun

requires_container_image = False


@dataclass
class NixBackendOptions:
    enable: bool = True
    flake: str = "nixpkgs"
    packages: List[str] = EmptyListDefault()
    pure: bool = True
    env: Dict[str, str] = EmptyDictDefault()
    flakes_feature: bool = True


@lru_cache(maxsize=1)
def _probe():
    executable = which("nix")
    if not executable:
        return None, "nix not installed"
    executable = os.path.abspath(executable)
    try:
        version = subprocess.check_output([executable, "--version"], text=True, stderr=subprocess.STDOUT)
    except (OSError, subprocess.CalledProcessError) as exc:
        return None, f"error running nix: {exc}"
    return executable, version.strip()


def is_available(opts=None):
    return _probe()[0] is not None


def get_status():
    return _probe()[1]


def is_remote():
    return False


def _nix_command(operation, opts, cab_name):
    """Build an argv selecting the packages for a single cab."""
    if not opts.packages:
        raise BackendSpecificationError(f"set backend.nix.packages for cab '{cab_name}'")
    command = ["nix"]
    if opts.flakes_feature:
        command += ["--extra-experimental-features", "nix-command flakes"]
    command.append(operation)
    command.extend(f"{opts.flake}#{pkg}" for pkg in opts.packages)
    return command


def run(cab, params, fqname, backend, log, subst=None, wrapper=None):
    opts = backend.nix
    prefix = _nix_command("shell", opts, cab.name)
    if not wrapper or "PATH" in opts.env:
        # Cab settings can replace PATH before the child process is spawned.
        executable, status = _probe()
        if executable is None:
            raise BackendError(status)
        prefix[0] = executable
    if opts.pure:
        prefix.append("--ignore-environment")
        for key in opts.env:
            prefix.extend(["--keep", key])
    prefix.append("--command")

    update_rlimits(backend.rlimits, log)
    args, log_args = cab.flavour.get_arguments(cab, params, subst, check_executable=False, log=log)
    # The outer nix process needs the host environment to locate its store and caches.
    env = {**os.environ, **opts.env} if opts.env else None
    return run_command(cab, prefix + args, prefix + log_args, fqname, log, wrapper, env=env)


def build(cab, backend, log, rebuild=False, wrapper=None):
    """Fetch or build all packages for this cab in the execution host's Nix store."""
    if rebuild:
        raise BackendSpecificationError(
            "the Nix backend uses immutable packages; omit --rebuild to realise the selected flake revision"
        )
    args = _nix_command("build", backend.nix, cab.name) + ["--no-link"]
    if wrapper:
        args, _ = wrapper.wrap_build_command(args, fqname=cab.name, log=log)
    retcode = xrun(args[0], args[1:], shell=False, log=log, return_errcode=True, command_name="nix build")
    if retcode:
        raise BackendError(f"nix build for cab '{cab.name}' failed with exit code {retcode}")
