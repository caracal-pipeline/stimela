import os

from stimela.backends.native import update_rlimits
from stimela.backends.native.run_native import run_command
from stimela.exceptions import BackendError, BackendSpecificationError
from stimela.utils.xrun_asyncio import xrun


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
