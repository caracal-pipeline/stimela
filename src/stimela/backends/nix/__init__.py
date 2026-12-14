import subprocess
from dataclasses import dataclass
from functools import lru_cache
from typing import Dict, List

from scabha.basetypes import EmptyDictDefault, EmptyListDefault

from .run_nix import build as build
from .run_nix import run as run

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
    try:
        version = subprocess.check_output(["nix", "--version"], text=True, stderr=subprocess.STDOUT)
    except FileNotFoundError:
        return False, "nix not installed"
    except (OSError, subprocess.CalledProcessError) as exc:
        return False, f"error running nix: {exc}"
    return True, version.strip()


def is_available(opts=None):
    return _probe()[0]


def get_status():
    return _probe()[1]


def is_remote():
    return False
