from __future__ import annotations

try:
    from ._version import __version__
except ImportError:  # source archive before setuptools_scm generates the module
    try:
        from importlib.metadata import PackageNotFoundError, version

        __version__ = version("ledgermigrate")
    except PackageNotFoundError:  # pragma: no cover - bootstrap source tree
        __version__ = "0.0.0"

__all__ = ["__version__"]
