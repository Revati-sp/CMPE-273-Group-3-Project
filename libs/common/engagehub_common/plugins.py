"""Load a company's own adapter from configuration, without changing EngageHub's code.

Every pluggable seam (token verification, AI model, notifications, product and order data,
human support) is chosen by a setting that names either a built-in provider or a Python object
as ``"package.module:Name"``. The object is a class or factory; each seam documents the keyword
arguments it is called with. The installed package only has to be importable.
"""

from __future__ import annotations

import importlib
from typing import Any


def is_object_path(spec: str) -> bool:
    return ":" in spec


def load_object(spec: str) -> Any:
    """``"package.module:Name"`` -> the object. Raises ValueError for a malformed spec."""
    module_name, _, attribute = spec.partition(":")
    if not module_name or not attribute:
        raise ValueError(f"expected 'package.module:Name', got {spec!r}")
    target: Any = importlib.import_module(module_name)
    for part in attribute.split("."):
        target = getattr(target, part)
    return target


def build(spec: str, **kwargs: Any) -> Any:
    """Load ``spec`` and call it with ``kwargs`` (a class is instantiated)."""
    factory = load_object(spec)
    if not callable(factory):
        raise TypeError(f"{spec} is not a class or factory")
    return factory(**kwargs)
