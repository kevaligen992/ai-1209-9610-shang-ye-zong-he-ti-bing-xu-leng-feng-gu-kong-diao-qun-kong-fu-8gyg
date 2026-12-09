"""Compatibility alias for the tariff release verifier service module.

Canonical implementation: :mod:`icestorage_chiller_inv.tariff_release`.
"""

from __future__ import annotations

import sys as _sys

from icestorage_chiller_inv import tariff_release as _core

for _submodule_name in ("contracts", "service"):
    _sys.modules[f"{__name__}.{_submodule_name}"] = getattr(_core, _submodule_name)

from icestorage_chiller_inv.tariff_release import *  # noqa: E402,F401,F403
from icestorage_chiller_inv.tariff_release import __all__ as _core_all  # noqa: E402

__all__ = list(_core_all)
