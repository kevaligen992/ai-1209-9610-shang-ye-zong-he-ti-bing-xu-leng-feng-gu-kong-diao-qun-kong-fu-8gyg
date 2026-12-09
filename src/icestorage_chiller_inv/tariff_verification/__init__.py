"""Compatibility alias for the tariff publication verification subsystem.

The canonical implementation lives in :mod:`icestorage_chiller_inv.tariff_release`; this
package re-exports the same classes/functions and aliases its ``contracts``/``service``
submodules so either import path resolves to the identical objects.
"""

from __future__ import annotations

import sys as _sys

from icestorage_chiller_inv import tariff_release as _core

for _submodule_name in ("contracts", "service"):
    _sys.modules[f"{__name__}.{_submodule_name}"] = getattr(_core, _submodule_name)

from icestorage_chiller_inv.tariff_release import *  # noqa: E402,F401,F403
from icestorage_chiller_inv.tariff_release import __all__ as _core_all  # noqa: E402

__all__ = list(_core_all)
