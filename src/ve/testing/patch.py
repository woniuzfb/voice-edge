from __future__ import annotations

import sys
from typing import Any

_MISSING = object()


class _SymbolPatch:
    """Dual-mode symbol patch context manager supporting split and bundled modes."""

    def __init__(self, module_or_none: Any, name: str, value: Any) -> None:
        self._target = module_or_none
        self._name = name
        self._value = value
        self._old_value: Any = _MISSING
        self._globals: dict[str, Any] | None = None
        if module_or_none is None:
            frame = sys._getframe(2)
            self._globals = frame.f_globals

    def __enter__(self) -> Any:
        if self._target is None:
            assert self._globals is not None
            self._old_value = self._globals.get(self._name, _MISSING)
            self._globals[self._name] = self._value
        else:
            self._old_value = getattr(self._target, self._name, _MISSING)
            setattr(self._target, self._name, self._value)
        return self._value

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._target is None:
            assert self._globals is not None
            if self._old_value is _MISSING:
                self._globals.pop(self._name, None)
            else:
                self._globals[self._name] = self._old_value
        else:
            if self._old_value is _MISSING:
                if hasattr(self._target, self._name):
                    delattr(self._target, self._name)
            else:
                setattr(self._target, self._name, self._old_value)


def patch_symbol(module_or_none: Any, name: str, value: Any) -> _SymbolPatch:
    """Temporarily replace a module attribute or bundled global symbol."""
    return _SymbolPatch(module_or_none, name, value)
