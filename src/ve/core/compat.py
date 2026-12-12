"""Platform compatibility shims and Python version check."""

from __future__ import annotations

import sys
from typing import Any

__all__ = [
    "HAS_APPKIT",
    "HAS_QUARTZ",
    "HAS_SCIPY",
    "AppKit",
    "NSEvent",
    "NSPasteboard",
    "NSPasteboardTypeString",
    "NSSystemDefined",
    "Quartz",
    "resample_poly",
]

try:
    from scipy.signal import resample_poly as resample_poly

    HAS_SCIPY = True
except ImportError:
    resample_poly: Any = None
    HAS_SCIPY = False

try:
    import Quartz as Quartz

    HAS_QUARTZ = True
except Exception:
    Quartz: Any = None
    HAS_QUARTZ = False

try:
    import AppKit as AppKit

    NSEvent: Any = AppKit.NSEvent  # pyright: ignore[reportAttributeAccessIssue]
    NSPasteboard: Any = AppKit.NSPasteboard  # pyright: ignore[reportAttributeAccessIssue]
    NSPasteboardTypeString: Any = AppKit.NSPasteboardTypeString  # pyright: ignore[reportAttributeAccessIssue]
    NSSystemDefined: Any = AppKit.NSSystemDefined  # pyright: ignore[reportAttributeAccessIssue]
    HAS_APPKIT = True
except (ImportError, AttributeError):
    AppKit: Any = None
    NSEvent = None
    NSSystemDefined = None
    NSPasteboard = None
    NSPasteboardTypeString = None
    HAS_APPKIT = False

if sys.version_info < (3, 11):
    raise RuntimeError("voice_edge.py requires Python 3.11 or newer")
