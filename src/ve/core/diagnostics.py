from __future__ import annotations

import logging

from ve.core.config import (
    VE_MEMORY_LOG_DEBUG,
    _memory_log,
)

logger = logging.getLogger("voice")


def log_memory_state(label: str):
    if not VE_MEMORY_LOG_DEBUG:
        return
    try:
        import os

        import mlx.core as mx
        import psutil

        process = psutil.Process(os.getpid())

        rss_mb = process.memory_info().rss / 1024 / 1024

        active_mb = mx.get_active_memory() / 1024 / 1024

        peak_mb = mx.get_peak_memory() / 1024 / 1024

        cache_mb = mx.get_cache_memory() / 1024 / 1024

        _memory_log.info(
            "[MEMORY] %s: rss=%.1fMB active=%.1fMB peak=%.1fMB cache=%.1fMB",
            label,
            rss_mb,
            active_mb,
            peak_mb,
            cache_mb,
        )

    except Exception:
        _memory_log.exception("Failed to collect memory metrics")
