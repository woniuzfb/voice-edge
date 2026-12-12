from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

VALID_CAPABILITIES: frozenset[str] = frozenset(
    {"network", "browser", "audio", "bluetooth", "credentials", "macos"}
)
VALID_ISOLATIONS: frozenset[str] = frozenset({"in-process", "fresh-process"})


@dataclass(frozen=True)
class SelfTestSpec:
    """Metadata descriptor for a registered self-test function."""

    test_id: str
    func: Callable[[], Any]
    domain: str
    capabilities: tuple[str, ...] = ()
    isolation: str = "in-process"
    inline: bool = False
    tags: tuple[str, ...] = ()
    module: str = ""
    file_path: str = ""


_SELFTEST_REGISTRY: list[SelfTestSpec] = []


def validate_selftest_metadata(
    *,
    test_id: str,
    domain: str,
    capabilities: tuple[str, ...],
    isolation: str,
    inline: bool,
    tags: tuple[str, ...],
    file_path: str = "",
) -> None:
    """Enforce static mutual-exclusion invariants on @selftest metadata."""
    if not domain or not isinstance(domain, str):
        raise ValueError(f"{test_id}: domain must be a non-empty string")
    if isolation not in VALID_ISOLATIONS:
        raise ValueError(
            f"{test_id}: invalid isolation {isolation!r}; expected one of {sorted(VALID_ISOLATIONS)}"
        )
    unknown_caps = [c for c in capabilities if c not in VALID_CAPABILITIES]
    if unknown_caps:
        raise ValueError(f"{test_id}: unknown capabilities {unknown_caps!r}")

    if inline:
        if capabilities != () or isolation != "in-process" or "artifact" in tags:
            raise ValueError(
                f"{test_id}: inline=True requires capabilities=(), isolation='in-process', and no 'artifact' tag"
            )

    norm_path = file_path.replace("\\", "/")
    is_live = ("/test/live/" in norm_path) or ("live" in tags)
    if is_live:
        if inline:
            raise ValueError(f"{test_id}: live tests must set inline=False")
        if not capabilities:
            raise ValueError(
                f"{test_id}: live tests must declare non-empty capabilities"
            )


def selftest(
    domain: str,
    *,
    capabilities: tuple[str, ...] = (),
    isolation: str = "in-process",
    inline: bool = False,
    tags: tuple[str, ...] = (),
) -> Callable[[Callable[[], Any]], Callable[[], Any]]:
    """Register a zero-argument self-test with orthogonal metadata."""
    caps_tuple = tuple(capabilities)
    tags_tuple = tuple(tags)

    def _decorator(func: Callable[[], Any]) -> Callable[[], Any]:
        test_id = func.__name__
        file_path = getattr(func.__code__, "co_filename", "")
        validate_selftest_metadata(
            test_id=test_id,
            domain=domain,
            capabilities=caps_tuple,
            isolation=isolation,
            inline=inline,
            tags=tags_tuple,
            file_path=file_path,
        )
        for existing in _SELFTEST_REGISTRY:
            if existing.test_id == test_id:
                raise ValueError(f"Duplicate @selftest id: {test_id}")
        spec = SelfTestSpec(
            test_id=test_id,
            func=func,
            domain=domain,
            capabilities=caps_tuple,
            isolation=isolation,
            inline=inline,
            tags=tags_tuple,
            module=func.__module__,
            file_path=file_path,
        )
        _SELFTEST_REGISTRY.append(spec)
        return func

    return _decorator


register_test = selftest
