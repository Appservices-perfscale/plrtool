"""Label filter: restrict loaded PipelineRuns by simple key=value matches.

The ``--label KEY=VALUE`` flag (repeatable, all pairs must match) selects
cached PLRs whose ``metadata.labels`` contain every given key with exactly
the given value - a client-side subset of the Kubernetes ``--selector``
grammar, enough to split a mixed cache (e.g. build/managed/test PLRs).
"""

from __future__ import annotations

from .exceptions import PlrtoolError

__all__ = ["matches_labels", "parse_label_specs"]
# ---------------------------------------------------------------------------
# Label filter: --label KEY=VALUE specs -> subset of the cache
# ---------------------------------------------------------------------------


def parse_label_specs(specs: list[str] | None) -> dict[str, str] | None:
    """Parse --label KEY=VALUE CLI specs into a {key: value} filter.

    Returns None when no specs were given (no filtering).  Raises
    PlrtoolError on a spec without '=' or with an empty key or value.
    """
    if not specs:
        return None
    labels: dict[str, str] = {}
    for spec in specs:
        key, sep, value = spec.partition("=")
        if not sep or not key or not value:
            raise PlrtoolError(f"invalid --label {spec!r}: expected KEY=VALUE")
        labels[key] = value
    return labels


def matches_labels(labels: dict[str, str], wanted: dict[str, str] | None) -> bool:
    """True when every key=value in wanted is present in labels."""
    if wanted is None:
        return True
    return all(labels.get(key) == value for key, value in wanted.items())
