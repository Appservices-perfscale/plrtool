"""Unit tests for the --label KEY=VALUE cache filter."""

import pytest

from plrtool import PlrtoolError, matches_labels, parse_label_specs

TYPE_KEY = "pipelines.appstudio.openshift.io/type"


def test_parse_label_specs_none_when_empty():
    assert parse_label_specs(None) is None
    assert parse_label_specs([]) is None


def test_parse_label_specs_single_and_repeated():
    assert parse_label_specs(["app=load-test"]) == {"app": "load-test"}
    # repeatable flags AND together; later spec of the same key wins
    assert parse_label_specs(["a=1", "b=2"]) == {"a": "1", "b": "2"}
    assert parse_label_specs(["a=1", "a=2"]) == {"a": "2"}


def test_parse_label_specs_value_may_contain_equals():
    # only the first '=' splits key from value
    assert parse_label_specs(["k=v=w"]) == {"k": "v=w"}


@pytest.mark.parametrize("spec", ["nope", "=v", "k=", "k"])
def test_parse_label_specs_rejects_malformed(spec):
    with pytest.raises(PlrtoolError, match="invalid --label"):
        parse_label_specs([spec])


def test_matches_labels_true_only_when_all_pairs_match():
    labels = {TYPE_KEY: "build", "app": "load-test"}
    assert matches_labels(labels, None)
    assert matches_labels({}, None)
    assert matches_labels(labels, {TYPE_KEY: "build"})
    assert matches_labels(labels, {TYPE_KEY: "build", "app": "load-test"})
    assert not matches_labels(labels, {TYPE_KEY: "managed"})
    assert not matches_labels(labels, {TYPE_KEY: "build", "tier": "db"})
    assert not matches_labels({}, {"app": "load-test"})
