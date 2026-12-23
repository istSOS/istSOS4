import pytest

import app.main as main


@pytest.mark.parametrize(
    "network_enabled, versioning_enabled",
    [(False, False), (False, True), (True, False), (True, True)],
)
def test_root_advertises_optional_collections_only_when_enabled(
    monkeypatch, network_enabled, versioning_enabled
):
    monkeypatch.setattr(main, "NETWORK", int(network_enabled))
    monkeypatch.setattr(main, "VERSIONING", int(versioning_enabled))

    collections = main.__handle_root()["value"]
    names = [
        collection
        for collection in collections
        if collection["name"] in {"Commits", "Networks"}
    ]

    expected_names = []
    if versioning_enabled:
        expected_names.append("Commits")
    if network_enabled:
        expected_names.append("Networks")
    assert [collection["name"] for collection in names] == expected_names

    optional_urls = {
        collection["name"]: collection["url"]
        for collection in collections
        if collection["name"] in {"Commits", "Networks"}
    }
    assert optional_urls == {
        name: f"{main.HOSTNAME}{main.SUBPATH}{main.VERSION}/{name}"
        for name in expected_names
    }
