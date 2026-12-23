import pytest

import app.main as main


@pytest.mark.parametrize("network_enabled", [False, True])
def test_root_advertises_networks_only_when_enabled(
    monkeypatch, network_enabled
):
    monkeypatch.setattr(main, "NETWORK", int(network_enabled))

    collections = main.__handle_root()["value"]
    networks = [
        collection
        for collection in collections
        if collection["name"] == "Networks"
    ]

    if network_enabled:
        assert networks == [
            {
                "name": "Networks",
                "url": f"{main.HOSTNAME}{main.SUBPATH}{main.VERSION}/Networks",
            }
        ]
    else:
        assert networks == []
