from urllib.parse import parse_qs, urlsplit

import pytest
from app import parse_internal_origin
from app.utils import utils
from starlette.requests import Request


@pytest.mark.parametrize(
    "value",
    [
        "api:5000", "ftp://api", "http://", "http://api:", "http://api:0",
        "http://api:65536", "http://-api", "http://api,other", "http://[::1]extra",
        "http://user:pass@api", "http://api/path", "http://api?", "http://api#",
        " http://api", "http://ap\ni",
    ],
)
def test_internal_origin_rejects_invalid_settings(value):
    with pytest.raises(ValueError, match="INTERNAL_HOSTNAME"):
        parse_internal_origin(value)


@pytest.mark.parametrize("value", [None, ""])
def test_internal_origin_is_optional(value):
    assert parse_internal_origin(value) is None


@pytest.mark.parametrize(
    "scheme, hosts, matches",
    [
        ("http", [b"API:5000"], True),
        ("https", [b"api:5000"], False),
        ("http", [b"api"], False),
        ("http", [b"api:5000", b"api:5000"], False),
        ("http", [b"api:5000,evil.invalid"], False),
        ("http", [b"evil.invalid"], False),
        ("http", [], False),
    ],
)
def test_origin_requires_matching_scheme_and_single_host(monkeypatch, scheme, hosts, matches):
    monkeypatch.setattr(utils, "INTERNAL_ORIGIN", parse_internal_origin("http://api:5000/"))
    request = Request({
        "type": "http",
        "scheme": scheme,
        "headers": [(b"host", host) for host in hosts]
        + [(b"x-forwarded-host", b"api:5000"), (b"x-forwarded-proto", b"http")],
    })
    assert utils.pagination_origin(request) == ("http://api:5000" if matches else utils.HOSTNAME)


def test_internal_link_keeps_the_mounted_path_and_query():
    path = "/sensors/v1.1/Datastreams(8)/Observations"
    query = "$top=2&$skip=4&$filter=result%20gt%201&$select=result&include="
    origin = "https://[::1]:5000"
    assert parse_internal_origin(origin).geturl() == origin
    parsed = urlsplit(utils.build_nextLink(f"{path}?{query}", 3, origin=origin))
    assert (parsed.scheme, parsed.netloc, parsed.path) == ("https", "[::1]:5000", path)
    assert parse_qs(parsed.query, keep_blank_values=True) == {
        "$top": ["2"], "$skip": ["6"], "$filter": ["result gt 1"],
        "$select": ["result"], "include": [""],
    }
    assert utils.build_nextLink(f"{path}?{query}", 2, origin=origin) is None
