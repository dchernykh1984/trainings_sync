from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
import requests

from app.connectors.base import (
    Activity,
    ActivityMeta,
    ActivityUnavailableError,
    TransientDownloadError,
)
from app.connectors.cycling_site import CyclingSiteConnector
from app.credentials.base import Credentials
from app.tracking.tracker import TaskTracker

from .api_fakes import FIT, FakeRenderer, calls, logged, resp

_SITE = "https://universalbicycle.team"
_API = f"{_SITE}/api/v1/virtual-ride"
_TOKEN = "0f8e2c7a-personal-token"
_TCX = b'<?xml version="1.0"?>\n<TrainingCenterDatabase></TrainingCenterDatabase>'


def _ride(ride_id: int, finished: datetime, **kw: object) -> dict[str, object]:
    return {
        "id": ride_id,
        "route_name": "Medeu",
        "finished_at": finished.isoformat(),
        "duration_s": 3600.4,
        "has_file": True,
        **kw,
    }


def _finished(day: int, hour: int = 9) -> datetime:
    return datetime(2026, 12, day, hour, tzinfo=timezone.utc)


@pytest.fixture
def renderer() -> FakeRenderer:
    return FakeRenderer()


@pytest.fixture
def log() -> MagicMock:
    return MagicMock()


@pytest.fixture
def http() -> MagicMock:
    """Stands in for Session.request: every API call the connector makes."""
    return MagicMock()


def _creds(token: str = _TOKEN, url: str = _SITE) -> Credentials:
    return Credentials("rider", token, url=url)


@pytest.fixture
def connector(
    renderer: FakeRenderer, log: MagicMock, http: MagicMock
) -> CyclingSiteConnector:
    c = CyclingSiteConnector(_creds(), TaskTracker(renderer, sync_logger=log), _SITE)
    c._session = MagicMock(request=http)
    c._sign_in()
    return c


def _site(site: str = _SITE, **creds: str) -> CyclingSiteConnector:
    return CyclingSiteConnector(_creds(**creds), TaskTracker(FakeRenderer()), site)


def test_every_call_goes_to_the_site_s_own_address_with_the_personal_token() -> None:
    # A reader page's address carries its language; the API sits outside it.
    c = _site(f"{_SITE}/ru/", token=f" {_TOKEN}\n")
    c._sign_in()
    # the token as the requests' own auth: no ~/.netrc entry is read over it
    sent = c._session.prepare_request(requests.Request("GET", _API))
    assert sent.headers["Authorization"] == f"Bearer {_TOKEN}"
    assert c._base_url == _API


@pytest.mark.parametrize(
    ("site", "stored", "said"),
    [
        ("universalbicycle.team", _SITE, "https://host"),
        ("http://universalbicycle.team", "http://universalbicycle.team", "use https"),
        ("https://universalbicycle.te", _SITE, "is kept for"),  # only its prefix
        (_SITE, "https://universalbicycle.team.example", "is kept for"),
        (_SITE, "", "is kept for"),
        # (review) a backslash or a user part: requests would go to evil.example
        ("https://evil.example\\@universalbicycle.team", _SITE, "https://host"),
        ("https://evil.example@universalbicycle.team", _SITE, "https://host"),
        ("http://[::1:8000", "http://[::1]:8000", "https://host"),  # unreadable
    ],
)
async def test_the_token_goes_only_to_the_site_its_account_was_kept_for(
    site: str, stored: str, said: str
) -> None:
    c = _site(site, url=stored)
    c._session = MagicMock()
    with pytest.raises(PermissionError, match=said):
        await c.login()
    c._session.request.assert_not_called()


def test_an_account_kept_without_its_scheme_or_on_this_computer_is_the_site_s() -> None:
    _site(url="UniversalBicycle.team/ru/")._sign_in()
    local = _site("http://127.0.0.1:8000", url="http://127.0.0.1:8000")
    local._sign_in()
    assert local._base_url == "http://127.0.0.1:8000/api/v1/virtual-ride"


def test_a_token_with_a_line_break_inside_is_refused_without_saying_it() -> None:
    for token in ("SECRET-1\nSECOND", "\ufeffSECRET", ""):
        with pytest.raises(
            PermissionError, match="empty or has what no token has"
        ) as refused:
            _site(token=token)._sign_in()
        assert "SECRET" not in str(refused.value)


async def test_login_reads_who_the_token_is(
    connector: CyclingSiteConnector, log: MagicMock, http: MagicMock
) -> None:
    http.return_value = resp(
        body={"authenticated": True, "user_id": 7, "name": "Rider"}
    )
    await connector.login()
    assert calls(http) == [("GET", f"{_API}/me")]
    assert connector.user_label == "Rider"
    assert "Login: success (Rider)" in logged(log, "info")


@pytest.mark.parametrize(
    ("answer", "raised"),
    [
        (resp(401), requests.HTTPError),  # a token the site does not know
        (resp(body={"authenticated": False}), PermissionError),  # e-mail unconfirmed
    ],
)
async def test_a_refused_token_fails_the_login(
    connector: CyclingSiteConnector,
    renderer: FakeRenderer,
    http: MagicMock,
    answer: requests.Response,
    raised: type[Exception],
) -> None:
    http.return_value = answer
    with pytest.raises(raised):
        await connector.login()
    assert len(renderer.failed) == 1


async def test_rides_are_listed_in_the_window_from_their_finish_and_time(
    connector: CyclingSiteConnector, http: MagicMock
) -> None:
    http.return_value = resp(
        body=[
            _ride(3, _finished(22)),  # after the window
            _ride(2, _finished(20), has_file=False),  # no track kept
            _ride(1, _finished(18)),
        ]
    )
    metas = await connector.list_activities(date(2026, 12, 18), date(2026, 12, 21))
    assert [(m.external_id, m.downloadable) for m in metas] == [
        ("2", False),
        ("1", True),
    ]
    one = metas[1]
    assert one.start_time == _finished(18) - timedelta(seconds=3600)
    assert (one.elapsed_s, one.name, one.sport_type) == (3600, "Medeu", "VirtualRide")
    assert http.call_args.kwargs["params"] == {
        "limit": 100,
        "offset": 0,
        "demo": "false",
    }


async def test_the_history_is_read_page_after_page_until_it_passes_the_window(
    connector: CyclingSiteConnector, http: MagicMock
) -> None:
    newer = [_ride(1000 - i, _finished(21) - timedelta(hours=i)) for i in range(100)]
    older = [_ride(1, _finished(1)), _ride(2, _finished(1, hour=8))]
    http.side_effect = [resp(body=newer), resp(body=older)]
    metas = await connector.list_activities(date(2026, 12, 1), date(2026, 12, 31))
    assert len(metas) == 102
    assert [c.kwargs["params"]["offset"] for c in http.call_args_list] == [0, 100]


async def test_a_ride_met_again_on_the_next_page_is_listed_once(
    connector: CyclingSiteConnector, http: MagicMock
) -> None:
    # A ride saved during the read moved the rest by one: the 100th came again.
    first = [_ride(1000 - i, _finished(21) - timedelta(hours=i)) for i in range(100)]
    again = [first[-1], _ride(1, _finished(1))]
    http.side_effect = [resp(body=first), resp(body=again)]
    metas = await connector.list_activities(date(2026, 12, 1), date(2026, 12, 31))
    ids = [m.external_id for m in metas]
    assert len(ids) == len(set(ids)) == 101


def test_the_site_is_asked_for_two_files_at_a_time() -> None:
    # Each file is built as it is asked for, by a site of few threads.
    assert CyclingSiteConnector._max_concurrent == 2


async def test_a_full_page_older_than_the_window_ends_the_read(
    connector: CyclingSiteConnector, http: MagicMock
) -> None:
    old = [_ride(i, _finished(1) - timedelta(hours=i)) for i in range(100)]
    http.return_value = resp(body=old)
    assert await connector.list_activities(date(2026, 12, 10), date(2026, 12, 31)) == []
    assert http.call_count == 1


@pytest.mark.parametrize(("content", "fmt"), [(FIT, "fit"), (_TCX, "tcx")])
async def test_a_ride_s_file_is_downloaded_as_the_site_makes_it(
    connector: CyclingSiteConnector, http: MagicMock, content: bytes, fmt: str
) -> None:
    http.return_value = resp(content=content)
    meta = ActivityMeta("5", "Medeu", "VirtualRide", _finished(20), elapsed_s=60)
    activity = await connector.download_activity(meta)
    assert calls(http) == [("GET", f"{_API}/rides/5/file")]
    assert (activity.content, activity.format, activity.external_id) == (
        content,
        fmt,
        "5",
    )


@pytest.mark.parametrize(
    ("answer", "raised"),
    [
        (resp(404), ActivityUnavailableError),  # no track: the site makes no file
        (resp(content=b"<html>"), ActivityUnavailableError),
        (resp(503), TransientDownloadError),
        (resp(401), requests.HTTPError),
    ],
)
async def test_a_ride_without_a_file_is_passed_over_and_a_refusal_stops(
    connector: CyclingSiteConnector,
    http: MagicMock,
    answer: requests.Response,
    raised: type[Exception],
) -> None:
    http.return_value = answer
    meta = ActivityMeta("5", "Medeu", "VirtualRide", _finished(20))
    with pytest.raises(raised):
        await connector.download_activity(meta)


async def test_the_site_takes_no_files(connector: CyclingSiteConnector) -> None:
    activity = Activity(
        "g1", "Ride", "cycling", _finished(20), content=FIT, format="fit"
    )
    with pytest.raises(NotImplementedError):
        await connector.upload_activity(activity)


def test_a_local_site_s_token_is_not_handed_to_a_proxy() -> None:
    # (review) with HTTP_PROXY set, plain http to localhost went through the proxy,
    # the token in clear
    local = _site("http://127.0.0.1:8000", url="http://127.0.0.1:8000")
    local._sign_in()
    remote = _site()
    remote._sign_in()
    # a local https site keeps the environment: its CA bundle among it
    tls = _site("https://localhost:8443", url="https://localhost:8443")
    tls._sign_in()
    assert (local._session.trust_env, remote._session.trust_env) == (False, True)
    assert tls._session.trust_env is True


def test_a_netrc_entry_never_takes_the_token_s_place(tmp_path, monkeypatch) -> None:
    # (review, the plan generator's) a ~/.netrc entry replaced the Bearer token
    netrc = tmp_path / "netrc"
    netrc.write_text("default login someone password netrc-secret\n")
    monkeypatch.setenv("NETRC", str(netrc))
    c = _site()
    c._sign_in()
    sent = c._session.prepare_request(requests.Request("GET", f"{_API}/me"))
    assert sent.headers["Authorization"] == f"Bearer {_TOKEN}"


def test_the_api_s_own_address_finds_the_token_apart_from_a_saved_sign_in() -> None:
    # (review) a browser's saved sign-in under the site's address matched the
    # bare address: the API's own address is the token's alone
    c = _site(f"{_SITE}/api/v1", url=f"{_SITE}/api/v1")
    c._sign_in()
    assert c._base_url == _API
