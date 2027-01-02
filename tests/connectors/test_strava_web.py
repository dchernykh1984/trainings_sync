from __future__ import annotations

import gzip
import json
from datetime import date, datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests

from app.connectors import strava_web
from app.connectors.base import ActivityMeta, TransientDownloadError
from app.connectors.strava_web import (
    StravaWebConnector,
    StravaWebSessionError,
    _file_format,
    _to_meta,
    current_athlete,
    load_cookies,
    page_media,
    session_expiry,
    signed_in_as,
)
from app.credentials.base import Credentials
from app.tracking.tracker import TaskTracker

from .api_fakes import FIT, FakeRenderer, calls, logged, resp

_PAGE = (
    "<script>currentAthlete = new Strava.Models.CurrentAthlete("
    '{"id":1613761,"logged_in":true,"display_name":"Denis C | UBT",'
    '"first_name":"Denis","last_name":"C"});</script>'
)
_FAR = datetime(2030, 1, 1, tzinfo=timezone.utc).timestamp()
_COOKIES: list[dict[str, Any]] = [
    {"name": "_strava4_session", "value": "s", "domain": ".strava.com", "path": "/"},
    {
        "name": "strava_remember_token",
        "value": "t",
        "domain": ".strava.com",
        "expiry": _FAR,
    },
]
_DT = datetime(2026, 11, 30, 7, 0, tzinfo=timezone.utc)
_META = ActivityMeta(
    external_id="21185207541", name="Morning Ride", sport_type="Ride", start_time=_DT
)
_GPX = b"<?xml version='1.0'?>\n<gpx version='1.1'><trk/></gpx>"
_TCX = b"<?xml version='1.0'?>\n<TrainingCenterDatabase><Activities/>"


def _model(activity_id: int, start: str, **fields: object) -> dict:
    return {
        "id": activity_id,
        "name": f"Ride {activity_id}",
        "type": "Ride",
        "sport_type": "Ride",
        "start_time": start,
        "elapsed_time_raw": 3600,
    } | fields


def _page(models: list[dict], total: int) -> requests.Response:
    return resp(body={"models": models, "page": 1, "perPage": 100, "total": total})


def _html(
    text: str, url: str = "https://www.strava.com/athlete/training"
) -> requests.Response:
    r = resp(content=text.encode())
    r.url = url
    return r


@pytest.fixture(autouse=True)
def _no_gap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(strava_web, "_REQUEST_GAP_S", 0.0)


@pytest.fixture
def renderer() -> FakeRenderer:
    return FakeRenderer()


@pytest.fixture
def log() -> MagicMock:
    return MagicMock()


@pytest.fixture
def http() -> MagicMock:
    return MagicMock()


def _connector(
    renderer: FakeRenderer,
    log: MagicMock,
    http: MagicMock,
    cookies: object = _COOKIES,
) -> StravaWebConnector:
    c = StravaWebConnector(
        Credentials(login="1613761", password=json.dumps(cookies)),
        TaskTracker(renderer, sync_logger=log),
    )
    c._session.request = http  # type: ignore[method-assign]
    return c


@pytest.fixture
def connector(
    renderer: FakeRenderer, log: MagicMock, http: MagicMock
) -> StravaWebConnector:
    return _connector(renderer, log, http)


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def test_current_athlete_reads_the_signed_in_athlete() -> None:
    assert current_athlete(_PAGE) == ("1613761", "Denis C")


def test_current_athlete_falls_back_to_the_display_name() -> None:
    page = _PAGE.replace('"first_name":"Denis","last_name":"C"', '"x":1')
    assert current_athlete(page) == ("1613761", "Denis C | UBT")


@pytest.mark.parametrize(
    "page",
    [
        "<html>login</html>",
        _PAGE.replace('"logged_in":true', '"logged_in":false'),
        "new Strava.Models.CurrentAthlete({broken",
        "new Strava.Models.CurrentAthlete([1, 2])",
    ],
)
def test_current_athlete_none_when_not_signed_in(page: str) -> None:
    assert current_athlete(page) is None


def test_signed_in_as_asks_with_the_cookies(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[tuple[str, str | None]] = []

    def get(
        self: requests.Session, url: str, timeout: float | None = None
    ) -> requests.Response:
        asked.append((url, self.cookies.get("_strava4_session")))
        return _html(_PAGE)

    monkeypatch.setattr(requests.Session, "get", get)
    assert signed_in_as(_COOKIES) == ("1613761", "Denis C")
    assert asked == [("https://www.strava.com/athlete/training", "s")]


def test_signed_in_as_nobody_when_signed_out(monkeypatch: pytest.MonkeyPatch) -> None:
    login = _html("<html>log in</html>", "https://www.strava.com/login")
    monkeypatch.setattr(requests.Session, "get", lambda *_, **__: login)
    assert signed_in_as(_COOKIES) is None


def test_signed_in_as_takes_an_error_for_no_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(requests.Session, "get", lambda *_, **__: resp(503))
    with pytest.raises(requests.RequestException):
        signed_in_as(_COOKIES)


def test_load_cookies_reads_the_saved_list() -> None:
    assert load_cookies(json.dumps(_COOKIES)) == _COOKIES


@pytest.mark.parametrize("text", ["", "not json", "{}", "[1]", '[{"value": "x"}]'])
def test_load_cookies_refuses_anything_else(text: str) -> None:
    with pytest.raises(StravaWebSessionError, match="Sign in to Strava"):
        load_cookies(text)


def test_session_expiry_is_the_remember_me_cookie() -> None:
    assert session_expiry(_COOKIES) == datetime(2030, 1, 1, tzinfo=timezone.utc)
    assert session_expiry(_COOKIES[:1]) is None


def test_to_meta_maps_a_listed_activity() -> None:
    meta = _to_meta(_model(5, "2026-11-30T07:00:00+0000"))
    assert meta == ActivityMeta(
        external_id="5",
        name="Ride 5",
        sport_type="Ride",
        start_time=_DT,
        elapsed_s=3600,
    )


def test_to_meta_falls_back_to_type_and_unknown_duration() -> None:
    meta = _to_meta(
        _model(5, "2026-11-30T07:00:00Z", sport_type=None, elapsed_time_raw=None)
    )
    assert meta is not None
    assert (meta.sport_type, meta.elapsed_s) == ("Ride", None)


@pytest.mark.parametrize(
    "model",
    [
        _model(5, "not a time"),
        _model(5, None),  # type: ignore[arg-type]
        _model(0, "2026-11-30T07:00:00Z"),
    ],
)
def test_to_meta_none_without_a_start_or_an_id(model: dict) -> None:
    assert _to_meta(model) is None


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (FIT, (FIT, "fit")),
        (gzip.compress(FIT), (FIT, "fit")),
        (_GPX, (_GPX, "gpx")),
        (_TCX, (_TCX, "tcx")),
        (b"<html>no file</html>", None),
        (b"\x1f\x8bnot gzip", None),
    ],
)
def test_file_format(content: bytes, expected: tuple[bytes, str] | None) -> None:
    assert _file_format(content) == expected


# ---------------------------------------------------------------------------
# Login
# ---------------------------------------------------------------------------


async def test_login_signs_in_with_the_saved_cookies(
    connector: StravaWebConnector, http: MagicMock, log: MagicMock
) -> None:
    http.return_value = _html(_PAGE)
    checked: list[str] = []
    connector.account_check = checked.append
    await connector.login()
    assert calls(http) == [("GET", "https://www.strava.com/athlete/training")]
    assert connector._session.cookies.get("_strava4_session") == "s"
    assert connector.user_label == "Denis C"
    assert checked == ["1613761"]
    assert "athlete_id=1613761" in logged(log, "info")
    assert "session until 2030-01-01" in logged(log, "info")


async def test_login_fails_on_a_session_that_ran_out(
    connector: StravaWebConnector, http: MagicMock, renderer: FakeRenderer
) -> None:
    http.return_value = _html("<html>log in</html>", "https://www.strava.com/login")
    with pytest.raises(StravaWebSessionError, match="has run out"):
        await connector.login()
    assert "Login failed" in (renderer.failed[0].error or "")


async def test_login_fails_on_a_refused_session(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.return_value = resp(403)
    with pytest.raises(StravaWebSessionError, match="refused"):
        await connector.login()


async def test_login_passes_other_errors_on(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.return_value = resp(404)
    with pytest.raises(requests.HTTPError):
        await connector.login()


async def test_login_without_a_saved_session_says_to_sign_in(
    renderer: FakeRenderer, log: MagicMock, http: MagicMock
) -> None:
    connector = _connector(renderer, log, http, cookies="")
    with pytest.raises(StravaWebSessionError, match="Sign in to Strava"):
        await connector.login()
    http.assert_not_called()


async def test_login_refuses_another_account(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.return_value = _html(_PAGE)

    def check(account: str) -> None:
        raise ValueError(f"not {account}")

    connector.account_check = check
    with pytest.raises(ValueError, match="not 1613761"):
        await connector.login()


async def test_login_warns_before_the_session_runs_out(
    renderer: FakeRenderer, log: MagicMock, http: MagicMock
) -> None:
    soon = (datetime.now(timezone.utc) + timedelta(days=1)).timestamp()
    cookies = [_COOKIES[0], _COOKIES[1] | {"expiry": soon}]
    connector = _connector(renderer, log, http, cookies=cookies)
    http.return_value = _html(_PAGE)
    await connector.login()
    assert any("runs out on" in w for w in renderer.warnings)


def test_user_label_before_login(connector: StravaWebConnector) -> None:
    assert connector.user_label == "1613761"
    connector._athlete_id = ""
    assert connector.user_label == "not signed in"


async def test_requests_keep_a_gap(
    connector: StravaWebConnector, http: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(strava_web, "_REQUEST_GAP_S", 0.05)
    http.return_value = _html(_PAGE)
    sleeps: list[float] = []
    real_sleep = strava_web.asyncio.sleep

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        await real_sleep(0)

    with patch.object(strava_web.asyncio, "sleep", fake_sleep):
        await connector._request("GET", "/a")
        await connector._request("GET", "/b")
    assert len(sleeps) == 1 and 0 < sleeps[0] <= 0.05


# ---------------------------------------------------------------------------
# Listing
# ---------------------------------------------------------------------------


async def test_list_keeps_the_activities_within_the_dates(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.return_value = _page(
        [
            _model(3, "2026-12-02T07:00:00+0000"),
            _model(2, "2026-11-30T07:00:00+0000", description="Easy spin"),
            _model(1, "2026-11-01T07:00:00+0000"),
            _model(9, "no start"),
        ],
        total=4,
    )
    metas = await connector.list_activities(date(2026, 11, 2), date(2026, 12, 1))
    assert [m.external_id for m in metas] == ["2"]
    assert connector._descriptions == {"2": "Easy spin"}
    call = http.call_args
    assert call.args[1] == "https://www.strava.com/athlete/training_activities"
    assert call.kwargs["params"]["page"] == 1
    assert call.kwargs["headers"]["X-Requested-With"] == "XMLHttpRequest"


async def test_list_counts_the_local_day(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    # 23:30 UTC on Nov 30 is already Dec 1 where it was ridden.
    local = datetime(2026, 12, 1, 2, 30, tzinfo=timezone.utc).timestamp()
    http.return_value = _page(
        [_model(2, "2026-11-30T23:30:00+0000", start_date_local_raw=local)], total=1
    )
    assert await connector.list_activities(date(2026, 12, 1), date(2026, 12, 1))


async def test_list_pages_until_it_passes_the_start(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    newer = [_model(i, "2026-11-30T07:00:00+0000") for i in range(100, 200)]
    older = [_model(5, "2026-10-01T07:00:00+0000")]
    http.side_effect = [_page(newer, total=500), _page(older, total=500)]
    metas = await connector.list_activities(date(2026, 11, 1), date(2026, 12, 1))
    assert len(metas) == 100
    assert http.call_count == 2


@pytest.mark.parametrize("total", [45, 0])
async def test_list_pages_by_what_came_when_strava_gives_fewer(
    connector: StravaWebConnector, http: MagicMock, total: int
) -> None:
    # Fewer a page than asked for, or no total at all: page on regardless.
    first = [_model(i, "2026-11-30T07:00:00+0000") for i in range(100, 120)]
    second = [_model(i, "2026-11-29T07:00:00+0000") for i in range(200, 220)]
    third = [_model(i, "2026-11-28T07:00:00+0000") for i in range(300, 305)]
    http.side_effect = [
        _page(first, total),
        _page(second, total),
        _page(third, total),
        _page([], total),
    ]
    metas = await connector.list_activities(date(2026, 11, 1), date(2026, 12, 1))
    assert len(metas) == 45
    assert http.call_count == (3 if total else 4)


async def test_list_warns_when_it_runs_out_of_pages(
    connector: StravaWebConnector,
    http: MagicMock,
    renderer: FakeRenderer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(strava_web, "_MAX_PAGES", 2)
    http.side_effect = [
        _page([_model(i, "2026-11-30T07:00:00+0000")], total=0) for i in (1, 2)
    ]
    metas = await connector.list_activities(date(2026, 11, 1), date(2026, 12, 1))
    assert len(metas) == 2
    assert any("stopped after 2 pages" in w for w in renderer.warnings)


async def test_list_stops_on_an_empty_page(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.return_value = _page([], total=500)
    assert await connector.list_activities(date(2026, 11, 1), date(2026, 12, 1)) == []
    assert http.call_count == 1


async def test_list_on_a_signed_out_session(
    connector: StravaWebConnector, http: MagicMock, renderer: FakeRenderer
) -> None:
    http.return_value = _html("<html>log in</html>")
    with pytest.raises(StravaWebSessionError):
        await connector.list_activities(date(2026, 11, 1), date(2026, 12, 1))
    assert renderer.failed


@pytest.mark.parametrize("body", [{"page": 1}, [1, 2]])
async def test_list_refuses_an_answer_without_models(
    connector: StravaWebConnector, http: MagicMock, body: object
) -> None:
    http.return_value = resp(body=body)
    with pytest.raises(ValueError, match="models"):
        await connector.list_activities(date(2026, 11, 1), date(2026, 12, 1))


# ---------------------------------------------------------------------------
# Downloading
# ---------------------------------------------------------------------------


_NO_PHOTOS = _html("<html>activity</html>")


async def test_download_takes_the_original_file(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    connector._descriptions["21185207541"] = "Easy spin"
    http.side_effect = [resp(content=FIT), _NO_PHOTOS]
    activity = await connector.download_activity(_META)
    assert (activity.content, activity.format) == (FIT, "fit")
    assert activity.description == "Easy spin"
    assert activity.media == ()
    assert calls(http) == [
        ("GET", "https://www.strava.com/activities/21185207541/export_original"),
        ("GET", "https://www.strava.com/activities/21185207541"),
    ]


async def test_download_without_an_original_takes_the_gpx(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.side_effect = [resp(404), resp(content=_GPX), _NO_PHOTOS]
    activity = await connector.download_activity(_META)
    assert (activity.content, activity.format) == (_GPX, "gpx")
    assert calls(http)[1][1].endswith("/export_gpx")


async def test_download_without_any_file_builds_a_minimal_tcx(
    connector: StravaWebConnector, http: MagicMock, log: MagicMock
) -> None:
    http.side_effect = [_html("<html>activity</html>"), resp(404), _NO_PHOTOS]
    activity = await connector.download_activity(_META)
    assert activity.format == "tcx"
    assert b"created by trainings-sync" in activity.content
    assert "minimal TCX" in logged(log, "info")


async def test_download_on_a_signed_out_session(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.return_value = _html("<html>log in</html>", "https://www.strava.com/login")
    with pytest.raises(StravaWebSessionError, match="has run out"):
        await connector.download_activity(_META)


async def test_download_on_a_refused_session(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.return_value = resp(401)
    with pytest.raises(StravaWebSessionError, match="HTTP 401"):
        await connector.download_activity(_META)


def _photos_page(*photos: object) -> requests.Response:
    script = f"<script>\n var photosJson = {json.dumps(list(photos))};\n</script>"
    return _html(f"<html>{script}</html>")


_PHOTO_A = {
    "id": 1,
    "media_type": 1,
    "caption_escaped": "At the &quot;top&quot;",
    "large": "https://cdn.test/a-1536x2048.jpg",
    "thumbnail": "https://cdn.test/a-small.jpg",
}
_PHOTO_B = {
    "id": 2,
    "media_type": 1,
    "caption_escaped": "",
    "large": "https://cdn.test/b.jpg",
}
# A video as Strava's page lists it: a still, and the HLS playlist it plays.
_VIDEO = {
    "id": 3,
    "media_type": 2,
    "caption_escaped": "Descent",
    "large": "https://v.cdn.test/k3y/thumbnails/k3y_1920x1080.jpg",
    "thumbnail": "https://v.cdn.test/k3y/thumbnails/k3y_1920x1080.jpg",
    "video": "https://v.cdn.test/k3y/hls/k3y.m3u8",
    "duration": 30.0,
}
_VIDEO_STILL = "https://v.cdn.test/k3y/thumbnails/k3y_1920x1080.jpg"
_VIDEO_FILE = "https://v.cdn.test/k3y/k3y.mp4"


def test_page_media_reads_the_photo_list() -> None:
    page = _photos_page(_PHOTO_A, _PHOTO_B, {"large": None, "thumbnail": ""}, "x")
    assert page_media(page.text) == [
        ("photo", "https://cdn.test/a-1536x2048.jpg", 'At the "top"'),
        ("photo", "https://cdn.test/b.jpg", None),
    ]


def test_page_media_gives_a_video_its_still_and_its_uploaded_file() -> None:
    assert page_media(_photos_page(_VIDEO).text) == [
        ("photo", _VIDEO_STILL, "Descent"),
        ("video", _VIDEO_FILE, "Descent"),
    ]


def test_page_media_never_takes_a_video_for_a_photo() -> None:
    # A playlist of another shape says nothing of where the file is.
    odd = {
        "large": "https://cdn.test/v.m3u8",
        "thumbnail": "https://cdn.test/v.jpg",
        "video": "https://cdn.test/v.m3u8",
    }
    only_video = {"large": "https://cdn.test/w.mp4", "video": "https://cdn.test/w.mp4"}
    assert page_media(_photos_page(odd, only_video).text) == [
        ("photo", "https://cdn.test/v.jpg", None)
    ]


@pytest.mark.parametrize(
    "page", ["<html></html>", "var photosJson = [broken", "var photosJson = {};"]
)
def test_page_media_none_without_a_list(page: str) -> None:
    assert page_media(page) == []


async def test_download_takes_the_photos_on_the_page(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.side_effect = [resp(content=FIT), _photos_page(_PHOTO_A, _PHOTO_B)]
    fetched: list[str] = []

    def fetch(url: str, timeout: float, log_fn: object = None) -> bytes:
        fetched.append(url)
        return b"jpeg:" + url.encode()

    with patch.object(strava_web, "_fetch_url_bytes", fetch):
        activity = await connector.download_activity(_META)
    assert fetched == ["https://cdn.test/a-1536x2048.jpg", "https://cdn.test/b.jpg"]
    assert [(m.media_type, m.caption, m.url) for m in activity.media] == [
        ("photo", 'At the "top"', "https://cdn.test/a-1536x2048.jpg"),
        ("photo", None, "https://cdn.test/b.jpg"),
    ]
    assert activity.media[0].content == b"jpeg:https://cdn.test/a-1536x2048.jpg"


async def test_download_takes_a_video_with_its_still(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.side_effect = [resp(content=FIT), _photos_page(_VIDEO)]
    bounds: list[float] = []
    real_bound = strava_web._run_with_timeout

    async def bound(coro: object, timeout_s: float = 30.0) -> object:
        bounds.append(timeout_s)
        return await real_bound(coro, timeout_s)  # type: ignore[arg-type]

    def fetch(url: str, timeout: float, log_fn: object = None) -> bytes:
        return b"mp4" if url.endswith(".mp4") else b"jpeg"

    with (
        patch.object(strava_web, "_fetch_url_bytes", fetch),
        patch.object(strava_web, "_run_with_timeout", bound),
    ):
        activity = await connector.download_activity(_META)
    assert [(m.media_type, m.url, m.content) for m in activity.media] == [
        ("photo", _VIDEO_STILL, b"jpeg"),
        ("video", _VIDEO_FILE, b"mp4"),
    ]
    # A whole video gets longer than a photo before it counts as stalled.
    assert bounds == [strava_web._PHOTO_TIMEOUT_S, strava_web._VIDEO_TIMEOUT_S]


async def test_download_keeps_the_still_of_a_video_that_is_gone(
    connector: StravaWebConnector, http: MagicMock, log: MagicMock
) -> None:
    http.side_effect = [resp(content=FIT), _photos_page(_VIDEO)]

    def fetch(url: str, timeout: float, log_fn: object = None) -> bytes:
        if url.endswith(".mp4"):
            raise _http_error(403)
        return b"jpeg"

    with patch.object(strava_web, "_fetch_url_bytes", fetch):
        activity = await connector.download_activity(_META)
    assert [m.media_type for m in activity.media] == ["photo"]
    assert "video #2 unavailable (403)" in logged(log, "warning")


def _http_error(status: int) -> requests.HTTPError:
    return requests.HTTPError(response=resp(status))


async def test_download_skips_a_photo_that_is_gone(
    connector: StravaWebConnector, http: MagicMock, log: MagicMock
) -> None:
    http.side_effect = [resp(content=FIT), _photos_page(_PHOTO_A, _PHOTO_B)]

    def fetch(url: str, timeout: float, log_fn: object = None) -> bytes:
        if "a-" in url:
            raise _http_error(404)
        return b"jpeg"

    with patch.object(strava_web, "_fetch_url_bytes", fetch):
        activity = await connector.download_activity(_META)
    assert [m.url for m in activity.media] == ["https://cdn.test/b.jpg"]
    assert "photo #1 unavailable (404)" in logged(log, "warning")


@pytest.mark.parametrize("error", [_http_error(503), requests.ConnectionError("reset")])
async def test_download_retries_later_when_a_photo_fails(
    connector: StravaWebConnector, http: MagicMock, error: Exception
) -> None:
    http.side_effect = [resp(content=FIT), _photos_page(_PHOTO_A)]

    def fetch(url: str, timeout: float, log_fn: object = None) -> bytes:
        raise error

    with (
        patch.object(strava_web, "_fetch_url_bytes", fetch),
        pytest.raises(TransientDownloadError),
    ):
        await connector.download_activity(_META)


async def test_download_without_the_activity_page_has_no_photos(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.side_effect = [resp(content=FIT), resp(404)]
    activity = await connector.download_activity(_META)
    assert activity.media == ()


async def test_download_photos_on_a_refused_session(
    connector: StravaWebConnector, http: MagicMock
) -> None:
    http.side_effect = [resp(content=FIT), resp(403)]
    with pytest.raises(StravaWebSessionError, match="HTTP 403"):
        await connector.download_activity(_META)


async def test_upload_is_refused(connector: StravaWebConnector) -> None:
    with pytest.raises(NotImplementedError):
        await connector.upload_activity(MagicMock())
