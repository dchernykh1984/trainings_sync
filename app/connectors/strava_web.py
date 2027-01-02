"""Strava through a signed-in browser session: strava.com itself, not the API.

The API needs an API application of your own, and since 2026 Strava gives one
only to a paid subscription; its refresh token is also shared by everything
that uses the same application, so one program's refresh can sign another out.
This connector instead reads what strava.com shows a signed-in athlete: the
activity list of "My Activities", each activity's original file (the FIT, TCX
or GPX it was uploaded as, not one rebuilt from data streams) and the photos and
videos on its page: each photo in the size the API gives (2048 pixels on the long
side), each video as the MP4 it was uploaded as, with its still as a photo.

Its limits, which the README spells out as well:
- it signs in by hand, in a Chrome window (app/connectors/strava_web_sign_in.py),
  and that session lasts about a month; after that every run fails its login
  until you sign in again;
- the addresses it reads are not a published API: Strava can change them at
  any time, and its terms do not allow reading strava.com by a program;
- it only downloads: it uploads nothing;
- the cookies it keeps open the whole Strava account, not just its activities.

The credential's password is the session's cookies as JSON, the list a browser
gives; its login is the id of the athlete who signed in.
"""

from __future__ import annotations

import asyncio
import gzip
import html
import json
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Literal

import requests

from app.connectors.base import (
    Activity,
    ActivityMeta,
    ActivityUnavailableError,
    MediaItem,
    TransientDownloadError,
    _fetch_url_bytes,
    _run_with_timeout,
)
from app.connectors.http_api import HttpApiConnector, _is_fit, _parse_start, _status
from app.connectors.strava import _build_tcx
from app.credentials.base import Credentials
from app.tracking.tracker import TaskTracker

_BASE_URL = "https://www.strava.com"
_TRAINING_PAGE = "/athlete/training"
_LIST_PATH = "/athlete/training_activities"
# What strava.com gives a page whatever is asked: 100 asked, 20 came.
_PER_PAGE = 20
# A guard against a list that never ends: 50000 activities, far past any
# athlete's. Reaching it warns, as the activities past it go unlisted.
_MAX_PAGES = 2500
# strava.com is a website, not an API with published limits: keep a second
# between requests, as a person clicking through it would.
_REQUEST_GAP_S = 1.0
# Warn this long before the session runs out, so that a sign-in comes first.
_EXPIRY_WARNING = timedelta(days=3)
_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_CURRENT_ATHLETE = re.compile(r"new Strava\.Models\.CurrentAthlete\(")
# An activity's page lists its photos and videos in a script:
# var photosJson = [...];
_PHOTOS_JSON = re.compile(r"\bphotosJson\s*=\s*")
# A video's HLS playlist, which the page plays (720p at most), sits next to
# the MP4 that was uploaded: https://<cdn>/<key>/hls/<key>.m3u8 has the file
# at https://<cdn>/<key>/<key>.mp4 (1080p for a phone's video).
_HLS_PLAYLIST = re.compile(r"^(https://[^/]+/([^/]+))/hls/\2\.m3u8$")
_PHOTO_TIMEOUT_S = 30.0
# A whole video: Strava keeps 30 seconds, about 40 MB at 1080p.
_VIDEO_TIMEOUT_S = 600.0
MediaType = Literal["photo", "video"]
_SIGN_IN_AGAIN = (
    "sign in to Strava again (Credentials tab: edit the account, then"
    " 'Sign in to Strava (web)...')"
)


class StravaWebSessionError(PermissionError):
    """The saved session is not signed in: it ran out, or was signed out."""


def current_athlete(html: str) -> tuple[str, str] | None:
    """The signed-in athlete's id and name on a strava.com page, if any."""
    match = _CURRENT_ATHLETE.search(html)
    if match is None:
        return None
    try:
        data, _ = json.JSONDecoder().raw_decode(html, match.end())
    except ValueError:
        return None
    if not isinstance(data, dict) or not data.get("logged_in") or not data.get("id"):
        return None
    parts = (data.get("first_name") or "", data.get("last_name") or "")
    name = " ".join(p for p in parts if p) or str(data.get("display_name") or "")
    return str(data["id"]), name


def page_media(page: str) -> list[tuple[MediaType, str, str | None]]:
    """The (type, url, caption) of each photo and video on an activity's page.

    A video gives its still as a photo, as the API does, and then the MP4 it
    was uploaded as (see _HLS_PLAYLIST).
    """
    match = _PHOTOS_JSON.search(page)
    if match is None:
        return []
    try:
        photos, _ = json.JSONDecoder().raw_decode(page, match.end())
    except ValueError:
        return []
    found: list[tuple[MediaType, str, str | None]] = []
    for photo in photos if isinstance(photos, list) else []:
        if not isinstance(photo, dict):
            continue
        caption = html.unescape(str(photo.get("caption_escaped") or "")).strip()
        video = photo.get("video")
        # A video's still, never the video itself: that is no photo.
        url = next(
            (
                u
                for u in (photo.get("large"), photo.get("thumbnail"))
                if isinstance(u, str) and u and u != video
            ),
            None,
        )
        if url is not None:
            found.append(("photo", url, caption or None))
        playlist = _HLS_PLAYLIST.match(video) if isinstance(video, str) else None
        if playlist is not None:
            mp4 = f"{playlist.group(1)}/{playlist.group(2)}.mp4"
            found.append(("video", mp4, caption or None))
    return found


def _add_cookies(session: requests.Session, cookies: list[dict[str, Any]]) -> None:
    for c in cookies:
        session.cookies.set(
            c["name"],
            str(c.get("value", "")),
            domain=c.get("domain", ".strava.com"),
            path=c.get("path", "/"),
        )


def signed_in_as(cookies: list[dict[str, Any]]) -> tuple[str, str] | None:
    """The id and name of the athlete whose session these cookies are, None if
    signed out: asked of the page a login asks, so a sync can use what passes.

    Raises requests.RequestException when Strava gives no answer.
    """
    with requests.Session() as session:
        session.headers["User-Agent"] = _USER_AGENT
        _add_cookies(session, cookies)
        resp = session.get(_BASE_URL + _TRAINING_PAGE, timeout=30)
    resp.raise_for_status()
    return current_athlete(resp.text)


def load_cookies(text: str) -> list[dict[str, Any]]:
    """The cookies a sign-in saved: a JSON list of objects with name and value."""
    try:
        cookies = json.loads(text)
    except ValueError:
        cookies = None
    if not isinstance(cookies, list) or not all(
        isinstance(c, dict) and isinstance(c.get("name"), str) for c in cookies
    ):
        raise StravaWebSessionError(f"no Strava web session saved: {_SIGN_IN_AGAIN}")
    return cookies


def session_expiry(cookies: list[dict[str, Any]]) -> datetime | None:
    """When the session's remember-me cookie runs out, None if it has none."""
    expiries = [
        c["expiry"]
        for c in cookies
        if "remember" in c["name"] and isinstance(c.get("expiry"), int | float)
    ]
    if not expiries:
        return None
    return datetime.fromtimestamp(min(expiries), timezone.utc)


def _start(model: dict[str, Any]) -> datetime | None:
    value = model.get("start_time")
    if not isinstance(value, str):
        return None
    try:
        return _parse_start(value)
    except ValueError:
        return None


def _local_day(model: dict[str, Any], start: datetime) -> date:
    """The day an activity started on where it took place, as the API counts it."""
    local = model.get("start_date_local_raw")
    if isinstance(local, int | float):
        return datetime.fromtimestamp(local, timezone.utc).date()
    return start.date()


def _to_meta(model: dict[str, Any]) -> ActivityMeta | None:
    """An ActivityMeta for one listed activity, None without an id or a start."""
    start = _start(model)
    if start is None or not model.get("id"):
        return None
    elapsed = model.get("elapsed_time_raw")
    return ActivityMeta(
        external_id=str(model["id"]),
        name=str(model.get("name") or ""),
        sport_type=str(model.get("sport_type") or model.get("type") or ""),
        start_time=start,
        elapsed_s=int(elapsed) if isinstance(elapsed, int | float) else None,
    )


def _file_format(content: bytes) -> tuple[bytes, str] | None:
    """The file's content and format, unpacked from gzip; None if not a track."""
    if content[:2] == b"\x1f\x8b":
        try:
            content = gzip.decompress(content)
        except (OSError, EOFError):
            return None
    if _is_fit(content):
        return content, "fit"
    head = content[:2048]
    if b"<TrainingCenterDatabase" in head:
        return content, "tcx"
    if b"<gpx" in head:
        return content, "gpx"
    return None


class StravaWebConnector(HttpApiConnector):
    _service = "Strava web"
    _base_url = _BASE_URL
    # One request at a time, a second apart: see _REQUEST_GAP_S.
    _max_concurrent = 1
    _default_retry_after_s = 60.0

    def __init__(self, credentials: Credentials, tracker: TaskTracker) -> None:
        super().__init__(tracker)
        self._cookies_text = credentials.password
        self._athlete_id = credentials.login.strip()
        self._athlete_name = ""
        self._descriptions: dict[str, str] = {}
        self._gap_lock = asyncio.Lock()
        self._next_request_at = 0.0
        self._session.headers["User-Agent"] = _USER_AGENT

    @property
    def user_label(self) -> str:
        return self._athlete_name or self._athlete_id or "not signed in"

    async def _request(
        self, method: str, path: str, **kwargs: Any
    ) -> requests.Response:
        async with self._gap_lock:
            wait = self._next_request_at - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            self._next_request_at = time.monotonic() + _REQUEST_GAP_S
        return await super()._request(method, path, **kwargs)

    async def login(self) -> None:
        task_name = await self._tracker.add_task(
            f"Strava web ({self.user_label}): login", total=1
        )
        log = self._tracker.sync_logger
        try:
            cookies = load_cookies(self._cookies_text)
            _add_cookies(self._session, cookies)
            athlete = await self._signed_in_athlete()
            self._athlete_id, self._athlete_name = athlete
            if self.account_check is not None:
                self.account_check(self._athlete_id)
        except BaseException as exc:
            await self._tracker.fail(task_name, error=f"Login failed: {exc}")
            raise
        expiry = session_expiry(cookies)
        if expiry is not None and expiry - datetime.now(timezone.utc) < _EXPIRY_WARNING:
            await self._tracker.warn(
                task_name,
                f"the Strava web session runs out on {expiry:%Y-%m-%d}: "
                + _SIGN_IN_AGAIN,
            )
        if log:
            until = f", session until {expiry:%Y-%m-%d}" if expiry else ""
            log.info(
                f"[Strava web] Login: success (athlete_id={self._athlete_id},"
                f" {self._athlete_name}{until})"
            )
        await self._tracker.advance(task_name)
        await self._tracker.finish(task_name)

    async def _signed_in_athlete(self) -> tuple[str, str]:
        try:
            resp = await self._request("GET", _TRAINING_PAGE)
        except requests.HTTPError as exc:
            if _status(exc) in (401, 403):
                raise StravaWebSessionError(
                    f"Strava refused the web session: {_SIGN_IN_AGAIN}"
                ) from exc
            raise
        athlete = current_athlete(resp.text)
        if athlete is None:
            raise StravaWebSessionError(
                f"the Strava web session has run out: {_SIGN_IN_AGAIN}"
            )
        return athlete

    async def _list_page(self, page: int) -> tuple[list[dict[str, Any]], int]:
        resp = await self._request(
            "GET",
            _LIST_PATH,
            params={"new_activity_only": "false", "page": page, "per_page": _PER_PAGE},
            headers={
                "Accept": "application/json",
                "X-Requested-With": "XMLHttpRequest",
            },
        )
        try:
            data = resp.json()
        except ValueError:
            # A signed-out request is answered with the login page.
            raise StravaWebSessionError(
                f"the Strava web session has run out: {_SIGN_IN_AGAIN}"
            ) from None
        models = data.get("models") if isinstance(data, dict) else None
        if not isinstance(models, list):
            raise ValueError("Strava web: the activity list has no 'models'")
        total = data.get("total")
        return [m for m in models if isinstance(m, dict)], (
            total if isinstance(total, int) else 0
        )

    async def list_activities(self, start: date, end: date) -> list[ActivityMeta]:
        task_name = await self._tracker.add_task(
            f"Strava web ({self.user_label}): fetch activity list", total=None
        )
        log = self._tracker.sync_logger
        metas: dict[str, ActivityMeta] = {}
        seen = 0
        try:
            for page in range(1, _MAX_PAGES + 1):
                models, total = await self._list_page(page)
                seen += len(models)
                days = [self._take(m, start, end, metas) for m in models]
                if models:
                    await self._tracker.advance(task_name, amount=len(models))
                if log:
                    log.debug(
                        f"[Strava web] List ({self.user_label}):"
                        f" page {page} -> {len(models)} activities"
                    )
                # Newest first: a page that ends before `start` ends the list.
                # Pages are counted by what came, not by _PER_PAGE: Strava may
                # give fewer a page than asked for.
                known = [d for d in days if d is not None]
                if not models or 0 < total <= seen or (known and max(known) < start):
                    break
            else:
                await self._tracker.warn(
                    task_name,
                    f"stopped after {_MAX_PAGES} pages ({seen} activities):"
                    " older activities were not listed",
                )
        except Exception as exc:
            await self._tracker.fail(task_name, error=str(exc))
            raise
        await self._tracker.finish(task_name)
        return list(metas.values())

    def _take(
        self,
        model: dict[str, Any],
        start: date,
        end: date,
        metas: dict[str, ActivityMeta],
    ) -> date | None:
        """Keep a listed activity that started within start..end; its day."""
        meta = _to_meta(model)
        if meta is None:
            return None
        day = _local_day(model, meta.start_time)
        if start <= day <= end:
            metas[meta.external_id] = meta
            description = model.get("description")
            if isinstance(description, str) and description.strip():
                self._descriptions[meta.external_id] = description
        return day

    async def download_activity(self, meta: ActivityMeta) -> Activity:
        log = self._tracker.sync_logger
        path = f"/activities/{meta.external_id}"
        found = await self._fetch_track(f"{path}/export_original")
        if found is None:
            # No original file: a recording of Strava's own app, say.
            found = await self._fetch_track(f"{path}/export_gpx")
        if found is None:
            if log:
                log.info(
                    f"[Strava web] Download ({self.user_label}): {meta.external_id!r}"
                    f" {meta.name!r} - no file, minimal TCX fallback"
                )
            found = (_build_tcx(meta, None), "tcx")
        content, fmt = found
        return Activity(
            external_id=meta.external_id,
            name=meta.name,
            sport_type=meta.sport_type,
            start_time=meta.start_time,
            elapsed_s=meta.elapsed_s,
            content=content,
            format=fmt,
            description=self._descriptions.get(meta.external_id),
            media=tuple(await self._fetch_media(path)),
        )

    async def _fetch_media(self, path: str) -> list[MediaItem]:
        """The photos and videos on the activity's page at `path`."""
        log = self._tracker.sync_logger
        try:
            resp = await self._fetch_file(path)
        except ActivityUnavailableError:
            return []
        except requests.HTTPError as exc:
            raise StravaWebSessionError(
                f"Strava refused the web session (HTTP {_status(exc)}): "
                + _SIGN_IN_AGAIN
            ) from exc
        items: list[MediaItem] = []
        for i, (kind, url, caption) in enumerate(page_media(resp.text), 1):
            try:
                content = await _run_with_timeout(
                    asyncio.to_thread(
                        _fetch_url_bytes,
                        url,
                        _PHOTO_TIMEOUT_S,
                        log.debug if log else None,
                    ),
                    _VIDEO_TIMEOUT_S if kind == "video" else _PHOTO_TIMEOUT_S,
                )
            except requests.HTTPError as exc:
                if _status(exc) not in (403, 404):
                    raise TransientDownloadError(str(exc)) from exc
                if log:
                    log.warning(
                        f"[Strava web] Download ({self.user_label}): {path}"
                        f" - {kind} #{i} unavailable ({_status(exc)}), skipping"
                    )
                continue
            except requests.RequestException as exc:
                raise TransientDownloadError(str(exc)) from exc
            items.append(
                MediaItem(content=content, media_type=kind, caption=caption, url=url)
            )
        return items

    async def _fetch_track(self, path: str) -> tuple[bytes, str] | None:
        """A track file at `path`, None where Strava has none to give."""
        try:
            resp = await self._fetch_file(path)
        except ActivityUnavailableError:
            return None
        except requests.HTTPError as exc:
            raise StravaWebSessionError(
                f"Strava refused the web session (HTTP {_status(exc)}): "
                + _SIGN_IN_AGAIN
            ) from exc
        found = _file_format(resp.content)
        if found is None and "/login" in resp.url:
            raise StravaWebSessionError(
                f"the Strava web session has run out: {_SIGN_IN_AGAIN}"
            )
        return found

    async def upload_activity(
        self, activity: Activity, *, task_name: str | None = None
    ) -> str | None:
        # The config never makes a web session a destination.
        raise NotImplementedError("a Strava web session only downloads")
