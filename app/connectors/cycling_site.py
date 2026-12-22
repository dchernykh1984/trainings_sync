"""A cycling-site site (universalbicycle.team, say): a member's virtual rides.

Auth is the site's personal API token, made in the profile's "API access" card and
sent as a Bearer token: the credential's password is the token and the credential's
URL is the site's address, so one connector type serves any site of the project.
The site lists the member's rides of its virtual ride, newest first, and hands each
one's file -- the FIT or TCX it sends Strava and intervals.icu. It takes no files,
so it is only ever a source.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any
from urllib.parse import urlparse

import requests

from app.connectors.base import (
    VIRTUAL_RIDE,
    Activity,
    ActivityMeta,
    ActivityUnavailableError,
)
from app.connectors.http_api import HttpApiConnector, _is_fit, _parse_start
from app.credentials.base import Credentials
from app.tracking.tracker import TaskTracker

_API = "/api/v1/virtual-ride"
# The most rides the site lists a call; the history is read page after page.
_PAGE = 100
# A token crosses no network to this computer: plain http only there.
_LOCAL = frozenset({"localhost", "127.0.0.1", "::1"})


def site_origin(site: str) -> str:
    """The site's own address, scheme and host: the API sits there, outside a reader
    page's language path (``https://host/ru/`` is ``https://host``)."""
    needed = f"the site's address is needed as https://host, not {site!r}"
    try:
        address = urlparse(site)
        host, port = (address.hostname or "").lower(), address.port
    except ValueError:  # an address urllib cannot read: an open bracket, a port
        raise PermissionError(needed) from None
    # Nothing but the host and its port before the path: a user part or a
    # backslash there sends a request elsewhere than the host read here.
    if (
        address.scheme not in ("http", "https")
        or not host
        or "@" in address.netloc
        or "\\" in site
    ):
        raise PermissionError(needed)
    if address.scheme == "http" and host not in _LOCAL:
        raise PermissionError(
            f"use https://{host}: over http the token would cross the network"
            " unencrypted"
        )
    # Built from what was read, not the address as typed.
    shown = f"[{host}]" if ":" in host else host
    return f"{address.scheme}://{shown}" + (f":{port}" if port else "")


class _Bearer(requests.auth.AuthBase):
    """The token as the requests' own auth: requests then reads no ~/.netrc entry
    over it, which would send another password in its place."""

    def __init__(self, token: str) -> None:
        self._token = token

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        request.headers["Authorization"] = f"Bearer {self._token}"
        return request


def _host_of(stored: str) -> str:
    """The host of a stored account's address, written with its scheme or not; ""
    for one urllib cannot read."""
    try:
        return urlparse(
            stored if "://" in stored else f"https://{stored}"
        ).netloc.lower()
    except ValueError:
        return ""


def _file_format(content: bytes) -> str | None:
    if _is_fit(content):
        return "fit"
    if b"trainingcenterdatabase" in content[:2048].lower():
        return "tcx"
    return None


class CyclingSiteConnector(HttpApiConnector):
    _service = "cycling-site"
    # Each file is built as it is asked for, by a site of few threads: two at a
    # time leave it room for its other visitors.
    _max_concurrent = 2

    def __init__(
        self, credentials: Credentials, tracker: TaskTracker, site: str
    ) -> None:
        super().__init__(tracker)
        self._site = site
        self._credentials = credentials
        self._label = ""

    def _sign_in(self) -> None:
        """The site's address and the token, checked before the token goes anywhere:
        only to the site its account was kept for -- a host that merely appears in
        the stored address is another site."""
        origin = site_origin(self._site)
        stored = self._credentials.url
        if not stored or _host_of(stored) != urlparse(origin).netloc:
            raise PermissionError(
                f"the account {self._credentials.login!r} is kept for"
                f" {stored or 'no address'}, not {origin}"
            )
        token = self._credentials.password.strip()
        # A token is printable ASCII: anything else -- a space, a line break, a
        # letter of another script -- is not one, and no header carries it.
        if not token or not all("!" <= ch <= "~" for ch in token):
            raise PermissionError(
                f"the token of {self._credentials.login!r} is empty or has what no"
                " token has (a space, a line break, a letter outside ASCII): keep"
                " the token alone as the password"
            )
        self._base_url = origin + _API
        # Plain http (a local site's alone) stays on this computer: no proxy the
        # environment names is asked to carry its token; over https the
        # environment's CA bundle is kept.
        self._session.trust_env = urlparse(origin).scheme == "https"
        self._session.auth = _Bearer(token)

    @property
    def user_label(self) -> str:
        return self._label

    async def login(self) -> None:
        task_name = await self._tracker.add_task("cycling-site: login", total=1)
        log = self._tracker.sync_logger
        try:
            self._sign_in()
            # A token the site does not know answers 401; one whose e-mail is
            # not confirmed yet reads as a guest, who has no rides.
            me = (await self._request("GET", "/me")).json()
            if not me.get("authenticated"):
                raise PermissionError(
                    "the site reads this token as a guest: confirm the account's"
                    " e-mail on the site"
                )
        except BaseException as exc:
            await self._tracker.fail(task_name, error=f"Login failed: {exc}")
            raise
        self._label = me.get("name") or str(me.get("user_id") or "")
        if log:
            log.info(f"[cycling-site] Login: success ({self._label})")
        await self._tracker.advance(task_name)
        await self._tracker.finish(task_name)

    def _to_meta(self, ride: dict[str, Any]) -> ActivityMeta:
        finished = _parse_start(ride["finished_at"])
        seconds = max(0, round(ride.get("duration_s") or 0))
        return ActivityMeta(
            external_id=str(ride["id"]),
            name=ride.get("route_name") or "",
            sport_type=VIRTUAL_RIDE,
            # The ride time ends at its finish; a paused ride's file starts
            # earlier, which still overlaps it in full.
            start_time=finished - timedelta(seconds=seconds),
            elapsed_s=seconds,
            # A ride without its track kept has no file (a site before the
            # flag: its download answers 404, which is passed over).
            downloadable=bool(ride.get("has_file", True)),
        )

    async def list_activities(self, start: date, end: date) -> list[ActivityMeta]:
        task_name = await self._tracker.add_task(
            f"cycling-site ({self.user_label}): fetch activity list", total=None
        )
        metas: list[ActivityMeta] = []
        try:
            offset, seen = 0, set[str]()
            while True:
                resp = await self._request(
                    "GET",
                    "/rides",
                    params={"limit": _PAGE, "offset": offset, "demo": "false"},
                )
                page = [self._to_meta(ride) for ride in resp.json()]
                # A ride saved during the read moves the rest by one: a ride
                # met again is the same ride (told apart by id, as the site asks).
                metas += [
                    m
                    for m in page
                    if start <= m.start_time.date() <= end and m.external_id not in seen
                ]
                seen.update(m.external_id for m in page)
                # Newest first: a page that ends before the window ends the read.
                if len(page) < _PAGE or page[-1].start_time.date() < start:
                    break
                offset += _PAGE
        except Exception as exc:
            await self._tracker.fail(task_name, error=str(exc))
            raise
        if metas:
            await self._tracker.advance(task_name, amount=len(metas))
        await self._tracker.finish(task_name)
        return metas

    async def download_activity(self, meta: ActivityMeta) -> Activity:
        resp = await self._fetch_file(f"/rides/{meta.external_id}/file")
        fmt = _file_format(resp.content)
        if fmt is None:
            raise ActivityUnavailableError(
                f"ride {meta.external_id}: the site's file is not FIT or TCX"
            )
        return Activity(
            external_id=meta.external_id,
            name=meta.name,
            sport_type=meta.sport_type,
            start_time=meta.start_time,
            elapsed_s=meta.elapsed_s,
            content=resp.content,
            format=fmt,
        )

    async def upload_activity(
        self, activity: Activity, *, task_name: str | None = None
    ) -> str | None:
        raise NotImplementedError("the site takes no activity files")
