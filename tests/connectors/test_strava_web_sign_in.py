from __future__ import annotations

import pytest

from app.connectors.strava_web_sign_in import (
    SignedIn,
    SignInCancelledError,
    wait_for_sign_in,
)

_PAGE = (
    "currentAthlete = new Strava.Models.CurrentAthlete("
    '{"id":1613761,"logged_in":true,"first_name":"Denis","last_name":"C"});'
)
_SESSION = {"name": "_strava4_session", "value": "s", "domain": ".strava.com"}
_REMEMBER = {"name": "strava_remember_token", "value": "t", "domain": ".strava.com"}
_OTHER = {"name": "_ga", "value": "g", "domain": ".google.com"}


class FakeDriver:
    def __init__(self, jars: list[object], page: str = _PAGE) -> None:
        self.jars = jars
        self.page_source = page
        self.visited: list[str] = []

    def get(self, url: str) -> None:
        self.visited.append(url)

    def get_cookies(self) -> list[dict]:
        jar = self.jars.pop(0) if len(self.jars) > 1 else self.jars[0]
        if isinstance(jar, Exception):
            raise jar
        return jar  # type: ignore[return-value]


def _wait(driver: FakeDriver, timeout: float = 10.0) -> SignedIn:
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    return wait_for_sign_in(driver, timeout, clock=lambda: now[0], sleep=sleep)


def test_waits_for_the_remember_me_cookie() -> None:
    driver = FakeDriver([[], [_SESSION], [_SESSION, _REMEMBER, _OTHER]])
    signed_in = _wait(driver)
    assert signed_in == SignedIn(
        athlete_id="1613761",
        athlete_name="Denis C",
        cookies=[_SESSION, _REMEMBER],
    )
    assert driver.visited == [
        "https://www.strava.com/login",
        "https://www.strava.com/athlete/training",
    ]


def test_a_closed_window_cancels() -> None:
    driver = FakeDriver([[], RuntimeError("no such window")])
    with pytest.raises(SignInCancelledError, match="closed"):
        _wait(driver)


def test_gives_up_after_the_timeout() -> None:
    with pytest.raises(SignInCancelledError, match="within"):
        _wait(FakeDriver([[_SESSION]]), timeout=5.0)


def test_a_page_without_an_athlete_fails() -> None:
    with pytest.raises(SignInCancelledError, match="signed-in athlete"):
        _wait(FakeDriver([[_REMEMBER]], page="<html>login</html>"))
