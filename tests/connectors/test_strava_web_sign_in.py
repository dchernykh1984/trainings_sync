from __future__ import annotations

from typing import Any

import pytest
import requests

from app.connectors import strava_web_sign_in
from app.connectors.strava_web_sign_in import (
    SignedIn,
    SignInCancelledError,
    wait_for_sign_in,
)

_LOGIN = "https://www.strava.com/login"
_DASHBOARD = "https://www.strava.com/dashboard"
_OUT = {"name": "_strava4_session", "value": "out", "domain": ".strava.com"}
_IN = {"name": "_strava4_session", "value": "in", "domain": ".strava.com"}
_REMEMBER = {"name": "strava_remember_token", "value": "t", "domain": ".strava.com"}
_OTHER = {"name": "_ga", "value": "g", "domain": ".google.com"}


class FakeDriver:
    """A window that shows one (page, cookies) after another, then stays."""

    def __init__(self, *looks: tuple[str, object]) -> None:
        self.looks = list(looks)
        self.visited: list[str] = []

    def get(self, url: str) -> None:
        self.visited.append(url)

    @property
    def current_url(self) -> str:
        return self.looks[0][0]

    def get_cookies(self) -> list[dict]:
        jar = (self.looks.pop(0) if len(self.looks) > 1 else self.looks[0])[1]
        if isinstance(jar, Exception):
            raise jar
        return jar  # type: ignore[return-value]


class FakeStrava:
    """Names the athlete of the session "in", after `silent` calls unanswered."""

    def __init__(self) -> None:
        self.asked: list[str] = []
        self.silent = 0

    def __call__(self, cookies: list[dict[str, Any]]) -> tuple[str, str] | None:
        session = next(c["value"] for c in cookies if c["name"] == "_strava4_session")
        self.asked.append(session)
        if len(self.asked) <= self.silent:
            raise requests.ConnectionError("connection reset")
        return ("1613761", "Denis C") if session == "in" else None


@pytest.fixture
def strava(monkeypatch: pytest.MonkeyPatch) -> FakeStrava:
    fake = FakeStrava()
    monkeypatch.setattr(strava_web_sign_in, "signed_in_as", fake)
    return fake


def _wait(driver: FakeDriver, timeout: float = 10.0) -> SignedIn:
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    return wait_for_sign_in(driver, timeout, clock=lambda: now[0], sleep=sleep)


# Strava gave no remember-me cookie on 2027-01-02, though its box was ticked:
# waiting for one left the window open, signed in, until the timeout.
@pytest.mark.parametrize("remember", [[], [_REMEMBER]])
def test_ends_once_strava_names_the_athlete(
    strava: FakeStrava, remember: list[dict]
) -> None:
    driver = FakeDriver(
        (_LOGIN, [_OUT]), (_LOGIN, [_OUT]), (_DASHBOARD, [_IN, *remember, _OTHER])
    )
    assert _wait(driver) == SignedIn(
        athlete_id="1613761", athlete_name="Denis C", cookies=[_IN, *remember]
    )
    assert driver.visited == [_LOGIN]
    assert strava.asked == ["out", "in"]


def test_a_new_page_is_asked_about_under_the_same_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    answers = iter([None, ("1613761", "Denis C")])
    monkeypatch.setattr(strava_web_sign_in, "signed_in_as", lambda _: next(answers))
    signed_in = _wait(FakeDriver((_LOGIN, [_IN]), (_LOGIN, [_IN]), (_DASHBOARD, [_IN])))
    assert signed_in.athlete_id == "1613761"


def test_gives_up_after_the_timeout_having_asked_once(strava: FakeStrava) -> None:
    with pytest.raises(SignInCancelledError, match=r"within 0 minutes$"):
        _wait(FakeDriver((_LOGIN, [_OUT])), timeout=5.0)
    assert strava.asked == ["out"]


def test_asks_again_when_strava_does_not_answer(strava: FakeStrava) -> None:
    strava.silent = 2
    assert _wait(FakeDriver((_DASHBOARD, [_IN]))).athlete_name == "Denis C"
    assert strava.asked == ["in"] * 3


def test_says_so_when_strava_never_answered(strava: FakeStrava) -> None:
    strava.silent = 99
    with pytest.raises(SignInCancelledError, match="Strava: connection reset"):
        _wait(FakeDriver((_DASHBOARD, [_IN])), timeout=5.0)


def test_does_not_ask_about_a_page_of_another_site(strava: FakeStrava) -> None:
    google = ("https://accounts.google.com/signin", [_OTHER])
    _wait(FakeDriver(google, google, (_DASHBOARD, [_IN])))
    assert strava.asked == ["in"]


def test_a_closed_window_cancels(strava: FakeStrava) -> None:
    driver = FakeDriver((_LOGIN, [_OUT]), (_LOGIN, RuntimeError("no such window")))
    with pytest.raises(SignInCancelledError, match="closed"):
        _wait(driver)
