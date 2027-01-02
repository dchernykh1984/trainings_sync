"""Sign in to strava.com in a Chrome window and keep that session's cookies.

Strava's login page has a reCAPTCHA that turns away a password typed in by a
program, so the person signs in by hand in the window Selenium opens, as
StravaProtocolGenerator does. The window closes on its own once Strava names
the athlete its session belongs to; closing it earlier cancels the sign-in.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import requests

from app.connectors.strava_web import signed_in_as

_LOGIN_URL = "https://www.strava.com/login"
_SESSION_COOKIE = "_strava4_session"
_SIGN_IN_TIMEOUT_S = 600.0


class SignInCancelledError(Exception):
    pass


@dataclass(frozen=True)
class SignedIn:
    athlete_id: str
    athlete_name: str
    cookies: list[dict[str, Any]]


def wait_for_sign_in(
    driver: Any,
    timeout: float = _SIGN_IN_TIMEOUT_S,
    poll: float = 1.0,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> SignedIn:
    """Open the login page in `driver` and wait until the person signs in."""
    driver.get(_LOGIN_URL)
    deadline = clock() + timeout
    signed_out: tuple[str, str] | None = None
    trouble = ""
    while clock() < deadline:
        try:
            page, jar = driver.current_url, driver.get_cookies()
        except Exception as exc:  # Selenium's own errors: the window is gone
            raise SignInCancelledError("the Chrome window was closed") from exc
        jar = [c for c in jar if "strava.com" in c.get("domain", "")]
        # No cookie says that a sign-in is done (the remember-me one may never
        # come, ticked or not), nor does the page it ends on. So Strava itself
        # is asked, once for each page and session the window comes to.
        session = next((c["value"] for c in jar if c["name"] == _SESSION_COOKIE), None)
        if session is not None and (page, session) != signed_out:
            try:
                athlete = signed_in_as(jar)
            except requests.RequestException as exc:  # asked again next turn
                trouble = f" (no answer from Strava: {exc})"
            else:
                if athlete is not None:
                    return SignedIn(*athlete, cookies=jar)
                signed_out, trouble = (page, session), ""
        sleep(poll)
    raise SignInCancelledError(f"no sign-in within {timeout / 60:.0f} minutes{trouble}")


def sign_in() -> SignedIn:  # pragma: no cover - drives a real Chrome
    from selenium import webdriver

    options = webdriver.ChromeOptions()
    options.add_argument("--window-size=1100,900")
    # Do not announce automation, which Strava's login checks for; the person
    # still signs in by hand, this is no way around the reCAPTCHA.
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    # The form shows long before a page's last script is in, and one tracker
    # that does not answer holds the full load, and this wait, for 30 seconds.
    options.page_load_strategy = "eager"
    driver = webdriver.Chrome(options=options)
    try:
        return wait_for_sign_in(driver)
    finally:
        try:
            driver.quit()
        except Exception:  # noqa: S110 - the window may be gone already
            pass
