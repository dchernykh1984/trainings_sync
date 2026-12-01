"""Sign in to strava.com in a Chrome window and keep that session's cookies.

Strava's login page has a reCAPTCHA that turns away a password typed in by a
program, so the person signs in by hand in the window Selenium opens, as
StravaProtocolGenerator does. Ticking "remember me" (Strava's default) makes
the session last about a month. The window closes on its own once the
remember-me cookie is there; closing it earlier cancels the sign-in.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from app.connectors.strava_web import TRAINING_PAGE, current_athlete

_LOGIN_URL = "https://www.strava.com/login"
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
    while clock() < deadline:
        try:
            jar = driver.get_cookies()
        except Exception as exc:  # Selenium's own errors: the window is gone
            raise SignInCancelledError("the Chrome window was closed") from exc
        if any("remember" in c.get("name", "") for c in jar):
            break
        sleep(poll)
    else:
        raise SignInCancelledError(f"no sign-in within {timeout / 60:.0f} minutes")
    # The page that names the athlete also settles the signed-in session.
    driver.get(f"https://www.strava.com{TRAINING_PAGE}")
    athlete = current_athlete(driver.page_source)
    if athlete is None:
        raise SignInCancelledError("Strava did not show a signed-in athlete")
    cookies = [c for c in driver.get_cookies() if "strava.com" in c.get("domain", "")]
    return SignedIn(athlete_id=athlete[0], athlete_name=athlete[1], cookies=cookies)


def sign_in() -> SignedIn:  # pragma: no cover - drives a real Chrome
    from selenium import webdriver

    options = webdriver.ChromeOptions()
    options.add_argument("--window-size=1100,900")
    # Do not announce automation, which Strava's login checks for; the person
    # still signs in by hand, this is no way around the reCAPTCHA.
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    driver = webdriver.Chrome(options=options)
    try:
        return wait_for_sign_in(driver)
    finally:
        try:
            driver.quit()
        except Exception:  # noqa: S110 - the window may be gone already
            pass
