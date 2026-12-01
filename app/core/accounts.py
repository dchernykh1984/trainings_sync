"""Which service account each connector belongs to.

A connector's uid files its cached history. Strava can be reached two ways,
through the API (type strava) or a signed-in browser session (type
strava_web), and changing a connector's type keeps its uid, so both ways feed
one history. The account the service reports at login is recorded here on the
first run and checked on every run after it: a session signed in to another
account then fails its login instead of mixing that account's activities into
this connector's history.
"""

from __future__ import annotations

import json
from pathlib import Path


class AccountMismatchError(Exception):
    pass


class AccountRegistry:
    def __init__(self, cache_dir: Path) -> None:
        self._path = cache_dir / "accounts.json"

    def check(self, uid: str, account: str) -> None:
        """Record `account` for connector `uid`, or refuse a different one."""
        data = self._load()
        known = data.get(uid)
        if known == account:
            return
        if known is not None:
            raise AccountMismatchError(
                f"signed in as account {account}, but this connector belongs to"
                f" account {known}. Sign in to that account, or add a new"
                f" connector for this one (the link is kept in {self._path})"
            )
        data[uid] = account
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
        tmp.replace(self._path)

    def _load(self) -> dict[str, str]:
        if not self._path.exists():
            return {}
        data = json.loads(self._path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
