from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from app.core.config import (
    CREDENTIAL_ONLY_CONFIGS,
    AppConfig,
    ConnectorConfig,
    GroupSourceConfig,
    LocalFolderConnectorConfig,
    StravaConnectorConfig,
    SyncGroupConfig,
    check_roles,
)
from app.credentials.base import CredentialRequest

_DEFAULT_CONFIG_DIR = Path.home() / ".config" / "trainings-sync"

# Single source of truth for the connector types the GUI supports. The GUI's
# type dropdown is built from this, and every entry must be handled by
# _connector_to_app / _serialize_connector below. To add a connector that needs
# only a credential, append its type here and give it an entry in
# CREDENTIAL_ONLY_CONFIGS (app.core.config); any other kind also extends those
# two functions (test_every_connector_type_is_convertible checks).
CONNECTOR_TYPES: tuple[str, ...] = (
    "garmin",
    "strava",
    "strava_web",
    "intervals_icu",
    "ride_with_gps",
    "runalyze",
    "polar",
    "cycling_site",
    "local_folder",
)
# The types that sign in with an account from the Credentials tab.
CREDENTIAL_TYPES: tuple[str, ...] = ("strava", *CREDENTIAL_ONLY_CONFIGS)


# ---------------------------------------------------------------------------
# GUI data models
# ---------------------------------------------------------------------------


@dataclass
class CredentialEntry:
    """A single credential account.

    Each account carries its own source: "manual" keeps the password inline;
    "keepass" resolves the password from an external ``.kdbx`` at sync time
    (matched by url/login) and stores only the file path here - never the
    KeePass master password.
    """

    service: str
    url: str
    login: str
    password: str = ""  # manual source only
    source: str = "manual"  # "manual" | "keepass"
    keepass_path: str = ""  # keepass source only


@dataclass
class ConnectorEntry:
    id: str
    type: str  # one of CONNECTOR_TYPES
    # Stable identity, unaffected by renaming `id`. Empty means the parsers
    # fill it in from the name, which is what a pre-uid config gets.
    uid: str = ""
    credential_service: str = ""
    credential_url: str = ""
    credential_login: str = ""
    client_id: int = 0
    folder: str = ""


@dataclass
class GroupSourceEntry:
    id: str
    priority: int


@dataclass
class SyncGroupEntry:
    id: str
    sources: list[GroupSourceEntry] = field(default_factory=list)
    destinations: list[str] = field(default_factory=list)


@dataclass
class GuiConfig:
    connectors: list[ConnectorEntry] = field(default_factory=list)
    sync_groups: list[SyncGroupEntry] = field(default_factory=list)
    start: str = ""  # YYYY-MM-DD or empty -> default 2000-01-01 used at sync time
    end: str = ""  # YYYY-MM-DD or empty -> default today used at sync time
    force: bool = False
    skip_wellness: bool = False


# ---------------------------------------------------------------------------
# ConfigStore
# ---------------------------------------------------------------------------


class ConfigStore:
    """Reads and writes GUI config + credentials to a fixed directory."""

    def __init__(self, config_dir: Path = _DEFAULT_CONFIG_DIR) -> None:
        self._dir = Path(config_dir)
        self._dir.mkdir(parents=True, exist_ok=True)

    @property
    def config_dir(self) -> Path:
        return self._dir

    @property
    def cache_dir(self) -> Path:
        return self._dir / "cache"

    @property
    def credentials_path(self) -> Path:
        return self._dir / "credentials.json"

    @property
    def _config_path(self) -> Path:
        return self._dir / "config.json"

    # ------------------------------------------------------------------
    # Credentials
    # ------------------------------------------------------------------

    def load_credentials(self) -> list[CredentialEntry]:
        if not self.credentials_path.exists():
            return []
        return self.load_credentials_from(self.credentials_path)

    def load_credentials_from(self, path: Path) -> list[CredentialEntry]:
        """Parse a credentials JSON file (CLI/GUI format) at an arbitrary path."""
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, list):
            raise ValueError("credentials file must contain a JSON array")
        return [_parse_credential_entry(e) for e in raw]

    def save_credentials(self, entries: list[CredentialEntry]) -> None:
        _atomic_write(
            self.credentials_path, [_serialize_credential(e) for e in entries]
        )

    # ------------------------------------------------------------------
    # GUI config
    # ------------------------------------------------------------------

    def load_gui_config(self) -> GuiConfig:
        if not self._config_path.exists():
            return GuiConfig()
        raw: dict = json.loads(self._config_path.read_text(encoding="utf-8"))
        config = _parse_gui_config(raw)
        # A config written before uids existed has them backfilled from the
        # connector names above; write that back so the identities are fixed
        # from now on and a later rename has something to be measured against.
        if any(
            isinstance(c, dict) and not c.get("uid") for c in raw.get("connectors", [])
        ):
            self.save_gui_config(config)
        return config

    def load_gui_config_from(self, path: Path) -> GuiConfig:
        """Parse a config JSON file at an arbitrary path.

        Accepts both the GUI's own ``config.json`` and CLI config files; the
        CLI-only ``cache_dir`` field is ignored (the GUI uses a fixed cache).
        """
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("config file must contain a JSON object")
        config = _parse_gui_config(raw)
        types = {c.id: c.type for c in config.connectors}
        check_group_roles(types, config.sync_groups)
        return config

    def save_gui_config(self, config: GuiConfig) -> None:
        data: dict = {
            "connectors": [_serialize_connector(c) for c in config.connectors],
            "sync_groups": [_serialize_group(g) for g in config.sync_groups],
            "force": config.force,
            "skip_wellness": config.skip_wellness,
        }
        if config.start:
            data["start"] = config.start
        if config.end:
            data["end"] = config.end
        _atomic_write(self._config_path, data)

    # ------------------------------------------------------------------
    # Conversion to AppConfig (used by the sync engine)
    # ------------------------------------------------------------------

    def to_app_config(self, config: GuiConfig) -> AppConfig:
        connectors = tuple(_connector_to_app(c) for c in config.connectors)
        # The CLI parser refuses these; a config imported here never goes
        # through it, and two connectors on one uid share a cache identity.
        uids = [c.uid for c in connectors]
        if len(uids) != len(set(uids)):
            raise ValueError("two connectors share a uid")
        sync_groups = tuple(_group_to_app(g) for g in config.sync_groups)
        check_roles({c.id: c.type for c in config.connectors}, sync_groups)
        start = date.fromisoformat(config.start) if config.start else None
        end = date.fromisoformat(config.end) if config.end else None
        return AppConfig(
            cache_dir=self.cache_dir,
            connectors=connectors,
            sync_groups=sync_groups,
            start=start,
            end=end,
        )


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------


def _atomic_write(path: Path, data: object) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def _parse_credential_entry(raw: dict) -> CredentialEntry:
    # `source`/`keepass_path` are absent in CLI/legacy files -> treated as
    # manual credentials, keeping backward compatibility with `--creds-json`.
    return CredentialEntry(
        service=raw["service"],
        url=raw["url"],
        login=raw["login"],
        password=raw.get("password", ""),
        source=raw.get("source", "manual"),
        keepass_path=raw.get("keepass_path", ""),
    )


def _serialize_credential(e: CredentialEntry) -> dict:
    d: dict = {
        "service": e.service,
        "url": e.url,
        "login": e.login,
        "source": e.source,
    }
    if e.source == "keepass":
        d["keepass_path"] = e.keepass_path
    else:
        d["password"] = e.password
    return d


def _parse_gui_config(raw: dict) -> GuiConfig:
    return GuiConfig(
        connectors=[_parse_connector_entry(c) for c in raw.get("connectors", [])],
        sync_groups=[_parse_group_entry(g) for g in raw.get("sync_groups", [])],
        start=raw.get("start", ""),
        end=raw.get("end", ""),
        force=raw.get("force", False),
        skip_wellness=raw.get("skip_wellness", False),
    )


def _parse_connector_entry(raw: dict) -> ConnectorEntry:
    connector_id = raw.get("id", "")
    return ConnectorEntry(
        id=connector_id,
        # Pre-uid configs adopt their current name as the stable identity,
        # which is what the existing cache is already keyed by.
        uid=raw.get("uid", "") or connector_id,
        type=raw.get("type", ""),
        credential_service=raw.get("credential_service", ""),
        credential_url=raw.get("credential_url", ""),
        credential_login=raw.get("credential_login", ""),
        client_id=raw.get("client_id", 0),
        folder=raw.get("folder", ""),
    )


def _parse_group_entry(raw: dict) -> SyncGroupEntry:
    return SyncGroupEntry(
        id=raw.get("id", ""),
        sources=[
            GroupSourceEntry(id=s["id"], priority=s["priority"])
            for s in raw.get("sources", [])
        ],
        destinations=list(raw.get("destinations", [])),
    )


def _serialize_connector(c: ConnectorEntry) -> dict:
    d: dict = {"id": c.id, "uid": c.uid or c.id, "type": c.type}
    if c.type == "strava":
        d["client_id"] = c.client_id
    if c.type in CREDENTIAL_TYPES:
        d["credential_service"] = c.credential_service
        d["credential_url"] = c.credential_url
        if c.credential_login:
            d["credential_login"] = c.credential_login
    elif c.type == "local_folder":
        d["folder"] = c.folder
    return d


def _serialize_group(g: SyncGroupEntry) -> dict:
    return {
        "id": g.id,
        "sources": [{"id": s.id, "priority": s.priority} for s in g.sources],
        "destinations": list(g.destinations),
    }


def _connector_to_app(c: ConnectorEntry) -> ConnectorConfig:
    uid = c.uid or c.id
    credential = CredentialRequest(
        service=c.credential_service,
        url=c.credential_url,
        login=c.credential_login or None,
    )
    credential_only = CREDENTIAL_ONLY_CONFIGS.get(c.type)
    if credential_only is not None:
        return credential_only(id=c.id, uid=uid, credential=credential)
    if c.type == "strava":
        return StravaConnectorConfig(
            id=c.id, uid=uid, client_id=c.client_id, credential=credential
        )
    if c.type == "local_folder":
        return LocalFolderConnectorConfig(
            id=c.id,
            uid=uid,
            folder=Path(c.folder).expanduser().resolve(),
        )
    raise ValueError(f"unknown connector type: {c.type!r}")


def check_group_roles(
    types: Mapping[str, str], groups: Iterable[SyncGroupEntry]
) -> None:
    """Refuse a group that gives a connector a role its type cannot play.

    `types` maps connector ids to their types; a connector left out of it is
    not checked. Raises ConfigError, as check_roles does.
    """
    check_roles(types, [_group_to_app(g) for g in groups])


def _group_to_app(g: SyncGroupEntry) -> SyncGroupConfig:
    return SyncGroupConfig(
        id=g.id,
        sources=tuple(
            GroupSourceConfig(id=s.id, priority=s.priority) for s in g.sources
        ),
        destinations=tuple(g.destinations),
    )
