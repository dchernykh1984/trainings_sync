from __future__ import annotations

from pathlib import Path

import pytest

from app.core.accounts import AccountMismatchError, AccountRegistry


def test_first_login_records_the_account(tmp_path: Path) -> None:
    AccountRegistry(tmp_path).check("uid-1", "1613761")
    # Another run, another way in (API or web): the same account passes.
    AccountRegistry(tmp_path).check("uid-1", "1613761")
    assert (tmp_path / "accounts.json").exists()


def test_another_account_is_refused(tmp_path: Path) -> None:
    AccountRegistry(tmp_path).check("uid-1", "1613761")
    with pytest.raises(AccountMismatchError, match="belongs to account 1613761"):
        AccountRegistry(tmp_path).check("uid-1", "999")


def test_each_connector_has_its_own_account(tmp_path: Path) -> None:
    registry = AccountRegistry(tmp_path)
    registry.check("uid-1", "1613761")
    registry.check("uid-2", "999")
    with pytest.raises(AccountMismatchError):
        registry.check("uid-2", "1613761")


def test_the_cache_dir_is_made_when_missing(tmp_path: Path) -> None:
    AccountRegistry(tmp_path / "new").check("uid-1", "1")
    assert (tmp_path / "new" / "accounts.json").exists()


def test_a_file_that_is_no_object_counts_as_empty(tmp_path: Path) -> None:
    (tmp_path / "accounts.json").write_text("[]", encoding="utf-8")
    AccountRegistry(tmp_path).check("uid-1", "1")
    AccountRegistry(tmp_path).check("uid-1", "1")
