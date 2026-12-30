import json
from datetime import datetime, timezone

import pytest

from greengrid.utils.watermark import (
    parse_watermark,
    load_watermark,
    save_watermark
)


INITIAL_WATERMARK = "2026-12-30T00:00:00Z"


@pytest.fixture
def state_path(tmp_path):
    return tmp_path / "state" / "watermark.json"


def test_parse_utc_watermark():

    result = parse_watermark(INITIAL_WATERMARK)

    assert result == datetime(
        2026, 12, 30, tzinfo=timezone.utc
    )


def test_parse_timezone_offset():

    result = parse_watermark(
        "2026-12-30T01:00:00+01:00"
    )

    assert result == datetime(
        2026, 12, 30, tzinfo=timezone.utc
    )


def test_reject_naive_watermark():

    with pytest.raises(ValueError):
        parse_watermark("2026-12-30T00:00:00")


def test_reject_invalid_watermark():

    with pytest.raises(ValueError):
        parse_watermark("invalid-date")


def test_load_initial_watermark(state_path):

    result = load_watermark(
        state_path,
        INITIAL_WATERMARK
    )

    assert result == parse_watermark(
        INITIAL_WATERMARK
    )

    assert not state_path.exists()


def test_save_watermark(state_path):

    watermark = parse_watermark(
        "2026-12-30T14:47:54Z"
    )

    save_watermark(state_path, watermark)

    assert state_path.exists()

    state = json.loads(
        state_path.read_text(encoding="utf-8")
    )

    assert state["watermark"] == (
        "2026-12-30T14:47:54+00:00"
    )

    assert "updated_at_utc" in state


def test_load_existing_watermark(state_path):

    watermark = parse_watermark(
        "2026-12-30T14:47:54Z"
    )

    save_watermark(state_path, watermark)

    result = load_watermark(
        state_path,
        INITIAL_WATERMARK
    )

    assert result == watermark


def test_update_existing_watermark(state_path):

    first = parse_watermark(
        "2026-12-30T14:47:54Z"
    )

    second = parse_watermark(
        "2026-12-30T14:48:44Z"
    )

    save_watermark(state_path, first)
    save_watermark(state_path, second)

    assert load_watermark(
        state_path,
        INITIAL_WATERMARK
    ) == second


def test_missing_watermark_field(state_path):

    state_path.parent.mkdir(parents=True)

    state_path.write_text(
        json.dumps({"invalid_field": "value"}),
        encoding="utf-8"
    )

    with pytest.raises(
        ValueError,
        match="missing its checkpoint"
    ):
        load_watermark(
            state_path,
            INITIAL_WATERMARK
        )


def test_corrupted_state_file(state_path):

    state_path.parent.mkdir(parents=True)

    state_path.write_text(
        "{invalid json",
        encoding="utf-8"
    )

    with pytest.raises(json.JSONDecodeError):

        load_watermark(
            state_path,
            INITIAL_WATERMARK
        )


def test_reject_naive_watermark_on_save(state_path):

    with pytest.raises(ValueError):

        save_watermark(
            state_path,
            datetime(2026, 12, 30)
        )

    assert not state_path.exists()


def test_temporary_file_cleanup(state_path):

    watermark = parse_watermark(
        INITIAL_WATERMARK
    )

    save_watermark(state_path, watermark)

    assert state_path.exists()

    assert not state_path.with_suffix(
        ".tmp"
    ).exists()


def test_failed_atomic_replace_preserves_state(
    state_path,
    monkeypatch
):

    original = parse_watermark(
        INITIAL_WATERMARK
    )

    updated = parse_watermark(
        "2026-12-30T15:00:00Z"
    )

    save_watermark(state_path, original)

    def fail_replace(self, target):
        raise OSError("Simulated replacement failure")

    monkeypatch.setattr(
        type(state_path),
        "replace",
        fail_replace
    )

    with pytest.raises(OSError):

        save_watermark(state_path, updated)

    assert load_watermark(
        state_path,
        INITIAL_WATERMARK
    ) == original

    assert not state_path.with_suffix(
        ".tmp"
    ).exists()