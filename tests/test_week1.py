import inspect
import json
from pathlib import Path

from week1_streaming.main import (
    flatten_dict,
    generate_mock_stream,
    run_streaming_pipeline,
    stream_jsonl_file,
)


def test_flatten_dict_nested_and_flat() -> None:
    """Verify deeply nested dictionaries flatten with underscore-joined keys."""
    nested = {
        "event_id": "evt-001",
        "user": {
            "id": 42,
            "profile": {
                "country": "CA",
                "tier": "pro",
            },
        },
        "metrics": {
            "cpu_load": 0.75,
        },
    }

    expected = {
        "event_id": "evt-001",
        "user_id": 42,
        "user_profile_country": "CA",
        "user_profile_tier": "pro",
        "metrics_cpu_load": 0.75,
    }

    assert flatten_dict(nested) == expected
    assert flatten_dict({}) == {}


def test_flatten_dict_custom_separator() -> None:
    """Verify custom key separators work as expected."""
    nested = {"a": {"b": {"c": 1}}}
    assert flatten_dict(nested, sep=".") == {"a.b.c": 1}


def test_stream_jsonl_file_is_lazy_generator(tmp_path: Path) -> None:
    """Verify stream_jsonl_file returns a generator and yields records lazily."""
    assert inspect.isgeneratorfunction(stream_jsonl_file)

    sample_file = tmp_path / "lazy_test.jsonl"
    records = [
        {"event_id": "1", "user": {"id": 10}},
        {"event_id": "2", "user": {"id": 20}},
    ]
    sample_file.write_text(
        "\n".join(json.dumps(r) for r in records) + "\n",
        encoding="utf-8",
    )

    gen = stream_jsonl_file(str(sample_file))
    first = next(gen)
    assert first["event_id"] == "1"
    assert first["user_id"] == 10

    second = next(gen)
    assert second["event_id"] == "2"
    assert second["user_id"] == 20


def test_stream_jsonl_handles_malformed_lines_and_defaults(tmp_path: Path) -> None:
    """Verify blank/corrupt lines are skipped safely and missing keys get defaults."""
    sample_file = tmp_path / "messy_events.jsonl"
    lines = [
        json.dumps(
            {
                "event_id": "evt-100",
                "timestamp": "2026-11-01T10:00:00Z",
                "user": {"id": 555, "profile": {"country": "IN", "tier": "enterprise"}},
                "metrics": {"cpu_load": 0.42, "memory_mb": 2048},
            }
        ),
        "",  # Blank line should be ignored without incrementing malformed_lines
        "{corrupt_json_missing_quotes: 123",  # Malformed line 1
        "not even json at all",  # Malformed line 2
        json.dumps({"event_id": "evt-200"}),  # Valid JSON with missing nested keys
    ]
    sample_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

    stats: dict[str, int] = {"valid_records": 0, "malformed_lines": 0}
    results = list(stream_jsonl_file(str(sample_file), stats=stats))

    assert len(results) == 2
    assert stats["valid_records"] == 2
    assert stats["malformed_lines"] == 2

    assert results[0] == {
        "event_id": "evt-100",
        "timestamp": "2026-11-01T10:00:00Z",
        "user_id": 555,
        "country": "IN",
        "tier": "enterprise",
        "cpu_load": 0.42,
        "memory_mb": 2048,
    }

    assert results[1] == {
        "event_id": "evt-200",
        "timestamp": "UNKNOWN",
        "user_id": -1,
        "country": "UNKNOWN",
        "tier": "unknown",
        "cpu_load": 0.0,
        "memory_mb": 0,
    }


def test_end_to_end_pipeline_and_caching(tmp_path: Path) -> None:
    """Verify mock generation, skip-if-exists caching, and pipeline output file creation."""
    raw_file = tmp_path / "raw.jsonl"
    clean_file = tmp_path / "clean.jsonl"

    generate_mock_stream(str(raw_file), num_records=50)
    assert raw_file.exists()

    # Corrupt raw_file intentionally to verify force=False skips overwriting it
    raw_file.write_text('{"event_id": "cached-record"}\n', encoding="utf-8")
    generate_mock_stream(str(raw_file), num_records=50, force=False)

    valid_count, skipped_count, peak_mb = run_streaming_pipeline(
        str(raw_file),
        str(clean_file),
    )

    assert valid_count == 1
    assert skipped_count == 0
    assert peak_mb >= 0.0
    assert clean_file.exists()

    output_lines = clean_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(output_lines) == 1
    assert json.loads(output_lines[0])["event_id"] == "cached-record"
