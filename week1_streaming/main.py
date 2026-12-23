from collections.abc import Generator
import json
from pathlib import Path
import random
import tracemalloc
from typing import Any
import uuid


def generate_mock_stream(
    file_path: str,
    num_records: int = 300_000,
    force: bool = False,
) -> None:
    """Generate a local nested JSONL file to test streaming without external downloads."""
    target = Path(file_path)
    if target.exists() and not force:
        print(
            f"Found existing dataset at {target}. Skipping generation (use force=True to regenerate)."
        )
        return

    target.parent.mkdir(parents=True, exist_ok=True)

    print(f"Generating {num_records} mock nested records to {target}...")
    with target.open("w", encoding="utf-8") as f:
        for i in range(num_records):
            record = {
                "event_id": str(uuid.uuid4()),
                "timestamp": f"2026-11-{random.randint(1, 30):02d}T10:00:00Z",
                "user": {
                    "id": random.randint(1000, 9999),
                    "profile": {
                        "country": random.choice(["US", "CA", "GB", "DE", "IN"]),
                        "tier": random.choice(["free", "pro", "enterprise"]),
                    },
                },
                "metrics": {
                    "cpu_load": round(random.uniform(0.1, 0.99), 4),
                    "memory_mb": random.randint(512, 16384),
                },
            }
            f.write(json.dumps(record) + "\n")
            if i > 0 and i % 100_000 == 0:
                print(f"Written {i} records...")
    print("Mock generation complete.")


def flatten_dict(
    d: dict[str, Any],
    parent_key: str = "",
    sep: str = "_",
) -> dict[str, Any]:
    """Recursively flatten nested dicts into single-level key/value pairs."""
    items: list[tuple[str, Any]] = []
    for k, v in d.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, dict):
            items.extend(flatten_dict(v, new_key, sep=sep).items())
        else:
            items.append((new_key, v))
    return dict(items)


def stream_jsonl_file(
    file_path: str,
    stats: dict[str, int] | None = None,
) -> Generator[dict[str, Any], None, None]:
    """Yield one cleaned, flattened record at a time to keep RAM usage flat."""
    source = Path(file_path)
    with source.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                raw_record = json.loads(line)
            except json.JSONDecodeError:
                if stats is not None:
                    stats["malformed_lines"] = stats.get("malformed_lines", 0) + 1
                continue

            flattened = flatten_dict(raw_record)
            cleaned_record = {
                "event_id": flattened.get("event_id", "UNKNOWN"),
                "timestamp": flattened.get("timestamp", "UNKNOWN"),
                "user_id": flattened.get("user_id", -1),
                "country": flattened.get("user_profile_country", "UNKNOWN"),
                "tier": flattened.get("user_profile_tier", "unknown"),
                "cpu_load": flattened.get("metrics_cpu_load", 0.0),
                "memory_mb": flattened.get("metrics_memory_mb", 0),
            }
            if stats is not None:
                stats["valid_records"] = stats.get("valid_records", 0) + 1
            yield cleaned_record


def run_streaming_pipeline(
    input_file: str,
    output_file: str,
) -> tuple[int, int, float]:
    """Stream input JSONL to output JSONL while measuring peak traced memory (MB)."""
    target = Path(output_file)
    target.parent.mkdir(parents=True, exist_ok=True)

    stats: dict[str, int] = {"valid_records": 0, "malformed_lines": 0}
    tracemalloc.start()

    with target.open("w", encoding="utf-8") as out_f:
        for record in stream_jsonl_file(input_file, stats=stats):
            out_f.write(json.dumps(record) + "\n")

    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    peak_mb = peak / 1024 / 1024
    return stats["valid_records"], stats["malformed_lines"], peak_mb


if __name__ == "__main__":
    input_file = "week1_streaming/large_events.jsonl"
    output_file = "week1_streaming/clean_events.jsonl"

    generate_mock_stream(input_file, num_records=300_000)

    print("\nStarting memory-efficient streaming pipeline...")
    processed, skipped, peak_mb = run_streaming_pipeline(input_file, output_file)

    print(f"Successfully streamed and processed {processed} records.")
    print(f"Skipped malformed lines: {skipped}")
    print(f"Peak Memory Usage: {peak_mb:.2f} MB")
