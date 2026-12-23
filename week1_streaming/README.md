# Week 1: Memory-Efficient Streaming & JSON Flattening

## 1. Goal & Real-World Problem
In real-world data engineering, pipelines often read large JSON Lines (`.jsonl`) files—files where each line is its own self-contained JSON object—containing deeply nested dictionaries. A common beginner mistake is loading an entire file into memory (RAM) at once (for example, `lines = f.readlines()`). On large datasets, RAM spikes can crash the process with an Out-Of-Memory (`OOM`) error.

In this module, we build a streaming ingestion and normalization pipeline that:
* Generates a self-contained local dataset (`large_events.jsonl`) so anyone can run it without external downloads.
* Streams records one at a time using a Python generator (`yield`) instead of holding all rows in memory.
* Recursively flattens nested JSON dictionaries into flat fields and fills safe defaults for missing keys.
* Measures peak memory consumption programmatically using `tracemalloc`.

---

## 2. How the Code Works (`week1_streaming/main.py`)

### A. Self-Contained Mock Data Generator (`generate_mock_stream`)
* **Why it exists:** Public file links break, downloads can be slow, and synthetic local generation makes runs reproducible anywhere.
* **What it does:** Creates the parent folder if needed and writes 300,000 nested JSON event records line by line to `week1_streaming/large_events.jsonl`, printing progress every 100,000 records. If the file already exists, it skips regeneration unless `force=True` is passed.

### B. Recursive Dictionary Flattening (`flatten_dict`)
* **Why it exists:** Deeply nested dictionaries are awkward to map into flat tables or CSV/Parquet-style rows.
* **What it does:** Walks nested `dict` values recursively and joins keys with `_`, turning:
  * **Input:** `{"user": {"id": 42, "profile": {"country": "IN"}}, "metrics": {"cpu_load": 0.42}}`
  * **Output:** `{"user_id": 42, "user_profile_country": "IN", "metrics_cpu_load": 0.42}`

### C. Lazy Streaming Generator (`stream_jsonl_file`)
* **Analogy:** Think of a generator (`yield`) like reading a 300,000-page book one page at a time on your desk, rather than dumping all 300,000 pages onto the table before reading page 1.
* **What it does:**
  1. Opens `large_events.jsonl` and iterates line by line.
  2. Skips blank lines and counts malformed JSON lines (`JSONDecodeError`) in `stats["malformed_lines"]` instead of crashing the run.
  3. Flattens each record and normalizes fields with `.get(...)` defaults (including `"UNKNOWN"` for missing strings and `-1` for missing `user_id`).
  4. Yields one `cleaned_record` at a time.
* **Production trade-off:** Skipping malformed lines keeps the job alive, but silently dropping bad records can hide upstream bugs—which is why later contract/validation stages route bad payloads to a quarantine or dead-letter log.

### D. Memory Verification (`tracemalloc`)
* **Why it exists:** Low memory usage should be measured, not assumed.
* **What it does:** `run_streaming_pipeline` starts `tracemalloc` strictly around the streaming + writing loop (after `generate_mock_stream` finishes), then reports peak traced memory in MB.

---

## 3. How to Run It

From the repository root (`modern-python-data-pipeline`):

### Run the Streaming Pipeline
```bash
uv run week1_streaming/main.py
```

### Run the Automated Tests (`tests/test_week1.py`)
```bash
uv run pytest tests/test_week1.py
```

### What the Test Suite Verifies
Instead of manually checking 300,000 rows, `tests/test_week1.py` uses temporary files (`tmp_path`) to automatically verify four production behaviors:
* **Recursive Flattening (`test_flatten_dict_*`):** Confirms nested dictionaries flatten into `_`-separated keys and handle empty inputs or custom separators.
* **True Lazy Streaming (`test_stream_jsonl_file_is_lazy_generator`):** Verifies `stream_jsonl_file` is a true generator (`yield`) that produces records one at a time via `next()`.
* **Resilience & Safe Defaults (`test_stream_jsonl_handles_malformed_lines_and_defaults`):** Feeds blank lines, broken JSON, and incomplete records into the stream to prove it skips corrupt lines without crashing, tracks counts accurately, and applies fallback defaults (`"UNKNOWN"`, `-1`).
* **End-to-End Execution & Caching (`test_end_to_end_pipeline_and_caching`):** Runs the full pipeline on a small sample file and confirms existing datasets aren't overwritten when `force=False`.