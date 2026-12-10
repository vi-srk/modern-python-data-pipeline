# Week 2: Resilient API Ingestion

## 1. What Are We Building and Why?
In data engineering, **ingestion** is the very first step of a pipeline: bringing raw data from an external source into your system so it can be stored, cleaned, and analyzed later.

Here, we fetch all comment records from a public REST API endpoint and save them locally as JSON Lines (`.jsonl`):
- **Endpoint:** `[https://jsonplaceholder.typicode.com/comments](https://jsonplaceholder.typicode.com/comments)`
- **Query parameters:** `_page` (page number starting at `1`) and `_limit` (number of records per page)
- **Output file:** `week2_api_ingestion/comments.jsonl` (ignored by Git via `*.jsonl` in `.gitignore`)

### Why Real-World API Ingestion Needs Guardrails
Network calls over the internet fail in different ways, and treating every error the same way causes problems:
- **Timeouts (`httpx.TimeoutException`):** The server took too long to respond.
- **Transport / connection errors (`httpx.TransportError`):** Brief network blips, connection resets, or dropped sockets.
- **Rate limits (`HTTP 429`):** The server asks you to slow down because too many requests arrived too quickly.
- **Server errors (`HTTP 5xx`):** Temporary failures on the API provider's side.
- **Client / request errors (`HTTP 4xx` like `400`/`404`):** Bad parameters, wrong URL, or auth issues—retrying the exact same request won't fix a client mistake, so we fail fast.
- **Unexpected payload type:** If the response JSON is not a `list` of records, we raise a `ValueError` instead of silently breaking downstream steps.

---

## 2. Core Concepts Explained from Scratch

### Multi-Page Pagination (`_page` and `_limit`)
APIs typically return data in pages rather than dumping everything in one payload:
- `_page=1&_limit=50` requests records `1–50`.
- `_page=2&_limit=50` requests records `51–100`.
- We increment `page` until an empty list (`[]`) is returned—meaning we've passed the last page—while keeping a `max_pages` safety cap so a misbehaving endpoint can't loop endlessly.

### Exponential Backoff with Jitter (`tenacity`)
When a transient error occurs, retrying immediately can overwhelm a struggling or rate-limiting API:
- **Exponential backoff:** Increases wait time between retries rather than hammering the endpoint at fixed intervals.
- **Jitter (`wait_random_exponential`):** Adds randomness to the sleep duration so multiple workers or retries don't collide at the exact same moment.

### Structured Logging (`structlog`)
Instead of unstructured `print()` messages, `structlog` outputs **JSON objects** with consistent keys (`level`, `timestamp`, `event`, plus context fields like `page`, `record_count`, `total_records_so_far`, `sleep_seconds`, and `status_code`).

### JSON Lines (`.jsonl`)
A `.jsonl` file stores **one valid JSON object per line** separated by `\n`. Unlike a single giant JSON array, `.jsonl` makes it easy to write records incrementally and stream or process them line-by-line in later weeks.

---

## 3. Code Walkthrough (`week2_api_ingestion/main.py`)
- **`configure_logging()`:** Configures `structlog` to add log levels and ISO timestamps and render each entry as JSON.
- **`_is_retryable_error(exc)`:** Returns `True` for `TimeoutException`, `TransportError`, HTTP `429`, and HTTP `5xx`; returns `False` for everything else.
- **`_log_retry_attempt(retry_state)`:** Logs a structured `"warning"` event (`retrying_api_request`) right before `tenacity` sleeps between retry attempts.
- **`fetch_page(client, page, limit=50, url=BASE_URL)`:** Decorated with `@retry` (`stop_after_attempt(4)`, `wait_random_exponential(multiplier=1, max=10)`, `retry_if_exception(_is_retryable_error)`, `before_sleep=_log_retry_attempt`, `reraise=True`). Sends `GET` with `_page` and `_limit`, calls `raise_for_status()`, parses JSON, and verifies the payload is a `list`.
- **`ingest_paginated_jsonl(output_path, limit=50, max_pages=100, url=BASE_URL)`:** Opens a single `httpx.Client(timeout=10.0)` and opens `output_path` (`comments.jsonl`) with `encoding="utf-8"`, loops through pages until an empty list is returned (or `max_pages` is hit), writes each record as `json.dumps(record, ensure_ascii=False) + "\n"`, and logs progress and a final `ingestion_complete` summary.
- **`main()`:** Calls `configure_logging()` and runs `ingest_paginated_jsonl(...)`.

---

## 4. How to Run and What Output Looks Like

Run from the repository root (`C:\Projects\modern-python-data-pipeline`):

```powershell
uv run week2_api_ingestion/main.py