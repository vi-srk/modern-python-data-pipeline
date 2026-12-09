# Week 2: Resilient API Ingestion

## 1. What Are We Building and Why?
In data engineering, **ingestion** is the very first step of a pipeline: bringing raw data from an external source into your system so it can be stored, cleaned, and analyzed later.

Here, we pull comment records from a public REST API endpoint:
- **Endpoint:** `https://jsonplaceholder.typicode.com/comments`
- **Query parameters:** `_page` (which page of results to fetch, starting at `1`) and `_limit` (how many records to return per page)

### Why Can't We Just Call `requests.get(url)` Once and Move On?
Real-world APIs are unreliable over the internet. A pipeline can fail because of:
- **Timeouts:** The server takes too long to respond.
- **Network / transport errors:** Wi-Fi drops briefly, DNS hiccups, or a connection resets mid-transfer.
- **Rate limits (`HTTP 429 Too Many Requests`):** The API asks you to slow down because you sent too many requests too quickly.
- **Server errors (`HTTP 500`, `502`, `503`, `504`):** Something went wrong temporarily on the API provider's side.
- **Client / request errors (`HTTP 400`, `404`):** Our URL, parameters, or permissions are wrong. Retrying the exact same bad request won't fix it.
- **Unexpected data shape:** We expect a JSON list of records (`[...]`), not a single dictionary or plain text.

In production data engineering, we separate **transient failures** (worth retrying after a pause) from **permanent/client errors** (fail immediately so we notice the bug).

---

## 2. Core Concepts Explained from Scratch

### Pagination (`_page` and `_limit`)
APIs rarely return 100,000 rows in a single response—that would be slow and heavy on memory. Instead, they split data into **pages**.
- `_page=1&_limit=10` asks for the first 10 records.
- `_page=2&_limit=10` asks for the next 10 records.
- In a full multi-page ingestion loop, you keep incrementing `page` (`1, 2, 3, ...`) until an empty list (`[]`) comes back, which signals there are no more records left.

### Exponential Backoff with Jitter (`tenacity`)
If an API is overloaded or rate-limiting you and every script retries immediately every `0.1` seconds, you make the outage worse.
- **Exponential backoff:** Wait a short time after the first failure, then a longer time after the next failure, and so on (up to a `max` cap).
- **Jitter (`wait_random_exponential`):** Add randomness to the wait time so multiple workers or retries don't all hit the server at the exact same millisecond.

### Structured Logging (`structlog`) vs. `print()`
If a script uses `print("Page 1 done")`, logs are unstructured text strings that are hard to filter or parse later. **Structured logging** outputs **JSON lines**—each log entry is a JSON object with consistent keys like:
- `timestamp`: exact UTC time in ISO format (`2026-11-23T20:32:05.920213Z`)
- `level`: severity such as `info` or `warning`
- `event`: what happened (`starting_week2_page_check`, `fetched_page_success`, `retrying_api_request`)
- Extra context fields: `page`, `record_count`, `status_code`, `sleep_seconds`

### JSON Lines (`.jsonl`)
Unlike a standard `.json` file (which is usually one big JSON array `[ {...}, {...} ]` that often has to be parsed all at once), a **`.jsonl` (JSON Lines)** file stores **one valid JSON object per line**. That makes it easy to append records incrementally and stream line-by-line in later stages (like Week 1 streaming or Week 3 Polars/DuckDB).

---

## 3. Code Walkthrough (`week2_api_ingestion/main.py`)

### `configure_logging()`
Sets up `structlog` once at the start of the program:
- `add_log_level` attaches `"level": "info"` (or `"warning"`, etc.).
- `TimeStamper(fmt="iso")` attaches an ISO-8601 `"timestamp"`.
- `JSONRenderer()` formats every log entry as a single JSON string on `stdout`.

### `_is_retryable_error(exc: BaseException) -> bool`
Acts as a **bouncer / filter** for `tenacity`:
- Returns `True` for `httpx.TimeoutException` and `httpx.TransportError` (network/timeout glitches).
- If `exc` is `httpx.HTTPStatusError`, checks `exc.response.status_code`: returns `True` only for `429` or `>= 500` (`5xx`).
- Returns `False` for everything else (`400`, `404`, `ValueError`, etc.) so non-retryable errors fail fast.

### `_log_retry_attempt(retry_state: Any) -> None`
Runs right before `tenacity` sleeps between retry attempts (`before_sleep=_log_retry_attempt`):
- Reads `retry_state.attempt_number` (which attempt just failed).
- Reads `retry_state.next_action.sleep` (how many seconds `tenacity` is about to wait).
- Extracts `status_code` if the failure was an `HTTPStatusError`.
- Emits a `"warning"` JSON log with `"event": "retrying_api_request"` so retries are visible instead of looking like a frozen script.

### `fetch_page(client, page, limit=20, url=BASE_URL)`
Decorated with `@retry(...)` from `tenacity`:
- `stop=stop_after_attempt(4)`: tries up to 4 times total.
- `wait=wait_random_exponential(multiplier=1, max=10)`: exponential backoff with jitter, capped at 10 seconds per wait.
- `retry=retry_if_exception(_is_retryable_error)`: uses our error classifier above.
- `reraise=True`: if all 4 attempts fail, re-raises the underlying error rather than hiding it.
- Inside the body:
  1. `client.get(url, params={"_page": page, "_limit": limit})` sends the HTTP `GET` request using the shared `httpx.Client`.
  2. `response.raise_for_status()` raises `httpx.HTTPStatusError` on `4xx` or `5xx` responses.
  3. `payload = response.json()` parses the JSON response body.
  4. `if not isinstance(payload, list): raise ValueError(...)` guards against unexpected non-list responses.

### `main()` and `if __name__ == "__main__":`
- `main()` configures logging, opens an `httpx.Client(timeout=10.0)` inside a `with` block (ensuring connections are cleanly closed when done), calls `fetch_page(...)`, and logs the result.
- `if __name__ == "__main__": main()` runs `main()` only when this script is executed directly (not if another module imports a function from it).

---

## 4. How to Run and What Output Looks Like

Run from the repository root (`modern-python-data-pipeline`):

```powershell
uv run week2_api_ingestion/main.py

```

Example output for the current single-page check (`page=1`, `limit=10`):

```json
{"url": "[https://jsonplaceholder.typicode.com/comments](https://jsonplaceholder.typicode.com/comments)", "page": 1, "limit": 10, "event": "starting_week2_page_check", "level": "info", "timestamp": "2026-11-23T20:32:05.920213Z"}
{"page": 1, "record_count": 10, "event": "fetched_page_success", "level": "info", "timestamp": "2026-11-23T20:32:06.591781Z"}

```

---

## 5. Current State & What Comes Next

* **Done so far:** Structured JSON logging, retryable vs. non-retryable error handling, retry warning logs, and single-page fetching with `httpx` + `tenacity`.
* **Next step:** Loop through pages (`1, 2, ...`) until an empty page is returned and write all fetched records to a `.jsonl` file (excluded from Git via `*.jsonl` in `.gitignore`).

```

