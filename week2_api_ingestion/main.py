import json
from pathlib import Path
from typing import Any, Dict, List

import httpx
import structlog
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_random_exponential,
)

BASE_URL = "https://jsonplaceholder.typicode.com/comments"
DEFAULT_OUTPUT_PATH = Path(__file__).resolve().parent / "comments.jsonl"


def configure_logging() -> structlog.stdlib.BoundLogger:
    """Configure structlog to emit clean JSON logs with level and ISO timestamp."""
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.BoundLogger,
        cache_logger_on_first_use=True,
    )
    return structlog.get_logger()


def _is_retryable_error(exc: BaseException) -> bool:
    """Return True only for transient network errors, 429 rate limits, or 5xx errors."""
    if isinstance(exc, (httpx.TimeoutException, httpx.TransportError)):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return status == 429 or status >= 500
    return False


def _log_retry_attempt(retry_state: Any) -> None:
    """Emit a structured warning whenever tenacity is about to sleep and retry."""
    log = structlog.get_logger()
    exc = retry_state.outcome.exception() if retry_state.outcome else None
    sleep_seconds = (
        round(retry_state.next_action.sleep, 2) if retry_state.next_action else 0.0
    )
    status_code = (
        exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
    )

    log.warning(
        "retrying_api_request",
        attempt=retry_state.attempt_number,
        sleep_seconds=sleep_seconds,
        status_code=status_code,
        error=str(exc),
    )


@retry(
    stop=stop_after_attempt(4),
    wait=wait_random_exponential(multiplier=1, max=10),
    retry=retry_if_exception(_is_retryable_error),
    before_sleep=_log_retry_attempt,
    reraise=True,
)
def fetch_page(
    client: httpx.Client,
    page: int,
    limit: int = 50,
    url: str = BASE_URL,
) -> List[Dict[str, Any]]:
    """Fetch a single paginated page of comments with timeout and status validation."""
    response = client.get(url, params={"_page": page, "_limit": limit})
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, list):
        raise ValueError(
            f"Expected list response from {url}, got {type(payload).__name__}"
        )
    return payload


def ingest_paginated_jsonl(
    output_path: Path = DEFAULT_OUTPUT_PATH,
    limit: int = 50,
    max_pages: int = 100,
    url: str = BASE_URL,
) -> Dict[str, Any]:
    """Fetch all available pages and write records as JSON Lines (.jsonl)."""
    log = structlog.get_logger()
    output_path.parent.mkdir(parents=True, exist_ok=True)

    pages_fetched = 0
    total_records = 0

    log.info(
        "starting_api_ingestion",
        url=url,
        limit=limit,
        max_pages=max_pages,
        output_path=str(output_path),
    )

    with (
        httpx.Client(timeout=10.0) as client,
        output_path.open("w", encoding="utf-8") as out_file,
    ):
        for page in range(1, max_pages + 1):
            records = fetch_page(client=client, page=page, limit=limit, url=url)

            if not records:
                log.info("pagination_complete_empty_page", page=page)
                break

            for record in records:
                out_file.write(json.dumps(record, ensure_ascii=False) + "\n")

            pages_fetched += 1
            total_records += len(records)

            log.info(
                "fetched_page_success",
                page=page,
                record_count=len(records),
                total_records_so_far=total_records,
            )
        else:
            log.warning(
                "reached_max_pages_limit",
                max_pages=max_pages,
                total_records=total_records,
            )

    summary = {
        "output_path": str(output_path),
        "pages_fetched": pages_fetched,
        "total_records": total_records,
    }
    log.info("ingestion_complete", **summary)
    return summary


def main() -> None:
    configure_logging()
    ingest_paginated_jsonl(output_path=DEFAULT_OUTPUT_PATH, limit=50, max_pages=100)


if __name__ == "__main__":
    main()
