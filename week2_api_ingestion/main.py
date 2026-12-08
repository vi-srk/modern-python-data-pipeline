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
    sleep_seconds = round(retry_state.next_action.sleep, 2) if retry_state.next_action else 0.0
    status_code = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None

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
    limit: int = 20,
    url: str = BASE_URL,
) -> List[Dict[str, Any]]:
    """Fetch a single paginated page of comments with timeout and status validation."""
    response = client.get(url, params={"_page": page, "_limit": limit})
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, list):
        raise ValueError(f"Expected list response from {url}, got {type(payload).__name__}")
    return payload


def main() -> None:
    log = configure_logging()
    log.info("starting_week2_page_check", url=BASE_URL, page=1, limit=10)

    with httpx.Client(timeout=10.0) as client:
        records = fetch_page(client=client, page=1, limit=10)

    log.info("fetched_page_success", page=1, record_count=len(records))


if __name__ == "__main__":
    main()