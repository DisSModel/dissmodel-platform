# services/worker/downloads.py
"""
Downloads of a cube's file sources: a longer wait and a few new tries.

DisSCube 0.6.1 downloads a file source with ``pooch.retrieve`` and passes
neither a timeout nor ``retry_if_failed``. pooch then waits 30 s for data
(``pooch.downloaders.DEFAULT_TIMEOUT``) and gives up at the first failure,
so a slow answer from a mirror (Zenodo, for the settlements of
``br_10km``) failed the whole cube with
``Read timed out. (read timeout=30)``.

Two things here, with no change to DisSCube:

* ``download_timeout()``: while a cube is built, pooch's default wait is
  ``DISSMODEL_FETCH_TIMEOUT`` seconds (300 by default). It is the wait for
  the server to answer or send the next block, not a limit on the whole
  download, so a large file on a slow line still finishes.
* ``fetch_with_retries(fetch)``: calls ``fetch`` (``disscube fetch``) again
  after a network error, up to ``DISSMODEL_FETCH_RETRIES`` new tries (4),
  waiting ``DISSMODEL_FETCH_RETRY_WAIT`` seconds (30) and twice as long
  each time. pooch keeps a file only after its SHA-256 matched, so a new try
  skips the sources already downloaded and starts the broken one again.

A file that arrives with another SHA-256 is not a network error: it fails
at once, as before.
"""
from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TypeVar

log = logging.getLogger(__name__)

T = TypeVar("T")

DEFAULT_TIMEOUT = 300
DEFAULT_RETRIES = 4
DEFAULT_RETRY_WAIT = 30.0


def _env_number(name: str, default: float, minimum: float) -> float:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        log.warning("%s=%r is not a number, using %s", name, raw, default)
        return default
    return max(value, minimum)


def fetch_timeout() -> float:
    return _env_number("DISSMODEL_FETCH_TIMEOUT", DEFAULT_TIMEOUT, 1)


def fetch_retries() -> int:
    return int(_env_number("DISSMODEL_FETCH_RETRIES", DEFAULT_RETRIES, 0))


def fetch_retry_wait() -> float:
    return _env_number("DISSMODEL_FETCH_RETRY_WAIT", DEFAULT_RETRY_WAIT, 0)


@contextmanager
def download_timeout(seconds: float | None = None) -> Iterator[None]:
    """pooch's default wait is ``seconds`` (the setting) inside the block."""
    try:
        from pooch import downloaders
    except ImportError:  # no DisSCube in this worker: nothing to change
        yield
        return
    previous = downloaders.DEFAULT_TIMEOUT
    downloaders.DEFAULT_TIMEOUT = seconds if seconds is not None else fetch_timeout()
    try:
        yield
    finally:
        downloaders.DEFAULT_TIMEOUT = previous


def is_network_error(exc: BaseException) -> bool:
    """A failure that another try may not have: timeout, reset, 5xx, 429."""
    try:
        import requests
    except ImportError:  # pragma: no cover - requests comes with pooch
        requests = None  # type: ignore[assignment]
    if requests is not None:
        if isinstance(exc, requests.exceptions.HTTPError):
            status = exc.response.status_code if exc.response is not None else None
            return status is None or status == 429 or status >= 500
        if isinstance(exc, requests.exceptions.RequestException):
            return True
    return isinstance(exc, (ConnectionError, TimeoutError))


def fetch_with_retries(
    fetch: Callable[[], T],
    what: str = "sources",
    *,
    retries: int | None = None,
    wait: float | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call ``fetch``; after a network error, try again with growing waits."""
    retries = fetch_retries() if retries is None else retries
    wait = fetch_retry_wait() if wait is None else wait
    attempt = 0
    while True:
        try:
            return fetch()
        except Exception as exc:
            if attempt >= retries or not is_network_error(exc):
                raise
            delay = wait * (2 ** attempt)
            attempt += 1
            log.warning(
                "download of %s failed (%s); try %d of %d in %.0f s",
                what, exc, attempt + 1, retries + 1, delay,
            )
            sleep(delay)
