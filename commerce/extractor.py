"""Retryable paginated extraction with atomic, idempotent publication."""
from __future__ import annotations

import email.utils
import json
import logging
import os
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from .coordination import Coordinator
from .core import RUN_CONTEXT, canonical, digest, run_key, window
from .secrets import secret
from .storage import committed, publish, store

RETRYABLE = {408, 429, 500, 502, 503, 504}


def retry_after(value, now=None):
    if value is None:
        return 0.0
    try:
        return max(0.0, float(value))
    except ValueError:
        now = now or datetime.now(timezone.utc)
        return max(0.0, (email.utils.parsedate_to_datetime(value) - now).total_seconds())


def request_page(url, token, limiter, attempts=7, sleep=time.sleep, opener=urllib.request.urlopen,
                 request_id="", rng=None):
    rng = rng or random.Random()
    for attempt in range(attempts):
        while not limiter.permit("extractor", limit=5):
            sleep(0.21)
        request = urllib.request.Request(url, headers={"Authorization": "Bearer " + token,
                                                       "X-Request-Id": request_id})
        delay = 0
        try:
            with opener(request, timeout=35) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            if exc.code not in RETRYABLE:
                exc.close()
                raise
            delay = retry_after(exc.headers.get("Retry-After"))
            logging.warning("API retry status=%s attempt=%s", exc.code, attempt + 1)
            exc.close()
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            logging.warning("API transport retry attempt=%s", attempt + 1)
        if attempt == attempts - 1:
            raise RuntimeError(f"API retry budget exhausted after {attempts} attempts")
        # Never retry before Retry-After; cap the exponential component, not the server instruction.
        sleep(max(delay, rng.uniform(0, min(60, 2**attempt))))
    raise RuntimeError("unreachable")


def extract(logical_date: str, hours=1, revision="v1", fetch=None, kill_after=None):
    start, end = window(logical_date, hours)
    run_id = run_key("orders", start, end, revision)
    RUN_CONTEXT.set(run_id)
    prefix = f"orders/start={start}/run={run_id}"
    storage = store("raw")
    coordinator = Coordinator()
    with coordinator.lease("extract-" + run_id):
        existing = committed(storage, prefix)
        if existing:
            return existing
        # A crashed attempt cannot leave an apparently committed manifest behind.
        if storage.exists(prefix + "/manifest.json"):
            storage.delete(prefix + "/manifest.json")
        objects, page_token, page, row_count = [], None, 0, 0
        seen_tokens = set()
        while True:
            query = {"updated_after": start, "updated_before": end,
                     "page_size": os.getenv("PAGE_SIZE", "500")}
            if page_token:
                query["page_token"] = page_token
            url = os.getenv("ORDERS_URL", "http://localhost:8080") + "/v1/orders?" + urllib.parse.urlencode(query)
            response = fetch(url) if fetch else request_page(url, secret("API_TOKEN"), coordinator, request_id=run_id)
            if not isinstance(response.get("data"), list):
                raise ValueError("API response lacks data array")
            deleted = {json.loads(storage.get(k))["customer_id"] for k in storage.list("privacy/deleted/")}
            response = {**response, "data": [r for r in response["data"] if r.get("customer_id") not in deleted]}
            data = canonical(response)
            key = f"{prefix}/pages/{page:06d}-{digest(data)}.json"
            storage.put(key, data)
            objects.append({"key": key, "sha256": digest(data), "rows": len(response["data"])})
            row_count += len(response["data"])
            page += 1
            if kill_after and page == kill_after:
                raise RuntimeError(f"injected extractor interruption after page {page}")
            page_token = response.get("next_page_token")
            if not page_token:
                break
            if page_token in seen_tokens:
                raise ValueError("pagination loop detected")
            seen_tokens.add(page_token)
        manifest = publish(storage, prefix, objects, {"source": "orders", "run_id": run_id,
                           "start": start, "end": end, "row_count": row_count, "pages": page,
                           "columns": ["order_id", "customer_id", "order_status", "order_total", "currency",
                                       "created_at", "updated_at"], "format": "api-json"})
        logging.info("extraction published run_id=%s pages=%s rows=%s", run_id, page, row_count, extra={"run_id": run_id})
        return manifest
