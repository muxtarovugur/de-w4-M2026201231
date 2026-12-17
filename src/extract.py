# src/extract.py
import json
import logging
import random
import sys
import time
from pathlib import Path
import requests

API_URL = "http://localhost:8000/v1/readings"
LOG_PATH = Path("logs/pipeline.log")
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_PATH, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("extract")


def fetch_page_with_retry(
    day: str,
    page: int,
    per_page: int = 20,
    max_retries: int = 6,
    base_delay: float = 0.5,
    timeout: float = 5.0,
) -> dict:
    """Timeout, status koduna görə qərar, eksponensial backoff + jitter və Retry-After."""
    for attempt in range(1, max_retries + 1):
        try:
            logger.info(f"REQUEST day={day} page={page} attempt={attempt}")
            resp = requests.get(
                API_URL,
                params={"date": day, "page": page, "per_page": per_page},
                timeout=timeout,
            )
            status = resp.status_code

            if status == 200:
                logger.info(f"SUCCESS day={day} page={page} status=200")
                return resp.json()

            if status == 429:
                retry_after = float(resp.headers.get("Retry-After", base_delay * (2 ** (attempt - 1))))
                jitter = random.uniform(0.0, 0.5)
                wait_s = retry_after + jitter
                logger.warning(f"STATUS_429 day={day} page={page} attempt={attempt} wait={wait_s:.2f}s (Retry-After={retry_after})")
                time.sleep(wait_s)
                continue

            if status in (500, 502, 503, 504):
                exp_delay = base_delay * (2 ** (attempt - 1))
                jitter = random.uniform(0.0, exp_delay * 0.5)
                wait_s = exp_delay + jitter
                logger.warning(f"STATUS_{status} day={day} page={page} attempt={attempt} wait={wait_s:.2f}s")
                time.sleep(wait_s)
                continue

            logger.error(f"FATAL_STATUS day={day} page={page} status={status}")
            resp.raise_for_status()

        except requests.RequestException as exc:
            exp_delay = base_delay * (2 ** (attempt - 1))
            wait_s = exp_delay + random.uniform(0.0, 0.5)
            logger.warning(f"NETWORK_ERR day={day} page={page} attempt={attempt} err={exc} wait={wait_s:.2f}s")
            time.sleep(wait_s)

    raise RuntimeError(f"Failed to fetch day={day} page={page} after {max_retries} retries")


def iter_pages(day: str, per_page: int = 20):
    """Bütün səhifələri boş cavab gələnə qədər generatorla oxuyur."""
    page = 1
    while True:
        payload = fetch_page_with_retry(day=day, page=page, per_page=per_page)
        items = payload.get("items", [])
        if not items:
            logger.info(f"PAGINATION_END day={day} last_page={page - 1}")
            break
        yield page, payload
        page += 1


def extract_day(day: str, per_page: int = 20) -> str:
    out_dir = Path("bronze") / day
    out_dir.mkdir(parents=True, exist_ok=True)
    for old_f in out_dir.glob("page_*.json"):
        old_f.unlink()

    total_items = 0
    for page, payload in iter_pages(day, per_page=per_page):
        page_path = out_dir / f"page_{page}.json"
        with open(page_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        total_items += len(payload.get("items", []))

    logger.info(f"EXTRACT_DONE day={day} total_items={total_items} out_dir={out_dir}")
    return str(out_dir)


if __name__ == "__main__":
    target_day = sys.argv[1] if len(sys.argv) > 1 else "2026-11-03"
    extract_day(target_day)
