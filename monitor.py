"""VTU InternYet internship monitor.

Polls VTU InternYet API for remaining internships in internships.json,
detects when an internship transitions from 'Under Scrutiny' to 'Apply Now',
sends an immediate ntfy notification, and removes notified items from
internships.json so no redundant notifications are sent.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

API_BASE = "https://vtuapi.internyet.in/api/v2/internships"
NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "Vtu-Internship-Jeelan")
NTFY_URL = f"https://ntfy.sh/{NTFY_TOPIC}"

ROOT_DIR = Path(__file__).resolve().parent
INTERNSHIPS_FILE = ROOT_DIR / "internships.json"
NOTIFIED_FILE = ROOT_DIR / "notified.json"
SEEN_FILE = ROOT_DIR / "seen.json"

MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "4"))
DISCOVERY_WORKERS = int(os.environ.get("DISCOVERY_WORKERS", "8"))
REQUEST_TIMEOUT = 20


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=1.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "POST"),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(
        max_retries=retry,
        pool_connections=MAX_WORKERS + 4,
        pool_maxsize=MAX_WORKERS + 4,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(
        {
            "User-Agent": "Mozilla/5.0 (compatible; VTU-Internship-Monitor/1.0)",
            "Accept": "application/json",
            "Origin": "https://vtu.internyet.in",
            "Referer": "https://vtu.internyet.in/",
        }
    )
    return session


NON_TECH_RE = re.compile(
    r"\b(civil|mechanical|construction|marketing|sales|business development|bda|hr|"
    r"human resource|accountant|seo|social media|content creator|graphic design|"
    r"video edit|brand|community|growth|interior|structural|cad|manufacturing|"
    r"quality|printing|valuation|site engineer|counselor|counsellor|recruiter|"
    r"operations|finance|product management|game based|math games|teaching|trainer|"
    r"pharmac|chemical|biotech|agri|textile|electrical|plc|scada|autocad|motor)\b",
    re.I,
)
TECH_RE = re.compile(
    r"\b(ai|ml|artificial intelligence|machine learning|llm|genai|gen ai|generative|"
    r"data scien|data eng|data analy|deep learning|computer vision|nlp|agent|mlops|"
    r"llmops|software|developer|development|full.?stack|front.?end|back.?end|web|"
    r"mobile|flutter|react|node|python|java|mern|mean|devops|cloud|sre|aws|azure|"
    r"gcp|cyber|security|pentest|soc|blockchain|qa|sdet|testing|automation|iot|"
    r"embedded|vlsi|firmware|robotics|database|sql|api|engineer|intern developer|tech)\b",
    re.I,
)
AI_ML_RE = re.compile(
    r"\b(ai|ml|artificial intelligence|machine learning|llm|genai|gen ai|generative|"
    r"data scien|deep learning|computer vision|nlp|agent|mlops|llmops|rag|prompt)\b",
    re.I,
)


def is_bengaluru(data: dict[str, Any]) -> bool:
    city = data.get("city")
    city_name = city.get("name") if isinstance(city, dict) else city
    c = (city_name or "").strip().lower()
    return "bengaluru" in c or "bangalore" in c


def is_tech_role(title: str) -> bool:
    if not title:
        return False
    if TECH_RE.search(title) and not NON_TECH_RE.search(title):
        return True
    if AI_ML_RE.search(title) and not re.search(
        r"\b(marketing|sales|seo|content|growth|hr|civil|mechanical)\b", title, re.I
    ):
        return True
    return False


def should_notify(data: dict[str, Any]) -> tuple[bool, str]:
    """Return (allowed, reason). Only alert for Bengaluru tech Free/Stipend Hybrid/Onsite."""
    itype = (data.get("type") or "").strip().lower()
    mode = (data.get("work_mode") or "").strip().lower()
    title = (data.get("title") or "").strip()

    if itype not in ("free", "stipend"):
        return False, f"type={data.get('type')}"
    if "paid internship" in title.lower():
        return False, "paid_in_title"
    if mode not in ("hybrid", "onsite"):
        return False, f"mode={data.get('work_mode')}"
    if not is_bengaluru(data):
        city = data.get("city")
        city_name = city.get("name") if isinstance(city, dict) else city
        return False, f"city={city_name}"
    if not is_tech_role(title):
        return False, "non_tech"
    return True, "ok"


def matches_discovery_criteria(data: dict[str, Any]) -> bool:
    """Match user criteria: Bengaluru tech roles, Free or Stipend, Hybrid or Onsite."""
    ok, _ = should_notify(data)
    return ok


def discover_new_internships(
    session: requests.Session,
    known_slugs: set[str],
) -> list[dict[str, Any]]:
    """Scan all pages of the VTU InternYet listing API for new matching internships."""
    def fetch_page(page: int) -> dict[str, Any]:
        resp = session.get(f"{API_BASE}?page={page}", timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        return resp.json()

    first = fetch_page(1)
    last_page = int(((first.get("meta") or {}).get("pagination") or {}).get("last_page") or 1)
    all_rows: list[dict[str, Any]] = list(first.get("data") or [])

    if last_page > 1:
        with ThreadPoolExecutor(max_workers=DISCOVERY_WORKERS) as pool:
            futs = [pool.submit(fetch_page, p) for p in range(2, last_page + 1)]
            for fut in as_completed(futs):
                all_rows.extend(fut.result().get("data") or [])

    now = datetime.now(timezone.utc).isoformat()
    discovered: list[dict[str, Any]] = []
    seen_now: set[str] = set()

    for raw in all_rows:
        slug = raw.get("slug")
        if not slug or slug in known_slugs or slug in seen_now:
            continue
        if not matches_discovery_criteria(raw):
            continue
        if is_deadline_expired(raw.get("deadline")):
            continue
        seen_now.add(slug)
        city = raw.get("city")
        city_name = city.get("name") if isinstance(city, dict) else city
        discovered.append(
            {
                "slug": slug,
                "url": f"https://vtu.internyet.in/internships/{slug}",
                "title": raw.get("title") or slug,
                "type": raw.get("type"),
                "work_mode": raw.get("work_mode"),
                "city": city_name,
                "discovered_at": now,
            }
        )

    return discovered


IST = timezone(timedelta(hours=5, minutes=30))


def is_deadline_expired(deadline: str | None) -> bool:
    """Return True if deadline (YYYY-MM-DD) is strictly before today in IST."""
    if not deadline:
        return False
    raw = str(deadline).strip()[:10]
    try:
        dl = date.fromisoformat(raw)
    except ValueError:
        return False
    today_ist = datetime.now(IST).date()
    return dl < today_ist


def is_apply_now_available(data: dict[str, Any]) -> bool:
    """Mirror VTU InternYet frontend logic for rendering the 'Apply Now' button."""
    if data.get("is_closed_or_removed"):
        return False
    if not data.get("is_application_enabled", False):
        return False
    company = data.get("company") or {}
    if not company.get("is_application_enabled", False):
        return False
    if company.get("is_under_scrutiny", True):
        return False
    if is_deadline_expired(data.get("deadline")):
        return False
    return True


def check_internship(
    session: requests.Session, item: dict[str, Any]
) -> tuple[dict[str, Any], str, dict[str, Any] | None]:
    """Return (item, status, api_data).

    status is one of: 'apply_now', 'under_scrutiny', 'not_available', 'not_found', 'error'.
    """
    slug = item["slug"]
    url = f"{API_BASE}/{slug}"
    try:
        resp = session.get(url, timeout=REQUEST_TIMEOUT)
        if resp.status_code == 404:
            return item, "not_found", None
        resp.raise_for_status()
        payload = resp.json()
        data = payload.get("data")
        if not isinstance(data, dict):
            return item, "error", None

        if is_apply_now_available(data):
            return item, "apply_now", data
        if is_deadline_expired(data.get("deadline")):
            return item, "deadline_expired", data
        company = data.get("company") or {}
        if company.get("is_under_scrutiny"):
            return item, "under_scrutiny", data
        return item, "not_available", data
    except Exception as exc:  # noqa: BLE001
        return item, f"error:{type(exc).__name__}", None


def format_notification(item: dict[str, Any], data: dict[str, Any]) -> tuple[str, str]:
    title = data.get("title") or item.get("title") or item["slug"]
    company_name = (data.get("company") or {}).get("name") or "Unknown Company"
    work_mode = data.get("work_mode") or "N/A"
    city = data.get("city") or "N/A"
    stipend = data.get("stipend")
    itype = data.get("type") or ""
    duration = data.get("duration") or "N/A"
    deadline = data.get("deadline") or "N/A"

    comp_line = f"Stipend: Rs {stipend}" if stipend else f"Type: {itype or 'Free'}"
    header = f"Apply Now: {title}"
    body = (
        f"Company: {company_name}\n"
        f"Mode: {work_mode} | City: {city}\n"
        f"{comp_line} | Duration: {duration}\n"
        f"Deadline: {deadline}\n"
        f"Link: {item['url']}"
    )
    return header, body


def send_ntfy(item: dict[str, Any], data: dict[str, Any]) -> None:
    header, body = format_notification(item, data)
    # HTTP headers must be latin-1 encodable and single-line.
    safe_header = " ".join(header.encode("latin-1", errors="ignore").decode("latin-1").split())
    # Use a clean requests.post (NOT the VTU API session) so we don't send
    # Origin/Referer: vtu.internyet.in to ntfy.sh, which triggers 40399 blocked.
    resp = requests.post(
        NTFY_URL,
        data=body.encode("utf-8"),
        headers={
            "Title": safe_header,
            "Priority": "high",
            "Tags": "briefcase,tada",
            "Click": item["url"],
            "Actions": f"view, Open Internship, {item['url']}",
        },
        timeout=REQUEST_TIMEOUT,
    )
    resp.raise_for_status()


def fetch_recent_ntfy_urls(since: str = "6h") -> set[str]:
    """Return URLs already published to the ntfy topic recently (prevents duplicates on run overlap)."""
    urls: set[str] = set()
    try:
        resp = requests.get(
            f"{NTFY_URL}/json?poll=1&since={since}",
            timeout=15,
        )
        resp.raise_for_status()
        for line in resp.text.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
                click = msg.get("click")
                if click:
                    urls.add(click)
            except ValueError:
                continue
    except Exception as exc:  # noqa: BLE001
        print(f"[WARN] Could not poll ntfy history for dedup: {exc}", file=sys.stderr)
    return urls


def fetch_remote_notified_urls() -> set[str]:
    """Read origin/main:notified.json directly (no CDN cache) to catch concurrent pushes."""
    urls: set[str] = set()
    try:
        subprocess.run(
            ["git", "fetch", "--quiet", "origin", "main"],
            cwd=ROOT_DIR,
            timeout=15,
            check=True,
        )
        out = subprocess.check_output(
            ["git", "show", "origin/main:notified.json"],
            cwd=ROOT_DIR,
            timeout=10,
            text=True,
        )
        data = json.loads(out)
        if isinstance(data, list):
            for entry in data:
                if isinstance(entry, dict) and entry.get("url"):
                    urls.add(entry["url"])
    except Exception as exc:  # noqa: BLE001
        print(f"[WARN] Could not read origin/main notified.json for dedup: {exc}", file=sys.stderr)
    return urls


def load_json(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def save_json(path: Path, data: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.write("\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Monitor VTU InternYet internships.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Check statuses without sending ntfy notifications or modifying JSON files.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional limit on number of internships to check (for testing).",
    )
    args = parser.parse_args()

    internships = load_json(INTERNSHIPS_FILE)
    notified = load_json(NOTIFIED_FILE)
    seen_raw = load_json(SEEN_FILE)
    notified_urls = {entry["url"] for entry in notified if "url" in entry}
    known_slugs = (
        {item["slug"] for item in internships if "slug" in item}
        | {entry["slug"] for entry in notified if "slug" in entry}
        | {s for s in seen_raw if isinstance(s, str)}
    )

    session = build_session()
    newly_discovered: list[dict[str, Any]] = []
    if args.limit == 0:
        disc_start = time.monotonic()
        try:
            newly_discovered = discover_new_internships(session, known_slugs)
            disc_elapsed = time.monotonic() - disc_start
            if newly_discovered:
                print(
                    f"Discovered {len(newly_discovered)} new matching internship(s) "
                    f"in {disc_elapsed:.1f}s!"
                )
                internships.extend(newly_discovered)
            else:
                print(f"Discovery scan complete in {disc_elapsed:.1f}s: no new matching listings.")
        except Exception as exc:  # noqa: BLE001
            print(f"[WARN] Discovery scan failed (continuing with watchlist): {exc}", file=sys.stderr)

    # Ensure already-notified items are never re-checked even if still present.
    to_check = [item for item in internships if item["url"] not in notified_urls]
    if args.limit > 0:
        to_check = to_check[: args.limit]

    if not to_check:
        print("No internships left to monitor.")
        return 0

    start = time.monotonic()
    counts: dict[str, int] = {}
    newly_available: list[tuple[dict[str, Any], dict[str, Any]]] = []

    # Group internships by company ID prefix (e.g. "570-..." -> "570").
    # is_under_scrutiny is a company-level flag, so if a company is under
    # scrutiny we don't need to hammer all its other listings.
    by_company: dict[str, list[dict[str, Any]]] = {}
    for item in to_check:
        company_id = item["slug"].split("-", 1)[0]
        by_company.setdefault(company_id, []).append(item)

    def check_company_group(group: list[dict[str, Any]]) -> list[tuple[dict[str, Any], str, dict[str, Any] | None]]:
        results: list[tuple[dict[str, Any], str, dict[str, Any] | None]] = []
        idx = 0
        # Find first non-404 listing for this company
        while idx < len(group):
            rep_item, rep_status, rep_data = check_internship(session, group[idx])
            results.append((rep_item, rep_status, rep_data))
            idx += 1
            if rep_status != "not_found":
                break
        else:
            return results

        if rep_status == "under_scrutiny":
            # Remaining listings for this company are also under scrutiny
            for remaining_item in group[idx:]:
                results.append((remaining_item, "under_scrutiny_cached", None))
            return results

        # Otherwise (apply_now, not_available, or error), check remaining listings individually
        for remaining_item in group[idx:]:
            results.append(check_internship(session, remaining_item))
        return results

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(check_company_group, group) for group in by_company.values()]
        for fut in as_completed(futures):
            for item, status, data in fut.result():
                counts[status] = counts.get(status, 0) + 1
                if status == "apply_now" and data is not None:
                    newly_available.append((item, data))

    elapsed = time.monotonic() - start
    print(f"Checked {len(to_check)} internships in {elapsed:.1f}s: {counts}")

    if not newly_available:
        print("No new 'Apply Now' internships found.")
        if not args.dry_run and newly_discovered:
            save_json(INTERNSHIPS_FILE, internships)
            print(f"Saved {len(newly_discovered)} newly discovered internship(s) to watchlist.")
        return 0

    print(f"Found {len(newly_available)} newly available internship(s)!")
    notified_now: set[str] = set()
    already_sent_urls: set[str] = set()
    seen_batch: set[str] = set()

    if not args.dry_run:
        # Refresh both origin/main:notified.json and recent ntfy history right
        # before sending so overlapping runs never send duplicate alerts.
        already_sent_urls |= fetch_remote_notified_urls()
        already_sent_urls |= fetch_recent_ntfy_urls(since="6h")

    for item, data in newly_available:
        url = item["url"]
        if url in seen_batch:
            continue
        seen_batch.add(url)
        title = data.get("title") or item.get("title") or item["slug"]
        allowed, reason = should_notify(data)
        if not allowed:
            print(f"[SKIP-FILTER:{reason}] {title} ({url})")
            if not args.dry_run:
                notified_now.add(url)
                if url not in notified_urls:
                    notified.append(
                        {
                            "slug": item["slug"],
                            "url": url,
                            "title": title,
                            "company": (data.get("company") or {}).get("name"),
                            "skipped_reason": reason,
                            "notified_at": datetime.now(timezone.utc).isoformat(),
                        }
                    )
            continue
        if args.dry_run:
            print(f"[DRY-RUN] Would notify & remove: {title} ({url})")
            continue
        if url in already_sent_urls or url in notified_urls:
            print(f"[SKIP-DUP] Already notified: {title} ({url})")
            notified_now.add(url)
            if url not in notified_urls:
                notified.append(
                    {
                        "slug": item["slug"],
                        "url": url,
                        "title": title,
                        "company": (data.get("company") or {}).get("name"),
                        "notified_at": datetime.now(timezone.utc).isoformat(),
                    }
                )
            continue
        try:
            send_ntfy(item, data)
            print(f"[NOTIFIED] {title} ({url})")
            notified_now.add(url)
            notified.append(
                {
                    "slug": item["slug"],
                    "url": url,
                    "title": title,
                    "company": (data.get("company") or {}).get("name"),
                    "notified_at": datetime.now(timezone.utc).isoformat(),
                }
            )
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] Failed to send ntfy for {url}: {exc}", file=sys.stderr)

    if not args.dry_run and (notified_now or newly_discovered):
        updated_internships = [
            item
            for item in internships
            if item["url"] not in notified_now and item["url"] not in notified_urls
        ]
        save_json(INTERNSHIPS_FILE, updated_internships)
        if notified_now:
            save_json(NOTIFIED_FILE, notified)
        print(
            f"Removed {len(notified_now)} notified internship(s), "
            f"added {len(newly_discovered)} new listing(s). "
            f"Remaining in watchlist: {len(updated_internships)}"
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
