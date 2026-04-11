#!/usr/bin/env python3
"""Prospeo C-Suite search orchestrator.

Architecture: 1 key = 1 Apify run = 1 sticky residential IP.
Each run processes all pages assigned to that key with 3.5s delay.
All runs launch in parallel.

Workflow:
    python3 run_apify.py generate                # create task_list.json
    python3 run_apify.py keys                    # show key status
    python3 run_apify.py keys --reset-daily      # reset day_limit keys
    python3 run_apify.py run                     # execute (1 run per key)
    python3 run_apify.py check                   # validate + merge
"""
import argparse
import json
import math
import os
import sys
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

from key_manager import KeyManager

APIFY_TOKEN = os.environ.get("APIFY_TOKEN", "")
APIFY_BASE = "https://api.apify.com/v2"
HEADERS = {"Authorization": f"Bearer {APIFY_TOKEN}"}
ACTOR_NAME = "prospeo-search"

TASK_FILE = "/home/prospeo-search-apify-fin/task_list.json"
RESULT_DIR = "/home/all_search_results_fin"
LEADS_PER_PAGE = 25
PAGES_PER_KEY = 20  # ~20 pages x 3.5s = ~70s per run (fast)

# (hc_min, hc_max, est_leads, seniority_include, seniority_exclude)
HEADCOUNT_RANGES = [
    (1, 10, 4801, ["Founder/Owner"], []),
    (1, 10, 8065, [], ["Founder/Owner"]),
    (11, 20, 5605, [], []),
    (21, 50, 7034, [], []),
    (51, 100, 4745, [], []),
    (101, 200, 4670, [], []),
    (201, 500, 5824, [], []),
    (501, 1000, 3690, [], []),
    (1001, 2000, 4033, [], []),
    (2001, 5000, 3632, [], []),
    (5001, 10000, 2837, [], []),
]


def load_tasks():
    if not os.path.exists(TASK_FILE):
        print(f"No task file. Run 'python3 run_apify.py generate' first.")
        sys.exit(1)
    with open(TASK_FILE) as f:
        return json.load(f)


def save_tasks(tasks):
    with open(TASK_FILE, "w") as f:
        json.dump(tasks, f, indent=2)


def api(method, path, retries=3, **kwargs):
    url = f"{APIFY_BASE}{path}"
    for attempt in range(retries):
        try:
            resp = requests.request(method, url, headers=HEADERS, timeout=60, **kwargs)
            if resp.status_code >= 400:
                print(f"  API error {resp.status_code}: {resp.text[:300]}")
            return resp
        except (requests.ConnectionError, requests.Timeout) as e:
            print(f"  API {method} {path} attempt {attempt+1} failed: {e}")
            if attempt < retries - 1:
                time.sleep(5)
    return None


def setup_actor():
    resp = api("GET", "/acts")
    actor_id = None
    if resp and resp.ok:
        for act in resp.json().get("data", {}).get("items", []):
            if act["name"] == ACTOR_NAME:
                actor_id = act["id"]
                break
    if not actor_id:
        resp = api("POST", "/acts", json={
            "name": ACTOR_NAME,
            "defaultRunOptions": {
                "build": "latest", "memoryMbytes": 1024, "timeoutSecs": 3600,
            },
            "versions": [{
                "versionNumber": "0.1", "buildTag": "latest",
                "sourceType": "SOURCE_FILES", "sourceFiles": [],
            }],
        })
        if not resp or not resp.ok:
            sys.exit(1)
        actor_id = resp.json()["data"]["id"]

    base_dir = os.path.dirname(os.path.abspath(__file__))
    source_files = []
    for name, rel_path in {
        "main.py": "main.py", "requirements.txt": "requirements.txt",
        "Dockerfile": "Dockerfile",
        ".actor/actor.json": os.path.join(".actor", "actor.json"),
    }.items():
        fpath = os.path.join(base_dir, rel_path)
        if os.path.exists(fpath):
            with open(fpath, "r") as f:
                source_files.append({"name": name, "format": "TEXT", "content": f.read()})

    api("PUT", f"/acts/{actor_id}/versions/0.1", json={
        "versionNumber": "0.1", "buildTag": "latest",
        "sourceType": "SOURCE_FILES", "sourceFiles": source_files,
    })

    resp = api("POST", f"/acts/{actor_id}/builds?version=0.1")
    if not resp or not resp.ok:
        sys.exit(1)
    build_id = resp.json()["data"]["id"]
    print(f"  Building {build_id}...")
    for _ in range(60):
        time.sleep(5)
        resp = api("GET", f"/acts/{actor_id}/builds/{build_id}")
        if resp and resp.ok:
            status = resp.json()["data"]["status"]
            if status == "SUCCEEDED":
                print(f"  Build OK")
                return actor_id
            elif status in ("FAILED", "ABORTED"):
                log = api("GET", f"/actor-builds/{build_id}/log")
                if log and log.ok:
                    print(f"  Build {status}:\n{log.text[-500:]}")
                sys.exit(1)
    sys.exit(1)


def run_key_batch(actor_id, key, pages, km):
    """Launch one Apify run for this key with all its pages. Wait for result."""
    key_short = f"...{key[-8:]}"
    email = km._keys[key]["email"]

    resp = api("POST", f"/acts/{actor_id}/runs", json={
        "api_key": key,
        "pages": pages,
        "delay": 3.5,
    })
    if not resp or not resp.ok:
        return email, key, "run_failed", 0, []

    run_id = resp.json()["data"]["id"]
    print(f"  [{email}] Run {run_id} — {len(pages)} pages")

    timeout_ticks = max(len(pages) * 2 // 5 + 60, 120)
    for tick in range(timeout_ticks):
        time.sleep(5)
        try:
            resp = api("GET", f"/acts/{actor_id}/runs/{run_id}")
            if not resp or not resp.ok:
                continue
            data = resp.json()["data"]
            status = data["status"]
        except Exception as e:
            print(f"  [{email}] Poll error: {e}")
            continue

        if status in ("SUCCEEDED", "FAILED", "ABORTED", "TIMED-OUT"):
            dataset_id = data.get("defaultDatasetId")
            items = []
            if dataset_id:
                dr = api("GET", f"/datasets/{dataset_id}/items")
                if dr and dr.ok:
                    items = dr.json()

            summary = None
            page_items = []
            for item in items:
                if item.get("type") == "summary":
                    summary = item
                else:
                    page_items.append(item)

            leads = sum(i.get("lead_count", 0) for i in page_items)
            key_status = summary.get("key_status", "unknown") if summary else "no_summary"
            remaining = summary.get("remaining_credits") if summary else None

            if key_status == "day_limit":
                km.mark_day_limit(key)
            elif key_status == "exhausted":
                km.mark_exhausted(key, remaining or 0)
            elif key_status == "ok":
                km.release(key, remaining_credits=remaining)
            else:
                km.release(key, remaining_credits=remaining)

            print(f"  [{email}] Done: {leads} leads, key={key_status}, credits={remaining}")

            if status != "SUCCEEDED":
                log_resp = api("GET", f"/acts/{actor_id}/runs/{run_id}/log")
                if log_resp and log_resp.ok:
                    print(f"  [{email}] Log:\n{log_resp.text[-400:]}")

            return email, key, key_status, leads, page_items

        elif tick % 24 == 0 and tick > 0:
            print(f"  [{email}] Still running... ({tick * 5}s)")

    return email, key, "timeout", 0, []


# ── Commands ─────────────────────────────────────────────────────────

def range_key(hc_min, hc_max, sen_inc, sen_exc):
    """Unique string key for a headcount+seniority combination."""
    s = f"{hc_min}-{hc_max}"
    if sen_inc:
        s += f"_inc_{'_'.join(sen_inc)}"
    if sen_exc:
        s += f"_exc_{'_'.join(sen_exc)}"
    return s


def get_done_pages():
    """Scan result files to find which pages are already done."""
    done = set()
    if not os.path.exists(RESULT_DIR):
        return done
    for fname in os.listdir(RESULT_DIR):
        if not fname.startswith("key_"):
            continue
        try:
            with open(os.path.join(RESULT_DIR, fname)) as f:
                items = json.load(f)
            for item in items:
                if item.get("status") in ("ok", "empty"):
                    rk = range_key(
                        item.get("headcount_min"),
                        item.get("headcount_max"),
                        item.get("seniority_include", []),
                        item.get("seniority_exclude", []),
                    )
                    done.add((rk, item.get("page")))
        except:
            continue
    return done


def cmd_generate(args):
    km = KeyManager()
    keys = [k for k, v in km._keys.items() if v["status"] == "available"]

    if not keys:
        print("No usable keys!")
        return

    ranges_filter = set(args.ranges) if args.ranges else None

    # Build full page list
    all_pages = []
    for hc_min, hc_max, est_leads, sen_inc, sen_exc in HEADCOUNT_RANGES:
        rk = range_key(hc_min, hc_max, sen_inc, sen_exc)
        if ranges_filter and f"{hc_min}-{hc_max}" not in ranges_filter:
            continue
        total_pages = math.ceil(est_leads / LEADS_PER_PAGE)
        for page in range(1, total_pages + 1):
            all_pages.append({
                "headcount_min": hc_min,
                "headcount_max": hc_max,
                "seniority_include": sen_inc,
                "seniority_exclude": sen_exc,
                "page": page,
                "range_key": rk,
            })

    # If --continue, filter out already-done pages
    if args.cont:
        done_pages = get_done_pages()
        before = len(all_pages)
        all_pages = [p for p in all_pages
                     if (p["range_key"], p["page"]) not in done_pages]
        print(f"Continue mode: {before} total, {before - len(all_pages)} done, "
              f"{len(all_pages)} remaining\n")

    # Distribute pages across keys round-robin, max PAGES_PER_KEY per key
    tasks = []
    for i, key in enumerate(keys):
        key_pages = [all_pages[j] for j in range(i, len(all_pages), len(keys))]
        if not key_pages:
            continue
        key_pages = key_pages[:PAGES_PER_KEY]
        for idx, p in enumerate(key_pages):
            p["task_id"] = len(tasks) * 1000 + idx
        tasks.append({
            "key": key,
            "email": km._keys[key]["email"],
            "pages": key_pages,
            "status": "pending",
            "leads_collected": None,
            "key_status": None,
            "error": None,
        })

    save_tasks(tasks)

    print(f"Generated {len(tasks)} tasks (1 per key) → {TASK_FILE}\n")
    total = 0
    for t in tasks:
        n = len(t["pages"])
        total += n
        print(f"  {t['email']:<35} {n} pages")
    print(f"\n  Total: {total} pages across {len(tasks)} keys")
    per_key = total // len(tasks) if tasks else 0
    print(f"  Each key: ~{per_key} pages x 3.5s = ~{per_key * 35 // 600} min per run")
    print(f"  All keys run in parallel → one batch finishes in ~{per_key * 35 // 600} min")
    leftover = len(all_pages) - total
    if leftover > 0:
        print(f"  NOTE: {leftover} pages not assigned (exceeds key limit, run again with --continue)")


def cmd_keys(args):
    km = KeyManager()
    if args.reset_daily:
        count = km.reset_day_limits()
        print(f"Reset {count} day_limit keys to available")
    km.print_status()


def cmd_run(args):
    tasks = load_tasks()
    km = KeyManager()

    if args.retry:
        for t in tasks:
            if t["status"] in ("failed", "day_limit"):
                t["status"] = "pending"
                t["error"] = None
        save_tasks(tasks)

    pending = [t for t in tasks if t["status"] == "pending"]
    if not pending:
        print("No pending tasks.")
        return

    runnable = []
    for t in pending:
        key = t["key"]
        if key in km._keys:
            ks = km._keys[key]["status"]
            if ks in ("day_limit", "exhausted"):
                print(f"  Skipping {t['email']} — key is {ks}")
                continue
        runnable.append(t)

    if not runnable:
        print("No runnable tasks (all keys blocked).")
        km.print_status()
        return

    print(f"\n{len(runnable)} keys to run\n")
    print("Setting up actor...")
    actor_id = setup_actor()

    os.makedirs(RESULT_DIR, exist_ok=True)
    lock = threading.Lock()
    done_count = [0]

    def worker(task):
        key = task["key"]
        email, key, key_status, leads, page_items = run_key_batch(
            actor_id, key, task["pages"], km
        )

        with lock:
            done_count[0] += 1
            task["leads_collected"] = leads
            task["key_status"] = key_status

            if key_status == "ok" or leads > 0:
                task["status"] = "done" if key_status == "ok" else "partial"
                if page_items:
                    rf = os.path.join(RESULT_DIR, f"key_{key[-8:]}.json")
                    existing = []
                    if os.path.exists(rf):
                        try:
                            with open(rf) as ef:
                                existing = json.load(ef)
                        except:
                            pass
                    existing_keys = set()
                    for e in existing:
                        if "page" in e and "headcount_min" in e:
                            rk = range_key(
                                e.get("headcount_min"), e.get("headcount_max"),
                                e.get("seniority_include", []),
                                e.get("seniority_exclude", []),
                            )
                            existing_keys.add((rk, e["page"]))
                    for item in page_items:
                        rk = range_key(
                            item.get("headcount_min"), item.get("headcount_max"),
                            item.get("seniority_include", []),
                            item.get("seniority_exclude", []),
                        )
                        k = (rk, item.get("page"))
                        if k not in existing_keys:
                            existing.append(item)
                            existing_keys.add(k)
                    with open(rf, "w") as f:
                        json.dump(existing, f)
            elif key_status == "day_limit":
                task["status"] = "day_limit"
                task["error"] = "daily_limit"
            elif key_status == "exhausted":
                task["status"] = "failed"
                task["error"] = "exhausted"
            else:
                task["status"] = "failed"
                task["error"] = key_status

            save_tasks(tasks)
            print(f"  [{done_count[0]}/{len(runnable)}] {email}: "
                  f"{task['status']} — {leads} leads")

    parallel = min(args.parallel, len(runnable))
    print(f"Launching {len(runnable)} runs ({parallel} parallel)...\n")

    with ThreadPoolExecutor(max_workers=parallel) as pool:
        futures = [pool.submit(worker, t) for t in runnable]
        for f in as_completed(futures):
            try:
                f.result()
            except Exception as e:
                import traceback
                print(f"  Worker error: {e}")
                traceback.print_exc()

    save_tasks(tasks)

    total_leads = sum(t.get("leads_collected", 0) or 0 for t in tasks
                      if t["status"] in ("done", "partial"))
    done = sum(1 for t in tasks if t["status"] == "done")
    partial = sum(1 for t in tasks if t["status"] == "partial")
    failed = sum(1 for t in tasks if t["status"] in ("failed", "day_limit"))

    print(f"\n{'='*60}")
    print(f"Done: {done} | Partial: {partial} | Failed: {failed}")
    print(f"Total leads: {total_leads}")
    print(f"{'='*60}")
    km.print_status()


def cmd_check(args):
    tasks = load_tasks()

    # 1. Key-level summary
    print("=== Key Summary ===\n")
    for t in tasks:
        leads = t.get("leads_collected", 0) or 0
        pages = len(t.get("pages", []))
        print(f"  {t['email']:<35} {t['status']:<10} {leads} leads / {pages} pages")

    # 2. Load ALL page-level results from all key_*.json files
    all_items = []
    if os.path.exists(RESULT_DIR):
        for fname in sorted(os.listdir(RESULT_DIR)):
            if not fname.startswith("key_"):
                continue
            try:
                with open(os.path.join(RESULT_DIR, fname)) as f:
                    all_items.extend(json.load(f))
            except:
                continue

    # 3. Page-level analysis per range
    print("\n=== Page Coverage by Range ===\n")
    by_range = {}
    for item in all_items:
        if item.get("type") == "summary" or "headcount_min" not in item:
            continue
        rk = range_key(
            item.get("headcount_min"), item.get("headcount_max"),
            item.get("seniority_include", []), item.get("seniority_exclude", []),
        )
        status = item.get("status", "?")
        page = item.get("page", 0)
        leads = item.get("lead_count", 0)

        by_range.setdefault(rk, {"ok": [], "empty": [], "rate_limited": [],
                                  "error": [], "exception": [], "leads": 0})
        by_range[rk].setdefault(status, []).append(page)
        by_range[rk]["leads"] += leads

    # Expected pages per range
    expected = {}
    for hc_min, hc_max, est, sen_inc, sen_exc in HEADCOUNT_RANGES:
        rk = range_key(hc_min, hc_max, sen_inc, sen_exc)
        expected[rk] = math.ceil(est / LEADS_PER_PAGE)

    print(f"{'Range':<40} {'OK':<6} {'Empty':<6} {'429':<6} {'Err':<6} "
          f"{'Done':<8} {'Expect':<8} {'Leads'}")
    print("-" * 90)
    total_ok = 0
    total_expected = 0
    for rk in sorted(expected.keys()):
        r = by_range.get(rk, {"ok": [], "empty": [], "rate_limited": [],
                               "error": [], "exception": [], "leads": 0})
        ok = len(r.get("ok", []))
        empty = len(r.get("empty", []))
        rl = len(r.get("rate_limited", []))
        err = len(r.get("error", [])) + len(r.get("exception", []))
        done = ok + empty
        exp = expected.get(rk, "?")
        total_ok += done
        if isinstance(exp, int):
            total_expected += exp
        print(f"  {rk:<38} {ok:<6} {empty:<6} {rl:<6} {err:<6} "
              f"{done:<8} {exp:<8} {r['leads']}")

    print(f"\n  Total pages done: {total_ok} / {total_expected}")
    print(f"  Coverage: {total_ok * 100 // total_expected if total_expected else 0}%")

    # 4. Find missing pages per range
    print("\n=== Missing Pages ===\n")
    missing_total = 0
    for rk in sorted(expected.keys()):
        exp = expected[rk]
        done_pages = set()
        if rk in by_range:
            for s in ("ok", "empty"):
                done_pages.update(by_range[rk].get(s, []))
        all_expected = set(range(1, exp + 1))
        missing = sorted(all_expected - done_pages)
        missing_total += len(missing)
        if missing:
            ranges = []
            start = missing[0]
            end = missing[0]
            for p in missing[1:]:
                if p == end + 1:
                    end = p
                else:
                    ranges.append(f"{start}-{end}" if start != end else str(start))
                    start = end = p
            ranges.append(f"{start}-{end}" if start != end else str(start))
            print(f"  {rk:<38} {len(missing)} missing: {', '.join(ranges[:10])}"
                  f"{'...' if len(ranges) > 10 else ''}")
        else:
            print(f"  {rk:<38} COMPLETE")

    print(f"\n  Total missing: {missing_total} pages")

    # 5. Deduplicate and merge
    print("\n=== Merge ===\n")
    all_leads = []
    seen = set()
    dupes = 0

    for item in all_items:
        if item.get("status") not in ("ok", "empty"):
            continue
        for lead in item.get("leads", []):
            person = lead.get("person", {}) if isinstance(lead.get("person"), dict) else {}
            company = lead.get("company", {}) if isinstance(lead.get("company"), dict) else {}
            lid = person.get("linkedin_url", "") or lead.get("linkedin_url", "")
            if lid:
                if lid in seen:
                    dupes += 1
                    continue
                seen.add(lid)
            else:
                name = person.get("full_name", "") or lead.get("full_name", "")
                comp = company.get("name", "") or lead.get("company_name", "")
                fk = f"{name}|{comp}"
                if fk and fk != "|" and fk in seen:
                    dupes += 1
                    continue
                if fk and fk != "|":
                    seen.add(fk)
            all_leads.append(lead)

    total_raw = sum(t.get("leads_collected", 0) or 0 for t in tasks
                    if t["status"] in ("done", "partial"))
    print(f"  Raw: {total_raw} | Unique: {len(all_leads)} | Dupes: {dupes}")

    if all_leads:
        out = os.path.join(RESULT_DIR, "search_all_merged.json")
        with open(out, "w") as f:
            json.dump(all_leads, f)
        print(f"  Saved: {out}")

    if missing_total:
        print(f"\n  {missing_total} pages remaining — run 'generate --continue' then 'run'")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    gen_p = sub.add_parser("generate")
    gen_p.add_argument("--ranges", nargs="*")
    gen_p.add_argument("--continue", dest="cont", action="store_true",
                       help="Only generate tasks for missing pages")

    keys_p = sub.add_parser("keys")
    keys_p.add_argument("--reset-daily", action="store_true")

    run_p = sub.add_parser("run")
    run_p.add_argument("--parallel", type=int, default=15)
    run_p.add_argument("--retry", action="store_true")

    sub.add_parser("check")

    args = parser.parse_args()
    {"generate": cmd_generate, "keys": cmd_keys, "run": cmd_run,
     "check": cmd_check}[args.command](args)
