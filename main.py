#!/usr/bin/env python3
"""Prospeo search-person Apify actor.

1 key = 1 run = 1 sticky residential IP.
Processes all assigned pages sequentially with 3.5s delay.
"""
import asyncio
import time
import requests
from apify import Actor

SEARCH_URL = "https://api.prospeo.io/search-person"
ACCOUNT_URL = "https://api.prospeo.io/account-information"

BASE_FILTERS = {
    "person_location_search": {"include": ["United States #US"]},
    "person_department": {"include": ["C-Suite"], "exclude": []},
    "person_contact_details": {"email": ["VERIFIED"], "mobile": [], "operator": "OR"},
    "company_industry": {"include": ["Financial Services"], "exclude": []},
}


async def main():
    async with Actor:
        inp = await Actor.get_input() or {}

        api_key = inp.get("api_key")
        pages = inp.get("pages", [])
        delay = inp.get("delay", 3.5)

        if not api_key or not pages:
            Actor.log.error("Missing api_key or pages")
            await Actor.push_data({"error": "missing_input"})
            return

        key_short = f"...{api_key[-8:]}"
        Actor.log.info(f"Key={key_short}, {len(pages)} pages, delay={delay}s")

        # ── Setup sticky residential proxy (same IP for all requests) ──
        proxy_url = None
        session_id = f"key_{api_key[-8:]}_{int(time.time())}"
        try:
            proxy_config = await Actor.create_proxy_configuration(
                groups=["RESIDENTIAL"],
            )
            raw_url = await proxy_config.new_url()
            proxy_url = raw_url.replace("://auto:", f"://session-{session_id}:")
            if "groups-RESIDENTIAL" in proxy_url and "session-" not in proxy_url.split("groups-RESIDENTIAL")[1][:20]:
                proxy_url = raw_url.replace("groups-RESIDENTIAL", f"groups-RESIDENTIAL,session-{session_id}")
            Actor.log.info(f"Residential proxy (sticky session): {session_id}")
        except Exception as e:
            Actor.log.warning(f"Proxy failed: {e} — using direct connection")

        proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
        headers = {"Content-Type": "application/json", "X-KEY": api_key}

        # ── Pre-flight: check credits ──
        Actor.log.info("Checking credits...")
        try:
            resp = requests.post(ACCOUNT_URL, headers=headers, json={},
                                 proxies=proxies, timeout=15)
            if resp.status_code == 200:
                info = resp.json().get("response", {})
                remaining = info.get("remaining_credits", 0)
                Actor.log.info(f"Credits: {remaining} remaining")
                if remaining <= 0:
                    await Actor.push_data({
                        "type": "summary", "key": key_short,
                        "key_status": "exhausted", "remaining_credits": 0,
                        "pages_done": 0, "total_leads": 0,
                    })
                    return
            elif resp.status_code == 429:
                Actor.log.warning("Pre-flight 429 — waiting 5s and continuing anyway")
                await asyncio.sleep(5)
        except Exception as e:
            Actor.log.warning(f"Pre-flight failed: {e} — continuing anyway")

        # ── Process pages ──
        total_leads = 0
        pages_done = 0
        empty_streak = 0
        rate_limited_count = 0

        for i, p in enumerate(pages):
            page = p["page"]
            hc_min = p["headcount_min"]
            hc_max = p["headcount_max"]
            task_id = p.get("task_id", 0)
            seniority_include = p.get("seniority_include", [])
            seniority_exclude = p.get("seniority_exclude", [])

            if i > 0:
                await asyncio.sleep(delay)

            filters = {
                **BASE_FILTERS,
                "company_headcount_custom": {"min": hc_min, "max": hc_max},
            }

            # Apply seniority filter if specified
            if seniority_include:
                filters["person_seniority"] = {"include": seniority_include, "exclude": []}
            elif seniority_exclude:
                filters["person_seniority"] = {"include": [], "exclude": seniority_exclude}

            try:
                resp = requests.post(
                    SEARCH_URL, headers=headers,
                    json={"page": page, "filters": filters},
                    proxies=proxies, timeout=30,
                )

                if resp.status_code == 429:
                    rate_limited_count += 1
                    Actor.log.warning(
                        f"[{i+1}/{len(pages)}] Page {page} hc{hc_min}-{hc_max}: "
                        f"429 (count={rate_limited_count})"
                    )
                    await Actor.push_data({
                        "task_id": task_id, "page": page,
                        "headcount_min": hc_min, "headcount_max": hc_max,
                        "seniority_include": seniority_include,
                        "seniority_exclude": seniority_exclude,
                        "status": "rate_limited", "key": key_short,
                        "lead_count": 0, "leads": [],
                    })
                    if rate_limited_count >= 3:
                        Actor.log.error("3 consecutive 429s — daily limit, stopping")
                        break
                    await asyncio.sleep(10)
                    continue

                rate_limited_count = 0
                data = resp.json()

                if data.get("error"):
                    msg = str(data.get("message", data.get("error_code", "unknown")))
                    Actor.log.warning(
                        f"[{i+1}/{len(pages)}] Page {page} hc{hc_min}-{hc_max}: {msg}"
                    )
                    if "CREDIT" in msg.upper():
                        await Actor.push_data({
                            "task_id": task_id, "page": page,
                            "headcount_min": hc_min, "headcount_max": hc_max,
                            "seniority_include": seniority_include,
                            "seniority_exclude": seniority_exclude,
                            "status": "exhausted", "key": key_short,
                            "lead_count": 0, "leads": [],
                        })
                        break
                    await Actor.push_data({
                        "task_id": task_id, "page": page,
                        "headcount_min": hc_min, "headcount_max": hc_max,
                        "seniority_include": seniority_include,
                        "seniority_exclude": seniority_exclude,
                        "status": "error", "error": msg, "key": key_short,
                        "lead_count": 0, "leads": [],
                    })
                    continue

                results = (data.get("results", [])
                           or data.get("response", {}).get("results", []))
                count = len(results)
                total_leads += count
                pages_done += 1

                status = "ok" if count > 0 else "empty"
                await Actor.push_data({
                    "task_id": task_id, "page": page,
                    "headcount_min": hc_min, "headcount_max": hc_max,
                    "seniority_include": seniority_include,
                    "seniority_exclude": seniority_exclude,
                    "status": status, "key": key_short,
                    "lead_count": count, "leads": results,
                })

                Actor.log.info(
                    f"[{i+1}/{len(pages)}] Page {page} hc{hc_min}-{hc_max}: "
                    f"{count} leads (total: {total_leads})"
                )

                if count == 0:
                    empty_streak += 1
                else:
                    empty_streak = 0

            except Exception as e:
                Actor.log.warning(
                    f"[{i+1}/{len(pages)}] Page {page} hc{hc_min}-{hc_max}: {e}"
                )
                await Actor.push_data({
                    "task_id": task_id, "page": page,
                    "headcount_min": hc_min, "headcount_max": hc_max,
                    "seniority_include": seniority_include,
                    "seniority_exclude": seniority_exclude,
                    "status": "exception", "error": str(e), "key": key_short,
                    "lead_count": 0, "leads": [],
                })

        # ── Post-flight ──
        post_remaining = None
        try:
            await asyncio.sleep(2)
            resp = requests.post(ACCOUNT_URL, headers=headers, json={},
                                 proxies=proxies, timeout=15)
            if resp.status_code == 200:
                post_remaining = resp.json().get("response", {}).get("remaining_credits")
        except:
            pass

        key_status = "ok"
        if rate_limited_count >= 3:
            key_status = "day_limit"
        elif post_remaining is not None and post_remaining <= 0:
            key_status = "exhausted"

        await Actor.push_data({
            "type": "summary", "key": key_short,
            "key_status": key_status,
            "remaining_credits": post_remaining,
            "pages_done": pages_done,
            "total_leads": total_leads,
            "pages_assigned": len(pages),
        })

        Actor.log.info(
            f"Done! {pages_done}/{len(pages)} pages, {total_leads} leads, "
            f"key_status={key_status}, credits_left={post_remaining}"
        )


if __name__ == "__main__":
    asyncio.run(main())
