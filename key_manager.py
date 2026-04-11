"""Thread-safe API key manager with persistent state.

Key states:
    available  — ready to be assigned to an actor
    in_use     — currently assigned to a running actor
    day_limit  — hit 50 req/day limit, unusable until next day
    exhausted  — 0 credits remaining, unusable permanently

State is persisted to key_status.json after every change.
"""
import json
import os
import threading
import time

KEY_FILE = "/home/prospeo_api_keys.txt"
STATUS_FILE = "/home/prospeo-search-apify-fin/key_status.json"


class KeyManager:
    def __init__(self):
        self._lock = threading.Lock()
        self._keys = {}
        self._load()

    def _load(self):
        raw_keys = {}
        if os.path.exists(KEY_FILE):
            with open(KEY_FILE) as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    parts = [p.strip() for p in line.split("|")]
                    if len(parts) >= 3 and parts[-1].startswith("pk_"):
                        raw_keys[parts[-1]] = parts[0]

        saved = {}
        if os.path.exists(STATUS_FILE):
            with open(STATUS_FILE) as f:
                saved = json.load(f)

        for key, email in raw_keys.items():
            if key in saved:
                self._keys[key] = saved[key]
                self._keys[key]["email"] = email
                if self._keys[key]["status"] == "in_use":
                    self._keys[key]["status"] = "available"
            else:
                self._keys[key] = {
                    "status": "available",
                    "email": email,
                    "remaining_credits": None,
                    "daily_used": None,
                    "last_checked": None,
                    "error": None,
                }

        self._save()

    def _save(self):
        with open(STATUS_FILE, "w") as f:
            json.dump(self._keys, f, indent=2)

    def take(self, timeout=300):
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                for key, info in self._keys.items():
                    if info["status"] == "available":
                        info["status"] = "in_use"
                        self._save()
                        return key
            time.sleep(1)
        return None

    def release(self, key, new_status="available", remaining_credits=None,
                daily_used=None, error=None):
        with self._lock:
            if key in self._keys:
                self._keys[key]["status"] = new_status
                self._keys[key]["last_checked"] = time.strftime("%Y-%m-%d %H:%M:%S")
                if remaining_credits is not None:
                    self._keys[key]["remaining_credits"] = remaining_credits
                if daily_used is not None:
                    self._keys[key]["daily_used"] = daily_used
                if error is not None:
                    self._keys[key]["error"] = error
                elif new_status == "available":
                    self._keys[key]["error"] = None
                self._save()

    def mark_day_limit(self, key):
        self.release(key, new_status="day_limit", error="50_req_day_limit")

    def mark_exhausted(self, key, remaining=0):
        self.release(key, new_status="exhausted",
                     remaining_credits=remaining, error="no_credits")

    def reset_day_limits(self):
        with self._lock:
            count = 0
            for key, info in self._keys.items():
                if info["status"] == "day_limit":
                    info["status"] = "available"
                    info["error"] = None
                    info["daily_used"] = 0
                    count += 1
            if count:
                self._save()
            return count

    def summary(self):
        counts = {"available": 0, "in_use": 0, "day_limit": 0, "exhausted": 0}
        total_credits = 0
        with self._lock:
            for info in self._keys.values():
                counts[info["status"]] = counts.get(info["status"], 0) + 1
                if info["remaining_credits"] is not None and info["status"] != "exhausted":
                    total_credits += info["remaining_credits"]
        return counts, total_credits

    def print_status(self):
        with self._lock:
            print(f"\n{'Email':<35} {'Status':<12} {'Credits':<10} {'Daily':<8} {'Error'}")
            print("-" * 90)
            for key, info in self._keys.items():
                cred = info.get("remaining_credits")
                cred_str = str(cred) if cred is not None else "?"
                daily = info.get("daily_used")
                daily_str = str(daily) if daily is not None else "?"
                err = info.get("error") or ""
                print(f"  {info['email']:<33} {info['status']:<12} {cred_str:<10} "
                      f"{daily_str:<8} {err}")

        counts, total_credits = self.summary()
        print(f"\nAvailable: {counts['available']} | In use: {counts['in_use']} | "
              f"Day limit: {counts['day_limit']} | Exhausted: {counts['exhausted']}")
        print(f"Total usable credits: {total_credits}")

    @property
    def available_count(self):
        with self._lock:
            return sum(1 for i in self._keys.values() if i["status"] == "available")
