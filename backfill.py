# File: backfill.py
"""
Frontier Streak Backfill Module
===============================
Fetches full Duolingo user profiles and streaks for outer-edge frontier nodes
that were discovered in friend cards without expanding the social graph further.
"""

import threading
import time
from duolingo_client import DuolingoClient


class StreakBackfillManager:
    """Manages background streak backfill jobs for uninspected frontier users."""

    def __init__(self, backend):
        self.backend = backend

    def start_backfill_streaks(self):
        if self.backend.is_crawling:
            return False, "Please stop the active crawl before running streak backfill."
        uninspected = self.backend.db.get_uninspected_users()
        if not uninspected:
            return False, "Every user in the database already has full profile & streak data!"

        self.backend.is_crawling = True
        self.backend.stop_requested = False
        t = threading.Thread(target=self._run_backfill_loop, args=(uninspected,), daemon=True)
        t.start()
        return True, f"Backfilling streaks for {len(uninspected)} outer-edge users in the background..."

    def _run_backfill_loop(self, uninspected):
        cfg = self.backend.settings
        client = DuolingoClient(
            jwt_token=cfg.get("jwt_token", ""),
            use_simulation=bool(cfg.get("use_simulation", False))
        )
        delay_sec = float(cfg.get("request_delay_sec", 0.2))
        self.backend.sync_gephi_config()
        gephi_plugin_on = self.backend.plugins.is_enabled("gephi")
        total = len(uninspected)
        updated = 0

        try:
            self.backend.log(f"[⚡] Backfilling full profiles & streaks for {total} outer-edge users...")
            for idx, uname in enumerate(uninspected, 1):
                if self.backend.stop_requested:
                    self.backend.log("[⏯] Streak backfill stopped by user.")
                    break
                try:
                    info = client.get_user_info(uname)
                    if info:
                        actual_u = info["username"]
                        uid = info["user_id"]
                        streak = info["streak"]
                        raw = info.get("raw_data", {})
                        self.backend.db.add_user(actual_u, user_id=uid, streak=streak, raw_data=raw)
                        updated += 1
                        if gephi_plugin_on and self.backend.gephi.enabled:
                            ev = self.backend.gephi.build_node_event(
                                username=actual_u,
                                display_name=raw.get("name") or actual_u,
                                user_id=uid,
                                streak=streak,
                                total_xp=raw.get("totalXp", 0),
                                learning_language=raw.get("learningLanguage", "unknown"),
                                role="inspected"
                            )
                            if ev:
                                self.backend.gephi.stream_events_if_enabled([ev])
                        if idx % 5 == 0 or idx == total:
                            self.backend.log(f"  -> [Streak Backfill {idx}/{total}] '{actual_u}' -> Streak: {streak}")
                except Exception as e:
                    self.backend.log(f"  -> [Streak Backfill Warning] '{uname}': {e}")

                if delay_sec > 0:
                    time.sleep(max(0.08, delay_sec * 0.5))

            self.backend.log(f"[✔] Streak Backfill complete! Updated {updated}/{total} profiles.")
        finally:
            self.backend.is_crawling = False