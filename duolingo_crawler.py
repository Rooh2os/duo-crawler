"""
Duolingo Profile Follower/Following Crawler & Web Server Entry Point
====================================================================
Coordinates the modular backend components:
  - settings.py            (SettingsManager)
  - database.py            (DatabaseManager & extract_best_streak)
  - gephi.py               (GephiStreamer)
  - duolingo_client.py     (DuolingoClient & normalize_course_entry)
  - discord_integration.py (DiscordManager)
  - index.html             (Single-Page Web UI Frontend)
"""

import csv
import io
import json
import os
import random
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
import networkx as nx

from settings import SettingsManager
from database import DatabaseManager, extract_best_streak
from gephi import GephiStreamer
from duolingo_client import DuolingoClient, normalize_course_entry
from discord_integration import DiscordManager

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HTML_FILE_PATH = os.path.join(BASE_DIR, "index.html")


class CrawlQueue:
    """
    O(1) Depth-Bucketed Hash Queue for Graph Traversal.
    ---------------------------------------------------
    Replaces O(N) linear list scans when enqueueing/promoting thousands of
    followers at Depth 2+ with O(1) dictionary lookups and O(1) per-depth counters.
    """

    def __init__(self, initial_items=None):
        # Maps depth (int) -> insertion-ordered dict of {lower_username: canonical_username}
        self.buckets = {}
        # Maps lower_username -> depth (int) for O(1) membership and depth-promotion checks
        self.user_depth = {}
        if initial_items:
            for uname, depth in initial_items:
                self.enqueue(uname, int(depth))

    def __len__(self):
        return len(self.user_depth)

    def __bool__(self):
        return bool(self.user_depth)

    def enqueue(self, username, candidate_depth, visited_set=None):
        """
        Inserts a user at candidate_depth in O(1) time, or promotes them in O(1) time
        if they are already queued at a deeper depth.
        """
        low = username.lower()
        if visited_set is not None and low in visited_set:
            return

        existing_depth = self.user_depth.get(low)
        if existing_depth is None:
            self.user_depth[low] = candidate_depth
            bucket = self.buckets.get(candidate_depth)
            if bucket is None:
                bucket = {}
                self.buckets[candidate_depth] = bucket
            bucket[low] = username
        elif candidate_depth < existing_depth:
            old_bucket = self.buckets.get(existing_depth)
            canonical_name = username
            if old_bucket and low in old_bucket:
                canonical_name = old_bucket.pop(low)
                if not old_bucket:
                    self.buckets.pop(existing_depth, None)
            self.user_depth[low] = candidate_depth
            new_bucket = self.buckets.get(candidate_depth)
            if new_bucket is None:
                new_bucket = {}
                self.buckets[candidate_depth] = new_bucket
            new_bucket[low] = canonical_name

    def push_front(self, username, depth):
        """Pushes a user back to the front of their depth bucket (e.g., on transient retry)."""
        low = username.lower()
        self.enqueue(username, depth)
        bucket = self.buckets.get(depth)
        if bucket and len(bucket) > 1 and low in bucket:
            val = bucket.pop(low)
            new_bucket = {low: val}
            new_bucket.update(bucket)
            self.buckets[depth] = new_bucket

    def eligible_depths(self, max_depth=None):
        """Returns sorted active depths (optionally filtered by max_depth)."""
        if max_depth is None:
            return sorted(d for d, b in self.buckets.items() if b)
        return sorted(d for d, b in self.buckets.items() if b and d <= max_depth)

    def min_depth(self):
        """Returns the minimum depth currently present in the queue, or 0 if empty."""
        active = [d for d, b in self.buckets.items() if b]
        return min(active) if active else 0

    def max_depth_in_queue(self):
        """Returns the maximum depth currently present in the queue, or 0 if empty."""
        active = [d for d, b in self.buckets.items() if b]
        return max(active) if active else 0

    def count_at_depth(self, depth):
        """O(1) lookup for how many profiles remain queued at a specific depth."""
        b = self.buckets.get(depth)
        return len(b) if b else 0

    def pop_next(self, order_mode="lowest_depth_first", max_depth=None):
        """
        Pops the next (username, depth) according to order_mode in O(1) time.
        Returns None if no eligible items exist within max_depth.
        """
        eligible = self.eligible_depths(max_depth=max_depth)
        if not eligible:
            return None

        if order_mode == "deepest_first":
            target_d = eligible[-1]
            bucket = self.buckets[target_d]
            low, uname = bucket.popitem()  # LIFO within deepest layer
        elif order_mode == "random":
            target_d = random.choice(eligible)
            bucket = self.buckets[target_d]
            low = next(iter(bucket))
            uname = bucket.pop(low)
        else:
            # 'lowest_depth_first' and 'fifo' pop FIFO from the lowest eligible depth
            target_d = eligible[0]
            bucket = self.buckets[target_d]
            low = next(iter(bucket))
            uname = bucket.pop(low)

        if not bucket:
            self.buckets.pop(target_d, None)
        self.user_depth.pop(low, None)
        return uname, target_d

    def to_list(self):
        """Serializes the queue into a flat list of (username, depth) tuples for SQLite checkpoints."""
        out = []
        for d in sorted(self.buckets.keys()):
            for uname in self.buckets[d].values():
                out.append((uname, d))
        return out


class CrawlerWebBackend:
    """
    Thread-safe backend controller managing the Scraper, SQLite Database,
    Persistent Settings, Gephi Streamer, Discord Webhook/Bot, and User Profile Viewer.
    """

    CRAWL_ORDER_LABELS = {
        "lowest_depth_first": "Lowest Depth First (Finish lower depth before moving higher - BFS)",
        "deepest_first": "Deepest First (Follow chains deep before backtracking - DFS)",
        "fifo": "Standard FIFO Queue (First-In, First-Out discovery order)",
        "random": "Random Walk (Pick random profiles from queue)"
    }

    def __init__(self, data_dir="."):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)

        settings_path = os.path.join(self.data_dir, "duolingo_crawler_settings.json")
        self.settings_mgr = SettingsManager(filepath=settings_path)
        cfg = self.settings_mgr.settings

        db_path = self._resolve_db_path(cfg.get("db_filename", "duolingo_network.db"))
        self.db = DatabaseManager(db_name=db_path)

        self.is_crawling = False
        self.start_user_highlight = cfg.get("start_username", "DuoOwl")
        self.crawled_this_run = 0
        self.cached_skipped_this_run = 0
        self.current_depth = 0
        self.queue_size = 0
        self.queue_current_depth = 0
        self.crawl_start_ts = None
        self.last_inspected_user = ""

        self.cached_db_users = 0
        self.cached_db_edges = 0
        self.cached_ckpt_summary = {
            "exists": False,
            "start_username": "",
            "visited_count": 0,
            "queue_count": 0
        }

        self._log_lock = threading.Lock()
        self.logs = []

        self.gephi = GephiStreamer(
            host=cfg.get("gephi_host", "192.168.1.100"),
            port=cfg.get("gephi_port", 8080),
            workspace=cfg.get("gephi_workspace", "workspace1"),
            enabled=cfg.get("gephi_streaming_enabled", False)
        )

        self.discord = DiscordManager(
            backend=self,
            webhook_enabled=cfg.get("discord_webhook_enabled", False),
            webhook_url=cfg.get("discord_webhook_url", ""),
            log_level=cfg.get("discord_log_level", "milestones"),
            periodic_enabled=cfg.get("discord_periodic_enabled", True),
            periodic_interval_sec=cfg.get("discord_periodic_interval_sec", 120),
            periodic_profiles=cfg.get("discord_periodic_profiles", 25),
            commands_enabled=cfg.get("discord_commands_enabled", False),
            bot_token=cfg.get("discord_bot_token", ""),
            channel_id=cfg.get("discord_channel_id", ""),
            command_prefix=cfg.get("discord_command_prefix", "!duo")
        )

        if self.settings_mgr.last_migration_note:
            self.log(f"[⚙️] {self.settings_mgr.last_migration_note}")

        # Warm up large SQLite caches & saved checkpoints in a background thread so
        # the HTTP server binds port 8000 immediately (< 0.1s) on container startup.
        threading.Thread(target=self._startup_db_warmup, daemon=True).start()

    def _startup_db_warmup(self):
        """Runs initial SQLite cache warmup and checkpoint loading without blocking the Web UI."""
        try:
            self.db.warmup_caches(log_fn=self.log)
            self.cached_db_users, self.cached_db_edges = self.db.get_counts()
            self._refresh_cached_checkpoint_from_db()
            if self.cached_ckpt_summary["exists"]:
                self.log(
                    f"[⏯] Resumable crawl checkpoint ready for '{self.cached_ckpt_summary['start_username']}' "
                    f"({self.cached_ckpt_summary['visited_count']:,} visited, "
                    f"{self.cached_ckpt_summary['queue_count']:,} waiting in queue, "
                    f"{self.queue_current_depth:,} at Depth {self.current_depth})."
                )
        except Exception as e:
            self.log(f"[!] Database warmup warning: {e}")

    def _recalc_queue_stats(self, crawl_q, active_depth=None):
        """O(1) update of total queue_size and the number of queued profiles at the current depth."""
        if isinstance(crawl_q, CrawlQueue):
            self.queue_size = len(crawl_q)
            if not crawl_q:
                self.queue_current_depth = 0
                if active_depth is not None:
                    self.current_depth = active_depth
                return

            if active_depth is None:
                order_mode = self.settings_mgr.settings.get("crawl_order_mode", "lowest_depth_first")
                if order_mode == "deepest_first":
                    active_depth = crawl_q.max_depth_in_queue()
                else:
                    active_depth = crawl_q.min_depth()

            self.current_depth = active_depth
            self.queue_current_depth = crawl_q.count_at_depth(active_depth)
        else:
            self.queue_size = len(crawl_q)
            if not crawl_q:
                self.queue_current_depth = 0
                if active_depth is not None:
                    self.current_depth = active_depth
                return
            if active_depth is None:
                active_depth = min(d for _, d in crawl_q)
            self.current_depth = active_depth
            self.queue_current_depth = sum(1 for _, d in crawl_q if d == active_depth)

    def _refresh_cached_checkpoint_from_db(self):
        ckpt = self.db.load_crawl_checkpoint()
        if ckpt and ckpt.get("queue"):
            cq = CrawlQueue(ckpt["queue"])
            self._recalc_queue_stats(cq)
            self.cached_ckpt_summary = {
                "exists": True,
                "start_username": ckpt["start_username"],
                "visited_count": len(ckpt["visited"]),
                "queue_count": len(cq)
            }
        else:
            self._recalc_queue_stats(CrawlQueue(), active_depth=0)
            self.cached_ckpt_summary = {
                "exists": False,
                "start_username": "",
                "visited_count": 0,
                "queue_count": 0
            }

    def _resolve_db_path(self, filename):
        """Places relative SQLite database files inside DUO_DATA_DIR for Docker volume persistence."""
        clean_name = (filename or "duolingo_network.db").strip()
        if os.path.isabs(clean_name):
            return clean_name
        return os.path.join(self.data_dir, clean_name)

    def log(self, message):
        """Appends a timestamped line to the thread-safe log buffer and forwards to Discord if enabled."""
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] {message}"
        with self._log_lock:
            self.logs.append(line)
            if len(self.logs) > 5000:
                self.logs = self.logs[-4000:]
        print(line, flush=True)
        if hasattr(self, "discord") and self.discord is not None:
            self.discord.enqueue_log(line, raw_message=message)

    def clear_logs(self):
        with self._log_lock:
            self.logs.clear()

    def get_status_payload(self, since_cursor=0):
        """Returns live telemetry, logs since cursor, and checkpoint metadata from RAM."""
        with self._log_lock:
            if since_cursor < 0 or since_cursor > len(self.logs):
                since_cursor = 0
            new_logs = self.logs[since_cursor:]
            next_cursor = len(self.logs)

        return {
            "is_crawling": self.is_crawling,
            "stats": {
                "crawled_this_run": self.crawled_this_run,
                "current_depth": self.current_depth,
                "queue_current_depth": self.queue_current_depth,
                "queue_size": self.queue_size,
                "db_users": self.cached_db_users,
                "db_edges": self.cached_db_edges
            },
            "checkpoint": self.cached_ckpt_summary,
            "logs": new_logs,
            "next_cursor": next_cursor,
            "settings": self.settings_mgr.settings
        }

    def update_settings(self, new_cfg):
        """Updates persistent settings, reconfigures Gephi & Discord, and switches DB if changed."""
        old_db_file = self.settings_mgr.settings.get("db_filename", "duolingo_network.db")
        self.settings_mgr.save(new_cfg)
        cfg = self.settings_mgr.settings

        self.gephi.configure(
            host=cfg.get("gephi_host", "192.168.1.100"),
            port=cfg.get("gephi_port", 8080),
            workspace=cfg.get("gephi_workspace", "workspace1"),
            enabled=cfg.get("gephi_streaming_enabled", False)
        )

        self.discord.configure(
            webhook_enabled=cfg.get("discord_webhook_enabled", False),
            webhook_url=cfg.get("discord_webhook_url", ""),
            log_level=cfg.get("discord_log_level", "milestones"),
            periodic_enabled=cfg.get("discord_periodic_enabled", True),
            periodic_interval_sec=cfg.get("discord_periodic_interval_sec", 120),
            periodic_profiles=cfg.get("discord_periodic_profiles", 25),
            commands_enabled=cfg.get("discord_commands_enabled", False),
            bot_token=cfg.get("discord_bot_token", ""),
            channel_id=cfg.get("discord_channel_id", ""),
            command_prefix=cfg.get("discord_command_prefix", "!duo")
        )

        new_db_file = cfg.get("db_filename", "duolingo_network.db")
        if new_db_file != old_db_file and not self.is_crawling:
            self.db.close()
            self.db = DatabaseManager(db_name=self._resolve_db_path(new_db_file))
            self.db.warmup_caches(log_fn=self.log)
            self.cached_db_users, self.cached_db_edges = self.db.get_counts()
            self._refresh_cached_checkpoint_from_db()
            self.log(f"[🗄️] Switched active SQLite database to '{new_db_file}'.")

        return cfg

    def start_crawl(self):
        if self.is_crawling:
            return False, "A crawl is already running."
        if not self.db.cache_ready:
            return False, "Database cache is still warming up — please wait a few seconds."
        cfg = self.settings_mgr.settings
        start_user = (cfg.get("start_username") or "").strip()
        if not start_user:
            return False, "Please enter a starting Duolingo username."

        self.is_crawling = True
        self.start_user_highlight = start_user
        threading.Thread(target=self._crawl_worker, args=(None,), daemon=True).start()
        return True, f"Started crawl from '{start_user}'."

    def resume_crawl(self):
        if self.is_crawling:
            return False, "A crawl is already running."
        if not self.db.cache_ready:
            return False, "Database cache is still warming up — please wait a few seconds."
        ckpt = self.db.load_crawl_checkpoint()
        if not ckpt or not ckpt.get("queue"):
            return False, "No saved crawl queue found to resume."

        self.is_crawling = True
        self.start_user_highlight = ckpt.get("start_username") or "DuoOwl"
        threading.Thread(target=self._crawl_worker, args=(ckpt,), daemon=True).start()
        return True, f"Resumed crawl for '{self.start_user_highlight}'."

    def stop_crawl(self):
        if self.is_crawling:
            self.is_crawling = False
            self.log("[!] Stopping crawl and saving checkpoint...")
            return True, "Stopping crawl..."
        return False, "No active crawl to stop."

    def _update_checkpoint_cache(self, start_username, crawl_q, visited, active_depth=None):
        self._recalc_queue_stats(crawl_q, active_depth=active_depth)
        self.cached_ckpt_summary = {
            "exists": bool(crawl_q),
            "start_username": start_username if crawl_q else "",
            "visited_count": len(visited),
            "queue_count": len(crawl_q)
        }

    def _get_elapsed_and_rate_str(self):
        """Calculates elapsed crawl duration and profiles/minute rate for status embeds."""
        if not self.crawl_start_ts:
            return "0s", "0.0 / min"
        elapsed = max(1.0, time.time() - self.crawl_start_ts)
        mins, secs = divmod(int(elapsed), 60)
        hrs, mins = divmod(mins, 60)
        if hrs > 0:
            elapsed_str = f"{hrs}h {mins}m {secs}s"
        elif mins > 0:
            elapsed_str = f"{mins}m {secs}s"
        else:
            elapsed_str = f"{secs}s"
        rate = (self.crawled_this_run / elapsed) * 60.0
        return elapsed_str, f"{rate:.1f} profiles/min"

    def queue_periodic_discord_update(self, trigger_reason="Periodic Timer"):
        """Queues a formatted Periodic Crawl Progress Embed to Discord."""
        if not self.discord.webhook_enabled or self.discord.log_level == "off":
            return

        cfg = self.settings_mgr.settings
        infinite_crawl = bool(cfg.get("infinite_crawl", False))
        use_depth = bool(cfg.get("use_depth_limit", True))
        max_depth = int(cfg.get("max_depth", 2))
        use_profiles = bool(cfg.get("use_profiles_limit", True))
        max_users = int(cfg.get("max_profiles", 15))

        depth_limit_active = (not infinite_crawl) and use_depth
        profiles_limit_active = (not infinite_crawl) and use_profiles

        depth_target = f"{self.current_depth} / {max_depth}" if depth_limit_active else f"{self.current_depth} (∞)"
        prof_target = f"{self.crawled_this_run:,} / {max_users:,}" if profiles_limit_active else f"{self.crawled_this_run:,} (∞)"
        elapsed_str, rate_str = self._get_elapsed_and_rate_str()

        prog_bar_line = ""
        if profiles_limit_active and max_users > 0:
            pct = min(100, int((self.crawled_this_run / max_users) * 100))
            filled = min(10, int(pct / 10))
            bar = "🟩" * filled + "⬜" * (10 - filled)
            prog_bar_line = f"\n**Progress:** {bar} **{pct}%** (`{self.crawled_this_run}/{max_users}`)"

        latest_str = f"`@{self.last_inspected_user}`" if self.last_inspected_user else "`Starting...`"

        self.discord.enqueue_embed(
            title="⏱️ Periodic Crawl Progress Update",
            description=(
                f"Active crawl from **`@{self.start_user_highlight}`** is running smoothly.{prog_bar_line}"
            ),
            color=0x1CB0F6,
            fields=[
                {"name": "🔍 Crawled This Run", "value": f"**{prof_target}**", "inline": True},
                {"name": "🧭 Current Depth", "value": f"**{depth_target}**", "inline": True},
                {"name": "🎯 Current Depth Queue", "value": f"**{self.queue_current_depth:,}** left at Depth {self.current_depth}", "inline": True},
                {"name": "📋 Total Queue Waiting", "value": f"**{self.queue_size:,}** profiles", "inline": True},
                {"name": "⚡ Crawl Speed", "value": f"`{rate_str}`", "inline": True},
                {"name": "⏳ Elapsed Time", "value": f"`{elapsed_str}`", "inline": True},
                {"name": "⏭️ Cached Skipped", "value": f"**{self.cached_skipped_this_run:,}** accounts", "inline": True},
                {"name": "👤 Latest Inspected", "value": latest_str, "inline": True},
                {"name": "🔔 Trigger", "value": f"`{trigger_reason}`", "inline": True},
                {
                    "name": "🗄️ Total Database Network",
                    "value": f"**{self.cached_db_users:,}** Users • **{self.cached_db_edges:,}** Follow Arrows",
                    "inline": False
                }
            ]
        )

    def _save_checkpoint_to_db(self, start_username, crawl_q, visited):
        """Persists the O(1) CrawlQueue and visited set to SQLite."""
        q_list = crawl_q.to_list()
        self.db.save_crawl_checkpoint(start_username, q_list, visited)

    def _crawl_worker(self, resume_checkpoint=None):
        """
        High-throughput background crawler using an O(1) CrawlQueue and a persistent
        sliding-window ThreadPoolExecutor (no head-of-line batch stalls).
        """
        try:
            cfg = self.settings_mgr.settings
            start_username = (
                resume_checkpoint.get("start_username")
                if resume_checkpoint
                else cfg.get("start_username", "DuoOwl")
            ).strip()
            mode = cfg.get("crawl_direction", "both")
            infinite_crawl = bool(cfg.get("infinite_crawl", False))
            use_depth = bool(cfg.get("use_depth_limit", True))
            max_depth = int(cfg.get("max_depth", 2))
            use_profiles = bool(cfg.get("use_profiles_limit", True))
            max_users = int(cfg.get("max_profiles", 15))
            skip_scanned = bool(cfg.get("skip_scanned_profiles", True))
            crawl_workers = max(1, min(16, int(cfg.get("crawl_workers", 4) or 4)))
            use_sim = bool(cfg.get("use_simulation", False))
            jwt_token = (cfg.get("jwt_token") or "").strip()

            client = DuolingoClient(
                jwt_token=jwt_token,
                use_simulation=use_sim,
                pool_maxsize=64
            )
            depth_limit_active = (not infinite_crawl) and use_depth
            profiles_limit_active = (not infinite_crawl) and use_profiles

            if resume_checkpoint:
                crawl_q = CrawlQueue(resume_checkpoint["queue"])
                visited = set(resume_checkpoint["visited"])
                crawled_count = 0
                action_title = (
                    f"Resuming crawl originally started from: {start_username} "
                    f"({len(visited)} already visited in checkpoint)"
                )
            else:
                self.db.clear_crawl_checkpoint()
                crawl_q = CrawlQueue([(start_username, 0)])
                visited = set()
                crawled_count = 0
                action_title = f"Starting new crawl from: {start_username}"

            self.crawl_start_ts = time.time()
            self.crawled_this_run = 0
            self.cached_skipped_this_run = 0
            self.last_inspected_user = ""
            self._update_checkpoint_cache(start_username, crawl_q, visited)
            self.discord.reset_periodic_timer()

            depth_label = str(max_depth) if depth_limit_active else "∞ (Off)"
            users_label = str(max_users) if profiles_limit_active else "∞ (Off)"
            order_key = cfg.get("crawl_order_mode", "lowest_depth_first")
            order_label = self.CRAWL_ORDER_LABELS.get(order_key, order_key)

            self.log("=" * 56)
            self.log(action_title)
            self.log(
                f"Direction: {mode.upper()} | Max Depth: {depth_label} | "
                f"Max New Profiles: {users_label} | Threads: {crawl_workers} | "
                f"Skip Scanned: {'ON' if skip_scanned else 'OFF'}"
            )
            self.log(f"Order Mode: {order_label}")
            if self.gephi.enabled:
                self.log(f"Live Gephi Stream: ON (http://{self.gephi.host}:{self.gephi.port}/{self.gephi.workspace})")
            else:
                self.log("Live Gephi Stream: OFF (Sync on-demand via .GEXF, Pull Stream, or Push when ready)")
            self.log("=" * 56)

            if self.discord.webhook_enabled and self.discord.log_level not in ("off", "errors"):
                start_embed_title = "⏯️ Duolingo Crawl Resumed" if resume_checkpoint else "🚀 Duolingo Crawl Started"
                start_embed_desc = (
                    f"Resuming saved queue for **`@{start_username}`** with **{len(crawl_q):,}** queued profiles "
                    f"(**{self.queue_current_depth:,}** at Depth {self.current_depth})."
                    if resume_checkpoint else
                    f"Starting new network crawl from **`@{start_username}`**."
                )
                self.discord.enqueue_embed(
                    title=start_embed_title,
                    description=start_embed_desc,
                    color=0x1CB0F6 if resume_checkpoint else 0x58CC02,
                    fields=[
                        {"name": "🎯 Start Profile", "value": f"`@{start_username}`", "inline": True},
                        {"name": "🧭 Direction", "value": f"`{mode.upper()}`", "inline": True},
                        {"name": "⚡ Threads", "value": f"**{crawl_workers}** workers", "inline": True},
                        {"name": "📏 Max Depth Limit", "value": f"**{depth_label}**", "inline": True},
                        {"name": "👥 Max New Profiles", "value": f"**{users_label}**", "inline": True},
                        {"name": "⏭️ Skip Scanned", "value": f"`{'ON' if skip_scanned else 'OFF'}`", "inline": True}
                    ]
                )

            def _fetch_one(item):
                u_name, u_depth, u_key = item
                info_res, fwers_res, fwing_res = client.fetch_profile_and_connections(
                    u_name, mode=mode, log_fn=self.log
                )
                return u_name, u_depth, u_key, info_res, fwers_res, fwing_res

            last_inspected_depth = None
            last_disk_ckpt_ts = time.time()
            in_flight = {}  # future -> (current_user, depth, user_key)
            active_in_flight_depth = None
            reached_depth_limit = False

            # Persistent 16-worker pool so threads are reused across the entire crawl
            with ThreadPoolExecutor(max_workers=16) as pool:
                while (crawl_q or in_flight) and self.is_crawling:
                    live_cfg = self.settings_mgr.settings
                    current_order_mode = live_cfg.get("crawl_order_mode", "lowest_depth_first")
                    skip_scanned = bool(live_cfg.get("skip_scanned_profiles", True))
                    crawl_workers = max(1, min(16, int(live_cfg.get("crawl_workers", 4) or 4)))
                    effective_max_depth = max_depth if depth_limit_active else None

                    # Fill available worker slots in our sliding window
                    while len(in_flight) < crawl_workers and crawl_q and self.is_crawling:
                        if profiles_limit_active and (crawled_count + len(in_flight)) >= max_users:
                            break

                        # In BFS mode, if workers are currently finishing the last few profiles of a depth layer,
                        # let those in-flight futures finish before popping from the next depth layer.
                        if (
                            current_order_mode == "lowest_depth_first"
                            and in_flight
                            and active_in_flight_depth is not None
                            and crawl_q.count_at_depth(active_in_flight_depth) == 0
                        ):
                            break

                        popped = crawl_q.pop_next(order_mode=current_order_mode, max_depth=effective_max_depth)
                        if popped is None:
                            if not in_flight:
                                reached_depth_limit = True
                            break

                        current_user, depth = popped
                        user_key = current_user.lower()
                        if user_key in visited:
                            self._recalc_queue_stats(crawl_q, active_depth=depth)
                            continue

                        if (
                            current_order_mode == "lowest_depth_first"
                            and last_inspected_depth is not None
                            and depth > last_inspected_depth
                        ):
                            if in_flight:
                                crawl_q.push_front(current_user, depth)
                                break

                            new_depth_q_count = crawl_q.count_at_depth(depth) + 1
                            self._save_checkpoint_to_db(start_username, crawl_q, visited)
                            last_disk_ckpt_ts = time.time()
                            self.log(
                                f"[✔] Completed all queued profiles at Depth {last_inspected_depth}! "
                                f"Advancing to Depth {depth} ({new_depth_q_count} profiles queued at Depth {depth})..."
                            )
                            if self.discord.webhook_enabled and self.discord.log_level not in ("off", "errors"):
                                elapsed_str, rate_str = self._get_elapsed_and_rate_str()
                                self.discord.enqueue_embed(
                                    title=f"🎯 Depth {last_inspected_depth} Completed! → Advancing to Depth {depth}",
                                    description=(
                                        f"Finished inspecting all queued profiles at **Depth {last_inspected_depth}**.\n"
                                        f"Now expanding outward to **Depth {depth}** (**{new_depth_q_count:,}** profiles in Depth {depth} queue)."
                                    ),
                                    color=0x58CC02,
                                    fields=[
                                        {"name": "🔍 Crawled This Run", "value": f"**{self.crawled_this_run:,}**", "inline": True},
                                        {"name": f"🎯 Depth {depth} Queue", "value": f"**{new_depth_q_count:,}**", "inline": True},
                                        {"name": "📋 Total Queue", "value": f"**{len(crawl_q) + 1:,}**", "inline": True},
                                        {"name": "⚡ Crawl Speed", "value": f"`{rate_str}` (`{elapsed_str}`)", "inline": True},
                                        {
                                            "name": "🗄️ Total Database Network",
                                            "value": f"**{self.cached_db_users:,}** Users • **{self.cached_db_edges:,}** Follow Arrows",
                                            "inline": False
                                        }
                                    ]
                                )

                        last_inspected_depth = depth
                        active_in_flight_depth = depth
                        visited.add(user_key)
                        self._recalc_queue_stats(crawl_q, active_depth=depth)

                        # Fast Path: Pass over already-scanned accounts using cached SQLite edges
                        if skip_scanned:
                            cached = self.db.get_cached_scanned_user(current_user)
                            if cached:
                                c_followers = cached["followers"] if mode in ("followers", "both") else []
                                c_following = cached["following"] if mode in ("following", "both") else []
                                for f_name in c_followers:
                                    crawl_q.enqueue(f_name, depth + 1, visited_set=visited)
                                for f_name in c_following:
                                    crawl_q.enqueue(f_name, depth + 1, visited_set=visited)

                                self.cached_skipped_this_run += 1
                                self._update_checkpoint_cache(start_username, crawl_q, visited, active_depth=depth)
                                self.log(
                                    f"[⏭️ Cached] Passed over '{cached['username']}' (Depth {depth}) — "
                                    f"loaded {len(c_followers)} followers & {len(c_following)} following from DB."
                                )
                                continue

                        slot_num = crawled_count + len(in_flight) + 1
                        count_progress = f"{slot_num}/{max_users}" if profiles_limit_active else f"{slot_num}/∞"
                        self.log(
                            f"[{count_progress}] Inspecting '{current_user}' "
                            f"(Depth {depth} | {self.queue_current_depth} left in Depth {depth})..."
                        )
                        item = (current_user, depth, user_key)
                        fut = pool.submit(_fetch_one, item)
                        in_flight[fut] = item

                    if reached_depth_limit and not in_flight:
                        min_remaining_depth = crawl_q.min_depth()
                        self.log(
                            f"[i] Reached Max Depth limit ({max_depth}). "
                            f"{len(crawl_q)} frontier profiles at Depth {min_remaining_depth}+ are saved in queue — "
                            f"increase Max Depth and click 'Resume Crawl' anytime to expand!"
                        )
                        break

                    if profiles_limit_active and crawled_count >= max_users and not in_flight:
                        self.log(f"[i] Reached Max Profiles limit ({max_users}). Saving remaining queue for resume.")
                        break

                    if not in_flight:
                        continue

                    # Wait for the FIRST completed worker (sliding window — zero straggler idle time!)
                    done, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                    for fut in done:
                        orig_user, orig_depth, orig_key = in_flight.pop(fut)
                        try:
                            _, depth, user_key, info, followers, following = fut.result()
                        except Exception as e:
                            self.log(f"  -> Error looking up '{orig_user}': {e}")
                            visited.discard(orig_key)
                            crawl_q.push_front(orig_user, orig_depth)
                            self._update_checkpoint_cache(start_username, crawl_q, visited, active_depth=orig_depth)
                            continue

                        if not info:
                            self.log(f"  -> Profile '{orig_user}' not found. Skipping.")
                            self._update_checkpoint_cache(start_username, crawl_q, visited, active_depth=depth)
                            continue

                        crawled_count += 1
                        self.crawled_this_run = crawled_count

                        actual_username = info["username"]
                        user_id = info["user_id"]
                        streak = info["streak"]
                        raw_data = info.get("raw_data", {})
                        self.last_inspected_user = actual_username

                        if not followers and not following and not client.use_simulation:
                            if not client.has_jwt:
                                self.log("  -> [!] No JWT token provided. Add your JWT token in Settings for live friend lists.")
                            else:
                                self.log(f"  -> 0 visible connections for '{actual_username}'.")

                        active_followers = followers if mode in ("followers", "both") else []
                        active_following = following if mode in ("following", "both") else []

                        if mode in ("followers", "both"):
                            self.log(f"  -> [{actual_username}] Found {len(active_followers)} followers (Streak: {streak}).")
                            for f_item in active_followers:
                                crawl_q.enqueue(f_item["username"], depth + 1, visited_set=visited)

                        if mode in ("following", "both"):
                            self.log(f"  -> [{actual_username}] Found {len(active_following)} following (Streak: {streak}).")
                            for f_item in active_following:
                                crawl_q.enqueue(f_item["username"], depth + 1, visited_set=visited)

                        self.db.save_crawl_step_batch(
                            center_user=actual_username,
                            center_id=user_id,
                            center_streak=streak,
                            center_raw=raw_data,
                            followers_list=active_followers,
                            following_list=active_following
                        )

                        # Instant O(1) RAM counter read (zero SQLite COUNT(*) scan!)
                        self.cached_db_users, self.cached_db_edges = self.db.get_counts()
                        self._update_checkpoint_cache(start_username, crawl_q, visited, active_depth=depth)

                        # Check if Periodic Profile-Count Trigger is reached
                        if (
                            self.discord.webhook_enabled
                            and self.discord.periodic_enabled
                            and self.discord.periodic_profiles > 0
                            and crawled_count % self.discord.periodic_profiles == 0
                        ):
                            self.discord.reset_periodic_timer()
                            self.queue_periodic_discord_update(
                                trigger_reason=f"Every {self.discord.periodic_profiles} Profiles"
                            )

                        if self.gephi.enabled:
                            gephi_events = []
                            node_role = "start" if actual_username.lower() == start_username.lower() else "inspected"
                            center_ev = self.gephi.build_node_event(
                                username=actual_username,
                                display_name=raw_data.get("name") or actual_username,
                                user_id=user_id,
                                streak=streak,
                                total_xp=raw_data.get("totalXp", 0),
                                learning_language=raw_data.get("learningLanguage", "unknown"),
                                role=node_role
                            )
                            if center_ev:
                                gephi_events.append(center_ev)

                            for f_item in active_followers:
                                f_name = f_item["username"]
                                f_raw = f_item.get("raw_data") or {}
                                f_ev = self.gephi.build_node_event(
                                    username=f_name,
                                    display_name=f_raw.get("name") or f_raw.get("displayName") or f_name,
                                    user_id=f_item.get("user_id", ""),
                                    streak=extract_best_streak(f_raw, 0),
                                    total_xp=f_raw.get("totalXp", 0),
                                    learning_language=f_raw.get("learningLanguage", "unknown"),
                                    role="discovered"
                                )
                                if f_ev:
                                    gephi_events.append(f_ev)
                                gephi_events.extend(self.gephi.build_edge_events(f_name, actual_username))

                            for f_item in active_following:
                                f_name = f_item["username"]
                                f_raw = f_item.get("raw_data") or {}
                                f_ev = self.gephi.build_node_event(
                                    username=f_name,
                                    display_name=f_raw.get("name") or f_raw.get("displayName") or f_name,
                                    user_id=f_item.get("user_id", ""),
                                    streak=extract_best_streak(f_raw, 0),
                                    total_xp=f_raw.get("totalXp", 0),
                                    learning_language=f_raw.get("learningLanguage", "unknown"),
                                    role="discovered"
                                )
                                if f_ev:
                                    gephi_events.append(f_ev)
                                gephi_events.extend(self.gephi.build_edge_events(actual_username, f_name))

                            self.gephi.stream_events_if_enabled(gephi_events, log_fn=self.log)

                    # Save disk checkpoint every 30s during active crawling (always saved immediately on stop/pause)
                    now_ts = time.time()
                    if (now_ts - last_disk_ckpt_ts) >= 30.0:
                        self._save_checkpoint_to_db(start_username, crawl_q, visited)
                        last_disk_ckpt_ts = time.time()

                    delay_sec = max(0.0, float(self.settings_mgr.settings.get("request_delay_sec", 0.2)))
                    if delay_sec > 0:
                        time.sleep(delay_sec / max(1, crawl_workers))

                # If user clicked Stop while futures were still in flight, push any uncompleted ones back to queue
                for fut, (u_name, u_depth, u_key) in list(in_flight.items()):
                    if not fut.done():
                        fut.cancel()
                        visited.discard(u_key)
                        crawl_q.push_front(u_name, u_depth)

            elapsed_str, rate_str = self._get_elapsed_and_rate_str()
            if crawl_q:
                self._save_checkpoint_to_db(start_username, crawl_q, visited)
                self._update_checkpoint_cache(start_username, crawl_q, visited)
                self.log(
                    f"[⏯] Crawl paused/stopped with {len(crawl_q)} profiles remaining in queue "
                    f"({self.queue_current_depth} at Depth {self.current_depth}). "
                    f"Click 'Resume Crawl' anytime to continue!"
                )
                if self.discord.webhook_enabled and self.discord.log_level != "off":
                    self.discord.enqueue_embed(
                        title="⏯️ Duolingo Crawl Paused / Checkpoint Saved",
                        description=(
                            f"Paused at **Depth {self.current_depth}** with **{len(crawl_q):,}** profiles saved in the SQLite queue "
                            f"(**{self.queue_current_depth:,}** at Depth {self.current_depth}).\n"
                            f"Type `{self.discord.command_prefix} resume` (or increase `{self.discord.command_prefix} depth <N>`) to continue."
                        ),
                        color=0xFF9600,
                        fields=[
                            {"name": "🔍 Crawled This Run", "value": f"**{self.crawled_this_run:,}**", "inline": True},
                            {"name": f"🎯 Depth {self.current_depth} Queue", "value": f"**{self.queue_current_depth:,}**", "inline": True},
                            {"name": "📋 Total Queue", "value": f"**{len(crawl_q):,}**", "inline": True},
                            {"name": "⏭️ Cached Skipped", "value": f"**{self.cached_skipped_this_run:,}**", "inline": True},
                            {"name": "⚡ Crawl Speed", "value": f"`{rate_str}`", "inline": True},
                            {"name": "⏳ Duration", "value": f"`{elapsed_str}`", "inline": True},
                            {
                                "name": "🗄️ Total Database Network",
                                "value": f"**{self.cached_db_users:,}** Users • **{self.cached_db_edges:,}** Follow Arrows",
                                "inline": False
                            }
                        ]
                    )
            else:
                self.db.clear_crawl_checkpoint()
                self._update_checkpoint_cache(start_username, CrawlQueue(), visited)
                self.log("[✔] Crawl finished! All queued profiles have been inspected.")
                if self.discord.webhook_enabled and self.discord.log_level != "off":
                    self.discord.enqueue_embed(
                        title="✅ Duolingo Crawl Finished!",
                        description=f"Completed crawling the entire queued network from **`@{start_username}`**.",
                        color=0x58CC02,
                        fields=[
                            {"name": "🔍 Crawled This Run", "value": f"**{self.crawled_this_run:,}**", "inline": True},
                            {"name": "🧭 Final Depth", "value": f"**{self.current_depth}**", "inline": True},
                            {"name": "⏭️ Cached Skipped", "value": f"**{self.cached_skipped_this_run:,}**", "inline": True},
                            {"name": "⚡ Average Speed", "value": f"`{rate_str}`", "inline": True},
                            {"name": "⏳ Total Time", "value": f"`{elapsed_str}`", "inline": True},
                            {
                                "name": "🗄️ Total Database Network",
                                "value": f"**{self.cached_db_users:,}** Users • **{self.cached_db_edges:,}** Follow Arrows",
                                "inline": False
                            }
                        ]
                    )
        finally:
            self.is_crawling = False

    def build_discord_status_embed_data(self):
        """Builds a rich Discord embed payload summarizing current crawler status and settings."""
        cfg = self.settings_mgr.settings
        ckpt = self.cached_ckpt_summary
        state_str = "🟢 **Crawling Active**" if self.is_crawling else "⚪ **Idle**"
        ckpt_str = (
            f"Yes (`@{ckpt['start_username']}`: **{ckpt['visited_count']:,}** done, **{ckpt['queue_count']:,}** queued)"
            if ckpt.get("exists") else "None"
        )
        depth_rule = "∞ (Infinite)" if cfg.get("infinite_crawl") or not cfg.get("use_depth_limit") else str(cfg.get("max_depth"))
        prof_rule = "∞ (Infinite)" if cfg.get("infinite_crawl") or not cfg.get("use_profiles_limit") else str(cfg.get("max_profiles"))
        periodic_str = (
            f"ON (`{self.discord.periodic_interval_sec}s`"
            + (f" / `{self.discord.periodic_profiles}` profs)" if self.discord.periodic_profiles > 0 else ")")
            if self.discord.periodic_enabled else "OFF"
        )

        fields = [
            {"name": "📡 Status", "value": state_str, "inline": True},
            {"name": "🎯 Start Profile", "value": f"`@{cfg.get('start_username', 'DuoOwl')}`", "inline": True},
            {"name": "🧭 Direction / Order", "value": f"`{cfg.get('crawl_direction')}` / `{cfg.get('crawl_order_mode')}`", "inline": True},
            {"name": "🔍 Crawled This Run", "value": f"**{self.crawled_this_run:,}** (Skipped: **{self.cached_skipped_this_run:,}**)", "inline": True},
            {"name": "📏 Current Depth", "value": f"**{self.current_depth}** (Limit: `{depth_rule}`)", "inline": True},
            {"name": "🎯 Current Depth Queue", "value": f"**{self.queue_current_depth:,}** at Depth {self.current_depth}", "inline": True},
            {"name": "📋 Total Queue Size", "value": f"**{self.queue_size:,}** (Limit: `{prof_rule}`)", "inline": True},
            {"name": "🗄️ Total DB Network", "value": f"**{self.cached_db_users:,}** Users • **{self.cached_db_edges:,}** Follow Arrows", "inline": True},
            {"name": "⏯️ Resumable Checkpoint", "value": ckpt_str, "inline": False},
            {
                "name": "⚙️ Active Toggles",
                "value": (
                    f"Threads: `{cfg.get('crawl_workers', 4)}` • "
                    f"Skip Scanned: `{'ON' if cfg.get('skip_scanned_profiles', True) else 'OFF'}` • "
                    f"Log Level: `{self.discord.log_level.upper()}` • "
                    f"Periodic Updates: `{periodic_str}`"
                ),
                "inline": False
            }
        ]
        return {
            "title": "📊 Duolingo Network Crawler — Live Status",
            "description": f"Use `{self.discord.command_prefix} help` to see all interactive commands.",
            "color": 0x58CC02 if self.is_crawling else 0x1CB0F6,
            "fields": fields
        }

    def handle_discord_command(self, raw_command_text, author_name="DiscordUser"):
        """
        Executes an interactive Discord command (from the Discord channel poller or
        POST /api/discord/command) and sends a rich embed reply back to Discord.
        """
        text = (raw_command_text or "").strip()
        prefix = self.discord.command_prefix
        if text.lower().startswith(prefix.lower()):
            text = text[len(prefix):].strip()
        elif text.lower().startswith("!duo"):
            text = text[4:].strip()

        parts = text.split()
        cmd = parts[0].lower() if parts else "help"
        args = parts[1:]

        self.log(f"[💬 Discord] Command from {author_name}: {prefix} {cmd} {' '.join(args)}".strip())

        embed_title = "🦉 Duolingo Crawler Command"
        embed_desc = ""
        embed_color = 0x1CB0F6
        embed_fields = None
        thumb_url = ""

        if cmd in ("help", "?"):
            p = prefix
            embed_title = "🦉 Duolingo Crawler — Interactive Discord Commands"
            embed_desc = (
                f"**Crawl Controls:**\n"
                f"• `{p} status` — Show live crawler stats, depth queue & database totals\n"
                f"• `{p} start [username]` — Start a new crawl (optionally from `[username]`)\n"
                f"• `{p} resume` — Resume the saved crawl queue from SQLite checkpoint\n"
                f"• `{p} stop` — Stop the active crawl and save checkpoint\n"
                f"• `{p} backfill` — Backfill missing streaks for outer-edge profiles\n"
                f"• `{p} gephi` — Push the entire SQLite database snapshot to Gephi on your PC\n\n"
                f"**Live Settings & Depth Expansion:**\n"
                f"• `{p} depth <number|off>` — Set Max Depth (e.g. `{p} depth 3` then `{p} resume`)\n"
                f"• `{p} profiles <number|off>` — Set Max Profiles limit (e.g. `{p} profiles 100`)\n"
                f"• `{p} threads <1-16>` — Set number of parallel crawler worker threads\n"
                f"• `{p} infinite <on|off>` — Toggle Infinite Crawl mode\n"
                f"• `{p} skip <on|off>` — Toggle passing over already-scanned accounts\n"
                f"• `{p} mode <both|followers|following>` — Set crawl direction\n"
                f"• `{p} order <bfs|dfs|fifo|random>` — Set traversal order mode\n"
                f"• `{p} loglevel <off|errors|milestones|normal|verbose>` — Change Discord log verbosity\n"
                f"• `{p} periodic <on|off|seconds> [profiles]` — Configure periodic status update embeds\n\n"
                f"**Profile Lookup:**\n"
                f"• `{p} user <username>` — Inspect any Duolingo user's profile, courses & streak"
            )

        elif cmd == "status":
            st = self.build_discord_status_embed_data()
            embed_title = st["title"]
            embed_desc = st["description"]
            embed_color = st["color"]
            embed_fields = st["fields"]

        elif cmd == "start":
            if args:
                new_start = args[0].strip().lstrip("@")
                self.update_settings({"start_username": new_start})
            ok, msg = self.start_crawl()
            embed_title = "▶️ Crawl Started" if ok else "⚠️ Could Not Start Crawl"
            embed_desc = msg
            embed_color = 0x58CC02 if ok else 0xFF4B4B

        elif cmd == "resume":
            ok, msg = self.resume_crawl()
            embed_title = "⏯️ Crawl Resumed" if ok else "⚠️ Could Not Resume Crawl"
            embed_desc = msg
            embed_color = 0x1CB0F6 if ok else 0xFF4B4B

        elif cmd == "stop":
            ok, msg = self.stop_crawl()
            embed_title = "⏹️ Stopping Crawl" if ok else "ℹ️ Crawl Not Running"
            embed_desc = msg
            embed_color = 0xFF9600

        elif cmd == "depth":
            if not args:
                embed_desc = f"Usage: `{prefix} depth <number|off>` (Current: `{self.settings_mgr.settings.get('max_depth')}`)"
            elif args[0].lower() in ("off", "none", "inf", "infinite"):
                self.update_settings({"use_depth_limit": False})
                embed_title = "⚙️ Max Depth Limit Disabled"
                embed_desc = "Depth limit is now unchecked (`use_depth_limit = False`)."
                embed_color = 0x58CC02
            else:
                try:
                    d_val = max(1, int(args[0]))
                    self.update_settings({"use_depth_limit": True, "max_depth": d_val, "infinite_crawl": False})
                    embed_title = f"⚙️ Max Depth Updated to {d_val}"
                    embed_desc = f"Max Depth is now **{d_val}** hops. Type `{prefix} resume` to expand an existing crawl!"
                    embed_color = 0x58CC02
                except ValueError:
                    embed_desc = f"Invalid depth number: `{args[0]}`"
                    embed_color = 0xFF4B4B

        elif cmd == "profiles":
            if not args:
                embed_desc = f"Usage: `{prefix} profiles <number|off>` (Current: `{self.settings_mgr.settings.get('max_profiles')}`)"
            elif args[0].lower() in ("off", "none", "inf", "infinite"):
                self.update_settings({"use_profiles_limit": False})
                embed_title = "⚙️ Max Profiles Limit Disabled"
                embed_desc = "Max Profiles limit is now unchecked (`use_profiles_limit = False`)."
                embed_color = 0x58CC02
            else:
                try:
                    p_val = max(1, int(args[0]))
                    self.update_settings({"use_profiles_limit": True, "max_profiles": p_val, "infinite_crawl": False})
                    embed_title = f"⚙️ Max Profiles Updated to {p_val}"
                    embed_desc = f"Max Profiles limit is now **{p_val}**."
                    embed_color = 0x58CC02
                except ValueError:
                    embed_desc = f"Invalid profile count: `{args[0]}`"
                    embed_color = 0xFF4B4B

        elif cmd == "infinite":
            toggle = args[0].lower() if args else "on"
            is_inf = toggle in ("on", "true", "1", "yes")
            self.update_settings({"infinite_crawl": is_inf})
            embed_title = f"♾️ Infinite Crawl {'Enabled' if is_inf else 'Disabled'}"
            embed_desc = f"Infinite Crawl is now **{'ON' if is_inf else 'OFF'}**."
            embed_color = 0x58CC02

        elif cmd == "skip":
            toggle = args[0].lower() if args else "on"
            is_skip = toggle in ("on", "true", "1", "yes")
            self.update_settings({"skip_scanned_profiles": is_skip})
            embed_title = f"⏭️ Skip Already-Scanned Accounts {'Enabled' if is_skip else 'Disabled'}"
            embed_desc = f"Pass over already-scanned accounts is now **{'ON' if is_skip else 'OFF'}**."
            embed_color = 0x58CC02

        elif cmd in ("threads", "workers"):
            if not args:
                embed_desc = (
                    f"Usage: `{prefix} threads <1-16>` "
                    f"(Current: **{self.settings_mgr.settings.get('crawl_workers', 4)}** parallel workers)"
                )
            else:
                try:
                    w_val = max(1, min(16, int(args[0])))
                    self.update_settings({"crawl_workers": w_val})
                    embed_title = f"⚡ Parallel Crawler Threads Set to {w_val}"
                    embed_desc = f"The crawler will now inspect up to **{w_val}** Duolingo profiles concurrently."
                    embed_color = 0x58CC02
                except ValueError:
                    embed_desc = f"Invalid thread count `{args[0]}`. Choose a number between `1` and `16`."
                    embed_color = 0xFF4B4B

        elif cmd == "mode":
            if not args or args[0].lower() not in ("both", "followers", "following"):
                embed_desc = f"Usage: `{prefix} mode <both|followers|following>`"
                embed_color = 0xFF4B4B
            else:
                m_val = args[0].lower()
                self.update_settings({"crawl_direction": m_val})
                embed_title = f"⚙️ Crawl Direction Set to {m_val.upper()}"
                embed_desc = f"Crawler will now fetch **{m_val}**."
                embed_color = 0x58CC02

        elif cmd == "order":
            alias_map = {
                "bfs": "lowest_depth_first",
                "lowest": "lowest_depth_first",
                "lowest_depth_first": "lowest_depth_first",
                "dfs": "deepest_first",
                "deepest": "deepest_first",
                "deepest_first": "deepest_first",
                "fifo": "fifo",
                "random": "random"
            }
            if not args or args[0].lower() not in alias_map:
                embed_desc = f"Usage: `{prefix} order <bfs|dfs|fifo|random>`"
                embed_color = 0xFF4B4B
            else:
                o_val = alias_map[args[0].lower()]
                self.update_settings({"crawl_order_mode": o_val})
                embed_title = "⚙️ Traversal Order Mode Updated"
                embed_desc = f"Order Mode set to **{self.CRAWL_ORDER_LABELS.get(o_val, o_val)}**."
                embed_color = 0x58CC02

        elif cmd == "loglevel":
            valid_levels = ("off", "errors", "milestones", "normal", "verbose")
            if not args or args[0].lower() not in valid_levels:
                embed_desc = f"Usage: `{prefix} loglevel <off|errors|milestones|normal|verbose>`\nCurrent level: `{self.discord.log_level}`"
                embed_color = 0xFF4B4B
            else:
                lvl = args[0].lower()
                self.update_settings({"discord_log_level": lvl, "discord_webhook_enabled": (lvl != "off")})
                embed_title = f"🔊 Discord Log Level Set to '{lvl.upper()}'"
                embed_desc = self.discord.LOG_LEVEL_DESCRIPTIONS.get(lvl, lvl)
                embed_color = 0x58CC02

        elif cmd == "periodic":
            if not args:
                embed_title = "⏱️ Periodic Discord Status Updates"
                embed_desc = (
                    f"• **Enabled:** `{'ON' if self.discord.periodic_enabled else 'OFF'}`\n"
                    f"• **Timer Interval:** Every `{self.discord.periodic_interval_sec}s`\n"
                    f"• **Profile Interval:** Every `{self.discord.periodic_profiles}` profiles (`0` = off)\n\n"
                    f"**Usage:** `{prefix} periodic <on|off|seconds> [profiles]`\n"
                    f"Example: `{prefix} periodic 120 25` (Update every 120s or 25 profiles)"
                )
            elif args[0].lower() in ("off", "false", "0", "disable"):
                self.update_settings({"discord_periodic_enabled": False})
                embed_title = "⏱️ Periodic Discord Updates Disabled"
                embed_desc = "Periodic progress update embeds are now **OFF**."
                embed_color = 0xFF9600
            elif args[0].lower() in ("on", "true", "enable"):
                self.update_settings({"discord_periodic_enabled": True})
                embed_title = "⏱️ Periodic Discord Updates Enabled"
                embed_desc = (
                    f"Periodic progress embeds will be sent every **{self.discord.periodic_interval_sec}s** "
                    f"(or every **{self.discord.periodic_profiles}** profiles)."
                )
                embed_color = 0x58CC02
            else:
                try:
                    sec_val = max(15, int(args[0]))
                    updates = {"discord_periodic_enabled": True, "discord_periodic_interval_sec": sec_val}
                    if len(args) > 1:
                        updates["discord_periodic_profiles"] = max(0, int(args[1]))
                    self.update_settings(updates)
                    embed_title = "⏱️ Periodic Update Schedule Updated"
                    embed_desc = (
                        f"Periodic progress embeds are **ON**: every **{self.discord.periodic_interval_sec}s** "
                        + (f"or every **{self.discord.periodic_profiles}** profiles." if self.discord.periodic_profiles > 0 else "(timer only).")
                    )
                    embed_color = 0x58CC02
                except ValueError:
                    embed_desc = f"Usage: `{prefix} periodic <on|off|seconds> [profiles]`"
                    embed_color = 0xFF4B4B

        elif cmd == "backfill":
            ok, msg = self.start_backfill_missing_streaks()
            embed_title = "⚡ Backfill Missing Streaks"
            embed_desc = msg
            embed_color = 0x58CC02 if ok else 0xFF9600

        elif cmd == "gephi":
            start_u = self.settings_mgr.settings.get("start_username", "")
            ok, msg = self.gephi.sync_entire_database(self.db, start_username=start_u)
            embed_title = "📤 Gephi Database Sync"
            embed_desc = msg
            embed_color = 0x58CC02 if ok else 0xFF4B4B

        elif cmd in ("user", "profile", "lookup"):
            if not args:
                embed_desc = f"Usage: `{prefix} user <username>`"
                embed_color = 0xFF4B4B
            else:
                target_u = args[0].strip().lstrip("@")
                res = self.fetch_profile_for_viewer(target_u)
                if not res.get("ok"):
                    embed_title = "❌ User Lookup Failed"
                    embed_desc = res.get("message", "Could not find user.")
                    embed_color = 0xFF4B4B
                else:
                    embed_title = f"👤 {res['display_name']} (@{res['username']})"
                    top_courses = ", ".join(
                        f"{c['title']} ({c['xp_fmt']} XP)" for c in (res.get("courses") or [])[:5]
                    ) or "None"
                    embed_desc = f"**Courses:** {top_courses}"
                    embed_color = 0x58CC02
                    thumb_url = res.get("avatar_url", "")
                    embed_fields = [
                        {"name": "🔥 Streak", "value": f"{res['streak']} days", "inline": True},
                        {"name": "⚡ Total XP", "value": res["total_xp_formatted"], "inline": True},
                        {"name": "🌍 Primary Lang", "value": res["learning_language"], "inline": True},
                        {"name": "👥 Connections", "value": f"**{len(res.get('followers', []))}** Followers • **{len(res.get('following', []))}** Following", "inline": True},
                        {"name": "👑 Tier", "value": res["plus_status"], "inline": True}
                    ]
        else:
            embed_title = "❓ Unknown Command"
            embed_desc = f"Unknown subcommand `{cmd}`. Type `{prefix} help` for a list of commands."
            embed_color = 0xFF9600

        self.discord.enqueue_embed(
            title=embed_title,
            description=embed_desc,
            color=embed_color,
            fields=embed_fields,
            thumbnail_url=thumb_url
        )
        return {
            "ok": True,
            "title": embed_title,
            "description": embed_desc,
            "fields": embed_fields
        }

    def start_backfill_missing_streaks(self):
        """Fetches full profile & streak data for peripheral nodes in the background."""
        if self.is_crawling:
            return False, "Please stop the active crawl before running Backfill Missing Streaks."
        uninspected = self.db.get_uninspected_users()
        if not uninspected:
            msg = "Every user in the database already has full profile & streak data!"
            self.log(f"[✔] {msg}")
            return True, msg

        self.is_crawling = True

        def _worker():
            try:
                cfg = self.settings_mgr.settings
                client = DuolingoClient(
                    jwt_token=(cfg.get("jwt_token") or "").strip(),
                    use_simulation=bool(cfg.get("use_simulation", False))
                )
                total = len(uninspected)
                self.log("=" * 56)
                self.log(f"[⚡] Backfilling full profile & streak data for {total} peripheral users...")
                self.log("=" * 56)
                updated_count = 0
                for idx, uname in enumerate(uninspected, start=1):
                    if not self.is_crawling:
                        self.log("[!] Backfill stopped by user.")
                        break
                    try:
                        info = client.get_user_info(uname)
                        if info:
                            actual_uname = info["username"]
                            uid = info["user_id"]
                            streak = info["streak"]
                            raw = info.get("raw_data", {})
                            self.db.add_user(actual_uname, user_id=uid, streak=streak, raw_data=raw)
                            updated_count += 1
                            self.log(
                                f"  [{idx}/{total}] '{actual_uname}' → Streak: {streak} | "
                                f"XP: {raw.get('totalXp', 0):,} | Lang: {raw.get('learningLanguage', 'unknown')}"
                            )
                            if self.gephi.enabled:
                                ev = self.gephi.build_node_event(
                                    username=actual_uname,
                                    display_name=raw.get("name") or actual_uname,
                                    user_id=uid,
                                    streak=streak,
                                    total_xp=raw.get("totalXp", 0),
                                    learning_language=raw.get("learningLanguage", "unknown"),
                                    role="inspected"
                                )
                                if ev:
                                    self.gephi.stream_events_if_enabled([ev])
                    except Exception as e:
                        self.log(f"  [{idx}/{total}] Error fetching '{uname}': {e}")

                    delay_sec = max(0.05, float(self.settings_mgr.settings.get("request_delay_sec", 0.2)))
                    time.sleep(delay_sec)

                self.log(f"[✔] Backfill complete! Updated streak & profile data for {updated_count} users.")
            finally:
                self.is_crawling = False

        threading.Thread(target=_worker, daemon=True).start()
        return True, f"Started backfilling streaks for {len(uninspected)} users."

    def fetch_profile_for_viewer(self, username):
        """Fetches full profile details and clickable followers/following lists for the Web Profile Viewer."""
        cfg = self.settings_mgr.settings
        use_sim = bool(cfg.get("use_simulation", False))
        jwt_token = (cfg.get("jwt_token") or "").strip()
        client = DuolingoClient(jwt_token=jwt_token, use_simulation=use_sim)

        info = client.get_user_info(username)
        if not info:
            return {"ok": False, "message": f"Could not find Duolingo user '{username}'."}

        actual_uname = info["username"]
        uid = info["user_id"]
        streak = info["streak"]
        raw = info.get("raw_data", {})

        followers, following = client.get_connections(actual_uname, uid, mode="both")
        self.db.save_crawl_step_batch(
            center_user=actual_uname,
            center_id=uid,
            center_streak=streak,
            center_raw=raw,
            followers_list=followers,
            following_list=following
        )
        self.cached_db_users, self.cached_db_edges = self.db.get_counts()

        details = self.db.get_user_details(actual_uname)
        display_name = raw.get("name") or raw.get("displayName") or actual_uname
        total_xp = raw.get("totalXp", 0)
        xp_str = f"{total_xp:,}" if isinstance(total_xp, int) else str(total_xp)
        learning_lang = str(raw.get("learningLanguage") or "--").upper()
        has_plus = bool(raw.get("hasPlus") or raw.get("hasSubscription"))

        pic = raw.get("picture")
        avatar_url = ""
        if isinstance(pic, str) and pic.strip():
            avatar_url = pic.strip()
            if avatar_url.startswith("//"):
                avatar_url = "https:" + avatar_url
            if avatar_url.startswith("http"):
                if "/render/" in avatar_url or "simg-ssl.duolingo.com" in avatar_url or "cloudfront.net" in avatar_url:
                    if not avatar_url.endswith(("/large", "/xlarge", "/medium", ".png", ".jpg", ".jpeg")):
                        avatar_url = avatar_url.rstrip("/") + "/xlarge"
            else:
                avatar_url = ""

        creation_ts = raw.get("creationDate")
        if isinstance(creation_ts, (int, float)) and creation_ts > 0:
            creation_str = datetime.fromtimestamp(creation_ts).strftime("%Y-%m-%d %H:%M:%S")
        else:
            creation_str = "N/A"

        overview_lines = [
            f"Display Name       : {display_name}",
            f"Username           : @{actual_uname}",
            f"User ID            : {uid}",
            f"Bio                : {raw.get('bio') or '(None)'}",
            f"Account Created    : {creation_str}",
            f"Profile Country    : {raw.get('profileCountry') or 'Not specified'}",
            f"Learning Language  : {raw.get('learningLanguage', 'N/A')} (From: {raw.get('fromLanguage', 'N/A')})",
            f"Current Course ID  : {raw.get('currentCourseId', 'N/A')}",
            f"Streak             : {streak} days",
            f"Total XP           : {xp_str}",
            f"Duolingo Plus/Super: {'Yes' if has_plus else 'No'}",
            f"Motivation         : {raw.get('motivation', 'N/A')}",
            f"Acquisition Reason : {raw.get('acquisitionSurveyReason', 'N/A')}",
            f"Email Verified     : {raw.get('emailVerified', 'N/A')}",
            f"Recent Activity 15d: {raw.get('hasRecentActivity15', 'N/A')}",
            f"Roles              : {', '.join(raw.get('roles', [])) if isinstance(raw.get('roles'), list) else 'N/A'}",
            "-" * 52,
            f"Known Followers    : {len(details.get('followers', []))}",
            f"Known Following    : {len(details.get('following', []))}",
        ]

        courses_out = []
        for raw_course in (raw.get("courses") or []):
            if not isinstance(raw_course, dict):
                continue
            c = normalize_course_entry(raw_course)
            c_xp = c.get("xp", 0)
            from_lang = c.get("fromLanguage", "?")
            learn_target = c.get("learningLanguage") or c.get("subject") or "?"
            subject_tag = str(c.get("subject") or "language").lower()
            title_display = c.get("title", c.get("id", "Unknown"))
            if subject_tag in ("chess", "math", "music") and subject_tag not in title_display.lower():
                title_display = f"{title_display} ({subject_tag.capitalize()})"

            courses_out.append({
                "title": title_display,
                "lang_pair": f"{from_lang} → {learn_target}",
                "xp_fmt": f"{c_xp:,}" if isinstance(c_xp, int) else str(c_xp),
                "crowns": c.get("crowns", "—"),
                "id": c.get("id", "")
            })

        raw_entries = []
        for k in sorted(raw.keys()):
            val = raw[k]
            val_str = json.dumps(val, ensure_ascii=False) if isinstance(val, (dict, list)) else str(val)
            raw_entries.append([k, val_str])

        def _format_cards(cards, fallback_names):
            if not cards and fallback_names:
                for fn in fallback_names:
                    d = self.db.get_user_details(fn)
                    cards.append({"username": fn, "raw_data": d.get("raw_data") or {}})
            out = []
            for card in cards:
                c_uname = card.get("username", "")
                c_raw = card.get("raw_data") or {}
                c_disp = c_raw.get("displayName") or c_raw.get("name") or c_uname
                c_xp = c_raw.get("totalXp", 0)
                out.append({
                    "username": c_uname,
                    "display_name": c_disp,
                    "xp_fmt": f"{c_xp:,}" if isinstance(c_xp, int) else str(c_xp)
                })
            return out

        following_formatted = _format_cards(following, details.get("following", []))
        followers_formatted = _format_cards(followers, details.get("followers", []))

        if not followers_formatted and not following_formatted and not use_sim and not client.has_jwt:
            status_note = f"✔ Loaded '{actual_uname}' (Add your JWT token in Settings to view live Following/Followers lists)"
        else:
            status_note = f"✔ Loaded '{actual_uname}' • {len(following_formatted)} Following • {len(followers_formatted)} Followers"

        return {
            "ok": True,
            "username": actual_uname,
            "user_id": uid,
            "display_name": display_name,
            "streak": streak,
            "total_xp_formatted": xp_str,
            "learning_language": learning_lang,
            "plus_status": "Super / Plus" if has_plus else "Free Tier",
            "avatar_url": avatar_url,
            "overview_text": "\n".join(overview_lines),
            "courses": courses_out,
            "raw_entries": raw_entries,
            "following": following_formatted,
            "followers": followers_formatted,
            "status_note": status_note
        }

    def build_networkx_graph(self):
        """Constructs a directed NetworkX graph from the SQLite database for export."""
        relationships = self.db.get_all_relationships()
        users_meta = self.db.get_all_users_metadata()
        G = nx.DiGraph()

        canonical = {}
        for u in users_meta:
            canonical[u.lower()] = u
        for src, dst in relationships:
            canonical.setdefault(src.lower(), src)
            canonical.setdefault(dst.lower(), dst)

        for _low_key, uname in canonical.items():
            meta = users_meta.get(uname, {})
            G.add_node(
                uname,
                label=uname,
                display_name=meta.get("display_name", uname),
                user_id=meta.get("user_id", ""),
                streak=int(meta.get("streak", 0)),
                total_xp=int(meta.get("total_xp", 0)),
                learning_language=meta.get("learning_language", "unknown"),
                profile_inspected=bool(meta.get("profile_inspected", False))
            )

        for follower, following in relationships:
            src = canonical.get(follower.lower(), follower)
            dst = canonical.get(following.lower(), following)
            if src != dst:
                G.add_edge(src, dst)
        return G

    def generate_interactive_html_bytes(self):
        """Generates the standalone Vis.js interactive HTML map in memory."""
        G = self.build_networkx_graph()
        start_low = (self.start_user_highlight or self.settings_mgr.settings.get("start_username", "")).lower()
        nodes_js = []
        for node, attrs in G.nodes(data=True):
            is_start = (node.lower() == start_low)
            in_deg = G.in_degree(node)
            out_deg = G.out_degree(node)
            tooltip = (
                f"@{node} ({attrs.get('display_name', node)})\n"
                f"Streak: {attrs.get('streak', 0)} | Total XP: {attrs.get('total_xp', 0):,}\n"
                f"Learning: {attrs.get('learning_language', 'unknown')}\n"
                f"Followers in Graph: {in_deg} | Following in Graph: {out_deg}"
            )
            nodes_js.append({
                "id": node,
                "label": node,
                "title": tooltip,
                "color": "#58CC02" if is_start else "#1CB0F6",
                "size": 24 if is_start else max(12, min(32, 10 + in_deg * 2))
            })

        edges_js = [{"from": u, "to": v, "arrows": "to"} for u, v in G.edges()]
        html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Duolingo Directed Follower Network</title>
<script type="text/javascript" src="https://unpkg.com/vis-network/standalone/umd/vis-network.min.js"></script>
<style>
  body {{ margin: 0; font-family: Helvetica, Arial, sans-serif; background: #131F24; color: #FFF; }}
  #topbar {{ padding: 12px 20px; background: #1B2B32; display: flex; justify-content: space-between; align-items: center; border-bottom: 2px solid #58CC02; }}
  #network {{ width: 100vw; height: calc(100vh - 56px); }}
  .badge {{ background: #58CC02; color: #fff; padding: 4px 10px; border-radius: 12px; font-weight: bold; font-size: 13px; }}
</style>
</head>
<body>
  <div id="topbar">
    <div><strong>🦉 Duolingo Directed Follower Network</strong> &nbsp;|&nbsp; Drag nodes, scroll to zoom, hover a node to inspect stats</div>
    <div class="badge">{G.number_of_nodes()} Users &bull; {G.number_of_edges()} Follow Arrows</div>
  </div>
  <div id="network"></div>
  <script>
    const nodes = new vis.DataSet({json.dumps(nodes_js)});
    const edges = new vis.DataSet({json.dumps(edges_js)});
    const container = document.getElementById('network');
    const options = {{
      nodes: {{
        shape: 'dot',
        font: {{ color: '#FFFFFF', size: 13, face: 'Helvetica' }},
        borderWidth: 2,
        borderWidthSelected: 4
      }},
      edges: {{
        color: {{ color: '#6C8594', highlight: '#FF9600' }},
        smooth: {{ type: 'curvedCW', roundness: 0.15 }},
        arrows: {{ to: {{ enabled: true, scaleFactor: 0.7 }} }}
      }},
      physics: {{
        stabilization: false,
        barnesHut: {{ gravitationalConstant: -3500, springLength: 140, springConstant: 0.03 }}
      }},
      interaction: {{ hover: true, navigationButtons: true }}
    }};
    new vis.Network(container, {{ nodes, edges }}, options);
  </script>
</body>
</html>"""
        return html_content.encode("utf-8")


class CrawlerHTTPRequestHandler(BaseHTTPRequestHandler):
    """Handles HTTP requests for the Web UI (`index.html`) and JSON REST endpoints."""

    backend: CrawlerWebBackend = None

    def log_message(self, format, *args):
        """Suppress default noisy per-poll HTTP access logs in the console."""
        return

    def _send_json(self, payload, status=200):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _send_download(self, content_bytes, filename, content_type):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(content_bytes)))
        self.end_headers()
        self.wfile.write(content_bytes)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)

        if path == "/" or path == "/index.html":
            try:
                with open(HTML_FILE_PATH, "rb") as f:
                    body = f.read()
            except FileNotFoundError:
                body = b"<h1>Error: index.html not found in application directory.</h1>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if path == "/api/client-ip":
            forwarded = self.headers.get("X-Forwarded-For", "").split(",")[0].strip()
            client_ip = forwarded or self.client_address[0]
            self._send_json({"ip": client_ip})
            return

        if path == "/api/gephi/stream":
            start_u = self.backend.settings_mgr.settings.get("start_username", "")
            events, num_users, num_edges = self.backend.gephi.build_full_database_events(
                self.backend.db, start_username=start_u
            )
            payload_bytes = ("\r\n".join(json.dumps(ev, ensure_ascii=False) for ev in events) + "\r\n").encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload_bytes)))
            self.end_headers()
            self.wfile.write(payload_bytes)
            self.backend.log(
                f"[Gephi Pull] Served {num_users} users & {num_edges} edges to Gephi client at {self.client_address[0]}."
            )
            return

        if path == "/api/status":
            since = int(query.get("since", ["0"])[0] or 0)
            self._send_json(self.backend.get_status_payload(since_cursor=since))
            return

        if path == "/api/profile":
            uname = (query.get("username", [""])[0] or "").strip()
            if not uname:
                self._send_json({"ok": False, "message": "Username is required."}, status=400)
                return
            try:
                res = self.backend.fetch_profile_for_viewer(uname)
                self._send_json(res)
            except Exception as e:
                self._send_json({"ok": False, "message": str(e)}, status=500)
            return

        if path == "/api/export/csv":
            rels = self.backend.db.get_all_relationships()
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow(["Follower", "Following"])
            writer.writerows(rels)
            self._send_download(
                buf.getvalue().encode("utf-8"),
                "duolingo_follow_network.csv",
                "text/csv; charset=utf-8"
            )
            return

        if path == "/api/export/gexf":
            G = self.backend.build_networkx_graph()
            buf = io.BytesIO()
            nx.write_gexf(G, buf)
            self._send_download(buf.getvalue(), "duolingo_network.gexf", "application/gexf+xml")
            return

        if path == "/api/export/graphml":
            G = self.backend.build_networkx_graph()
            buf = io.BytesIO()
            nx.write_graphml(G, buf)
            self._send_download(buf.getvalue(), "duolingo_network.graphml", "application/xml")
            return

        if path == "/api/export/html":
            html_bytes = self.backend.generate_interactive_html_bytes()
            self._send_download(html_bytes, "duolingo_network.html", "text/html; charset=utf-8")
            return

        self.send_error(404, "Not Found")

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        content_len = int(self.headers.get("Content-Length", 0) or 0)
        raw_body = self.rfile.read(content_len) if content_len > 0 else b"{}"
        try:
            body_json = json.loads(raw_body.decode("utf-8") or "{}")
        except Exception:
            body_json = {}

        if path == "/api/settings":
            cfg = self.backend.update_settings(body_json)
            self._send_json({"ok": True, "settings": cfg})
            return

        if path == "/api/settings/reset":
            defaults = self.backend.settings_mgr.reset_to_defaults()
            self.backend.update_settings(defaults)
            self.backend.log("[↺] Reset all settings to factory defaults.")
            self._send_json({"ok": True, "settings": defaults})
            return

        if path == "/api/crawl/start":
            ok, msg = self.backend.start_crawl()
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/crawl/resume":
            ok, msg = self.backend.resume_crawl()
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/crawl/stop":
            ok, msg = self.backend.stop_crawl()
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/crawl/backfill":
            ok, msg = self.backend.start_backfill_missing_streaks()
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/db/clear":
            if self.backend.is_crawling:
                self._send_json({"ok": False, "message": "Stop the active crawl before clearing the database."})
                return
            self.backend.db.clear_database()
            self.backend.crawled_this_run = 0
            self.backend.cached_skipped_this_run = 0
            self.backend.current_depth = 0
            self.backend.queue_size = 0
            self.backend.queue_current_depth = 0
            self.backend.cached_db_users = 0
            self.backend.cached_db_edges = 0
            self.backend._update_checkpoint_cache("", CrawlQueue(), set(), active_depth=0)
            msg = "Cleared all users, follow connections, and saved checkpoints from the database."
            self.backend.log(f"[🗑] {msg}")
            self._send_json({"ok": True, "message": msg})
            return

        if path == "/api/logs/clear":
            self.backend.clear_logs()
            self._send_json({"ok": True})
            return

        if path == "/api/gephi/test":
            ok, msg = self.backend.gephi.test_connection()
            status = (
                f"✔ Connected to Gephi Master Server ({self.backend.gephi.host}:{self.backend.gephi.port}/{self.backend.gephi.workspace})"
                if ok else f"✖ Could not connect to Gephi at {self.backend.gephi.host}:{self.backend.gephi.port}: {msg}"
            )
            self.backend.log(f"[Gephi] {status}")
            self._send_json({"ok": ok, "message": status})
            return

        if path == "/api/gephi/push":
            start_u = self.backend.settings_mgr.settings.get("start_username", "")
            ok, msg = self.backend.gephi.sync_entire_database(self.backend.db, start_username=start_u)
            self.backend.log(f"[Gephi] {msg}")
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/gephi/clear":
            ok, msg = self.backend.gephi.clear_workspace()
            note = "Cleared Gephi workspace." if ok else f"Could not clear Gephi workspace: {msg}"
            self.backend.log(f"[Gephi] {note}")
            self._send_json({"ok": ok, "message": note})
            return

        if path == "/api/discord/test":
            stats = {
                "db_users": self.backend.cached_db_users,
                "db_edges": self.backend.cached_db_edges
            }
            ok, msg = self.backend.discord.send_test_message(stats_dict=stats)
            self.backend.log(f"[💬 Discord Test] {msg}")
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/discord/status":
            st = self.backend.build_discord_status_embed_data()
            ok, msg = self.backend.discord.send_embed_sync(
                title=st["title"],
                description=st["description"],
                color=st["color"],
                fields=st["fields"]
            )
            self.backend.log(f"[💬 Discord Status Push] {msg}")
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/discord/command":
            cmd_str = (body_json.get("command") or "").strip()
            author = (body_json.get("author") or "WebUI").strip()
            if not cmd_str:
                self._send_json({"ok": False, "message": "Command text is required."}, status=400)
                return
            result = self.backend.handle_discord_command(cmd_str, author_name=author)
            self._send_json(result)
            return

        self.send_error(404, "Not Found")


if __name__ == "__main__":
    host = os.environ.get("DUO_HOST", "0.0.0.0")
    port = int(os.environ.get("DUO_PORT", "8000"))
    data_dir = os.environ.get("DUO_DATA_DIR", ".")

    backend = CrawlerWebBackend(data_dir=data_dir)
    CrawlerHTTPRequestHandler.backend = backend

    server = ThreadingHTTPServer((host, port), CrawlerHTTPRequestHandler)
    backend.log(f"🌐 Duolingo Crawler Web UI running at http://{host}:{port} (Data Dir: {os.path.abspath(data_dir)})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        backend.log("Shutting down web server...")
        server.server_close()