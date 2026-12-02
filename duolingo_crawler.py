# File: duolingo_crawler.py
"""
Duolingo Profile Follower/Following Crawler Core Controller
===========================================================
Coordinates the modular components and optional plugins:
  - settings.py            (SettingsManager)
  - plugins.py             (PluginManager — toggle features ON/OFF)
  - database.py            (DatabaseManager & extract_best_streak)
  - crawl_queue.py         (CrawlQueue — O(1) Depth-Bucketed Hash Queue)
  - duolingo_client.py     (DuolingoClient & normalize_course_entry)
  - profile_viewer.py      (ProfileViewerPlugin — User Profile Viewer Tab Plugin)
  - exporters.py           (GraphExporterPlugin — .GEXF, .GraphML, .CSV, .HTML Plugin)
  - backfill.py            (StreakBackfillManager — Frontier Streak Backfill)
  - cluster.py             (ClusterManager — Tailscale Distributed Crawler Plugin)
  - gephi.py               (GephiStreamer — Gephi Streaming & Sync Plugin)
  - discord_integration.py (DiscordManager — Discord Webhook & Channel Poller)
  - discord_commands.py    (DiscordCommandRouter — Interactive /duo Commands & Periodic Embeds)
  - web_server.py          (CrawlerHTTPRequestHandler & start_web_server)
  - index.html             (Single-Page Web UI Frontend)
"""

import os
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime

from settings import SettingsManager
from plugins import PluginManager
from database import DatabaseManager, extract_best_streak
from crawl_queue import CrawlQueue
from gephi import GephiStreamer
from duolingo_client import DuolingoClient
from discord_integration import DiscordManager
from discord_commands import DiscordCommandRouter
from cluster import ClusterManager
from profile_viewer import ProfileViewerPlugin
from exporters import GraphExporterPlugin
from backfill import StreakBackfillManager
from web_server import docker_web_log, start_web_server


class CrawlerWebBackend:
    """
    Core application orchestrator. Wires together the SQLite database, log ring-buffer,
    sliding-window multi-threaded crawler loop, and all modular plugins.
    """

    def __init__(self, data_dir="."):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)

        settings_path = os.path.join(self.data_dir, "duolingo_crawler_settings.json")
        self.settings_mgr = SettingsManager(settings_path)
        self.settings = self.settings_mgr.settings
        self.plugins = PluginManager(self.settings_mgr)

        db_path = self._resolve_db_path(self.settings.get("db_filename", "duolingo_network.db"))
        self.db = DatabaseManager(db_path)

        self.is_crawling = False
        self.stop_requested = False
        self.crawled_this_run = 0
        self.skipped_cached_this_run = 0
        self.current_depth = 0
        self.queue_current_depth = 0
        self.queue_size = 0
        self._crawl_start_ts = 0.0
        self._last_inspected_user = ""
        self._last_checkpoint_save_ts = 0.0
        self._queue_lock = threading.RLock()

        self.active_crawl_q = None
        self.active_visited = set()

        self.cached_db_users = 0
        self.cached_db_edges = 0
        self.cached_checkpoint_meta = {
            "exists": False,
            "start_username": "",
            "visited_count": 0,
            "queue_count": 0
        }

        self._log_lock = threading.Lock()
        self._logs = []
        self._log_base_idx = 0

        # Modular Subsystems & Plugins
        self.gephi = GephiStreamer(
            host=self.settings.get("gephi_host", "192.168.1.100"),
            port=self.settings.get("gephi_port", 8080),
            workspace=self.settings.get("gephi_workspace", "workspace1"),
            enabled=self.settings.get("gephi_streaming_enabled", False)
        )

        self.discord = DiscordManager(
            backend=self,
            webhook_enabled=self.settings.get("discord_webhook_enabled", False),
            webhook_url=self.settings.get("discord_webhook_url", ""),
            log_level=self.settings.get("discord_log_level", "milestones"),
            periodic_enabled=self.settings.get("discord_periodic_enabled", True),
            periodic_interval_sec=self.settings.get("discord_periodic_interval_sec", 120),
            periodic_profiles=self.settings.get("discord_periodic_profiles", 25),
            commands_enabled=self.settings.get("discord_commands_enabled", False),
            bot_token=self.settings.get("discord_bot_token", ""),
            channel_id=self.settings.get("discord_channel_id", ""),
            command_prefix=self.settings.get("discord_command_prefix", "/duo")
        )
        self.discord_commands = DiscordCommandRouter(self)
        self.cluster = ClusterManager(self)
        self.viewer = ProfileViewerPlugin(self)
        self.exporters = GraphExporterPlugin(self)
        self.backfill = StreakBackfillManager(self)

        self.sync_discord_config()
        self.sync_gephi_config()

        self.log(f"🌐 Duolingo Crawler Web Server initialized ({self.settings_mgr.last_migration_note})")
        self.log(f"📁 Persistent Data Directory: {os.path.abspath(self.data_dir)}")
        threading.Thread(target=self._startup_db_warmup, daemon=True).start()

    def _startup_db_warmup(self):
        try:
            self.db.warmup_caches(log_fn=self.log)
            self.refresh_cached_counts()
            self.refresh_checkpoint_cache_from_db()
        except Exception as e:
            self.log(f"[!] Database warmup warning: {e}")

    def refresh_cached_counts(self):
        try:
            u, e = self.db.get_counts()
            self.cached_db_users = u
            self.cached_db_edges = e
        except Exception:
            pass

    def refresh_checkpoint_cache_from_db(self):
        ckpt = self.db.load_crawl_checkpoint()
        if ckpt:
            self.cached_checkpoint_meta = {
                "exists": True,
                "start_username": ckpt["start_username"],
                "visited_count": len(ckpt["visited"]),
                "queue_count": len(ckpt["queue"])
            }
        else:
            self.cached_checkpoint_meta = {
                "exists": False,
                "start_username": "",
                "visited_count": 0,
                "queue_count": 0
            }

    def _save_checkpoint_to_db(self, start_username, crawl_q, visited, force=False):
        q_len = len(crawl_q)
        self.cached_checkpoint_meta = {
            "exists": bool(q_len > 0),
            "start_username": start_username,
            "visited_count": len(visited),
            "queue_count": q_len
        }
        now = time.time()
        if force or (now - self._last_checkpoint_save_ts >= 30.0):
            self.db.save_crawl_checkpoint(start_username, crawl_q.to_list(), visited)
            self._last_checkpoint_save_ts = now

    def _clear_checkpoint_in_db(self):
        self.db.clear_crawl_checkpoint()
        self.cached_checkpoint_meta = {
            "exists": False,
            "start_username": "",
            "visited_count": 0,
            "queue_count": 0
        }

    def _resolve_db_path(self, db_filename):
        clean_name = (db_filename or "duolingo_network.db").strip()
        if os.path.isabs(clean_name):
            return clean_name
        return os.path.join(self.data_dir, clean_name)

    @staticmethod
    def _should_echo_to_docker_stdout(raw_message):
        """
        Determines whether a backend event should also be echoed to `docker logs`.
        Echoes server lifecycle events, database warmup, plugin toggles, errors, and
        major crawl state changes while filtering out noisy per-profile inspection lines.
        """
        msg = (raw_message or "").strip()
        if not msg or msg.startswith("===="):
            return False

        if "Inspecting '" in msg or msg.startswith("-> Found ") or msg.startswith("  -> Found "):
            return False
        if "[⏭️ Cached]" in msg:
            return False
        if "] [🌐 " in msg and "Crawled '" in msg:
            return False
        if msg.startswith("[🌐 Worker #"):
            return False

        return True

    def log(self, message):
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] {message}"
        with self._log_lock:
            self._logs.append(line)
            if len(self._logs) > 4000:
                trim = len(self._logs) - 3000
                self._logs = self._logs[trim:]
                self._log_base_idx += trim
        if self._should_echo_to_docker_stdout(message):
            docker_web_log(message, level="SERVER")
        if self.plugins.is_enabled("discord"):
            self.discord.enqueue_log(line, raw_message=message)

    def clear_logs(self):
        with self._log_lock:
            self._log_base_idx += len(self._logs)
            self._logs.clear()

    def get_logs_since(self, cursor_idx):
        with self._log_lock:
            if cursor_idx < self._log_base_idx:
                cursor_idx = self._log_base_idx
            offset = cursor_idx - self._log_base_idx
            new_lines = self._logs[offset:]
            next_cursor = self._log_base_idx + len(self._logs)
            return new_lines, next_cursor

    def toggle_plugin(self, plugin_id, enabled):
        ok = self.plugins.set_plugin_state(plugin_id, enabled)
        if ok:
            self.settings = self.settings_mgr.settings
            self.sync_gephi_config()
            self.sync_discord_config()
            self.cluster._wake_event.set()
            state_str = "ENABLED" if enabled else "DISABLED"
            self.log(f"[🧩 Plugin] '{plugin_id}' is now {state_str}.")
        return ok

    def update_settings(self, new_data):
        old_db = self.settings.get("db_filename")
        old_mode = self.settings.get("cluster_mode")
        self.settings_mgr.save(new_data)
        self.settings = self.settings_mgr.settings

        new_db = self.settings.get("db_filename")
        if new_db and new_db != old_db:
            self.db.close()
            self.db = DatabaseManager(self._resolve_db_path(new_db))
            self.db.warmup_caches(log_fn=self.log)
            self.refresh_cached_counts()
            self.refresh_checkpoint_cache_from_db()

        if self.settings.get("cluster_mode") != old_mode:
            self.cluster.worker_manually_paused = False
            self.cluster._wake_event.set()

        self.sync_gephi_config()
        self.sync_discord_config()

    def reset_settings(self):
        self.settings = self.settings_mgr.reset_to_defaults()
        self.sync_gephi_config()
        self.sync_discord_config()
        self.log("[i] Reset all settings to factory defaults.")
        return self.settings

    def sync_gephi_config(self):
        plugin_on = self.plugins.is_enabled("gephi")
        self.gephi.configure(
            host=self.settings.get("gephi_host", "192.168.1.100"),
            port=self.settings.get("gephi_port", 8080),
            workspace=self.settings.get("gephi_workspace", "workspace1"),
            enabled=plugin_on and self.settings.get("gephi_streaming_enabled", False)
        )

    def sync_discord_config(self):
        plugin_on = self.plugins.is_enabled("discord")
        self.discord.configure(
            webhook_enabled=plugin_on and self.settings.get("discord_webhook_enabled", False),
            webhook_url=self.settings.get("discord_webhook_url", ""),
            log_level=self.settings.get("discord_log_level", "milestones"),
            periodic_enabled=plugin_on and self.settings.get("discord_periodic_enabled", True),
            periodic_interval_sec=self.settings.get("discord_periodic_interval_sec", 120),
            periodic_profiles=self.settings.get("discord_periodic_profiles", 25),
            commands_enabled=plugin_on and self.settings.get("discord_commands_enabled", False),
            bot_token=self.settings.get("discord_bot_token", ""),
            channel_id=self.settings.get("discord_channel_id", ""),
            command_prefix=self.settings.get("discord_command_prefix", "/duo")
        )

    def queue_periodic_discord_update(self, trigger_reason="Periodic Update"):
        self.discord_commands.queue_periodic_discord_update(trigger_reason=trigger_reason)

    def handle_discord_command(self, raw_command_text, author_name="Discord"):
        return self.discord_commands.handle_command(raw_command_text, author_name=author_name)

    def start_backfill_streaks(self):
        return self.backfill.start_backfill_streaks()

    def lookup_profile(self, username):
        return self.viewer.lookup_profile(username)

    def export_gexf_bytes(self):
        return self.exporters.export_gexf_bytes()

    def export_graphml_bytes(self):
        return self.exporters.export_graphml_bytes()

    def export_csv_bytes(self):
        return self.exporters.export_csv_bytes()

    def export_html_bytes(self):
        return self.exporters.export_html_bytes()

    def _format_stop_rule_summary(self):
        cfg = self.settings
        if cfg.get("infinite_crawl"):
            return "♾️ Infinite Crawl (Runs until stopped)"
        use_d = cfg.get("use_depth_limit", True)
        use_p = cfg.get("use_profiles_limit", True)
        max_d = cfg.get("max_depth", 2)
        max_p = cfg.get("max_profiles", 15)
        if use_d and use_p:
            return f"Depth `{max_d}` OR `{max_p}` New Profiles"
        if use_d:
            return f"Max Depth `{max_d}` ONLY"
        if use_p:
            return f"Max Profiles `{max_p}` ONLY"
        return "♾️ No limits active"

    def start_crawl(self, resume=False):
        if self.cluster.get_effective_mode() == "worker":
            primary_url = (self.settings.get("cluster_primary_url") or "").strip()
            if not primary_url:
                return False, "Please enter your Primary Server's Tailscale URL (e.g. http://100.118.216.8:8000)."
            self.cluster.wake_local_worker()
            self.log(f"[🔗 Cluster] Worker Node linked to {primary_url} and ready.")
            return True, f"Worker Node active and linked to {primary_url}."

        if self.is_crawling:
            return False, "A crawl is already running."

        start_user = self.settings.get("start_username", "").strip()
        if not resume and not start_user:
            return False, "Please enter a starting Duolingo username."

        saved_state = None
        if resume:
            saved_state = self.db.load_crawl_checkpoint()
            if not saved_state:
                return False, "No saved crawl checkpoint found in database."

        self.is_crawling = True
        self.stop_requested = False
        self._crawl_start_ts = time.time()
        self.discord.reset_periodic_timer()
        t = threading.Thread(target=self._run_crawl_loop, args=(saved_state,), daemon=True)
        t.start()

        # Automatically wake and start any connected Tailscale Worker Nodes
        self.cluster.notify_workers_master_started()
        return True, "Crawl started on Master Node (and signaled connected Worker Nodes)."

    def stop_crawl(self):
        if self.cluster.get_effective_mode() == "worker":
            self.cluster.pause_local_worker(manual=True)
            self.log("[⏸️ Cluster] Worker Node manually paused. (Will resume when you click Start or when Master starts a crawl.)")
            return True, "Worker Node paused."

        if not self.is_crawling:
            return False, "No crawl is currently running."
        self.stop_requested = True
        self.cluster.notify_workers_master_stopped()
        self.log("[i] Stop requested... finishing current profile, pausing worker nodes, and saving queue checkpoint.")
        return True, "Stop signal sent to Master and Worker nodes."

    def clear_database(self):
        if self.is_crawling:
            return False, "Please stop the active crawl before clearing the database."
        self.db.clear_database()
        self.refresh_cached_counts()
        self.refresh_checkpoint_cache_from_db()
        self.crawled_this_run = 0
        self.current_depth = 0
        self.queue_current_depth = 0
        self.queue_size = 0
        self.log("[🗑] Cleared all users, follow relationships, and checkpoints from SQLite database.")
        return True, "SQLite database cleared."

    @staticmethod
    def _peek_next_from_queue(crawl_q, order_mode):
        return crawl_q.peek(order_mode)

    @staticmethod
    def _pop_next_from_queue(crawl_q, order_mode):
        return crawl_q.pop(order_mode)

    def _run_crawl_loop(self, resume_state=None):
        cfg = self.settings
        start_username = cfg.get("start_username", "DuoOwl").strip()
        direction_mode = cfg.get("crawl_direction", "both")
        order_mode = cfg.get("crawl_order_mode", "lowest_depth_first")
        is_infinite = bool(cfg.get("infinite_crawl", False))
        use_depth = (not is_infinite) and bool(cfg.get("use_depth_limit", True))
        use_profiles = (not is_infinite) and bool(cfg.get("use_profiles_limit", True))
        max_depth = int(cfg.get("max_depth", 2))
        max_profiles = int(cfg.get("max_profiles", 15))
        skip_scanned = bool(cfg.get("skip_scanned_profiles", True))
        num_workers = max(1, min(64, int(cfg.get("crawl_workers", 8) or 8)))
        use_sim = bool(cfg.get("use_simulation", False))
        jwt_token = cfg.get("jwt_token", "").strip()
        delay_sec = max(0.0, float(cfg.get("request_delay_sec", 0.05) or 0.0))

        self.sync_gephi_config()
        self.sync_discord_config()
        gephi_plugin_on = self.plugins.is_enabled("gephi")
        discord_plugin_on = self.plugins.is_enabled("discord")

        client = DuolingoClient(jwt_token=jwt_token, use_simulation=use_sim, pool_maxsize=max(64, num_workers * 6))

        try:
            self.log("====================================================")
            if resume_state:
                start_username = resume_state.get("start_username") or start_username
                crawl_q = CrawlQueue(resume_state["queue"])
                visited = set(resume_state["visited"])
                self.log(f"Resuming crawl originally started from: '{start_username}'")
                self.log(f"Restored Checkpoint: {len(visited)} already visited | {len(crawl_q)} in queue")
            else:
                self._clear_checkpoint_in_db()
                crawl_q = CrawlQueue([(start_username, 0)])
                visited = set()
                self.log(f"Starting new crawl from: '{start_username}'")

            self.active_crawl_q = crawl_q
            self.active_visited = visited
            self.cluster.clear_leases()

            self.log(f"Direction: {direction_mode.upper()} | Threads: {num_workers} | Sim: {'ON' if use_sim else 'OFF'}")
            self.log(f"Order Mode: {order_mode} | Skip Scanned: {'ON' if skip_scanned else 'OFF'}")
            if gephi_plugin_on and self.gephi.enabled:
                self.log(f"Live Gephi Stream: ON -> http://{self.gephi.host}:{self.gephi.port}/{self.gephi.workspace}")

            if not use_sim and not client.has_jwt:
                self.log("[!] WARNING: No JWT Token provided in Settings! Duolingo blocks follower/following lists without a token.")

            self.log("====================================================")

            self.crawled_this_run = 0
            self.skipped_cached_this_run = 0
            self._crawl_start_ts = time.time()
            self._last_inspected_user = start_username
            self.queue_size = len(crawl_q)
            start_min_d = crawl_q.min_depth() or 0
            self.current_depth = start_min_d
            self.queue_current_depth = crawl_q.count_at_depth(start_min_d)
            last_completed_depth = None
            periodic_prof_step = int(cfg.get("discord_periodic_profiles", 25) or 0)

            if discord_plugin_on and self.discord.webhook_enabled and self.discord.log_level in ("milestones", "normal", "verbose"):
                start_fields = [
                    {"name": "🎯 Start Target", "value": f"`@{start_username}`", "inline": True},
                    {"name": "🧭 Direction & Order", "value": f"`{direction_mode.upper()}` • `{order_mode}`", "inline": True},
                    {"name": "🛑 Stop Rule", "value": self._format_stop_rule_summary(), "inline": True},
                    {"name": f"🎯 Depth {self.current_depth} Queue", "value": f"**{self.queue_current_depth:,}** profiles", "inline": True},
                    {"name": "📋 Total Queue", "value": f"**{len(crawl_q):,}** profiles", "inline": True},
                    {"name": "🗄️ Total DB Size", "value": f"**{self.cached_db_users:,}** Users • **{self.cached_db_edges:,}** Follows", "inline": True}
                ]
                self.discord.enqueue_embed(
                    title="⏯️ Duolingo Crawl Resumed" if resume_state else "🚀 Duolingo Crawl Started",
                    description=(
                        f"Restored **{len(visited):,}** visited profiles with **{len(crawl_q):,}** queued neighbors."
                        if resume_state else f"Beginning graph traversal from **@{start_username}**."
                    ),
                    color=0x1CB0F6 if resume_state else 0x58CC02,
                    fields=start_fields
                )

            def _process_single_profile(current_user, current_depth, my_run_num, known_uid=""):
                prog_label = f"{my_run_num}/{max_profiles}" if use_profiles else f"{my_run_num}/∞"
                with self._queue_lock:
                    rem_in_depth = crawl_q.count_at_depth(current_depth)
                self.log(f"[{prog_label}] Inspecting '{current_user}' (Depth {current_depth} | {rem_in_depth:,} left in Depth {current_depth})...")

                user_info, followers_list, following_list = client.fetch_profile_and_connections(
                    current_user, mode=direction_mode, log_fn=self.log, known_user_id=known_uid
                )
                if delay_sec > 0:
                    time.sleep(delay_sec / max(1, num_workers))
                return current_user, current_depth, my_run_num, user_info, followers_list, following_list

            in_flight = set()
            reached_depth_limit = False

            with ThreadPoolExecutor(max_workers=num_workers) as worker_pool:
                while (len(crawl_q) > 0 or in_flight or self.cluster.in_flight_count() > 0) and not self.stop_requested:
                    self.cluster.reclaim_expired_leases()
                    if use_profiles and (self.crawled_this_run + len(in_flight)) >= max_profiles and not in_flight:
                        self.log(f"[i] Reached Max Profiles limit ({max_profiles}). Stopping crawl.")
                        break

                    if order_mode == "lowest_depth_first" and not in_flight:
                        min_q_depth = crawl_q.min_depth()
                    else:
                        min_q_depth = self.current_depth if in_flight else crawl_q.min_depth()

                    while len(in_flight) < num_workers and len(crawl_q) > 0 and not self.stop_requested:
                        if use_profiles and (self.crawled_this_run + len(in_flight)) >= max_profiles:
                            break
                        if order_mode == "lowest_depth_first" and min_q_depth is not None:
                            if crawl_q.min_depth() != min_q_depth:
                                break

                        candidate_user, candidate_depth = self._peek_next_from_queue(crawl_q, order_mode)
                        if candidate_user is None:
                            break
                        if use_depth and candidate_depth > max_depth:
                            if order_mode == "lowest_depth_first" and not in_flight:
                                self.log(
                                    f"[i] Reached Max Depth limit ({max_depth}). "
                                    f"Preserving {len(crawl_q)} outer-depth profiles in checkpoint queue for future depth expansion."
                                )
                                reached_depth_limit = True
                                break
                            else:
                                self._pop_next_from_queue(crawl_q, order_mode)
                                continue

                        current_user, current_depth = self._pop_next_from_queue(crawl_q, order_mode)
                        if current_user is None:
                            break
                        low_user = current_user.lower()
                        if low_user in visited or self.cluster.is_leased(low_user):
                            continue

                        if order_mode == "lowest_depth_first" and last_completed_depth is not None and current_depth > last_completed_depth:
                            if not in_flight:
                                self._save_checkpoint_to_db(start_username, crawl_q, visited, force=True)
                                self.log(f"[✔] Completed all queued profiles at Depth {last_completed_depth} -> advancing to Depth {current_depth}.")
                                if discord_plugin_on and self.discord.webhook_enabled and self.discord.log_level in ("milestones", "normal", "verbose"):
                                    next_depth_q = crawl_q.count_at_depth(current_depth) + 1
                                    depth_fields = [
                                        {"name": "🆕 Crawled This Run", "value": f"**{self.crawled_this_run:,}** profiles", "inline": True},
                                        {"name": "⏭️ Cached Pass-Overs", "value": f"**{self.skipped_cached_this_run:,}** accounts", "inline": True},
                                        {"name": f"🎯 Depth {current_depth} Queue", "value": f"**{next_depth_q:,}** at Depth {current_depth}", "inline": True},
                                        {"name": "📋 Total Queue", "value": f"**{len(crawl_q):,}** total", "inline": True},
                                        {"name": "🗄️ Total DB Network", "value": f"**{self.cached_db_users:,}** Users • **{self.cached_db_edges:,}** Follows", "inline": False}
                                    ]
                                    cluster_md = self.cluster.format_cluster_speeds_markdown()
                                    if cluster_md:
                                        depth_fields.append({"name": "🌐 Cluster Server Speeds (Profiles/Min)", "value": cluster_md, "inline": False})
                                    self.discord.enqueue_embed(
                                        title=f"🎯 Depth {last_completed_depth} Completed!",
                                        description=f"Advancing crawler to **Depth {current_depth}**.",
                                        color=0x58CC02,
                                        fields=depth_fields
                                    )
                                last_completed_depth = current_depth
                                min_q_depth = current_depth
                        elif last_completed_depth is None:
                            last_completed_depth = current_depth

                        self.current_depth = current_depth

                        if skip_scanned:
                            cached = self.db.get_cached_scanned_user(current_user)
                            if cached is not None:
                                visited.add(low_user)
                                actual_username = cached["username"]
                                visited.add(actual_username.lower())
                                self.skipped_cached_this_run += 1

                                cached_followers = cached["followers"]
                                cached_following = cached["following"]
                                gephi_batch = []

                                if gephi_plugin_on and self.gephi.enabled:
                                    raw_profile = cached.get("raw_data") or {}
                                    node_role = "start" if (current_depth == 0 and actual_username.lower() == start_username.lower()) else "inspected"
                                    ev = self.gephi.build_node_event(
                                        username=actual_username,
                                        display_name=raw_profile.get("name") or actual_username,
                                        user_id=cached.get("user_id", ""),
                                        streak=cached.get("streak", 0),
                                        total_xp=raw_profile.get("totalXp", 0),
                                        learning_language=raw_profile.get("learningLanguage", "unknown"),
                                        role=node_role,
                                        depth=current_depth
                                    )
                                    if ev:
                                        gephi_batch.append(ev)

                                if direction_mode in ("followers", "both"):
                                    for f_name in cached_followers:
                                        if gephi_plugin_on and self.gephi.enabled:
                                            gephi_batch.extend(self.gephi.build_edge_events(f_name, actual_username))
                                        crawl_q.enqueue(f_name, current_depth + 1, visited)

                                if direction_mode in ("following", "both"):
                                    for f_name in cached_following:
                                        if gephi_plugin_on and self.gephi.enabled:
                                            gephi_batch.extend(self.gephi.build_edge_events(actual_username, f_name))
                                        crawl_q.enqueue(f_name, current_depth + 1, visited)

                                if gephi_plugin_on and self.gephi.enabled and gephi_batch:
                                    self.gephi.stream_events_if_enabled(gephi_batch, log_fn=self.log)

                                self.queue_size = len(crawl_q)
                                self.queue_current_depth = crawl_q.count_at_depth(current_depth)
                                self.log(
                                    f"[⏭️ Cached] Passed over '{actual_username}' (Depth {current_depth}) — "
                                    f"loaded {len(cached_followers)} followers & {len(cached_following)} following from DB."
                                )
                                self._save_checkpoint_to_db(start_username, crawl_q, visited, force=False)
                                continue

                        visited.add(low_user)
                        self.crawled_this_run += 1
                        my_run_num = self.crawled_this_run
                        self.queue_size = len(crawl_q)
                        self.queue_current_depth = crawl_q.count_at_depth(current_depth)
                        known_uid = self.db.get_known_user_id(current_user)

                        fut = worker_pool.submit(
                            _process_single_profile, current_user, current_depth, my_run_num, known_uid
                        )
                        in_flight.add(fut)

                    if reached_depth_limit and not in_flight:
                        break

                    if in_flight:
                        done, in_flight = wait(in_flight, timeout=0.25, return_when=FIRST_COMPLETED)
                        db_steps_batch = []
                        gephi_batch = []
                        neighbors_to_enqueue = []
                        trigger_periodic = False

                        for fut in done:
                            try:
                                c_user, c_depth, run_num, user_info, followers_list, following_list = fut.result()
                            except Exception as e:
                                self.log(f"[!] Worker thread exception: {e}")
                                continue

                            if not user_info:
                                self.log(f"  -> User '{c_user}' not found. Skipping.")
                                continue

                            actual_username = user_info["username"]
                            user_id = user_info["user_id"]
                            streak = user_info["streak"]
                            raw_profile = user_info.get("raw_data", {})

                            if direction_mode in ("followers", "both"):
                                self.log(f"  -> [{actual_username}] Found {len(followers_list)} followers (Streak: {streak}).")
                            if direction_mode in ("following", "both"):
                                self.log(f"  -> [{actual_username}] Found {len(following_list)} following (Streak: {streak}).")

                            db_steps_batch.append({
                                "center_user": actual_username,
                                "center_id": user_id,
                                "center_streak": streak,
                                "center_raw": raw_profile,
                                "center_depth": c_depth,
                                "followers_list": followers_list,
                                "following_list": following_list
                            })
                            neighbors_to_enqueue.append((actual_username, c_depth + 1, followers_list, following_list))

                            if gephi_plugin_on and self.gephi.enabled:
                                node_role = "start" if (c_depth == 0 and actual_username.lower() == start_username.lower()) else "inspected"
                                ev = self.gephi.build_node_event(
                                    username=actual_username,
                                    display_name=raw_profile.get("name") or actual_username,
                                    user_id=user_id,
                                    streak=streak,
                                    total_xp=raw_profile.get("totalXp", 0),
                                    learning_language=raw_profile.get("learningLanguage", "unknown"),
                                    role=node_role,
                                    depth=c_depth
                                )
                                if ev:
                                    gephi_batch.append(ev)
                                for f_item in followers_list:
                                    f_name = f_item["username"]
                                    f_raw = f_item.get("raw_data") or {}
                                    ev = self.gephi.build_node_event(
                                        username=f_name,
                                        display_name=f_raw.get("name") or f_raw.get("displayName") or f_name,
                                        user_id=f_item.get("user_id", ""),
                                        streak=extract_best_streak(f_raw, 0),
                                        total_xp=f_raw.get("totalXp", 0),
                                        learning_language=f_raw.get("learningLanguage", "unknown"),
                                        role="discovered",
                                        depth=c_depth + 1
                                    )
                                    if ev:
                                        gephi_batch.append(ev)
                                    gephi_batch.extend(self.gephi.build_edge_events(f_name, actual_username))
                                for f_item in following_list:
                                    f_name = f_item["username"]
                                    f_raw = f_item.get("raw_data") or {}
                                    ev = self.gephi.build_node_event(
                                        username=f_name,
                                        display_name=f_raw.get("name") or f_raw.get("displayName") or f_name,
                                        user_id=f_item.get("user_id", ""),
                                        streak=extract_best_streak(f_raw, 0),
                                        total_xp=f_raw.get("totalXp", 0),
                                        learning_language=f_raw.get("learningLanguage", "unknown"),
                                        role="discovered",
                                        depth=c_depth + 1
                                    )
                                    if ev:
                                        gephi_batch.append(ev)
                                    gephi_batch.extend(self.gephi.build_edge_events(actual_username, f_name))

                            if (
                                periodic_prof_step > 0
                                and run_num > 0
                                and (run_num % periodic_prof_step == 0)
                            ):
                                trigger_periodic = True

                        if db_steps_batch:
                            # Commit all simultaneously completed futures in ONE SQLite transaction
                            self.db.save_multi_crawl_steps_batch(db_steps_batch)
                            self.refresh_cached_counts()

                        with self._queue_lock:
                            for actual_u, next_d, fwers, fwing in neighbors_to_enqueue:
                                visited.add(actual_u.lower())
                                self._last_inspected_user = actual_u
                                for f_item in fwers:
                                    crawl_q.enqueue(f_item["username"], next_d, visited)
                                for f_item in fwing:
                                    crawl_q.enqueue(f_item["username"], next_d, visited)
                            self.queue_size = len(crawl_q)
                            self.queue_current_depth = crawl_q.count_at_depth(self.current_depth)
                            self._save_checkpoint_to_db(start_username, crawl_q, visited, force=False)

                        if gephi_plugin_on and self.gephi.enabled and gephi_batch:
                            self.gephi.stream_events_if_enabled(gephi_batch, log_fn=self.log)

                        if (
                            trigger_periodic
                            and discord_plugin_on
                            and self.discord.webhook_enabled
                            and self.discord.periodic_enabled
                            and self.discord.log_level != "off"
                        ):
                            self.discord.reset_periodic_timer()
                            self.queue_periodic_discord_update(trigger_reason=f"Every {periodic_prof_step} Profiles")
                    elif self.cluster.in_flight_count() > 0:
                        time.sleep(0.15)

            self.refresh_cached_counts()
            total_users, total_edges = self.cached_db_users, self.cached_db_edges
            if len(crawl_q) > 0:
                self._save_checkpoint_to_db(start_username, crawl_q, visited, force=True)
                self.log(
                    f"[⏯] Crawl paused/stopped. Checkpoint saved ({len(visited)} visited, "
                    f"{len(crawl_q)} remaining in queue). Click 'Resume Crawl' anytime (or increase Max Depth to expand further)."
                )
                if discord_plugin_on and self.discord.webhook_enabled and self.discord.log_level in ("milestones", "normal", "verbose"):
                    rem_d = crawl_q.min_depth() or self.current_depth
                    pause_fields = [
                        {"name": "🆕 Crawled (Run)", "value": f"**{self.crawled_this_run:,}**", "inline": True},
                        {"name": f"🎯 Depth {rem_d} Queue", "value": f"**{crawl_q.count_at_depth(rem_d):,}**", "inline": True},
                        {"name": "📋 Total Queue", "value": f"**{len(crawl_q):,}**", "inline": True},
                        {"name": "🗄️ Total DB Network", "value": f"**{total_users:,}** Users • **{total_edges:,}** Follows", "inline": False}
                    ]
                    cluster_md = self.cluster.format_cluster_speeds_markdown()
                    if cluster_md:
                        pause_fields.append({"name": "🌐 Cluster Server Speeds (Profiles/Min)", "value": cluster_md, "inline": False})
                    self.discord.enqueue_embed(
                        title="⏸️ Duolingo Crawl Paused & Checkpointed",
                        description=(
                            f"Crawled **{self.crawled_this_run:,}** new profiles this session "
                            f"(passed over **{self.skipped_cached_this_run:,}** cached accounts).\n"
                            f"**{len(crawl_q):,}** profiles remain in the checkpoint queue."
                        ),
                        color=0xF59E0B,
                        fields=pause_fields
                    )
            else:
                self._clear_checkpoint_in_db()
                self.log(f"[✔] Crawl finished! Database holds {total_users} users and {total_edges} follow arrows.")
                if discord_plugin_on and self.discord.webhook_enabled and self.discord.log_level in ("milestones", "normal", "verbose"):
                    finish_fields = [
                        {"name": "🆕 Crawled (Run)", "value": f"**{self.crawled_this_run:,}**", "inline": True},
                        {"name": "⏭️ Cached Pass-Overs", "value": f"**{self.skipped_cached_this_run:,}**", "inline": True},
                        {"name": "🗄️ Total DB Network", "value": f"**{total_users:,}** Users • **{total_edges:,}** Follows", "inline": False}
                    ]
                    cluster_md = self.cluster.format_cluster_speeds_markdown()
                    if cluster_md:
                        finish_fields.append({"name": "🌐 Cluster Server Speeds (Profiles/Min)", "value": cluster_md, "inline": False})
                    self.discord.enqueue_embed(
                        title="✅ Duolingo Crawl Finished!",
                        description=(
                            f"Completed all queued profiles! Crawled **{self.crawled_this_run:,}** new profiles "
                            f"and passed over **{self.skipped_cached_this_run:,}** cached accounts."
                        ),
                        color=0x58CC02,
                        fields=finish_fields
                    )
        finally:
            self.is_crawling = False
            self.active_crawl_q = None
            self.cluster.notify_workers_master_stopped()


def main():
    host = os.environ.get("DUO_HOST", "0.0.0.0")
    port = int(os.environ.get("DUO_PORT", "8000"))
    data_dir = os.environ.get("DUO_DATA_DIR", ".")

    backend = CrawlerWebBackend(data_dir=data_dir)
    start_web_server(backend, host=host, port=port)


if __name__ == "__main__":
    main()