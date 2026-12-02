# File: cluster.py
"""
Tailscale Multi-Computer Distributed Crawler Plugin
===================================================
Coordinates high-speed distributed crawling across 2 or more computers over Tailscale:
  - Primary Coordinator Mode: Leases large batches of unvisited profiles (along with
    known numeric `user_id`s for 1-RTT fetching), automatically wakes/starts connected
    Worker Nodes, and commits multi-profile worker batches in a single SQLite transaction.
  - Tailscale Worker Node Mode: Runs a non-stop sliding-window thread pool (up to 64
    threads) with double-buffered task prefetching and asynchronous gzip-compressed
    background result submission so worker threads never sit idle during Tailscale I/O.
"""

from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import gzip
import json
import os
import queue
import threading
import time
import requests
from requests.adapters import HTTPAdapter

from duolingo_client import DuolingoClient


class ClusterManager:
    """
    Plugin managing multi-computer coordination over Tailscale or LAN.
    Can be completely disabled via `plugin_cluster_enabled = False`.
    """

    LEASE_TIMEOUT_SEC = 90.0

    def __init__(self, backend):
        self.backend = backend
        self.lock = threading.RLock()
        # low_username -> (username, depth, worker_name, leased_at_ts)
        self.cluster_leases = {}
        # worker_name -> {"ip": str, "port": int, "last_seen": float, "crawled": int, "started_at": float|None}
        self.cluster_workers = {}

        # Worker auto-start / standby state
        self.worker_port = int(os.environ.get("DUO_PORT", "8000"))
        self.worker_manually_paused = False
        self.worker_standby_linked = False
        self._wake_event = threading.Event()

        self._http = requests.Session()
        adapter = HTTPAdapter(pool_connections=32, pool_maxsize=32)
        self._http.mount("http://", adapter)
        self._http.mount("https://", adapter)

        # Background daemon that keeps Worker Nodes linked in standby and auto-starts them with the Master Node
        self._daemon_thread = threading.Thread(target=self._auto_worker_daemon_loop, daemon=True)
        self._daemon_thread.start()

    def is_active(self):
        """Returns True if the Cluster plugin is enabled in PluginManager."""
        return self.backend.plugins.is_enabled("cluster")

    def get_effective_mode(self):
        """Returns 'primary' or 'worker' (always 'primary' if the cluster plugin is disabled)."""
        if not self.is_active():
            return "primary"
        return (self.backend.settings.get("cluster_mode") or "primary").strip().lower()

    def wake_local_worker(self):
        """Unpauses the local Worker Node and wakes its polling loop immediately."""
        self.worker_manually_paused = False
        self.backend.stop_requested = False
        self._wake_event.set()

    def pause_local_worker(self, manual=True):
        """Pauses the local Worker Node (either manually or when Master stops)."""
        if manual:
            self.worker_manually_paused = True
        self.backend.stop_requested = True
        self.backend.is_crawling = False
        self._wake_event.set()

    def notify_workers_master_started(self):
        """
        Pushes an immediate wake-up signal (`POST /api/cluster/wake`) to all known
        Tailscale Worker Nodes when a crawl starts or resumes on the Master Node.
        """
        if not self.is_active() or self.get_effective_mode() != "primary":
            return

        with self.lock:
            targets = [
                (wname, info.get("ip", ""), int(info.get("port") or 8000))
                for wname, info in self.cluster_workers.items()
                if info.get("ip")
            ]

        if not targets:
            return

        secret = (self.backend.settings.get("cluster_secret") or "").strip()

        def _push_wake():
            for wname, wip, wport in targets:
                try:
                    url = f"http://{wip}:{wport}/api/cluster/wake"
                    resp = self._http.post(url, json={"secret": secret}, timeout=3)
                    if resp.status_code == 200:
                        self.backend.log(f"[🌐 Cluster] Sent auto-start signal to worker '{wname}' ({wip}:{wport}).")
                except Exception:
                    pass

        threading.Thread(target=_push_wake, daemon=True).start()

    def notify_workers_master_stopped(self):
        """
        Notifies connected Tailscale Worker Nodes (`POST /api/cluster/sleep`) when the
        Master Node stops or pauses a crawl so they immediately return to Standby mode.
        """
        if not self.is_active() or self.get_effective_mode() != "primary":
            return

        with self.lock:
            targets = [
                (wname, info.get("ip", ""), int(info.get("port") or 8000))
                for wname, info in self.cluster_workers.items()
                if info.get("ip")
            ]

        if not targets:
            return

        secret = (self.backend.settings.get("cluster_secret") or "").strip()

        def _push_sleep():
            for _wname, wip, wport in targets:
                try:
                    url = f"http://{wip}:{wport}/api/cluster/sleep"
                    self._http.post(url, json={"secret": secret}, timeout=3)
                except Exception:
                    pass

        threading.Thread(target=_push_sleep, daemon=True).start()

    def clear_leases(self):
        """Clears all in-flight leases and resets per-run worker counters when starting a crawl."""
        with self.lock:
            self.cluster_leases.clear()
            for info in self.cluster_workers.values():
                info["crawled"] = 0
                info["started_at"] = None

    def in_flight_count(self):
        """Returns the number of profiles currently leased to remote Tailscale worker nodes."""
        if not self.is_active():
            return 0
        with self.lock:
            return len(self.cluster_leases)

    def is_leased(self, low_username):
        with self.lock:
            return low_username in self.cluster_leases

    def reclaim_expired_leases(self):
        """Re-queues any profiles leased to a remote Tailscale worker that disconnected or timed out."""
        if not self.is_active():
            return
        now = time.time()
        expired = []
        with self.lock:
            for low_u, (uname, depth, wname, ts) in list(self.cluster_leases.items()):
                if now - ts > self.LEASE_TIMEOUT_SEC:
                    expired.append((low_u, uname, depth, wname))
                    self.cluster_leases.pop(low_u, None)

        for low_u, uname, depth, wname in expired:
            with self.backend._queue_lock:
                if self.backend.active_crawl_q is not None and low_u not in self.backend.active_visited:
                    self.backend.active_crawl_q.enqueue(uname, depth, self.backend.active_visited)
            self.backend.log(f"[🌐 Cluster] Reclaimed timed-out lease for '{uname}' (Depth {depth}) from worker '{wname}'.")

    def get_telemetry(self):
        """Returns live telemetry and per-server profiles/minute rates for the Primary Server and all Tailscale Worker Nodes."""
        now = time.time()
        crawl_start = self.backend._crawl_start_ts or now
        total_elapsed = max(1.0, now - crawl_start) if self.backend.is_crawling or self.backend._crawl_start_ts else 1.0
        total_crawled = int(self.backend.crawled_this_run or 0)
        total_rate = (total_crawled / total_elapsed) * 60.0 if self.backend._crawl_start_ts else 0.0
        primary_name = self.backend.settings.get("cluster_node_name") or "Primary-Server"

        if not self.is_active():
            return {
                "enabled": False,
                "mode": "primary",
                "node_name": primary_name,
                "leased_in_flight": 0,
                "primary_crawled": total_crawled,
                "primary_rate_per_min": round(total_rate, 1),
                "total_rate_per_min": round(total_rate, 1),
                "worker_standby": False,
                "worker_paused": False,
                "workers": []
            }

        workers_list = []
        workers_total_crawled = 0
        with self.lock:
            in_flight_by_worker = {}
            for _low, (_u, _d, wname, _ts) in self.cluster_leases.items():
                in_flight_by_worker[wname] = in_flight_by_worker.get(wname, 0) + 1

            for wname, info in self.cluster_workers.items():
                age = int(now - info.get("last_seen", 0))
                w_crawled = int(info.get("crawled", 0))
                workers_total_crawled += w_crawled
                w_start = info.get("started_at") or crawl_start
                end_ts = now if self.backend.is_crawling else max(w_start + 1.0, info.get("last_seen", now))
                w_elapsed = max(1.0, end_ts - w_start)
                w_rate = (w_crawled / w_elapsed) * 60.0 if w_crawled > 0 else 0.0

                workers_list.append({
                    "node_name": wname,
                    "ip": info.get("ip", ""),
                    "port": info.get("port", 8000),
                    "crawled": w_crawled,
                    "rate_per_min": round(w_rate, 1),
                    "in_flight": in_flight_by_worker.get(wname, 0),
                    "last_seen_sec_ago": age,
                    "online": age < 30
                })

        primary_crawled = max(0, total_crawled - workers_total_crawled)
        primary_rate = (primary_crawled / total_elapsed) * 60.0 if (self.backend._crawl_start_ts and primary_crawled > 0) else 0.0

        return {
            "enabled": True,
            "mode": self.get_effective_mode(),
            "node_name": primary_name,
            "leased_in_flight": len(self.cluster_leases),
            "primary_crawled": primary_crawled,
            "primary_rate_per_min": round(primary_rate, 1),
            "total_rate_per_min": round(total_rate, 1),
            "worker_standby": bool(self.get_effective_mode() == "worker" and self.worker_standby_linked and not self.backend.is_crawling),
            "worker_paused": bool(self.worker_manually_paused),
            "workers": workers_list
        }

    def format_cluster_speeds_markdown(self):
        """
        Builds a formatted Discord Markdown summary of profiles/min for each server
        in the cluster (Primary Coordinator + every Tailscale Worker Node).
        Returns None if the cluster plugin is disabled or no worker nodes exist.
        """
        if not self.is_active():
            return None
        telemetry = self.get_telemetry()
        workers = telemetry.get("workers") or []
        if not workers:
            return None

        lines = [
            f"👑 **{telemetry['node_name']}** *(Primary)*: **{telemetry['primary_crawled']:,}** crawled • `{telemetry['primary_rate_per_min']:.1f} profiles/min`"
        ]
        for w in workers:
            dot = "🟢" if w["online"] else "⚪"
            lines.append(
                f"{dot} **{w['node_name']}** (`{w['ip']}`): **{w['crawled']:,}** crawled • "
                f"`{w['rate_per_min']:.1f} profiles/min` (`{w['in_flight']}` active)"
            )
        return "\n".join(lines)

    def lease_batch(self, payload, client_ip=""):
        """
        Coordinator Endpoint (POST /api/cluster/lease):
        Leases a batch of unvisited profiles (up to 128 at once, enriched with known
        numeric `user_id`s for 1-RTT fetching) from the Primary Coordinator's active queue
        to a remote Tailscale worker computer.
        """
        if not self.is_active():
            return {"ok": False, "message": "Tailscale Cluster plugin is disabled on this server."}

        secret = (self.backend.settings.get("cluster_secret") or "").strip()
        if secret and (payload.get("secret") or "").strip() != secret:
            return {"ok": False, "message": "Invalid cluster shared secret."}

        if (self.backend.settings.get("cluster_mode") or "primary") != "primary":
            return {"ok": False, "message": "Target node is configured as a Worker, not the Primary Coordinator."}

        worker_name = (payload.get("node_name") or client_ip or "Worker").strip()
        worker_port = int(payload.get("worker_port") or 8000)
        batch_size = max(1, min(128, int(payload.get("batch_size") or 16)))

        with self.lock:
            is_new_worker = worker_name not in self.cluster_workers
            w_entry = self.cluster_workers.setdefault(
                worker_name,
                {"ip": client_ip, "port": worker_port, "last_seen": time.time(), "crawled": 0, "started_at": None}
            )
            w_entry["ip"] = client_ip
            w_entry["port"] = worker_port
            w_entry["last_seen"] = time.time()
            if self.backend.is_crawling and w_entry.get("started_at") is None:
                w_entry["started_at"] = time.time()

        if is_new_worker:
            self.backend.log(
                f"[🌐 Cluster] Tailscale Worker Node '{worker_name}' ({client_ip}:{worker_port}) linked and ready!"
            )

        self.reclaim_expired_leases()

        cfg = self.backend.settings
        is_infinite = bool(cfg.get("infinite_crawl", False))
        use_depth = (not is_infinite) and bool(cfg.get("use_depth_limit", True))
        use_profiles = (not is_infinite) and bool(cfg.get("use_profiles_limit", True))
        max_depth = int(cfg.get("max_depth", 2))
        max_profiles = int(cfg.get("max_profiles", 15))
        order_mode = cfg.get("crawl_order_mode", "lowest_depth_first")
        skip_scanned = bool(cfg.get("skip_scanned_profiles", True))

        if not self.backend.is_crawling or self.backend.stop_requested or self.backend.active_crawl_q is None:
            return {
                "ok": True,
                "active": False,
                "tasks": [],
                "message": "Standing by — waiting for Primary Server to start or resume a crawl."
            }

        leased_tasks = []
        now = time.time()

        with self.backend._queue_lock:
            crawl_q = self.backend.active_crawl_q
            visited = self.backend.active_visited

            while len(leased_tasks) < batch_size and len(crawl_q) > 0:
                if use_profiles and (self.backend.crawled_this_run + len(self.cluster_leases)) >= max_profiles:
                    break

                candidate_user, candidate_depth = self.backend._peek_next_from_queue(crawl_q, order_mode)
                if candidate_user is None:
                    break
                if use_depth and candidate_depth > max_depth and order_mode == "lowest_depth_first":
                    break

                current_user, current_depth = self.backend._pop_next_from_queue(crawl_q, order_mode)
                if current_user is None:
                    break
                low_user = current_user.lower()
                if low_user in visited:
                    continue
                with self.lock:
                    if low_user in self.cluster_leases:
                        continue
                if use_depth and current_depth > max_depth:
                    continue

                # Handle cached pass-overs locally in <1ms so we never waste Tailscale worker bandwidth
                if skip_scanned:
                    cached = self.backend.db.get_cached_scanned_user(current_user)
                    if cached is not None:
                        visited.add(low_user)
                        actual_username = cached["username"]
                        visited.add(actual_username.lower())
                        self.backend.skipped_cached_this_run += 1
                        for f_name in cached["followers"]:
                            crawl_q.enqueue(f_name, current_depth + 1, visited)
                        for f_name in cached["following"]:
                            crawl_q.enqueue(f_name, current_depth + 1, visited)
                        continue

                known_uid = self.backend.db.get_known_user_id(current_user)
                with self.lock:
                    self.cluster_leases[low_user] = (current_user, current_depth, worker_name, now)
                leased_tasks.append({
                    "username": current_user,
                    "depth": current_depth,
                    "user_id": known_uid
                })

            self.backend.queue_size = len(crawl_q)
            self.backend.queue_current_depth = crawl_q.count_at_depth(self.backend.current_depth)

        return {
            "ok": True,
            "active": True,
            "tasks": leased_tasks,
            "crawl_direction": cfg.get("crawl_direction", "both"),
            "use_simulation": bool(cfg.get("use_simulation", False)),
            "jwt_token": cfg.get("jwt_token", ""),
            "request_delay_sec": float(cfg.get("request_delay_sec", 0.05))
        }

    def submit_results(self, payload, client_ip=""):
        """
        Coordinator Endpoint (POST /api/cluster/submit):
        Receives crawled profile results from a remote Tailscale worker computer,
        saves the entire batch in ONE single SQLite transaction, and enqueues all
        discovered neighbors under a single lock acquisition.
        """
        if not self.is_active():
            return {"ok": False, "message": "Tailscale Cluster plugin is disabled on this server."}

        secret = (self.backend.settings.get("cluster_secret") or "").strip()
        if secret and (payload.get("secret") or "").strip() != secret:
            return {"ok": False, "message": "Invalid cluster shared secret."}

        worker_name = (payload.get("node_name") or client_ip or "Worker").strip()
        results = payload.get("results") or []

        cfg = self.backend.settings
        is_infinite = bool(cfg.get("infinite_crawl", False))
        use_profiles = (not is_infinite) and bool(cfg.get("use_profiles_limit", True))
        max_profiles = int(cfg.get("max_profiles", 15))
        periodic_prof_step = int(cfg.get("discord_periodic_profiles", 25) or 0)
        start_username = cfg.get("start_username", "DuoOwl").strip()

        db_steps_batch = []
        neighbors_to_enqueue = []
        logs_to_emit = []
        trigger_periodic = False

        with self.lock:
            w_entry = self.cluster_workers.setdefault(
                worker_name,
                {"ip": client_ip, "port": 8000, "last_seen": time.time(), "crawled": 0, "started_at": time.time()}
            )
            w_entry["ip"] = client_ip
            w_entry["last_seen"] = time.time()
            if w_entry.get("started_at") is None:
                w_entry["started_at"] = time.time()
            for item in results:
                req_u = (item.get("requested_username") or "").strip().lower()
                if req_u:
                    self.cluster_leases.pop(req_u, None)

        if not self.backend.is_crawling or self.backend.active_crawl_q is None:
            return {"ok": True, "committed": 0}

        with self.backend._queue_lock:
            visited = self.backend.active_visited
            for item in results:
                current_user = (item.get("requested_username") or "").strip()
                low_user = current_user.lower()
                current_depth = int(item.get("depth") or 0)

                if item.get("error") or not item.get("user_info"):
                    visited.add(low_user)
                    err_txt = item.get("error") or "User not found"
                    logs_to_emit.append(f"[🌐 {worker_name}] Warning on '{current_user}': {err_txt}")
                    continue

                user_info = item["user_info"]
                followers_list = item.get("followers") or []
                following_list = item.get("following") or []
                actual_username = user_info.get("username") or current_user
                user_id = user_info.get("user_id") or ""
                streak = int(user_info.get("streak") or 0)
                raw_profile = user_info.get("raw_data") or {}

                if low_user in visited and actual_username.lower() in visited:
                    continue
                visited.add(low_user)
                visited.add(actual_username.lower())

                self.backend.crawled_this_run += 1
                my_run_num = self.backend.crawled_this_run
                self.backend._last_inspected_user = f"{actual_username} (via {worker_name})"
                if current_depth > self.backend.current_depth:
                    self.backend.current_depth = current_depth

                db_steps_batch.append({
                    "center_user": actual_username,
                    "center_id": user_id,
                    "center_streak": streak,
                    "center_raw": raw_profile,
                    "center_depth": current_depth,
                    "followers_list": followers_list,
                    "following_list": following_list
                })
                neighbors_to_enqueue.append((current_depth + 1, followers_list, following_list))

                prog_label = f"{my_run_num}/{max_profiles}" if use_profiles else f"{my_run_num}/∞"
                logs_to_emit.append(
                    f"[{prog_label}] [🌐 {worker_name}] Crawled '{actual_username}' (Depth {current_depth} | "
                    f"{len(followers_list)} followers, {len(following_list)} following, Streak: {streak})"
                )

                if (
                    periodic_prof_step > 0
                    and my_run_num > 0
                    and (my_run_num % periodic_prof_step == 0)
                ):
                    trigger_periodic = True

        committed = len(db_steps_batch)
        if committed > 0:
            with self.lock:
                self.cluster_workers[worker_name]["crawled"] = (
                    self.cluster_workers[worker_name].get("crawled", 0) + committed
                )

            # Commit all profiles in the batch in ONE single SQLite transaction!
            self.backend.db.save_multi_crawl_steps_batch(db_steps_batch)
            self.backend.refresh_cached_counts()

            with self.backend._queue_lock:
                if self.backend.active_crawl_q is not None:
                    crawl_q = self.backend.active_crawl_q
                    visited = self.backend.active_visited
                    for next_depth, fwers, fwing in neighbors_to_enqueue:
                        for f_item in fwers:
                            crawl_q.enqueue(f_item["username"], next_depth, visited)
                        for f_item in fwing:
                            crawl_q.enqueue(f_item["username"], next_depth, visited)
                    self.backend.queue_size = len(crawl_q)
                    self.backend.queue_current_depth = crawl_q.count_at_depth(self.backend.current_depth)
                    self.backend._save_checkpoint_to_db(
                        start_username, crawl_q, visited, force=False
                    )

        for msg in logs_to_emit:
            self.backend.log(msg)

        if (
            trigger_periodic
            and self.backend.plugins.is_enabled("discord")
            and self.backend.discord.webhook_enabled
            and self.backend.discord.periodic_enabled
            and self.backend.discord.log_level != "off"
        ):
            self.backend.discord.reset_periodic_timer()
            self.backend.queue_periodic_discord_update(trigger_reason=f"Every {periodic_prof_step} Profiles")

        return {"ok": True, "committed": committed}

    def test_primary_connection(self):
        """Verifies connectivity from a Tailscale Worker Node to the Primary Coordinator."""
        if not self.is_active():
            return False, "Tailscale Cluster plugin is disabled in Settings -> Modular Plugins."
        primary_url = (self.backend.settings.get("cluster_primary_url") or "").strip().rstrip("/")
        if not primary_url:
            return False, "Please enter the Primary Server's Tailscale URL (e.g. http://100.118.216.8:8000)."
        try:
            resp = requests.get(f"{primary_url}/api/status?since=0", timeout=6)
            if resp.status_code == 200:
                data = resp.json()
                stats = data.get("stats", {})
                self._wake_event.set()
                return True, (
                    f"Connected to Primary Server at {primary_url}! "
                    f"(DB: {stats.get('db_users', 0):,} users, {stats.get('db_edges', 0):,} edges, "
                    f"Queue: {stats.get('queue_size', 0):,})"
                )
            return False, f"Primary Server returned HTTP {resp.status_code}"
        except Exception as e:
            return False, f"Could not reach Primary Server at {primary_url}: {e}"

    def _auto_worker_daemon_loop(self):
        """
        High-Throughput Sliding-Window Pipeline Daemon on Worker Nodes:
        1. Maintains a persistent ThreadPoolExecutor (up to 64 threads) with zero
           lockstep batch stalls.
        2. Prefetches the next lease batch from the Primary Server whenever the local
           task buffer drops below `num_workers` so threads never starve during Tailscale RTTs.
        3. Pushes completed profiles to a background submitter thread that sends
           gzip-compressed batches to `/api/cluster/submit` asynchronously while worker
           threads continue crawling at full speed.
        """
        client = None
        last_jwt = None
        last_sim = None
        last_announced_url = None
        standby_logged = False

        submit_q = queue.Queue()

        def _async_submitter_loop():
            while True:
                item = submit_q.get()
                if item is None:
                    break
                p_url, n_name, sec, first_res = item
                batch = [first_res]
                # Coalesce any other results that finished while preparing the batch (up to 48)
                while len(batch) < 48:
                    try:
                        nxt = submit_q.get_nowait()
                        if nxt and nxt[0] == p_url:
                            batch.append(nxt[3])
                        else:
                            break
                    except queue.Empty:
                        break

                payload_bytes = json.dumps({
                    "node_name": n_name,
                    "secret": sec,
                    "results": batch
                }, ensure_ascii=False).encode("utf-8")
                compressed = gzip.compress(payload_bytes, compresslevel=1)

                try:
                    sub_resp = self._http.post(
                        f"{p_url}/api/cluster/submit",
                        data=compressed,
                        headers={
                            "Content-Type": "application/json; charset=utf-8",
                            "Content-Encoding": "gzip"
                        },
                        timeout=20
                    )
                    if sub_resp.status_code != 200:
                        self.backend.log(f"[!] Error submitting batch to Primary Server: HTTP {sub_resp.status_code}")
                except Exception as e:
                    self.backend.log(f"[!] Failed to submit results to Primary Server: {e}")

        submitter_thread = threading.Thread(target=_async_submitter_loop, daemon=True)
        submitter_thread.start()

        with ThreadPoolExecutor(max_workers=64) as worker_pool:
            in_flight = {}
            task_buffer = deque()

            while True:
                if (
                    not self.is_active()
                    or self.get_effective_mode() != "worker"
                    or self.worker_manually_paused
                ):
                    self.worker_standby_linked = False
                    standby_logged = False
                    task_buffer.clear()
                    self._wake_event.wait(timeout=1.5)
                    self._wake_event.clear()
                    continue

                cfg = self.backend.settings
                primary_url = (cfg.get("cluster_primary_url") or "").strip().rstrip("/")
                if not primary_url:
                    self.worker_standby_linked = False
                    self._wake_event.wait(timeout=2.0)
                    self._wake_event.clear()
                    continue

                node_name = (cfg.get("cluster_node_name") or "Tailscale-Worker").strip()
                secret = (cfg.get("cluster_secret") or "").strip()
                num_workers = max(1, min(64, int(cfg.get("crawl_workers", 8) or 8)))
                configured_batch = int(cfg.get("cluster_batch_size", 16) or 16)
                # Always lease at least 2x worker threads so the sliding window stays full
                batch_size = max(1, min(128, max(configured_batch, num_workers * 2)))

                if primary_url != last_announced_url:
                    last_announced_url = primary_url
                    standby_logged = False
                    self.backend.log(
                        f"[🔗 Cluster] Worker Node '{node_name}' linked to Primary Server {primary_url} "
                        f"(Auto-starts when Master Node starts)."
                    )

                # Prefetch more tasks from Primary whenever our local buffer drops below num_workers
                if len(task_buffer) < num_workers:
                    try:
                        resp = self._http.post(
                            f"{primary_url}/api/cluster/lease",
                            json={
                                "node_name": node_name,
                                "worker_port": self.worker_port,
                                "batch_size": batch_size,
                                "secret": secret
                            },
                            timeout=10
                        )
                        if resp.status_code != 200:
                            if not in_flight:
                                self.worker_standby_linked = False
                                self._wake_event.wait(timeout=2.0)
                                self._wake_event.clear()
                                continue
                            lease_data = None
                        else:
                            lease_data = resp.json()
                    except Exception:
                        if not in_flight:
                            self.worker_standby_linked = False
                            self._wake_event.wait(timeout=2.0)
                            self._wake_event.clear()
                            continue
                        lease_data = None

                    if lease_data:
                        if not lease_data.get("ok"):
                            self.worker_standby_linked = False
                            self.backend.log(f"[!] Lease rejected by Primary Server: {lease_data.get('message')}")
                            self._wake_event.wait(timeout=3.0)
                            self._wake_event.clear()
                            continue

                        self.worker_standby_linked = True
                        master_active = bool(lease_data.get("active", False))
                        new_tasks = lease_data.get("tasks") or []

                        if not master_active and not in_flight and not task_buffer:
                            if self.backend.is_crawling:
                                self.backend.is_crawling = False
                                self.backend.log(
                                    f"[⏯] Master Server paused/stopped — Worker Node '{node_name}' returned to Standby "
                                    f"(will auto-start when Master starts)."
                                )
                            elif not standby_logged:
                                self.backend.log(
                                    f"[🔗 Standby] Worker '{node_name}' is standing by and ready — "
                                    f"starting a crawl on the Master Server will automatically start this node."
                                )
                                standby_logged = True
                            self._wake_event.wait(timeout=1.5)
                            self._wake_event.clear()
                            continue

                        if master_active:
                            standby_logged = False
                            if not self.backend.is_crawling:
                                self.backend.is_crawling = True
                                self.backend.stop_requested = False
                                self.backend.crawled_this_run = 0
                                self.backend._crawl_start_ts = time.time()
                                self.backend.log(
                                    f"[🚀 Cluster] Master Server started crawling — Worker Node '{node_name}' "
                                    f"activated with {num_workers} sliding-window threads (batch={batch_size})!"
                                )

                            direction_mode = lease_data.get("crawl_direction") or cfg.get("crawl_direction", "both")
                            use_sim = bool(lease_data.get("use_simulation", cfg.get("use_simulation", False)))
                            jwt_token = (cfg.get("jwt_token") or lease_data.get("jwt_token") or "").strip()
                            delay_sec = float(cfg.get("request_delay_sec") if cfg.get("request_delay_sec") is not None else (lease_data.get("request_delay_sec") or 0.0))

                            if client is None or jwt_token != last_jwt or use_sim != last_sim:
                                client = DuolingoClient(
                                    jwt_token=jwt_token,
                                    use_simulation=use_sim,
                                    pool_maxsize=max(64, num_workers * 6)
                                )
                                last_jwt = jwt_token
                                last_sim = use_sim

                            for t in new_tasks:
                                t["direction_mode"] = direction_mode
                                t["delay_sec"] = delay_sec / max(1, num_workers)
                                task_buffer.append(t)

                def _worker_fetch(task_item):
                    t_user = task_item["username"]
                    t_depth = int(task_item["depth"])
                    t_uid = task_item.get("user_id") or ""
                    d_mode = task_item.get("direction_mode", "both")
                    d_sec = float(task_item.get("delay_sec", 0.0))
                    try:
                        info, fwers, fwing = client.fetch_profile_and_connections(
                            t_user, mode=d_mode, log_fn=None, known_user_id=t_uid
                        )
                        if d_sec > 0:
                            time.sleep(d_sec)
                        if not info:
                            return {
                                "requested_username": t_user,
                                "depth": t_depth,
                                "error": "User not found"
                            }
                        return {
                            "requested_username": t_user,
                            "depth": t_depth,
                            "user_info": info,
                            "followers": fwers,
                            "following": fwing
                        }
                    except Exception as ex:
                        return {
                            "requested_username": t_user,
                            "depth": t_depth,
                            "error": str(ex)
                        }

                # Fill all available worker slots in the sliding window immediately
                while len(in_flight) < num_workers and task_buffer:
                    nxt_task = task_buffer.popleft()
                    fut = worker_pool.submit(_worker_fetch, nxt_task)
                    in_flight[fut] = nxt_task

                if not in_flight:
                    self._wake_event.wait(timeout=0.4)
                    self._wake_event.clear()
                    continue

                done, _ = wait(in_flight.keys(), timeout=0.3, return_when=FIRST_COMPLETED)
                for fut in done:
                    in_flight.pop(fut, None)
                    try:
                        res_item = fut.result()
                    except Exception as e:
                        continue

                    if res_item.get("user_info"):
                        u_info = res_item["user_info"]
                        self.backend.crawled_this_run += 1
                        self.backend.current_depth = res_item["depth"]
                        self.backend.log(
                            f"[🌐 Worker #{self.backend.crawled_this_run}] Fetched '{u_info['username']}' "
                            f"(Depth {res_item['depth']} | "
                            f"{len(res_item.get('followers', []))} followers, "
                            f"{len(res_item.get('following', []))} following)"
                        )
                    else:
                        self.backend.log(
                            f"[🌐 Worker] Skipped '{res_item.get('requested_username')}': {res_item.get('error')}"
                        )

                    # Enqueue for immediate non-blocking background submission to Primary Server
                    submit_q.put((primary_url, node_name, secret, res_item))