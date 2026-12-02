# File: cluster.py
"""
Tailscale Multi-Computer Distributed Crawler Plugin
===================================================
Coordinates distributed crawling across 2 or more computers over Tailscale:
  - Primary Coordinator Mode: Leases batches of unvisited profiles from the master
    O(1) queue and commits submitted results into the primary SQLite database.
  - Tailscale Worker Node Mode: Leases batches of profiles over HTTP from the
    Primary Server, crawls Duolingo in parallel using a local ThreadPoolExecutor,
    and submits results back to the Primary Server.
"""

import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import requests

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
        # worker_name -> {"ip": str, "last_seen": float, "crawled": int, "in_flight": int}
        self.cluster_workers = {}

    def is_active(self):
        """Returns True if the Cluster plugin is enabled in PluginManager."""
        return self.backend.plugins.is_enabled("cluster")

    def get_effective_mode(self):
        """Returns 'primary' or 'worker' (always 'primary' if the cluster plugin is disabled)."""
        if not self.is_active():
            return "primary"
        return (self.backend.settings.get("cluster_mode") or "primary").strip().lower()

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
                if low_u not in self.backend.active_visited:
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
                # If crawling is active, measure against current time; if paused, measure up to last_seen
                end_ts = now if self.backend.is_crawling else max(w_start + 1.0, info.get("last_seen", now))
                w_elapsed = max(1.0, end_ts - w_start)
                w_rate = (w_crawled / w_elapsed) * 60.0 if w_crawled > 0 else 0.0

                workers_list.append({
                    "node_name": wname,
                    "ip": info.get("ip", ""),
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
        Leases a batch of unvisited profiles from the Primary Coordinator's active queue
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
        batch_size = max(1, min(16, int(payload.get("batch_size") or 4)))

        with self.lock:
            w_entry = self.cluster_workers.setdefault(
                worker_name, {"ip": client_ip, "last_seen": time.time(), "crawled": 0, "started_at": time.time()}
            )
            w_entry["ip"] = client_ip
            w_entry["last_seen"] = time.time()
            if w_entry.get("started_at") is None:
                w_entry["started_at"] = time.time()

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
                "message": "Primary server is currently idle (start or resume a crawl on the Primary Server)."
            }

        leased_tasks = []
        now = time.time()

        with self.backend._queue_lock:
            crawl_q = self.backend.active_crawl_q
            visited = self.backend.active_visited

            if order_mode == "lowest_depth_first":
                min_q_depth = crawl_q.min_depth()
                if min_q_depth is not None:
                    with self.lock:
                        leased_depths = [d for (_u, d, _w, _t) in self.cluster_leases.values()]
                    if leased_depths and min_q_depth > min(leased_depths):
                        min_q_depth = None
            else:
                min_q_depth = None

            while len(leased_tasks) < batch_size and len(crawl_q) > 0:
                if use_profiles and (self.backend.crawled_this_run + len(self.cluster_leases)) >= max_profiles:
                    break
                if order_mode == "lowest_depth_first" and min_q_depth is not None:
                    if crawl_q.min_depth() != min_q_depth:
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
                        for f_name in cached["followers"]:
                            crawl_q.enqueue(f_name, current_depth + 1, visited)
                        for f_name in cached["following"]:
                            crawl_q.enqueue(f_name, current_depth + 1, visited)
                        continue

                with self.lock:
                    self.cluster_leases[low_user] = (current_user, current_depth, worker_name, now)
                leased_tasks.append({"username": current_user, "depth": current_depth})

            self.backend.queue_size = len(crawl_q)
            self.backend.queue_current_depth = crawl_q.count_at_depth(self.backend.current_depth)

        return {
            "ok": True,
            "active": True,
            "tasks": leased_tasks,
            "crawl_direction": cfg.get("crawl_direction", "both"),
            "use_simulation": bool(cfg.get("use_simulation", False)),
            "jwt_token": cfg.get("jwt_token", ""),
            "request_delay_sec": float(cfg.get("request_delay_sec", 0.2))
        }

    def submit_results(self, payload, client_ip=""):
        """
        Coordinator Endpoint (POST /api/cluster/submit):
        Receives crawled profile results from a remote Tailscale worker computer,
        saves them into the Primary SQLite database, and enqueues discovered neighbors.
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

        committed = 0
        for item in results:
            current_user = (item.get("requested_username") or "").strip()
            low_user = current_user.lower()
            current_depth = int(item.get("depth") or 0)

            with self.lock:
                self.cluster_leases.pop(low_user, None)
                w_entry = self.cluster_workers.setdefault(
                    worker_name, {"ip": client_ip, "last_seen": time.time(), "crawled": 0, "started_at": time.time()}
                )
                w_entry["ip"] = client_ip
                w_entry["last_seen"] = time.time()
                if w_entry.get("started_at") is None:
                    w_entry["started_at"] = time.time()

            if not self.backend.is_crawling or self.backend.active_crawl_q is None:
                continue

            if item.get("error") or not item.get("user_info"):
                with self.backend._queue_lock:
                    self.backend.active_visited.add(low_user)
                err_txt = item.get("error") or "User not found"
                self.backend.log(f"[🌐 {worker_name}] Warning on '{current_user}': {err_txt}")
                continue

            user_info = item["user_info"]
            followers_list = item.get("followers") or []
            following_list = item.get("following") or []
            actual_username = user_info.get("username") or current_user
            user_id = user_info.get("user_id") or ""
            streak = int(user_info.get("streak") or 0)
            raw_profile = user_info.get("raw_data") or {}

            with self.backend._queue_lock:
                if low_user in self.backend.active_visited and actual_username.lower() in self.backend.active_visited:
                    continue
                self.backend.active_visited.add(low_user)
                self.backend.active_visited.add(actual_username.lower())
                self.backend.crawled_this_run += 1
                my_run_num = self.backend.crawled_this_run
                self.backend._last_inspected_user = f"{actual_username} (via {worker_name})"
                if current_depth > self.backend.current_depth:
                    self.backend.current_depth = current_depth

            with self.lock:
                self.cluster_workers[worker_name]["crawled"] = self.cluster_workers[worker_name].get("crawled", 0) + 1

            self.backend.db.save_crawl_step_batch(
                center_user=actual_username,
                center_id=user_id,
                center_streak=streak,
                center_raw=raw_profile,
                followers_list=followers_list,
                following_list=following_list
            )
            self.backend.refresh_cached_counts()

            with self.backend._queue_lock:
                for f_item in followers_list:
                    self.backend.active_crawl_q.enqueue(f_item["username"], current_depth + 1, self.backend.active_visited)
                for f_item in following_list:
                    self.backend.active_crawl_q.enqueue(f_item["username"], current_depth + 1, self.backend.active_visited)
                self.backend.queue_size = len(self.backend.active_crawl_q)
                self.backend.queue_current_depth = self.backend.active_crawl_q.count_at_depth(self.backend.current_depth)

            prog_label = f"{my_run_num}/{max_profiles}" if use_profiles else f"{my_run_num}/∞"
            self.backend.log(
                f"[{prog_label}] [🌐 {worker_name}] Crawled '{actual_username}' (Depth {current_depth} | "
                f"{len(followers_list)} followers, {len(following_list)} following, Streak: {streak})"
            )

            if (
                self.backend.plugins.is_enabled("discord")
                and self.backend.discord.webhook_enabled
                and self.backend.discord.periodic_enabled
                and self.backend.discord.log_level != "off"
                and periodic_prof_step > 0
                and my_run_num > 0
                and (my_run_num % periodic_prof_step == 0)
            ):
                self.backend.discord.reset_periodic_timer()
                self.backend.queue_periodic_discord_update(trigger_reason=f"Every {periodic_prof_step} Profiles")

            committed += 1

        if committed > 0 and self.backend.active_crawl_q is not None:
            self.backend._save_checkpoint_to_db(
                start_username, self.backend.active_crawl_q, self.backend.active_visited, force=False
            )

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
                return True, (
                    f"Connected to Primary Server at {primary_url}! "
                    f"(DB: {stats.get('db_users', 0):,} users, {stats.get('db_edges', 0):,} edges, "
                    f"Queue: {stats.get('queue_size', 0):,})"
                )
            return False, f"Primary Server returned HTTP {resp.status_code}"
        except Exception as e:
            return False, f"Could not reach Primary Server at {primary_url}: {e}"

    def run_worker_loop(self):
        """
        Tailscale Worker Node Loop:
        Continuously leases batches of profiles from the Primary Coordinator Server,
        crawls Duolingo concurrently using local worker threads, and posts the results
        back to the Primary Coordinator's SQLite database.
        """
        cfg = self.backend.settings
        primary_url = (cfg.get("cluster_primary_url") or "").strip().rstrip("/")
        node_name = (cfg.get("cluster_node_name") or "Tailscale-Worker").strip()
        secret = (cfg.get("cluster_secret") or "").strip()
        num_workers = max(1, min(16, int(cfg.get("crawl_workers", 4) or 4)))
        batch_size = max(1, min(16, int(cfg.get("cluster_batch_size", num_workers) or num_workers)))

        self.backend.log("====================================================")
        self.backend.log(f"🌐 Starting Tailscale Cluster Worker Node: '{node_name}'")
        self.backend.log(f"🔗 Primary Coordinator Server: {primary_url}")
        self.backend.log(f"⚡ Local Worker Threads: {num_workers} | Lease Batch Size: {batch_size}")
        self.backend.log("====================================================")

        http_sess = requests.Session()
        client = None
        last_jwt = None
        last_sim = None
        idle_notice_logged = False

        try:
            with ThreadPoolExecutor(max_workers=num_workers) as pool:
                while not self.backend.stop_requested:
                    try:
                        resp = http_sess.post(
                            f"{primary_url}/api/cluster/lease",
                            json={
                                "node_name": node_name,
                                "batch_size": batch_size,
                                "secret": secret
                            },
                            timeout=10
                        )
                        if resp.status_code != 200:
                            self.backend.log(f"[!] Primary server returned HTTP {resp.status_code} on lease.")
                            time.sleep(3.0)
                            continue
                        lease_data = resp.json()
                    except Exception as e:
                        self.backend.log(f"[!] Could not reach Primary Coordinator at {primary_url}: {e}")
                        time.sleep(3.0)
                        continue

                    if not lease_data.get("ok"):
                        self.backend.log(f"[!] Lease rejected by Primary Server: {lease_data.get('message')}")
                        time.sleep(4.0)
                        continue

                    tasks = lease_data.get("tasks") or []
                    if not tasks:
                        if not idle_notice_logged:
                            msg = lease_data.get("message") or "Waiting for Primary Server queue..."
                            self.backend.log(f"[⏳] {msg} (Polling every 2.5s...)")
                            idle_notice_logged = True
                        time.sleep(2.5)
                        continue

                    idle_notice_logged = False
                    direction_mode = lease_data.get("crawl_direction") or cfg.get("crawl_direction", "both")
                    use_sim = bool(lease_data.get("use_simulation", cfg.get("use_simulation", False)))
                    jwt_token = (cfg.get("jwt_token") or lease_data.get("jwt_token") or "").strip()
                    delay_sec = float(cfg.get("request_delay_sec") or lease_data.get("request_delay_sec") or 0.2)

                    if client is None or jwt_token != last_jwt or use_sim != last_sim:
                        client = DuolingoClient(
                            jwt_token=jwt_token,
                            use_simulation=use_sim,
                            pool_maxsize=max(32, num_workers * 6)
                        )
                        last_jwt = jwt_token
                        last_sim = use_sim

                    def _worker_fetch(task_item):
                        t_user = task_item["username"]
                        t_depth = int(task_item["depth"])
                        try:
                            info, fwers, fwing = client.fetch_profile_and_connections(
                                t_user, mode=direction_mode, log_fn=None
                            )
                            if delay_sec > 0:
                                time.sleep(delay_sec)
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

                    futures = [pool.submit(_worker_fetch, t) for t in tasks]
                    batch_results = []
                    for fut in futures:
                        res_item = fut.result()
                        batch_results.append(res_item)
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

                    try:
                        sub_resp = http_sess.post(
                            f"{primary_url}/api/cluster/submit",
                            json={
                                "node_name": node_name,
                                "secret": secret,
                                "results": batch_results
                            },
                            timeout=15
                        )
                        if sub_resp.status_code != 200:
                            self.backend.log(f"[!] Error submitting batch to Primary Server: HTTP {sub_resp.status_code}")
                    except Exception as e:
                        self.backend.log(f"[!] Failed to submit results to Primary Server: {e}")

            self.backend.log("[⏯] Tailscale Worker Node stopped.")
        finally:
            self.backend.is_crawling = False