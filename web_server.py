# File: web_server.py
"""
HTTP Web Server & REST API Router
=================================
Serves the single-page Web UI (index.html) and routes all `/api/*` endpoints
to the CrawlerWebBackend and its enabled plugins.
Outputs structured HTTP access and web server event logs to stdout for `docker logs`.
"""

import gzip
import json
import os
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


def docker_web_log(message, level="WEB"):
    """Prints an unbuffered timestamped web server log line to stdout for `docker logs`."""
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] [{level}] {message}", flush=True)


class CrawlerHTTPRequestHandler(BaseHTTPRequestHandler):
    """Serves index.html and handles all REST API requests for the crawler and its plugins."""

    backend = None
    html_filepath = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
    _seen_ui_clients = set()

    def _get_client_ip(self):
        forwarded = self.headers.get("X-Forwarded-For")
        return forwarded.split(",")[0].strip() if forwarded else self.client_address[0]

    def log_message(self, format, *args):
        """
        Custom HTTP access logger for `docker logs duo-crawler`.
        Suppresses the 750ms `/api/status` background polling noise (except when a
        new client IP first connects or an HTTP error occurs) while logging all
        meaningful web server requests, status codes, and timings.
        """
        return

    def _log_http_event(self, status_code, start_ts, note=""):
        elapsed_ms = (time.time() - start_ts) * 1000.0
        parsed = urlparse(self.path)
        path = parsed.path
        client_ip = self._get_client_ip()

        if path == "/api/status" and status_code < 400:
            if client_ip not in self._seen_ui_clients:
                self._seen_ui_clients.add(client_ip)
                ua = self.headers.get("User-Agent", "Unknown Browser")[:65]
                docker_web_log(
                    f"New Web UI client session connected from {client_ip} ({ua})",
                    level="HTTP"
                )
            return

        if path == "/api/cluster/lease" and note == "leased=0" and status_code < 400:
            return

        extra = f" | {note}" if note else ""
        level = "HTTP-ERR" if status_code >= 400 else "HTTP"
        docker_web_log(
            f"{client_ip} \"{self.command} {self.path}\" -> {status_code} ({elapsed_ms:.1f}ms){extra}",
            level=level
        )

    def _send_json(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_download(self, content_bytes, filename, content_type):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(content_bytes)))
        self.end_headers()
        self.wfile.write(content_bytes)

    def _read_json_body(self):
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw_bytes = self.rfile.read(length)
        if (self.headers.get("Content-Encoding") or "").lower() == "gzip":
            try:
                raw_bytes = gzip.decompress(raw_bytes)
            except Exception:
                pass
        try:
            return json.loads(raw_bytes.decode("utf-8"))
        except Exception:
            return {}

    def _plugin_disabled_response(self, plugin_name):
        self._send_json({
            "ok": False,
            "message": f"Plugin '{plugin_name}' is currently disabled in Settings -> Modular Plugins."
        }, status=403)

    def do_GET(self):
        start_ts = time.time()
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            try:
                with open(self.html_filepath, "rb") as f:
                    body = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                self._log_http_event(200, start_ts, note=f"Served Web UI ({len(body):,} bytes)")
            except Exception as e:
                err = f"Error loading index.html: {e}".encode("utf-8")
                self.send_response(500)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(err)))
                self.end_headers()
                self.wfile.write(err)
                self._log_http_event(500, start_ts, note=f"Failed loading index.html: {e}")
            return

        if path == "/api/client-ip":
            client_ip = self._get_client_ip()
            self._send_json({"ip": client_ip})
            self._log_http_event(200, start_ts, note=f"Detected client IP={client_ip}")
            return

        if path == "/api/plugins":
            self._send_json({
                "ok": True,
                "plugins": self.backend.plugins.get_all_plugins_status()
            })
            self._log_http_event(200, start_ts)
            return

        if path == "/api/settings/export":
            payload_bytes = json.dumps(self.backend.settings, indent=4, ensure_ascii=False).encode("utf-8")
            node_slug = (self.backend.settings.get("cluster_node_name") or "node").strip().replace(" ", "_")
            filename = f"duolingo_crawler_settings_{node_slug}.json"
            self._send_download(payload_bytes, filename, "application/json; charset=utf-8")
            self._log_http_event(200, start_ts, note=f"Exported settings JSON ({len(payload_bytes):,} bytes)")
            return

        if path == "/api/gephi/stream":
            if not self.backend.plugins.is_enabled("gephi"):
                self._plugin_disabled_response("Gephi Graph Streaming & Sync")
                self._log_http_event(403, start_ts, note="Gephi plugin disabled")
                return
            start_u = self.backend.settings.get("start_username", "")
            events, num_users, num_edges = self.backend.gephi.build_full_database_events(
                self.backend.db, start_username=start_u
            )
            body = ("\r\n".join(json.dumps(ev, ensure_ascii=False) for ev in events) + "\r\n").encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            self._log_http_event(
                200, start_ts, note=f"Gephi pull stream ({num_users:,} users, {num_edges:,} edges)"
            )
            return

        if path == "/api/status":
            since = int(query.get("since", ["0"])[0] or "0")
            new_logs, next_cursor = self.backend.get_logs_since(since)
            self._send_json({
                "is_crawling": self.backend.is_crawling,
                "stats": {
                    "crawled_this_run": self.backend.crawled_this_run,
                    "current_depth": self.backend.current_depth,
                    "queue_current_depth": self.backend.queue_current_depth,
                    "queue_size": self.backend.queue_size,
                    "db_users": self.backend.cached_db_users,
                    "db_edges": self.backend.cached_db_edges
                },
                "cluster": self.backend.cluster.get_telemetry(),
                "plugins": self.backend.plugins.get_all_plugins_status(),
                "checkpoint": dict(self.backend.cached_checkpoint_meta),
                "logs": new_logs,
                "next_cursor": next_cursor,
                "settings": self.backend.settings if since == 0 else None
            })
            self._log_http_event(200, start_ts)
            return

        if path == "/api/profile":
            if not self.backend.plugins.is_enabled("viewer"):
                self._plugin_disabled_response("User Profile Viewer Tab")
                self._log_http_event(403, start_ts, note="Viewer plugin disabled")
                return
            username = (query.get("username", [""])[0] or "").strip()
            if not username:
                self._send_json({"ok": False, "message": "Missing username parameter."}, status=400)
                self._log_http_event(400, start_ts, note="Missing username")
                return
            res = self.backend.lookup_profile(username)
            self._send_json(res)
            self._log_http_event(
                200, start_ts, note=f"Profile lookup @{username} (ok={res.get('ok')})"
            )
            return

        if path.startswith("/api/export/"):
            if not self.backend.plugins.is_enabled("exports"):
                self._plugin_disabled_response("Graph & CSV File Exports")
                self._log_http_event(403, start_ts, note="Exports plugin disabled")
                return
            if path == "/api/export/gexf":
                payload = self.backend.export_gexf_bytes()
                self._send_download(payload, "duolingo_network.gexf", "application/gexf+xml")
                self._log_http_event(200, start_ts, note=f"Exported GEXF ({len(payload):,} bytes)")
                return
            if path == "/api/export/graphml":
                payload = self.backend.export_graphml_bytes()
                self._send_download(payload, "duolingo_network.graphml", "application/xml")
                self._log_http_event(200, start_ts, note=f"Exported GraphML ({len(payload):,} bytes)")
                return
            if path == "/api/export/csv":
                payload = self.backend.export_csv_bytes()
                self._send_download(payload, "duolingo_edges.csv", "text/csv; charset=utf-8")
                self._log_http_event(200, start_ts, note=f"Exported CSV ({len(payload):,} bytes)")
                return
            if path == "/api/export/html":
                payload = self.backend.export_html_bytes()
                self._send_download(payload, "duolingo_network.html", "text/html; charset=utf-8")
                self._log_http_event(200, start_ts, note=f"Exported HTML map ({len(payload):,} bytes)")
                return

        self._send_json({"ok": False, "message": "Not found"}, status=404)
        self._log_http_event(404, start_ts, note="Route not found")

    def do_POST(self):
        start_ts = time.time()
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/api/settings":
            payload = self._read_json_body()
            self.backend.update_settings(payload)
            self._send_json({
                "ok": True,
                "settings": self.backend.settings,
                "plugins": self.backend.plugins.get_all_plugins_status()
            })
            self._log_http_event(
                200, start_ts,
                note=(
                    f"Saved settings (target=@{self.backend.settings.get('start_username')}, "
                    f"threads={self.backend.settings.get('crawl_workers')}, "
                    f"role={self.backend.settings.get('cluster_mode')})"
                )
            )
            return

        if path == "/api/plugins/toggle":
            payload = self._read_json_body()
            plugin_id = (payload.get("id") or "").strip()
            enabled = bool(payload.get("enabled", True))
            ok = self.backend.toggle_plugin(plugin_id, enabled)
            self._send_json({
                "ok": ok,
                "plugins": self.backend.plugins.get_all_plugins_status(),
                "settings": self.backend.settings
            })
            self._log_http_event(
                200, start_ts, note=f"Toggled plugin '{plugin_id}' -> {'ON' if enabled else 'OFF'}"
            )
            return

        if path == "/api/settings/reset":
            cfg = self.backend.reset_settings()
            self._send_json({
                "ok": True,
                "settings": cfg,
                "plugins": self.backend.plugins.get_all_plugins_status()
            })
            self._log_http_event(200, start_ts, note="Reset settings to defaults")
            return

        if path == "/api/settings/import":
            payload = self._read_json_body()
            imported_cfg = payload.get("settings") if isinstance(payload.get("settings"), dict) else payload
            if not isinstance(imported_cfg, dict) or not imported_cfg:
                self._send_json({"ok": False, "message": "Invalid settings JSON file."}, status=400)
                self._log_http_event(400, start_ts, note="Invalid settings JSON import")
                return

            preserve_node_name = bool(payload.get("preserve_node_name", True))
            override_role = (payload.get("override_cluster_mode") or "").strip().lower()
            current_node_name = self.backend.settings.get("cluster_node_name")

            # Filter to valid setting keys
            valid_keys = set(self.backend.settings_mgr.DEFAULT_SETTINGS.keys())
            clean_import = {k: v for k, v in imported_cfg.items() if k in valid_keys and k != "schema_version"}

            if preserve_node_name and current_node_name:
                clean_import["cluster_node_name"] = current_node_name
            if override_role in ("primary", "worker"):
                clean_import["cluster_mode"] = override_role

            self.backend.update_settings(clean_import)
            role_now = self.backend.settings.get("cluster_mode", "primary").upper()
            self.backend.log(
                f"[📥 Settings] Imported settings JSON ({len(clean_import)} keys applied | Role: {role_now})."
            )
            self._send_json({
                "ok": True,
                "message": f"Imported {len(clean_import)} settings (Active Role: {role_now})!",
                "settings": self.backend.settings,
                "plugins": self.backend.plugins.get_all_plugins_status()
            })
            self._log_http_event(
                200, start_ts,
                note=f"Imported settings JSON ({len(clean_import)} keys, role={role_now})"
            )
            return

        if path == "/api/crawl/start":
            ok, msg = self.backend.start_crawl(resume=False)
            self._send_json({"ok": ok, "message": msg})
            self._log_http_event(200, start_ts, note=f"Start crawl (ok={ok}: {msg})")
            return

        if path == "/api/crawl/resume":
            ok, msg = self.backend.start_crawl(resume=True)
            self._send_json({"ok": ok, "message": msg})
            self._log_http_event(200, start_ts, note=f"Resume crawl (ok={ok}: {msg})")
            return

        if path == "/api/crawl/stop":
            ok, msg = self.backend.stop_crawl()
            self._send_json({"ok": ok, "message": msg})
            self._log_http_event(200, start_ts, note=f"Stop crawl (ok={ok}: {msg})")
            return

        if path == "/api/crawl/backfill":
            ok, msg = self.backend.start_backfill_streaks()
            self._send_json({"ok": ok, "message": msg})
            self._log_http_event(200, start_ts, note=f"Backfill streaks (ok={ok})")
            return

        if path == "/api/db/clear":
            ok, msg = self.backend.clear_database()
            self._send_json({"ok": ok, "message": msg})
            self._log_http_event(200, start_ts, note=f"Clear database (ok={ok})")
            return

        if path == "/api/logs/clear":
            self.backend.clear_logs()
            self._send_json({"ok": True})
            self._log_http_event(200, start_ts, note="Cleared Web UI activity log buffer")
            return

        # --- Gephi Plugin Endpoints ---
        if path.startswith("/api/gephi/"):
            if not self.backend.plugins.is_enabled("gephi"):
                self._plugin_disabled_response("Gephi Graph Streaming & Sync")
                self._log_http_event(403, start_ts, note="Gephi plugin disabled")
                return
            if path == "/api/gephi/test":
                self.backend.sync_gephi_config()
                ok, msg = self.backend.gephi.test_connection()
                if ok:
                    self.backend.log(f"[✔] Gephi Test Successful: {msg}")
                else:
                    self.backend.log(f"[!] Gephi Connection Failed: {msg}")
                self._send_json({"ok": ok, "message": msg})
                self._log_http_event(200, start_ts, note=f"Gephi test (ok={ok}: {msg})")
                return
            if path == "/api/gephi/push":
                self.backend.sync_gephi_config()
                start_u = self.backend.settings.get("start_username", "")
                ok, msg = self.backend.gephi.sync_entire_database(self.backend.db, start_username=start_u)
                self.backend.log(f"[{'✔' if ok else '!'}] Gephi Full DB Sync: {msg}")
                self._send_json({"ok": ok, "message": msg})
                self._log_http_event(200, start_ts, note=f"Gephi push (ok={ok}: {msg})")
                return
            if path == "/api/gephi/clear":
                self.backend.sync_gephi_config()
                ok, msg = self.backend.gephi.clear_workspace()
                self.backend.log(f"[{'✔' if ok else '!'}] Gephi Clear Workspace: {msg}")
                self._send_json({"ok": ok, "message": "Cleared all nodes & edges in Gephi." if ok else msg})
                self._log_http_event(200, start_ts, note=f"Gephi clear (ok={ok})")
                return

        # --- Discord Plugin Endpoints ---
        if path.startswith("/api/discord/"):
            if not self.backend.plugins.is_enabled("discord"):
                self._plugin_disabled_response("Discord Webhook & 2-Way Bot")
                self._log_http_event(403, start_ts, note="Discord plugin disabled")
                return
            if path == "/api/discord/test":
                self.backend.sync_discord_config()
                ok, msg = self.backend.discord.send_test_message({
                    "db_users": self.backend.cached_db_users,
                    "db_edges": self.backend.cached_db_edges
                })
                self.backend.log(f"[{'✔' if ok else '!'}] Discord Connection Test: {msg}")
                self._send_json({"ok": ok, "message": msg})
                self._log_http_event(200, start_ts, note=f"Discord test (ok={ok})")
                return
            if path == "/api/discord/status":
                self.backend.sync_discord_config()
                res = self.backend.handle_discord_command("/duo status", author_name="WebUI")
                self._send_json({"ok": res.get("ok", True), "message": "Posted live status embed to Discord."})
                self._log_http_event(200, start_ts, note="Pushed live status embed to Discord")
                return
            if path == "/api/discord/sync-commands":
                self.backend.sync_discord_config()
                ok, msg = self.backend.discord.register_slash_commands()
                self._send_json({"ok": ok, "message": msg})
                self._log_http_event(200, start_ts, note=f"Synced Discord / slash commands (ok={ok})")
                return
            if path == "/api/discord/command":
                self.backend.sync_discord_config()
                payload = self._read_json_body()
                cmd = (payload.get("command") or "").strip()
                author = (payload.get("author") or "API").strip()
                if not cmd:
                    self._send_json({"ok": False, "message": "Missing 'command' field."}, status=400)
                    self._log_http_event(400, start_ts, note="Missing command field")
                    return
                result = self.backend.handle_discord_command(cmd, author_name=author)
                self._send_json(result)
                self._log_http_event(200, start_ts, note=f"Executed Discord cmd '{cmd}' by {author}")
                return

        # --- Tailscale Cluster Plugin Endpoints ---
        if path.startswith("/api/cluster/"):
            if not self.backend.plugins.is_enabled("cluster"):
                self._plugin_disabled_response("Tailscale Multi-Computer Cluster")
                self._log_http_event(403, start_ts, note="Cluster plugin disabled")
                return
            if path == "/api/cluster/lease":
                payload = self._read_json_body()
                client_ip = self._get_client_ip()
                res = self.backend.cluster.lease_batch(payload, client_ip=client_ip)
                self._send_json(res)
                leased_cnt = len(res.get("tasks") or [])
                worker_name = payload.get("node_name") or client_ip
                note = f"leased={leased_cnt} to worker '{worker_name}'" if leased_cnt > 0 else "leased=0"
                self._log_http_event(200, start_ts, note=note)
                return
            if path == "/api/cluster/submit":
                payload = self._read_json_body()
                client_ip = self._get_client_ip()
                res = self.backend.cluster.submit_results(payload, client_ip=client_ip)
                self._send_json(res)
                worker_name = payload.get("node_name") or client_ip
                self._log_http_event(
                    200, start_ts,
                    note=f"Worker '{worker_name}' submitted {res.get('committed', 0)} crawled profiles"
                )
                return
            if path == "/api/cluster/wake":
                payload = self._read_json_body()
                secret = (self.backend.settings.get("cluster_secret") or "").strip()
                if secret and (payload.get("secret") or "").strip() != secret:
                    self._send_json({"ok": False, "message": "Invalid cluster secret"}, status=403)
                    return
                self.backend.cluster.wake_local_worker()
                self._send_json({"ok": True, "message": "Worker node woken by Primary Server."})
                self._log_http_event(200, start_ts, note="Worker node woken by Primary Server")
                return
            if path == "/api/cluster/sleep":
                payload = self._read_json_body()
                secret = (self.backend.settings.get("cluster_secret") or "").strip()
                if secret and (payload.get("secret") or "").strip() != secret:
                    self._send_json({"ok": False, "message": "Invalid cluster secret"}, status=403)
                    return
                self.backend.cluster.pause_local_worker(manual=False)
                self._send_json({"ok": True, "message": "Worker node returned to standby."})
                self._log_http_event(200, start_ts, note="Worker node returned to standby by Primary Server")
                return
            if path == "/api/cluster/test":
                ok, msg = self.backend.cluster.test_primary_connection()
                self._send_json({"ok": ok, "message": msg})
                self._log_http_event(200, start_ts, note=f"Cluster connection test (ok={ok})")
                return

        self._send_json({"ok": False, "message": "Not found"}, status=404)
        self._log_http_event(404, start_ts, note="Route not found")


def start_web_server(backend, host="0.0.0.0", port=8000):
    """Binds ThreadingHTTPServer and starts serving the Web UI and API immediately."""
    CrawlerHTTPRequestHandler.backend = backend
    server = ThreadingHTTPServer((host, port), CrawlerHTTPRequestHandler)
    enabled_plugins = [
        p["id"] for p in backend.plugins.get_all_plugins_status() if p["enabled"]
    ]
    docker_web_log("==================================================================")
    docker_web_log(f"🦉 Duolingo Network Crawler Web Server listening on http://{host}:{port}")
    docker_web_log(f"📁 Persistent Data Dir : {os.path.abspath(backend.data_dir)}")
    docker_web_log(f"🗄️ Active SQLite DB    : {backend.db.db_name}")
    docker_web_log(f"🧩 Enabled Plugins     : {', '.join(enabled_plugins) if enabled_plugins else 'None'}")
    docker_web_log(f"👑 Cluster Node Role   : {backend.cluster.get_effective_mode().upper()}")
    docker_web_log("==================================================================")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        docker_web_log("Shutting down web server...", level="SHUTDOWN")
        server.server_close()