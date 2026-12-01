# File: web_server.py
"""
HTTP Web Server & REST API Router
=================================
Serves the single-page Web UI (index.html) and routes all `/api/*` endpoints
to the CrawlerWebBackend and its enabled plugins:
  - ProfileViewerService (`profile_viewer.py`)
  - GraphExporter (`exporters.py`)
  - ClusterManager (`cluster.py`)
  - GephiStreamer (`gephi.py`)
  - DiscordManager (`discord_integration.py`)
"""

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class CrawlerHTTPRequestHandler(BaseHTTPRequestHandler):
    """Serves index.html and handles all REST API requests for the crawler and its plugins."""

    backend = None
    html_filepath = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")

    def log_message(self, format, *args):
        """Suppress default per-request stdout noise from polling."""
        pass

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
        raw = self.rfile.read(length).decode("utf-8")
        try:
            return json.loads(raw)
        except Exception:
            return {}

    def _plugin_disabled_response(self, plugin_name):
        self._send_json({
            "ok": False,
            "message": f"Plugin '{plugin_name}' is currently disabled in Settings -> Modular Plugins."
        }, status=403)

    def do_GET(self):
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
            except Exception as e:
                err = f"Error loading index.html: {e}".encode("utf-8")
                self.send_response(500)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(err)))
                self.end_headers()
                self.wfile.write(err)
            return

        if path == "/api/client-ip":
            forwarded = self.headers.get("X-Forwarded-For")
            client_ip = forwarded.split(",")[0].strip() if forwarded else self.client_address[0]
            self._send_json({"ip": client_ip})
            return

        if path == "/api/plugins":
            self._send_json({
                "ok": True,
                "plugins": self.backend.plugins.get_all_plugins_status()
            })
            return

        if path == "/api/gephi/stream":
            if not self.backend.plugins.is_enabled("gephi"):
                self._plugin_disabled_response("Gephi Graph Streaming & Sync")
                return
            start_u = self.backend.settings.get("start_username", "")
            events, _, _ = self.backend.gephi.build_full_database_events(self.backend.db, start_username=start_u)
            body = ("\r\n".join(json.dumps(ev, ensure_ascii=False) for ev in events) + "\r\n").encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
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
            return

        if path == "/api/profile":
            if not self.backend.plugins.is_enabled("viewer"):
                self._plugin_disabled_response("User Profile Viewer Tab")
                return
            username = (query.get("username", [""])[0] or "").strip()
            if not username:
                self._send_json({"ok": False, "message": "Missing username parameter."}, status=400)
                return
            self._send_json(self.backend.viewer.lookup_profile(username))
            return

        if path.startswith("/api/export/"):
            if not self.backend.plugins.is_enabled("exports"):
                self._plugin_disabled_response("Graph & CSV File Exports")
                return
            if path == "/api/export/gexf":
                self._send_download(self.backend.exporter.export_gexf_bytes(), "duolingo_network.gexf", "application/gexf+xml")
                return
            if path == "/api/export/graphml":
                self._send_download(self.backend.exporter.export_graphml_bytes(), "duolingo_network.graphml", "application/xml")
                return
            if path == "/api/export/csv":
                self._send_download(self.backend.exporter.export_csv_bytes(), "duolingo_edges.csv", "text/csv; charset=utf-8")
                return
            if path == "/api/export/html":
                self._send_download(self.backend.exporter.export_html_bytes(), "duolingo_network.html", "text/html; charset=utf-8")
                return

        self._send_json({"ok": False, "message": "Not found"}, status=404)

    def do_POST(self):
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
            return

        if path == "/api/settings/reset":
            cfg = self.backend.reset_settings()
            self._send_json({
                "ok": True,
                "settings": cfg,
                "plugins": self.backend.plugins.get_all_plugins_status()
            })
            return

        if path == "/api/crawl/start":
            ok, msg = self.backend.start_crawl(resume=False)
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/crawl/resume":
            ok, msg = self.backend.start_crawl(resume=True)
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/crawl/stop":
            ok, msg = self.backend.stop_crawl()
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/crawl/backfill":
            ok, msg = self.backend.start_backfill_streaks()
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/db/clear":
            ok, msg = self.backend.clear_database()
            self._send_json({"ok": ok, "message": msg})
            return

        if path == "/api/logs/clear":
            self.backend.clear_logs()
            self._send_json({"ok": True})
            return

        # --- Gephi Plugin Endpoints ---
        if path.startswith("/api/gephi/"):
            if not self.backend.plugins.is_enabled("gephi"):
                self._plugin_disabled_response("Gephi Graph Streaming & Sync")
                return
            if path == "/api/gephi/test":
                self.backend.sync_gephi_config()
                ok, msg = self.backend.gephi.test_connection()
                if ok:
                    self.backend.log(f"[✔] Gephi Test Successful: {msg}")
                else:
                    self.backend.log(f"[!] Gephi Connection Failed: {msg}")
                self._send_json({"ok": ok, "message": msg})
                return
            if path == "/api/gephi/push":
                self.backend.sync_gephi_config()
                start_u = self.backend.settings.get("start_username", "")
                ok, msg = self.backend.gephi.sync_entire_database(self.backend.db, start_username=start_u)
                self.backend.log(f"[{'✔' if ok else '!'}] Gephi Full DB Sync: {msg}")
                self._send_json({"ok": ok, "message": msg})
                return
            if path == "/api/gephi/clear":
                self.backend.sync_gephi_config()
                ok, msg = self.backend.gephi.clear_workspace()
                self.backend.log(f"[{'✔' if ok else '!'}] Gephi Clear Workspace: {msg}")
                self._send_json({"ok": ok, "message": "Cleared all nodes & edges in Gephi." if ok else msg})
                return

        # --- Discord Plugin Endpoints ---
        if path.startswith("/api/discord/"):
            if not self.backend.plugins.is_enabled("discord"):
                self._plugin_disabled_response("Discord Webhook & 2-Way Bot")
                return
            if path == "/api/discord/test":
                self.backend.sync_discord_config()
                ok, msg = self.backend.discord.send_test_message({
                    "db_users": self.backend.cached_db_users,
                    "db_edges": self.backend.cached_db_edges
                })
                self.backend.log(f"[{'✔' if ok else '!'}] Discord Webhook Test: {msg}")
                self._send_json({"ok": ok, "message": msg})
                return
            if path == "/api/discord/status":
                self.backend.sync_discord_config()
                res = self.backend.handle_discord_command("!duo status", author_name="WebUI")
                self._send_json({"ok": res.get("ok", True), "message": "Posted live status embed to Discord."})
                return
            if path == "/api/discord/command":
                self.backend.sync_discord_config()
                payload = self._read_json_body()
                cmd = (payload.get("command") or "").strip()
                author = (payload.get("author") or "API").strip()
                if not cmd:
                    self._send_json({"ok": False, "message": "Missing 'command' field."}, status=400)
                    return
                result = self.backend.handle_discord_command(cmd, author_name=author)
                self._send_json(result)
                return

        # --- Tailscale Cluster Plugin Endpoints ---
        if path.startswith("/api/cluster/"):
            if not self.backend.plugins.is_enabled("cluster"):
                self._plugin_disabled_response("Tailscale Multi-Computer Cluster")
                return
            if path == "/api/cluster/lease":
                payload = self._read_json_body()
                forwarded = self.headers.get("X-Forwarded-For")
                client_ip = forwarded.split(",")[0].strip() if forwarded else self.client_address[0]
                self._send_json(self.backend.cluster.lease_batch(payload, client_ip=client_ip))
                return
            if path == "/api/cluster/submit":
                payload = self._read_json_body()
                forwarded = self.headers.get("X-Forwarded-For")
                client_ip = forwarded.split(",")[0].strip() if forwarded else self.client_address[0]
                self._send_json(self.backend.cluster.submit_results(payload, client_ip=client_ip))
                return
            if path == "/api/cluster/test":
                ok, msg = self.backend.cluster.test_primary_connection()
                self._send_json({"ok": ok, "message": msg})
                return

        self._send_json({"ok": False, "message": "Not found"}, status=404)


def start_web_server(backend, host="0.0.0.0", port=8000):
    """Binds ThreadingHTTPServer and starts serving the Web UI and API immediately."""
    CrawlerHTTPRequestHandler.backend = backend
    server = ThreadingHTTPServer((host, port), CrawlerHTTPRequestHandler)
    print(f"🦉 Duolingo Network Crawler Web UI listening on http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...")
        server.server_close()