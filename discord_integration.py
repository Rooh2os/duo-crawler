# File: discord_integration.py
"""
Discord Webhook & Two-Way Interactive Command Manager
=====================================================
Provides universal Discord notifications and two-way control:
  1. Universal Delivery: All status embeds, periodic progress reports, milestones,
     and batched activity logs are posted to BOTH the Outgoing Webhook and the
     Discord Bot Channel when both are configured (or to whichever one is set).
  2. Richly formatted Discord Embeds across 5 configurable log verbosity levels:
       - 'off'        : No automatic logs sent (commands & manual pushes only)
       - 'errors'     : Errors and warnings only (Red embeds)
       - 'milestones' : Crawl start/pause/finish, depth completions & periodic updates
       - 'normal'     : Every crawled profile formatted into clean activity embeds
       - 'verbose'    : Every log line including '[⏭️ Cached]' pass-overs
  3. Periodic Status Embeds (triggered every X seconds and/or every Y profiles
     while a crawl is active).
  4. Two-Way Interactive Discord Command Listener (using a Discord Bot Token + Channel ID
     or POST /api/discord/command), supporting native Discord `/` Slash Commands
     via Discord's Gateway WebSocket + REST Interaction API.
"""

import base64
import json
import os
import queue
import re
import socket
import ssl
import struct
import threading
import time
import requests


class _MiniTLSWebSocket:
    """
    Lightweight RFC 6455 TLS WebSocket client built on Python's standard `ssl` and `socket`
    modules so Discord Gateway Slash Command interactions work out-of-the-box with zero
    extra container dependencies.
    """

    def __init__(self, host, path="/?v=10&encoding=json", port=443, timeout=10.0):
        raw_sock = socket.create_connection((host, port), timeout=timeout)
        ctx = ssl.create_default_context()
        self.sock = ctx.wrap_socket(raw_sock, server_hostname=host)
        self._buf = b""
        self._handshake(host, path)

    def _handshake(self, host, path):
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n"
            f"User-Agent: DuolingoNetworkCrawler/2.3\r\n\r\n"
        )
        self.sock.sendall(req.encode("ascii"))
        header_data = b""
        while b"\r\n\r\n" not in header_data:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("WebSocket handshake closed prematurely")
            header_data += chunk
        header_part, self._buf = header_data.split(b"\r\n\r\n", 1)
        first_line = header_part.split(b"\r\n", 1)[0].decode("latin1", errors="ignore")
        if "101" not in first_line:
            raise ConnectionError(f"WebSocket upgrade rejected: {first_line}")

    def settimeout(self, timeout):
        self.sock.settimeout(timeout)

    def _read_exact(self, n):
        while len(self._buf) < n:
            chunk = self.sock.recv(max(4096, n - len(self._buf)))
            if not chunk:
                raise ConnectionError("WebSocket connection closed")
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def send_frame(self, payload_bytes, opcode=0x1):
        b0 = 0x80 | (opcode & 0x0F)
        length = len(payload_bytes)
        mask_key = os.urandom(4)
        if length < 126:
            header = struct.pack("!BB", b0, 0x80 | length)
        elif length < 65536:
            header = struct.pack("!BBH", b0, 0x80 | 126, length)
        else:
            header = struct.pack("!BBQ", b0, 0x80 | 127, length)
        masked = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload_bytes))
        self.sock.sendall(header + mask_key + masked)

    def send_json(self, data):
        self.send_frame(json.dumps(data).encode("utf-8"), opcode=0x1)

    def recv_json(self):
        while True:
            b0, b1 = self._read_exact(2)
            opcode = b0 & 0x0F
            masked = (b1 & 0x80) != 0
            length = b1 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            mask_key = self._read_exact(4) if masked else None
            payload = self._read_exact(length)
            if masked and mask_key:
                payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))

            if opcode == 0x8:  # Close
                raise ConnectionError("Discord Gateway closed WebSocket")
            if opcode == 0x9:  # Ping -> reply Pong
                self.send_frame(payload, opcode=0xA)
                continue
            if opcode == 0x1:  # Text frame
                return json.loads(payload.decode("utf-8"))

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


class DiscordManager:
    """
    Manages universal rate-limit-safe outgoing Discord rich embeds (posting to both
    Webhook and Bot Channel whenever both are configured), periodic progress updates,
    native Discord `/` Slash Commands (via Gateway + REST Interactions), and channel
    command polling.
    """

    LOG_LEVEL_DESCRIPTIONS = {
        "off": "Off (No automatic logs sent to Discord)",
        "errors": "Errors & Warnings Only (HTTP 401/403, lookup errors)",
        "milestones": "Milestones & Periodic Updates (Start, pause, depth completed, periodic progress)",
        "normal": "Normal (Every crawled profile + follower/following counts)",
        "verbose": "Verbose (Every single log event including cached pass-overs)"
    }

    SLASH_COMMAND_DEFINITIONS = [
        {
            "name": "duo",
            "description": "Control and monitor the Duolingo Network Crawler",
            "options": [
                {"type": 1, "name": "status", "description": "View live crawler telemetry, cluster server speeds & database totals"},
                {"type": 1, "name": "help", "description": "List all available Duolingo Crawler slash commands"},
                {
                    "type": 1,
                    "name": "start",
                    "description": "Start a new Duolingo network crawl",
                    "options": [
                        {"type": 3, "name": "username", "description": "Optional starting Duolingo username (e.g. DuoOwl)", "required": False}
                    ]
                },
                {"type": 1, "name": "resume", "description": "Resume the saved crawl queue from the SQLite checkpoint"},
                {"type": 1, "name": "stop", "description": "Pause/stop the active crawl and save checkpoint"},
                {
                    "type": 1,
                    "name": "depth",
                    "description": "Set Max Depth limit (number of hops or 'off')",
                    "options": [
                        {"type": 3, "name": "value", "description": "Max depth integer (e.g. 3) or 'off'", "required": True}
                    ]
                },
                {
                    "type": 1,
                    "name": "profiles",
                    "description": "Set Max Profiles limit (number of profiles or 'off')",
                    "options": [
                        {"type": 3, "name": "value", "description": "Max profiles integer (e.g. 500) or 'off'", "required": True}
                    ]
                },
                {
                    "type": 1,
                    "name": "threads",
                    "description": "Set number of parallel crawler worker threads (1-64)",
                    "options": [
                        {"type": 4, "name": "count", "description": "Worker threads between 1 and 64", "required": True}
                    ]
                },
                {
                    "type": 1,
                    "name": "infinite",
                    "description": "Toggle Infinite Crawl mode ON or OFF",
                    "options": [
                        {
                            "type": 3,
                            "name": "state",
                            "description": "Enable or disable Infinite Crawl",
                            "required": True,
                            "choices": [{"name": "ON", "value": "on"}, {"name": "OFF", "value": "off"}]
                        }
                    ]
                },
                {
                    "type": 1,
                    "name": "skip",
                    "description": "Toggle passing over already-scanned accounts",
                    "options": [
                        {
                            "type": 3,
                            "name": "state",
                            "description": "Enable or disable cached account pass-over",
                            "required": True,
                            "choices": [{"name": "ON", "value": "on"}, {"name": "OFF", "value": "off"}]
                        }
                    ]
                },
                {
                    "type": 1,
                    "name": "mode",
                    "description": "Set connections crawl direction",
                    "options": [
                        {
                            "type": 3,
                            "name": "direction",
                            "description": "Crawl direction",
                            "required": True,
                            "choices": [
                                {"name": "Both (Followers & Following)", "value": "both"},
                                {"name": "Followers Only", "value": "followers"},
                                {"name": "Following Only", "value": "following"}
                            ]
                        }
                    ]
                },
                {
                    "type": 1,
                    "name": "order",
                    "description": "Set queue traversal order mode",
                    "options": [
                        {
                            "type": 3,
                            "name": "mode",
                            "description": "Queue traversal order",
                            "required": True,
                            "choices": [
                                {"name": "Lowest Depth First (BFS)", "value": "bfs"},
                                {"name": "Deepest First (DFS)", "value": "dfs"},
                                {"name": "Standard FIFO Queue", "value": "fifo"},
                                {"name": "Random Walk", "value": "random"}
                            ]
                        }
                    ]
                },
                {
                    "type": 1,
                    "name": "periodic",
                    "description": "Configure periodic progress update embeds",
                    "options": [
                        {"type": 3, "name": "interval", "description": "'on', 'off', or seconds (e.g. 60)", "required": True},
                        {"type": 4, "name": "profiles", "description": "Optional profile step trigger (e.g. 25)", "required": False}
                    ]
                },
                {
                    "type": 1,
                    "name": "loglevel",
                    "description": "Change Discord log verbosity level",
                    "options": [
                        {
                            "type": 3,
                            "name": "level",
                            "description": "Log verbosity level",
                            "required": True,
                            "choices": [
                                {"name": "Off", "value": "off"},
                                {"name": "Errors Only", "value": "errors"},
                                {"name": "Milestones & Periodic Updates", "value": "milestones"},
                                {"name": "Normal (Crawled Profiles)", "value": "normal"},
                                {"name": "Verbose (All Logs + Cached)", "value": "verbose"}
                            ]
                        }
                    ]
                },
                {
                    "type": 1,
                    "name": "user",
                    "description": "Look up any Duolingo user's profile, streak, XP & courses",
                    "options": [
                        {"type": 3, "name": "username", "description": "Duolingo username to inspect", "required": True}
                    ]
                },
                {"type": 1, "name": "gephi", "description": "Push full SQLite database snapshot to Gephi on PC"},
                {"type": 1, "name": "backfill", "description": "Backfill missing streaks for outer-edge frontier nodes"}
            ]
        },
        {"name": "status", "description": "View live Duolingo Crawler telemetry, cluster speeds & database totals"},
        {
            "name": "start",
            "description": "Start a new Duolingo network crawl",
            "options": [
                {"type": 3, "name": "username", "description": "Optional starting Duolingo username (e.g. DuoOwl)", "required": False}
            ]
        },
        {"name": "resume", "description": "Resume saved Duolingo crawl from SQLite checkpoint"},
        {"name": "stop", "description": "Pause/stop active Duolingo crawl and save checkpoint"},
        {
            "name": "user",
            "description": "Inspect a Duolingo user's profile, streak, XP & courses",
            "options": [
                {"type": 3, "name": "username", "description": "Duolingo username to inspect", "required": True}
            ]
        },
        {
            "name": "depth",
            "description": "Set Duolingo Crawler Max Depth limit",
            "options": [
                {"type": 3, "name": "value", "description": "Max depth integer (e.g. 3) or 'off'", "required": True}
            ]
        },
        {
            "name": "threads",
            "description": "Set number of parallel Duolingo Crawler threads (1-64)",
            "options": [
                {"type": 4, "name": "count", "description": "Worker threads between 1 and 64", "required": True}
            ]
        }
    ]

    def __init__(self, backend=None, webhook_enabled=False, webhook_url="",
                 log_level="milestones", periodic_enabled=True,
                 periodic_interval_sec=120, periodic_profiles=25,
                 commands_enabled=False, bot_token="", channel_id="",
                 command_prefix="/duo"):
        self.backend = backend
        self.webhook_enabled = bool(webhook_enabled)
        self.webhook_url = (webhook_url or "").strip()
        self.log_level = (log_level or "milestones").strip().lower()

        self.periodic_enabled = bool(periodic_enabled)
        self.periodic_interval_sec = max(15, int(periodic_interval_sec or 120))
        self.periodic_profiles = max(0, int(periodic_profiles or 0))
        self._last_periodic_ts = time.time()

        self.commands_enabled = bool(commands_enabled)
        self.bot_token = self._clean_bot_token(bot_token)
        self.channel_id = (channel_id or "").strip()
        self.command_prefix = (command_prefix or "/duo").strip()
        self._registered_slash_signature = None

        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "DuolingoNetworkCrawler/2.3"
        })

        self._log_queue = queue.Queue()
        self._embed_queue = queue.Queue()
        self._last_seen_message_id = None
        self._last_polled_channel = None

        # Background worker threads for rate-limited sending, periodic updates, slash gateway, and command polling
        self._sender_thread = threading.Thread(target=self._sender_loop, daemon=True)
        self._sender_thread.start()

        self._periodic_thread = threading.Thread(target=self._periodic_update_loop, daemon=True)
        self._periodic_thread.start()

        self._poller_thread = threading.Thread(target=self._command_poller_loop, daemon=True)
        self._poller_thread.start()

        self._gateway_thread = threading.Thread(target=self._gateway_slash_loop, daemon=True)
        self._gateway_thread.start()

    @staticmethod
    def _clean_bot_token(token):
        t = (token or "").strip().strip('"').strip("'")
        if t.lower().startswith("bot "):
            t = t[4:].strip()
        return t

    def configure(self, webhook_enabled=False, webhook_url="", log_level="milestones",
                  periodic_enabled=True, periodic_interval_sec=120, periodic_profiles=25,
                  commands_enabled=False, bot_token="", channel_id="", command_prefix="/duo"):
        """Updates Discord settings on the fly and auto-registers `/` slash commands when enabled."""
        self.webhook_enabled = bool(webhook_enabled)
        self.webhook_url = (webhook_url or "").strip()
        self.log_level = (log_level or "milestones").strip().lower()
        self.periodic_enabled = bool(periodic_enabled)
        self.periodic_interval_sec = max(15, int(periodic_interval_sec or 120))
        self.periodic_profiles = max(0, int(periodic_profiles or 0))

        self.commands_enabled = bool(commands_enabled)
        self.bot_token = self._clean_bot_token(bot_token)
        new_channel = (channel_id or "").strip()
        if new_channel != self.channel_id:
            self._last_seen_message_id = None
            self._last_polled_channel = None
        self.channel_id = new_channel
        self.command_prefix = (command_prefix or "/duo").strip() or "/duo"

        sig = f"{self.bot_token[:18]}:{self.channel_id}"
        if self.commands_enabled and self.bot_token and sig != self._registered_slash_signature:
            self._registered_slash_signature = sig
            threading.Thread(target=self.register_slash_commands, daemon=True).start()

    def _resolve_application_id(self):
        """Resolves the Discord Application ID from the Bot Token or /oauth2/applications/@me."""
        if not self.bot_token:
            return None
        try:
            first_part = self.bot_token.split(".")[0]
            pad = "=" * ((4 - len(first_part) % 4) % 4)
            decoded = base64.urlsafe_b64decode(first_part + pad).decode("utf-8").strip()
            if decoded.isdigit():
                return decoded
        except Exception:
            pass
        try:
            resp = self.session.get(
                "https://discord.com/api/v10/oauth2/applications/@me",
                headers={"Authorization": f"Bot {self.bot_token}"},
                timeout=8
            )
            if resp.status_code == 200:
                return str(resp.json().get("id") or "")
        except Exception:
            pass
        return None

    def register_slash_commands(self):
        """
        Registers native Discord `/` Slash Commands (`/duo` + shortcut commands `/status`, `/start`, etc.)
        both on the specific Guild (instant 0-second propagation) and Globally.
        """
        if not self.bot_token:
            return False, "Please enter your Discord Bot Token first."

        app_id = self._resolve_application_id()
        if not app_id:
            return False, "Could not resolve Discord Application ID from Bot Token."

        headers = {"Authorization": f"Bot {self.bot_token}", "Content-Type": "application/json"}
        guild_id = None

        if self.channel_id:
            try:
                ch_resp = self.session.get(
                    f"https://discord.com/api/v10/channels/{self.channel_id}",
                    headers=headers,
                    timeout=8
                )
                if ch_resp.status_code == 200:
                    guild_id = ch_resp.json().get("guild_id")
            except Exception:
                pass

        if guild_id:
            try:
                g_resp = self.session.put(
                    f"https://discord.com/api/v10/applications/{app_id}/guilds/{guild_id}/commands",
                    headers=headers,
                    json=self.SLASH_COMMAND_DEFINITIONS,
                    timeout=10
                )
                if g_resp.status_code in (200, 201):
                    msg = f"✔ Registered Discord `/` Slash Commands (`/duo`, `/status`, `/start`, `/stop`, `/resume`, `/user`) in Guild {guild_id}!"
                    if self.backend:
                        self.backend.log(f"[🤖 Discord] {msg}")
                    return True, msg
                return False, f"Discord Guild Slash Command registration returned HTTP {g_resp.status_code}: {g_resp.text[:160]}"
            except Exception as e:
                return False, f"Error registering Guild Slash Commands: {e}"

        try:
            gl_resp = self.session.put(
                f"https://discord.com/api/v10/applications/{app_id}/commands",
                headers=headers,
                json=self.SLASH_COMMAND_DEFINITIONS,
                timeout=10
            )
            if gl_resp.status_code in (200, 201):
                msg = "✔ Registered Global Discord `/` Slash Commands (`/duo`, `/status`, `/start`, etc.)!"
                if self.backend:
                    self.backend.log(f"[🤖 Discord] {msg}")
                return True, msg
            return False, f"Discord Global Slash Command registration returned HTTP {gl_resp.status_code}: {gl_resp.text[:160]}"
        except Exception as e:
            return False, f"Error registering Global Slash Commands: {e}"

    def _handle_slash_interaction(self, interaction):
        """
        Handles an incoming `INTERACTION_CREATE` event from the Discord Gateway WebSocket
        when a user runs a native `/` slash command in Discord.
        """
        if not isinstance(interaction, dict) or interaction.get("type") != 2:
            return

        inter_id = interaction.get("id")
        inter_token = interaction.get("token")
        inter_channel_id = str(interaction.get("channel_id") or "")
        app_id = interaction.get("application_id") or self._resolve_application_id()
        data = interaction.get("data") or {}
        cmd_name = (data.get("name") or "").lower()
        options = data.get("options") or []

        member = interaction.get("member") or {}
        user = member.get("user") or interaction.get("user") or {}
        author_name = user.get("global_name") or user.get("username") or "DiscordUser"

        # 1. Immediately acknowledge the slash command (Type 5 = Deferred Channel Message)
        try:
            self.session.post(
                f"https://discord.com/api/v10/interactions/{inter_id}/{inter_token}/callback",
                json={"type": 5},
                timeout=5
            )
        except Exception:
            pass

        # 2. Convert the slash command payload into our canonical '/duo <subcommand> [args]' string
        if cmd_name == "duo" and options:
            sub_opt = options[0]
            sub_name = sub_opt.get("name", "help")
            sub_args = [str(o.get("value")) for o in (sub_opt.get("options") or []) if o.get("value") is not None]
            cmd_text = f"/duo {sub_name} {' '.join(sub_args)}".strip()
        else:
            top_args = [str(o.get("value")) for o in options if o.get("value") is not None]
            cmd_text = f"/duo {cmd_name} {' '.join(top_args)}".strip()

        # 3. Execute the command
        res = self.backend.discord_commands.handle_command(
            cmd_text, author_name=author_name, post_to_channel=False
        )

        embed = {
            "title": res.get("title", "🦉 Duolingo Crawler"),
            "description": res.get("description", ""),
            "color": res.get("color", 0x58CC02),
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        if res.get("fields"):
            embed["fields"] = res["fields"]
        if self.backend is not None:
            embed["footer"] = {
                "text": (
                    f"Depth {self.backend.current_depth} Queue: {self.backend.queue_current_depth:,} "
                    f"(Total Queue: {self.backend.queue_size:,}) | "
                    f"DB: {self.backend.cached_db_users:,} Users • {self.backend.cached_db_edges:,} Follows"
                )
            }

        # 4. Deliver the Rich Embed to the Slash Command Interaction response
        patched_ok = False
        try:
            p_resp = self.session.patch(
                f"https://discord.com/api/v10/webhooks/{app_id}/{inter_token}/messages/@original",
                json={"embeds": [embed]},
                timeout=8
            )
            patched_ok = p_resp.status_code in (200, 204)
        except Exception:
            pass

        # 5. Universal mirror: also post to the Webhook (if configured) and the Bot Channel
        #    (if the slash command was run in a different channel or if the interaction patch failed)
        skip_ch = inter_channel_id if patched_ok else None
        self._post_payload_to_discord(
            {"username": "Duolingo Crawler", "embeds": [embed]},
            skip_bot_channel_id=skip_ch
        )

    def reset_periodic_timer(self):
        """Resets the periodic update countdown when a crawl starts or resumes."""
        self._last_periodic_ts = time.time()

    def classify_log_message(self, raw_message):
        """
        Categorizes a crawler log line into ('ignore_in_batch', 'errors', 'milestones', 'normal', 'verbose').
        """
        msg = (raw_message or "").strip()
        if not msg or msg.startswith("===="):
            return "ignore_in_batch"

        dedicated_embed_prefixes = (
            "Starting new crawl from:",
            "Resuming crawl originally started from:",
            "Direction:",
            "Order Mode:",
            "Live Gephi Stream:",
            "[✔] Completed all queued profiles at Depth",
            "[✔] Crawl finished!",
            "[⏯] Crawl paused/stopped"
        )
        if any(msg.startswith(p) for p in dedicated_embed_prefixes):
            return "ignore_in_batch"

        if "[⏭️ Cached]" in msg:
            return "verbose"

        error_markers = (
            "[!]", "Error", "Warning", "HTTP 401", "HTTP 403",
            "rejected authentication", "✖", "Could not", "not found. Skipping"
        )
        if any(m in msg for m in error_markers):
            return "errors"

        milestone_markers = (
            "[✔]", "[⏯]", "[i] Reached Max", "[⚡]", "[🗑]", "[Gephi", "🌐 Duolingo Crawler"
        )
        if any(m in msg for m in milestone_markers):
            return "milestones"

        return "normal"

    def should_forward_log(self, raw_message):
        """Determines whether a log message should be sent to Discord under the active log_level."""
        if not self.webhook_enabled:
            return False
        if not self.webhook_url and not (self.bot_token and self.channel_id):
            return False
        if self.log_level == "off":
            return False

        category = self.classify_log_message(raw_message)
        if category == "ignore_in_batch":
            return False
        if self.log_level == "errors":
            return category == "errors"
        if self.log_level == "milestones":
            return category in ("errors", "milestones")
        if self.log_level == "normal":
            return category in ("errors", "milestones", "normal")
        if self.log_level == "verbose":
            return True
        return False

    @staticmethod
    def format_log_entry_markdown(formatted_line, raw_message=""):
        """Converts a raw crawler log line into a clean Discord Markdown bullet."""
        ts_match = re.match(r"^\[(\d{2}:\d{2}:\d{2})\]\s*(.*)$", formatted_line.strip())
        if ts_match:
            ts_str, body = ts_match.group(1), ts_match.group(2).strip()
        else:
            ts_str = time.strftime("%H:%M:%S")
            body = (raw_message or formatted_line).strip()

        m_insp = re.match(r"^\[([^\]]+)\]\s+Inspecting\s+'([^']+)'\s+\((Depth\s+[^)]+)\)\.\.\.$", body)
        if m_insp:
            prog, uname, depth_info = m_insp.groups()
            return f"`{ts_str}` 🔍 **`[{prog}]`** Inspecting **@{uname}** *({depth_info})*"

        m_found = re.match(r"^->\s+Found\s+(\d+)\s+(followers|following)\s+\(Streak:\s+(\d+)\)\.$", body)
        if m_found:
            count, kind, streak = m_found.groups()
            icon = "📥" if kind == "followers" else "📤"
            return f"╰ {icon} Found **{count}** {kind} • 🔥 Streak: **{streak}**"

        m_cache = re.match(
            r"^\[⏭️ Cached\]\s+Passed over\s+'([^']+)'\s+\(Depth\s+(\d+)\)\s+—\s+loaded\s+(\d+)\s+followers\s+&\s+(\d+)\s+following.*$",
            body
        )
        if m_cache:
            uname, depth, fwers, fwing = m_cache.groups()
            return f"`{ts_str}` ⏭️ **@{uname}** *(Depth {depth}, Cached)* — `{fwers}` followers • `{fwing}` following"

        if any(w in body for w in ("Error", "Warning", "[!]", "HTTP 401", "HTTP 403", "not found")):
            clean_body = body.lstrip("-> ").strip()
            return f"`{ts_str}` ⚠️ **{clean_body}**"

        if body.startswith("[i]") or body.startswith("[✔]") or body.startswith("[⚡]"):
            return f"`{ts_str}` 📌 **{body}**"

        return f"`{ts_str}` • {body}"

    def enqueue_log(self, formatted_line, raw_message=""):
        """Queues a log line for rich-embed batched Discord delivery if it matches log_level."""
        raw = raw_message or formatted_line
        if self.should_forward_log(raw):
            category = self.classify_log_message(raw)
            md_line = self.format_log_entry_markdown(formatted_line, raw)
            self._log_queue.put((category, md_line))

    def enqueue_embed(self, title, description="", color=0x58CC02, fields=None, thumbnail_url="", footer_text=""):
        """Queues a rich Discord Embed for universal delivery to Webhook and/or Bot Channel."""
        if not self.webhook_url and not (self.bot_token and self.channel_id):
            return
        embed = {
            "title": title,
            "description": description,
            "color": color,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        if fields:
            embed["fields"] = fields
        if thumbnail_url:
            embed["thumbnail"] = {"url": thumbnail_url}
        if footer_text:
            embed["footer"] = {"text": footer_text}
        elif self.backend is not None:
            embed["footer"] = {
                "text": (
                    f"Depth {self.backend.current_depth} Queue: {self.backend.queue_current_depth:,} "
                    f"(Total Queue: {self.backend.queue_size:,}) | "
                    f"DB: {self.backend.cached_db_users:,} Users • {self.backend.cached_db_edges:,} Follows"
                )
            }
        self._embed_queue.put(embed)

    def _post_payload_to_discord(self, payload, skip_bot_channel_id=None):
        """
        Universal Discord Dispatcher:
        Posts the given message/embed payload to BOTH the configured Discord Webhook URL
        AND the configured Discord Bot Channel (if both are set), or to whichever one is configured.
        """
        has_webhook = bool(self.webhook_url)
        has_bot = bool(self.bot_token and self.channel_id)

        if not has_webhook and not has_bot:
            return False, "Neither a Discord Webhook URL nor Bot Token + Channel ID is configured."

        successes = []
        errors = []

        # 1. Deliver to Outgoing Discord Webhook (if configured)
        if has_webhook:
            try:
                resp = self.session.post(self.webhook_url, json=payload, timeout=8)
                if resp.status_code in (200, 204):
                    successes.append("Discord Webhook")
                elif resp.status_code == 429:
                    retry_after = float(resp.json().get("retry_after", 1.5))
                    time.sleep(min(retry_after, 5.0))
                    resp2 = self.session.post(self.webhook_url, json=payload, timeout=8)
                    if resp2.status_code in (200, 204):
                        successes.append("Discord Webhook")
                    else:
                        errors.append(f"Webhook HTTP {resp2.status_code}: {resp2.text[:120]}")
                else:
                    errors.append(f"Webhook HTTP {resp.status_code}: {resp.text[:120]}")
            except Exception as e:
                errors.append(f"Webhook error: {e}")

        # 2. Deliver to Discord Bot Channel API (if configured and not already delivered via interaction)
        if has_bot and str(self.channel_id) != str(skip_bot_channel_id or ""):
            url = f"https://discord.com/api/v10/channels/{self.channel_id}/messages"
            headers = {"Authorization": f"Bot {self.bot_token}"}
            bot_payload = {k: v for k, v in payload.items() if k in ("content", "embeds", "components")}
            try:
                resp = self.session.post(url, json=bot_payload, headers=headers, timeout=8)
                if resp.status_code in (200, 201):
                    successes.append("Discord Bot Channel")
                elif resp.status_code == 429:
                    retry_after = float(resp.json().get("retry_after", 1.5))
                    time.sleep(min(retry_after, 5.0))
                    resp2 = self.session.post(url, json=bot_payload, headers=headers, timeout=8)
                    if resp2.status_code in (200, 201):
                        successes.append("Discord Bot Channel")
                    else:
                        errors.append(f"Bot API HTTP {resp2.status_code}: {resp2.text[:120]}")
                else:
                    errors.append(f"Bot API HTTP {resp.status_code}: {resp.text[:120]}")
            except Exception as e:
                errors.append(f"Bot API error: {e}")

        if successes:
            msg = f"Sent via {' & '.join(successes)}."
            if errors:
                msg += f" (Warning: {'; '.join(errors)})"
            return True, msg

        if errors:
            return False, " | ".join(errors)
        return True, "Delivered via Discord Interaction."

    def send_test_message(self, stats_dict=None):
        """Sends an immediate test embed universally to the Discord Webhook and/or Bot Channel."""
        stats = stats_dict or {}
        periodic_summary = (
            f"Every `{self.periodic_interval_sec}s`"
            + (f" or `{self.periodic_profiles}` profiles" if self.periodic_profiles > 0 else "")
            if self.periodic_enabled else "`Disabled`"
        )
        targets_active = []
        if self.webhook_url:
            targets_active.append("Webhook")
        if self.bot_token and self.channel_id:
            targets_active.append("Bot Channel")
        targets_str = " + ".join(targets_active) if targets_active else "None"

        fields = [
            {"name": "📡 Active Targets", "value": f"`{targets_str}`", "inline": True},
            {"name": "🔊 Log Verbosity", "value": f"`{self.log_level.upper()}`", "inline": True},
            {"name": "⏱️ Periodic Updates", "value": periodic_summary, "inline": True},
            {"name": "🤖 Slash Commands", "value": f"`{'ENABLED' if self.commands_enabled else 'DISABLED'}` (`/duo help`)", "inline": True},
            {"name": "🗄️ Database Network", "value": f"**{stats.get('db_users', 0):,}** Users • **{stats.get('db_edges', 0):,}** Follow Arrows", "inline": False}
        ]
        embed = {
            "title": "🦉 Duolingo Network Crawler — Discord Connected!",
            "description": (
                "Your Home Server crawler is linked to Discord with **Universal Rich Embed Delivery**.\n"
                "All updates post automatically to your configured Webhook and/or Bot Channel."
            ),
            "color": 0x58CC02,
            "fields": fields,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        return self._post_payload_to_discord({"username": "Duolingo Crawler", "embeds": [embed]})

    def send_embed_sync(self, title, description="", color=0x1CB0F6, fields=None, thumbnail_url=""):
        """Synchronously posts a rich embed universally to Discord (Webhook + Bot) and returns (ok, msg)."""
        embed = {
            "title": title,
            "description": description,
            "color": color,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        if fields:
            embed["fields"] = fields
        if thumbnail_url:
            embed["thumbnail"] = {"url": thumbnail_url}
        if self.backend is not None:
            embed["footer"] = {
                "text": (
                    f"Depth {self.backend.current_depth} Queue: {self.backend.queue_current_depth:,} "
                    f"(Total Queue: {self.backend.queue_size:,}) | "
                    f"DB: {self.backend.cached_db_users:,} Users • {self.backend.cached_db_edges:,} Follows"
                )
            }
        return self._post_payload_to_discord({"username": "Duolingo Crawler", "embeds": [embed]})

    def _sender_loop(self):
        """
        Background daemon thread that drains queued milestone embeds and groups
        activity log lines into styled Discord Rich Embeds every ~1.6 seconds.
        """
        while True:
            try:
                while not self._embed_queue.empty():
                    embed = self._embed_queue.get_nowait()
                    self._post_payload_to_discord({"username": "Duolingo Crawler", "embeds": [embed]})
                    time.sleep(0.4)

                lines = []
                categories_in_batch = set()
                total_len = 0
                while not self._log_queue.empty() and total_len < 3400 and len(lines) < 22:
                    cat, md_line = self._log_queue.get_nowait()
                    categories_in_batch.add(cat)
                    lines.append(md_line)
                    total_len += len(md_line) + 1

                if lines:
                    if "errors" in categories_in_batch:
                        embed_title = "⚠️ Crawler Alerts & Activity"
                        embed_color = 0xFF4B4B
                    elif "milestones" in categories_in_batch:
                        embed_title = "📌 Crawler Milestone & Activity Log"
                        embed_color = 0x58CC02
                    elif categories_in_batch == {"verbose"}:
                        embed_title = "⏭️ Cached Pass-Over Activity"
                        embed_color = 0x64748B
                    else:
                        embed_title = "🕷️ Live Crawler Activity Feed"
                        embed_color = 0x1CB0F6

                    footer_str = "Duolingo Network Crawler"
                    if self.backend is not None:
                        footer_str = (
                            f"Crawled: {self.backend.crawled_this_run:,} | "
                            f"Depth {self.backend.current_depth} Queue: {self.backend.queue_current_depth:,} "
                            f"(Total: {self.backend.queue_size:,}) | "
                            f"DB: {self.backend.cached_db_users:,} Users • {self.backend.cached_db_edges:,} Follows"
                        )

                    activity_embed = {
                        "title": embed_title,
                        "description": "\n".join(lines)[:4000],
                        "color": embed_color,
                        "footer": {"text": footer_str},
                        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                    }
                    self._post_payload_to_discord({
                        "username": "Duolingo Crawler",
                        "embeds": [activity_embed]
                    })
            except Exception:
                pass

            time.sleep(1.6)

    def _periodic_update_loop(self):
        """
        Background timer that dispatches a rich Periodic Crawl Progress Embed
        every `self.periodic_interval_sec` seconds while a crawl is active.
        """
        while True:
            try:
                if (
                    self.backend is not None
                    and self.backend.is_crawling
                    and self.webhook_enabled
                    and self.periodic_enabled
                    and self.log_level != "off"
                    and self.periodic_interval_sec >= 15
                ):
                    now = time.time()
                    if (now - self._last_periodic_ts) >= self.periodic_interval_sec:
                        self._last_periodic_ts = now
                        self.backend.queue_periodic_discord_update(trigger_reason=f"Timer ({self.periodic_interval_sec}s)")
                else:
                    self._last_periodic_ts = time.time()
            except Exception:
                pass
            time.sleep(2.0)

    def _gateway_slash_loop(self):
        """
        Maintains a lightweight Discord Gateway WebSocket connection (`intents: 1`, zero privileged
        intents required) so native Discord `/` Slash Commands work behind NAT with zero port-forwarding.
        """
        while True:
            if (
                not self.commands_enabled
                or not self.bot_token
                or self.backend is None
                or not self.backend.plugins.is_enabled("discord")
            ):
                time.sleep(3.0)
                continue

            ws = None
            try:
                ws = _MiniTLSWebSocket("gateway.discord.gg", "/?v=10&encoding=json", timeout=12.0)
                hello = ws.recv_json()
                if hello.get("op") != 10:
                    ws.close()
                    time.sleep(5.0)
                    continue

                hb_interval = float(hello["d"]["heartbeat_interval"]) / 1000.0
                last_seq = None

                ws.send_json({
                    "op": 2,
                    "d": {
                        "token": self.bot_token,
                        "intents": 1,
                        "properties": {
                            "os": "linux",
                            "browser": "duolingo_crawler",
                            "device": "duolingo_crawler"
                        }
                    }
                })

                last_hb = time.time()
                ws.settimeout(2.5)

                while self.commands_enabled and self.bot_token and self.backend.plugins.is_enabled("discord"):
                    now = time.time()
                    if now - last_hb >= (hb_interval * 0.85):
                        ws.send_json({"op": 1, "d": last_seq})
                        last_hb = now

                    try:
                        pkt = ws.recv_json()
                    except (socket.timeout, TimeoutError):
                        continue

                    op = pkt.get("op")
                    if pkt.get("s") is not None:
                        last_seq = pkt.get("s")

                    if op == 1:
                        ws.send_json({"op": 1, "d": last_seq})
                        last_hb = time.time()
                    elif op == 7 or op == 9:
                        break
                    elif op == 0 and pkt.get("t") == "INTERACTION_CREATE":
                        threading.Thread(
                            target=self._handle_slash_interaction,
                            args=(pkt.get("d"),),
                            daemon=True
                        ).start()
            except Exception:
                time.sleep(5.0)
            finally:
                if ws is not None:
                    ws.close()
            time.sleep(2.0)

    def _command_poller_loop(self):
        """
        Polls the configured Discord channel for text commands starting with `self.command_prefix`
        (e.g., `/duo status`, `!duo start username`) every 3.5 seconds when `commands_enabled` is True.
        """
        while True:
            try:
                if (
                    self.commands_enabled
                    and self.bot_token
                    and self.channel_id
                    and self.backend is not None
                    and self.backend.plugins.is_enabled("discord")
                ):
                    self._poll_channel_once()
            except Exception:
                pass
            time.sleep(3.5)

    def _poll_channel_once(self):
        url = f"https://discord.com/api/v10/channels/{self.channel_id}/messages?limit=6"
        if self._last_seen_message_id and self._last_polled_channel == self.channel_id:
            url += f"&after={self._last_seen_message_id}"

        headers = {"Authorization": f"Bot {self.bot_token}"}
        resp = self.session.get(url, headers=headers, timeout=8)
        if resp.status_code != 200:
            return

        messages = resp.json()
        if not isinstance(messages, list) or not messages:
            self._last_polled_channel = self.channel_id
            return

        if self._last_seen_message_id is None or self._last_polled_channel != self.channel_id:
            self._last_seen_message_id = str(messages[0].get("id"))
            self._last_polled_channel = self.channel_id
            return

        for msg in reversed(messages):
            msg_id = str(msg.get("id", ""))
            if msg_id:
                self._last_seen_message_id = msg_id

            author = msg.get("author") or {}
            if author.get("bot"):
                continue

            content = (msg.get("content") or "").strip()
            prefix_low = self.command_prefix.lower()
            if (
                content.lower().startswith(prefix_low)
                or content.lower().startswith("/duo")
                or content.lower().startswith("!duo")
            ):
                author_name = author.get("global_name") or author.get("username") or "DiscordUser"
                self.backend.handle_discord_command(content, author_name=author_name)