# File: discord_integration.py
"""
Discord Webhook & Two-Way Interactive Command Manager
=====================================================
Provides:
  1. Richly formatted Discord Embeds for all outgoing activity logs, errors,
     milestones, start/stop events, and periodic crawl progress updates.
  2. Configurable log verbosity levels:
       - 'off'        : No automatic logs sent (commands & manual pushes only)
       - 'errors'     : Errors and warnings only (Red embeds)
       - 'milestones' : Crawl start/pause/finish, depth completions & periodic updates
       - 'normal'     : Every crawled profile formatted into clean activity embeds
       - 'verbose'    : Every log line including '[⏭️ Cached]' pass-overs
  3. Periodic Status Embeds (triggered every X seconds and/or every Y profiles
     while a crawl is active).
  4. Two-Way Interactive Discord Command Listener (using a Discord Bot Token + Channel ID
     or POST /api/discord/command).
"""

import queue
import re
import threading
import time
import requests


class DiscordManager:
    """
    Manages rate-limit-safe outgoing Discord webhook rich embeds, periodic progress
    updates, and polls a Discord channel for interactive commands.
    """

    LOG_LEVEL_DESCRIPTIONS = {
        "off": "Off (Only send manual status pushes & command replies)",
        "errors": "Errors & Warnings Only ([!], HTTP errors, failures)",
        "milestones": "Milestones & Periodic Updates (Start, Stop, Depth Completed, Periodic Progress)",
        "normal": "Normal (Rich activity embeds for every inspected profile + milestones)",
        "verbose": "Verbose (Every single log event including cached pass-overs)"
    }

    def __init__(self, backend=None, webhook_enabled=False, webhook_url="",
                 log_level="milestones", periodic_enabled=True,
                 periodic_interval_sec=120, periodic_profiles=25,
                 commands_enabled=False, bot_token="", channel_id="",
                 command_prefix="!duo"):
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
        self.command_prefix = (command_prefix or "!duo").strip()

        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "DuolingoNetworkCrawler/2.1"
        })

        self._log_queue = queue.Queue()
        self._embed_queue = queue.Queue()
        self._last_seen_message_id = None
        self._last_polled_channel = None

        # Background worker threads for rate-limited sending, periodic updates, and command polling
        self._sender_thread = threading.Thread(target=self._sender_loop, daemon=True)
        self._sender_thread.start()

        self._periodic_thread = threading.Thread(target=self._periodic_update_loop, daemon=True)
        self._periodic_thread.start()

        self._poller_thread = threading.Thread(target=self._command_poller_loop, daemon=True)
        self._poller_thread.start()

    @staticmethod
    def _clean_bot_token(token):
        t = (token or "").strip().strip('"').strip("'")
        if t.lower().startswith("bot "):
            t = t[4:].strip()
        return t

    def configure(self, webhook_enabled=False, webhook_url="", log_level="milestones",
                  periodic_enabled=True, periodic_interval_sec=120, periodic_profiles=25,
                  commands_enabled=False, bot_token="", channel_id="", command_prefix="!duo"):
        """Updates Discord settings on the fly."""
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
        self.command_prefix = (command_prefix or "!duo").strip() or "!duo"

    def reset_periodic_timer(self):
        """Resets the periodic update countdown when a crawl starts or resumes."""
        self._last_periodic_ts = time.time()

    def classify_log_message(self, raw_message):
        """
        Categorizes a crawler log line into ('ignore_in_batch', 'errors', 'milestones', 'normal', 'verbose').
        Lines that already trigger dedicated rich milestone embeds (like '====' headers)
        are marked 'ignore_in_batch' so they don't duplicate.
        """
        msg = (raw_message or "").strip()
        if not msg or msg.startswith("===="):
            return "ignore_in_batch"

        # Structured milestone lines that already have dedicated rich embeds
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

        # 1. Cached pass-over lines -> 'verbose' only
        if "[⏭️ Cached]" in msg:
            return "verbose"

        # 2. Errors & warnings
        error_markers = (
            "[!]", "Error", "Warning", "HTTP 401", "HTTP 403",
            "rejected authentication", "✖", "Could not", "not found. Skipping"
        )
        if any(m in msg for m in error_markers):
            return "errors"

        # 3. Crawl milestones & summary events
        milestone_markers = (
            "[✔]", "[⏯]", "[i] Reached Max", "[⚡]", "[🗑]", "[Gephi", "🌐 Duolingo Crawler"
        )
        if any(m in msg for m in milestone_markers):
            return "milestones"

        # 4. Standard per-profile crawl progress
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
        """
        Converts a raw crawler log line into a clean, readable Discord Markdown bullet
        for rich activity embeds (instead of a plain unformatted text block).
        """
        ts_match = re.match(r"^\[(\d{2}:\d{2}:\d{2})\]\s*(.*)$", formatted_line.strip())
        if ts_match:
            ts_str, body = ts_match.group(1), ts_match.group(2).strip()
        else:
            ts_str = time.strftime("%H:%M:%S")
            body = (raw_message or formatted_line).strip()

        # Pattern 1: [12/50] Inspecting 'username' (Depth 2 | 41 left in Depth 2)...
        m_insp = re.match(r"^\[([^\]]+)\]\s+Inspecting\s+'([^']+)'\s+\((Depth\s+[^)]+)\)\.\.\.$", body)
        if m_insp:
            prog, uname, depth_info = m_insp.groups()
            return f"`{ts_str}` 🔍 **`[{prog}]`** Inspecting **@{uname}** *({depth_info})*"

        # Pattern 2: -> Found 131 followers (Streak: 221).
        m_found = re.match(r"^->\s+Found\s+(\d+)\s+(followers|following)\s+\(Streak:\s+(\d+)\)\.$", body)
        if m_found:
            count, kind, streak = m_found.groups()
            icon = "📥" if kind == "followers" else "📤"
            return f"╰ {icon} Found **{count}** {kind} • 🔥 Streak: **{streak}**"

        # Pattern 3: [⏭️ Cached] Passed over 'username' (Depth 1) — loaded X followers & Y following from DB.
        m_cache = re.match(
            r"^\[⏭️ Cached\]\s+Passed over\s+'([^']+)'\s+\(Depth\s+(\d+)\)\s+—\s+loaded\s+(\d+)\s+followers\s+&\s+(\d+)\s+following.*$",
            body
        )
        if m_cache:
            uname, depth, fwers, fwing = m_cache.groups()
            return f"`{ts_str}` ⏭️ **@{uname}** *(Depth {depth}, Cached)* — `{fwers}` followers • `{fwing}` following"

        # Pattern 4: Errors / Warnings
        if any(w in body for w in ("Error", "Warning", "[!]", "HTTP 401", "HTTP 403", "not found")):
            clean_body = body.lstrip("-> ").strip()
            return f"`{ts_str}` ⚠️ **{clean_body}**"

        # Pattern 5: Milestones / Info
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
        """Queues a rich Discord Embed for immediate delivery."""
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

    def _post_payload_to_discord(self, payload):
        """
        Sends a message or embed payload to Discord via the configured Webhook URL,
        or falls back to the Bot Token + Channel ID REST endpoint if no Webhook URL is set.
        """
        if self.webhook_url:
            try:
                resp = self.session.post(self.webhook_url, json=payload, timeout=8)
                if resp.status_code in (200, 204):
                    return True, "Sent via Discord Webhook."
                if resp.status_code == 429:
                    retry_after = float(resp.json().get("retry_after", 1.5))
                    time.sleep(min(retry_after, 5.0))
                    resp2 = self.session.post(self.webhook_url, json=payload, timeout=8)
                    if resp2.status_code in (200, 204):
                        return True, "Sent via Discord Webhook after rate-limit wait."
                return False, f"Webhook HTTP {resp.status_code}: {resp.text[:160]}"
            except Exception as e:
                return False, f"Webhook error: {e}"

        if self.bot_token and self.channel_id:
            url = f"https://discord.com/api/v10/channels/{self.channel_id}/messages"
            headers = {"Authorization": f"Bot {self.bot_token}"}
            try:
                resp = self.session.post(url, json=payload, headers=headers, timeout=8)
                if resp.status_code in (200, 201):
                    return True, "Sent via Discord Bot Channel API."
                return False, f"Bot API HTTP {resp.status_code}: {resp.text[:160]}"
            except Exception as e:
                return False, f"Bot API error: {e}"

        return False, "Neither a Discord Webhook URL nor Bot Token + Channel ID is configured."

    def send_test_message(self, stats_dict=None):
        """Sends an immediate test embed to verify the Discord Webhook or Bot setup."""
        stats = stats_dict or {}
        periodic_summary = (
            f"Every `{self.periodic_interval_sec}s`"
            + (f" or `{self.periodic_profiles}` profiles" if self.periodic_profiles > 0 else "")
            if self.periodic_enabled else "`Disabled`"
        )
        fields = [
            {"name": "🔊 Log Verbosity", "value": f"`{self.log_level.upper()}`", "inline": True},
            {"name": "⏱️ Periodic Updates", "value": periodic_summary, "inline": True},
            {"name": "🤖 Bot Commands", "value": f"`{'ENABLED' if self.commands_enabled else 'DISABLED'}` (`{self.command_prefix} help`)", "inline": True},
            {"name": "🗄️ Database Network", "value": f"**{stats.get('db_users', 0):,}** Users • **{stats.get('db_edges', 0):,}** Follow Arrows", "inline": False}
        ]
        embed = {
            "title": "🦉 Duolingo Network Crawler — Discord Connected!",
            "description": (
                "Your Home Server crawler is linked to Discord with **Rich Embed Formatting**.\n"
                f"Type `{self.command_prefix} help` in your channel (if Bot Commands are enabled) to control the crawler interactively."
            ),
            "color": 0x58CC02,
            "fields": fields,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        return self._post_payload_to_discord({"username": "Duolingo Crawler", "embeds": [embed]})

    def send_embed_sync(self, title, description="", color=0x1CB0F6, fields=None, thumbnail_url=""):
        """Synchronously posts a rich embed to Discord and returns (ok, msg)."""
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
                # 1. Send any queued rich milestone/status embeds first
                while not self._embed_queue.empty():
                    embed = self._embed_queue.get_nowait()
                    self._post_payload_to_discord({"username": "Duolingo Crawler", "embeds": [embed]})
                    time.sleep(0.4)

                # 2. Batch any queued activity log lines into a styled Discord Embed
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
                        embed_color = 0xFF4B4B  # Duolingo Red
                    elif "milestones" in categories_in_batch:
                        embed_title = "📌 Crawler Milestone & Activity Log"
                        embed_color = 0x58CC02  # Duolingo Green
                    elif categories_in_batch == {"verbose"}:
                        embed_title = "⏭️ Cached Pass-Over Activity"
                        embed_color = 0x64748B  # Slate
                    else:
                        embed_title = "🕷️ Live Crawler Activity Feed"
                        embed_color = 0x1CB0F6  # Duolingo Blue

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

    def _command_poller_loop(self):
        """
        Polls the configured Discord channel for commands starting with self.command_prefix.
        Works inside a home server Docker container behind NAT without port forwarding.
        """
        while True:
            try:
                if (
                    self.commands_enabled
                    and self.bot_token
                    and self.channel_id
                    and self.backend is not None
                ):
                    self._poll_channel_once()
            except Exception:
                pass
            time.sleep(2.5)

    def _poll_channel_once(self):
        url = f"https://discord.com/api/v10/channels/{self.channel_id}/messages"
        headers = {"Authorization": f"Bot {self.bot_token}"}

        if self._last_polled_channel != self.channel_id or self._last_seen_message_id is None:
            resp = self.session.get(f"{url}?limit=1", headers=headers, timeout=8)
            if resp.status_code == 200:
                msgs = resp.json()
                self._last_polled_channel = self.channel_id
                if isinstance(msgs, list) and msgs:
                    self._last_seen_message_id = str(msgs[0].get("id"))
                else:
                    self._last_seen_message_id = "0"
            return

        query_url = f"{url}?limit=10"
        if self._last_seen_message_id and self._last_seen_message_id != "0":
            query_url += f"&after={self._last_seen_message_id}"

        resp = self.session.get(query_url, headers=headers, timeout=8)
        if resp.status_code != 200:
            return

        messages = resp.json()
        if not isinstance(messages, list) or not messages:
            return

        for msg in reversed(messages):
            msg_id = str(msg.get("id") or "")
            if msg_id:
                self._last_seen_message_id = msg_id

            author = msg.get("author") or {}
            if author.get("bot") or msg.get("webhook_id"):
                continue

            content = (msg.get("content") or "").strip()
            prefix_low = self.command_prefix.lower()
            if content.lower().startswith(prefix_low):
                author_name = author.get("global_name") or author.get("username") or "DiscordUser"
                self.backend.handle_discord_command(content, author_name=author_name)