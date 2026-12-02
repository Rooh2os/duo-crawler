# File: discord_commands.py
"""
Discord Command Router & Periodic Progress Embed Builder
========================================================
Parses and executes interactive `!duo` commands received from Discord or the Web UI,
and builds the periodic progress update embeds.
"""

import time
from discord_integration import DiscordManager


class DiscordCommandRouter:
    """Routes `!duo` commands and generates periodic crawl progress embeds."""

    def __init__(self, backend):
        self.backend = backend

    @staticmethod
    def build_progress_bar(current, maximum, width=10):
        if not maximum or maximum <= 0:
            return "♾️ Infinite Crawl"
        ratio = min(1.0, max(0.0, float(current) / float(maximum)))
        filled = int(round(ratio * width))
        bar = "🟩" * filled + "⬜" * (width - filled)
        pct = int(round(ratio * 100))
        return f"{bar} **{pct}%** (`{current:,}/{maximum:,}`)"

    def queue_periodic_discord_update(self, trigger_reason="Periodic Update"):
        if not self.backend.plugins.is_enabled("discord") or not self.backend.discord.webhook_enabled:
            return

        cfg = self.backend.settings
        is_infinite = bool(cfg.get("infinite_crawl", False))
        use_depth = (not is_infinite) and bool(cfg.get("use_depth_limit", True))
        use_profiles = (not is_infinite) and bool(cfg.get("use_profiles_limit", True))
        max_depth = int(cfg.get("max_depth", 2))
        max_profiles = int(cfg.get("max_profiles", 15))

        elapsed_sec = max(1.0, time.time() - (self.backend._crawl_start_ts or time.time()))
        mins, secs = divmod(int(elapsed_sec), 60)
        hrs, mins = divmod(mins, 60)
        elapsed_str = f"{hrs}h {mins}m {secs}s" if hrs > 0 else f"{mins}m {secs}s"
        rate_per_min = (self.backend.crawled_this_run / elapsed_sec) * 60.0

        if use_profiles:
            prog_value = self.build_progress_bar(self.backend.crawled_this_run, max_profiles)
        else:
            prog_value = f"**{self.backend.crawled_this_run:,}** new profiles crawled *(No profile limit)*"

        depth_str = (
            f"Depth **{self.backend.current_depth}** / `{max_depth}`"
            if use_depth else f"Depth **{self.backend.current_depth}** *(Unlimited)*"
        )

        fields = [
            {"name": "📈 Run Progress", "value": prog_value, "inline": False},
            {"name": "🧭 Current Depth", "value": depth_str, "inline": True},
            {
                "name": f"🎯 Depth {self.backend.current_depth} Queue",
                "value": f"**{self.backend.queue_current_depth:,}** left at Depth {self.backend.current_depth}",
                "inline": True
            },
            {"name": "📋 Total Queue", "value": f"**{self.backend.queue_size:,}** total", "inline": True},
            {"name": "⚡ Crawl Speed & Time", "value": f"`{rate_per_min:.1f} profiles/min` • `{elapsed_str}`", "inline": True},
            {"name": "⏭️ Cached Pass-Overs", "value": f"**{self.backend.skipped_cached_this_run:,}** accounts", "inline": True},
            {
                "name": "🔍 Latest Profile",
                "value": f"`@{self.backend._last_inspected_user or cfg.get('start_username', 'DuoOwl')}`",
                "inline": True
            },
            {
                "name": "🗄️ Total Database Network",
                "value": f"**{self.backend.cached_db_users:,}** Users • **{self.backend.cached_db_edges:,}** Follow Arrows",
                "inline": False
            }
        ]
        cluster_md = self.backend.cluster.format_cluster_speeds_markdown()
        if cluster_md:
            fields.append({
                "name": "🌐 Cluster Server Speeds (Profiles/Min)",
                "value": cluster_md,
                "inline": False
            })

        self.backend.discord.enqueue_embed(
            title="⏱️ Periodic Crawl Progress Update",
            description=f"Active crawl started from **@{cfg.get('start_username', 'DuoOwl')}** • Trigger: `{trigger_reason}`",
            color=0x1CB0F6,
            fields=fields
        )

    def handle_command(self, raw_command_text, author_name="Discord", post_to_channel=True):
        cfg = self.backend.settings
        prefix = (cfg.get("discord_command_prefix") or "/duo").strip()
        cmdline = (raw_command_text or "").strip()

        # Strip '/duo', '!duo', or leading '/' so native slash commands and text commands share the same router
        if cmdline.lower().startswith(prefix.lower()):
            cmdline = cmdline[len(prefix):].strip()
        elif cmdline.lower().startswith("/duo"):
            cmdline = cmdline[4:].strip()
        elif cmdline.lower().startswith("!duo"):
            cmdline = cmdline[4:].strip()
        elif cmdline.startswith("/"):
            cmdline = cmdline[1:].strip()

        parts = cmdline.split()
        sub = parts[0].lower() if parts else "help"
        args = parts[1:]

        self.backend.log(f"[💬 Discord /Cmd from @{author_name}] /duo {cmdline}")

        def _reply(title, description="", color=0x58CC02, fields=None):
            ok, msg = True, "Handled via Slash Interaction"
            if post_to_channel:
                ok, msg = self.backend.discord.send_embed_sync(
                    title=title,
                    description=description,
                    color=color,
                    fields=fields
                )
            return {
                "ok": True,
                "discord_sent": ok,
                "discord_msg": msg,
                "title": title,
                "description": description,
                "color": color,
                "fields": fields or []
            }

        if sub in ("help", "?"):
            help_desc = (
                "**Native Discord `/` Slash Commands:**\n"
                "**`/duo status`** *(or `/status`)* — View live crawler telemetry, cluster speeds & DB totals\n"
                "**`/duo start [username]`** *(or `/start`)* — Start a new crawl\n"
                "**`/duo resume`** *(or `/resume`)* — Resume saved crawl from SQLite checkpoint\n"
                "**`/duo stop`** *(or `/stop`)* — Pause/stop active crawl and save checkpoint\n"
                "**`/duo depth <N|off>`** *(or `/depth`)* — Set Max Depth limit (e.g. `/duo depth 3`)\n"
                "**`/duo profiles <N|off>`** — Set Max Profiles limit (e.g. `/duo profiles 200`)\n"
                "**`/duo threads <1-16>`** *(or `/threads`)* — Set parallel crawler worker threads\n"
                "**`/duo infinite <on|off>`** — Toggle Infinite Crawl mode\n"
                "**`/duo skip <on|off>`** — Toggle passing over already-scanned accounts\n"
                "**`/duo mode <both|followers|following>`** — Set connections direction\n"
                "**`/duo order <bfs|dfs|fifo|random>`** — Set queue traversal order\n"
                "**`/duo periodic <on|off|sec> [profiles]`** — Configure periodic progress updates\n"
                "**`/duo loglevel <off|errors|milestones|normal|verbose>`** — Change Discord log verbosity\n"
                "**`/duo user <username>`** *(or `/user`)* — Inspect a Duolingo user profile & courses\n"
                "**`/duo gephi`** — Push full SQLite database snapshot to Gephi on PC\n"
                "**`/duo backfill`** — Backfill missing streaks for outer-edge frontier nodes"
            )
            return _reply("🦉 Duolingo Crawler — Discord `/` Slash Commands", help_desc, color=0x1CB0F6)

        if sub == "status":
            state_badge = "🟢 **CRAWLING ACTIVE**" if self.backend.is_crawling else "⚪ **IDLE / PAUSED**"
            ckpt = self.backend.cached_checkpoint_meta
            ckpt_str = (
                f"Yes (`{ckpt['visited_count']}` done, `{ckpt['queue_count']}` queued)"
                if ckpt.get("exists") else "None"
            )
            periodic_str = (
                f"`ON` (Every `{self.backend.discord.periodic_interval_sec}s`"
                + (f" / `{self.backend.discord.periodic_profiles}` profiles)" if self.backend.discord.periodic_profiles > 0 else ")")
                if self.backend.discord.periodic_enabled else "`OFF`"
            )
            cluster_telemetry = self.backend.cluster.get_telemetry()
            total_rate_str = f"`{cluster_telemetry['total_rate_per_min']:.1f} profiles/min`"
            fields = [
                {"name": "State", "value": state_badge, "inline": True},
                {"name": "Start Target", "value": f"`{cfg.get('start_username')}`", "inline": True},
                {
                    "name": "Crawled (Run)",
                    "value": f"**{self.backend.crawled_this_run:,}** (+{self.backend.skipped_cached_this_run:,} cached)",
                    "inline": True
                },
                {"name": "Current Depth", "value": f"**{self.backend.current_depth}**", "inline": True},
                {
                    "name": f"Depth {self.backend.current_depth} Queue",
                    "value": f"**{self.backend.queue_current_depth:,}** left at Depth {self.backend.current_depth}",
                    "inline": True
                },
                {"name": "Total Queue Size", "value": f"**{self.backend.queue_size:,}**", "inline": True},
                {"name": "⚡ Total Crawl Speed", "value": total_rate_str, "inline": True},
                {"name": "Stop Rule", "value": self.backend._format_stop_rule_summary(), "inline": True},
                {"name": "Saved Checkpoint", "value": ckpt_str, "inline": False},
                {
                    "name": "🗄️ Total DB Network",
                    "value": f"**{self.backend.cached_db_users:,}** Users • **{self.backend.cached_db_edges:,}** Follow Arrows",
                    "inline": False
                },
                {
                    "name": "🔊 Discord Feed",
                    "value": f"Level: `{cfg.get('discord_log_level', 'milestones').upper()}` • Periodic: {periodic_str}",
                    "inline": False
                }
            ]
            cluster_md = self.backend.cluster.format_cluster_speeds_markdown()
            if cluster_md:
                fields.append({
                    "name": "🌐 Cluster Server Speeds (Profiles/Min)",
                    "value": cluster_md,
                    "inline": False
                })
            return _reply(
                "📊 Duolingo Crawler Live Status",
                color=0x58CC02 if self.backend.is_crawling else 0x64748B,
                fields=fields
            )

        if sub == "start":
            if args:
                new_target = args[0].strip().lstrip("@")
                if new_target:
                    self.backend.update_settings({"start_username": new_target})
            ok, msg = self.backend.start_crawl(resume=False)
            return _reply(
                "▶️ Crawl Start Requested" if ok else "⚠️ Cannot Start Crawl",
                f"{msg}\nTarget: **`{self.backend.settings.get('start_username')}`**",
                color=0x58CC02 if ok else 0xFF4B4B
            )

        if sub == "resume":
            ok, msg = self.backend.start_crawl(resume=True)
            return _reply(
                "⏯️ Crawl Resume Requested" if ok else "⚠️ Cannot Resume Crawl",
                msg,
                color=0x1CB0F6 if ok else 0xFF4B4B
            )

        if sub in ("stop", "pause"):
            ok, msg = self.backend.stop_crawl()
            return _reply(
                "⏹️ Stopping Crawl & Saving Checkpoint" if ok else "ℹ️ Crawler Not Running",
                msg,
                color=0xF59E0B if ok else 0x64748B
            )

        if sub == "depth":
            if not args:
                return _reply(
                    "ℹ️ Current Max Depth",
                    f"Max Depth is currently **`{cfg.get('max_depth')}`** (Enabled: `{cfg.get('use_depth_limit')}`)."
                )
            val = args[0].lower()
            if val in ("off", "none", "disable", "false"):
                self.backend.update_settings({"use_depth_limit": False})
                return _reply("⚙️ Depth Limit Disabled", f"Updated Stop Rule: {self.backend._format_stop_rule_summary()}")
            try:
                d = max(1, int(val))
                self.backend.update_settings({"use_depth_limit": True, "max_depth": d, "infinite_crawl": False})
                return _reply(
                    "⚙️ Max Depth Updated",
                    f"Max Depth set to **`{d}`** hops.\n*(Tip: Use `{prefix} resume` to continue crawling out to Depth {d}!)*"
                )
            except ValueError:
                return _reply("⚠️ Invalid Depth", f"Usage: `{prefix} depth <number|off>`", color=0xFF4B4B)

        if sub == "profiles":
            if not args:
                return _reply(
                    "ℹ️ Current Max Profiles",
                    f"Max Profiles is currently **`{cfg.get('max_profiles')}`** (Enabled: `{cfg.get('use_profiles_limit')}`)."
                )
            val = args[0].lower()
            if val in ("off", "none", "disable", "false"):
                self.backend.update_settings({"use_profiles_limit": False})
                return _reply("⚙️ Profile Limit Disabled", f"Updated Stop Rule: {self.backend._format_stop_rule_summary()}")
            try:
                p = max(1, int(val))
                self.backend.update_settings({"use_profiles_limit": True, "max_profiles": p, "infinite_crawl": False})
                return _reply("⚙️ Max Profiles Updated", f"Max Profiles set to **`{p}`** new profiles.")
            except ValueError:
                return _reply("⚠️ Invalid Profile Limit", f"Usage: `{prefix} profiles <number|off>`", color=0xFF4B4B)

        if sub in ("threads", "workers"):
            if not args:
                return _reply(
                    "⚡ Parallel Crawler Threads",
                    f"Currently using **`{cfg.get('crawl_workers', 8)}`** parallel worker threads (1–64)."
                )
            try:
                w = max(1, min(64, int(args[0])))
                self.backend.update_settings({"crawl_workers": w})
                return _reply("⚡ Parallel Threads Updated", f"Crawler worker threads set to **`{w}`** (1–64).")
            except ValueError:
                return _reply("⚠️ Invalid Thread Count", f"Usage: `{prefix} threads <1-64>`", color=0xFF4B4B)

        if sub == "infinite":
            if not args:
                state = not bool(cfg.get("infinite_crawl"))
            else:
                state = args[0].lower() in ("on", "true", "1", "yes", "enable")
            self.backend.update_settings({"infinite_crawl": state})
            return _reply(
                "♾️ Infinite Crawl Updated",
                f"Infinite Crawl is now **`{'ON' if state else 'OFF'}`**.\n{self.backend._format_stop_rule_summary()}"
            )

        if sub == "skip":
            if not args:
                state = not bool(cfg.get("skip_scanned_profiles", True))
            else:
                state = args[0].lower() in ("on", "true", "1", "yes", "enable")
            self.backend.update_settings({"skip_scanned_profiles": state})
            return _reply(
                "⏭️ Skip Already-Scanned Accounts",
                f"Pass Over Already-Scanned Accounts is now **`{'ON' if state else 'OFF'}`**."
            )

        if sub == "mode":
            if not args or args[0].lower() not in ("both", "followers", "following"):
                return _reply("⚠️ Invalid Mode", f"Usage: `{prefix} mode <both|followers|following>`", color=0xFF4B4B)
            m = args[0].lower()
            self.backend.update_settings({"crawl_direction": m})
            return _reply("⚙️ Crawl Direction Updated", f"Connections direction set to **`{m.upper()}`**.")

        if sub == "order":
            order_map = {
                "bfs": "lowest_depth_first",
                "lowest": "lowest_depth_first",
                "lowest_depth_first": "lowest_depth_first",
                "dfs": "deepest_first",
                "deepest": "deepest_first",
                "deepest_first": "deepest_first",
                "fifo": "fifo",
                "random": "random"
            }
            if not args or args[0].lower() not in order_map:
                return _reply("⚠️ Invalid Order Mode", f"Usage: `{prefix} order <bfs|dfs|fifo|random>`", color=0xFF4B4B)
            chosen = order_map[args[0].lower()]
            self.backend.update_settings({"crawl_order_mode": chosen})
            return _reply("⚙️ Queue Traversal Order Updated", f"Traversal order set to **`{chosen}`**.")

        if sub == "periodic":
            if not args:
                status_txt = (
                    f"Periodic Updates: **`{'ON' if self.backend.discord.periodic_enabled else 'OFF'}`**\n"
                    f"Time Interval: Every **`{self.backend.discord.periodic_interval_sec}s`**\n"
                    f"Profile Step: Every **`{self.backend.discord.periodic_profiles}`** profiles (`0` = disabled)\n\n"
                    f"Usage: `{prefix} periodic <on|off|seconds> [profiles]`\n"
                    f"Example: `{prefix} periodic 60 20` (update every 60s or every 20 profiles)"
                )
                return _reply("⏱️ Periodic Progress Update Settings", status_txt, color=0x1CB0F6)
            first = args[0].lower()
            if first in ("off", "false", "disable", "0"):
                self.backend.update_settings({"discord_periodic_enabled": False})
                return _reply("⏱️ Periodic Updates Disabled", "Periodic progress embeds are now **OFF**.")
            if first in ("on", "true", "enable"):
                self.backend.update_settings({"discord_periodic_enabled": True})
                return _reply(
                    "⏱️ Periodic Updates Enabled",
                    f"Periodic progress embeds are now **ON** (Every `{self.backend.discord.periodic_interval_sec}s` / `{self.backend.discord.periodic_profiles}` profiles)."
                )
            try:
                sec = max(15, int(first))
                updates = {"discord_periodic_enabled": True, "discord_periodic_interval_sec": sec}
                if len(args) > 1:
                    updates["discord_periodic_profiles"] = max(0, int(args[1]))
                self.backend.update_settings(updates)
                return _reply(
                    "⏱️ Periodic Progress Interval Updated",
                    f"Periodic updates enabled: Every **`{self.backend.discord.periodic_interval_sec}s`** "
                    + (
                        f"or every **`{self.backend.discord.periodic_profiles}`** profiles."
                        if self.backend.discord.periodic_profiles > 0 else "(time-based only)."
                    )
                )
            except ValueError:
                return _reply("⚠️ Invalid Periodic Arguments", f"Usage: `{prefix} periodic <on|off|seconds> [profiles]`", color=0xFF4B4B)

        if sub in ("loglevel", "log", "level"):
            valid_levels = ("off", "errors", "milestones", "normal", "verbose")
            if not args or args[0].lower() not in valid_levels:
                desc_lines = [f"• **`{k}`** — {v}" for k, v in DiscordManager.LOG_LEVEL_DESCRIPTIONS.items()]
                return _reply(
                    f"🔊 Current Discord Log Level: `{cfg.get('discord_log_level', 'milestones').upper()}`",
                    f"Usage: `{prefix} loglevel <off|errors|milestones|normal|verbose>`\n\n" + "\n".join(desc_lines),
                    color=0x1CB0F6
                )
            new_lvl = args[0].lower()
            self.backend.update_settings({"discord_log_level": new_lvl, "discord_webhook_enabled": (new_lvl != "off")})
            return _reply(
                "🔊 Discord Log Level Updated",
                f"Log verbosity is now **`{new_lvl.upper()}`**\n*{DiscordManager.LOG_LEVEL_DESCRIPTIONS.get(new_lvl, '')}*"
            )

        if sub in ("user", "profile", "lookup"):
            if not args:
                return _reply("⚠️ Missing Username", f"Usage: `{prefix} user <duolingo_username>`", color=0xFF4B4B)
            target = args[0].strip().lstrip("@")
            data = self.backend.lookup_profile(target)
            if not data.get("ok"):
                return _reply("❌ Profile Lookup Failed", data.get("message", "Unknown error"), color=0xFF4B4B)
            courses_preview = ", ".join(f"{c['title']} ({c['xp_fmt']} XP)" for c in data.get("courses", [])[:6]) or "None"
            fields = [
                {"name": "🔥 Streak", "value": f"**{data['streak']}** days", "inline": True},
                {"name": "⚡ Total XP", "value": f"**{data['total_xp_formatted']}**", "inline": True},
                {"name": "🌍 Learning", "value": f"`{data['learning_language']}`", "inline": True},
                {
                    "name": "👥 Social",
                    "value": f"**{len(data['followers'])}** Followers • **{len(data['following'])}** Following",
                    "inline": False
                },
                {"name": f"📚 Courses ({len(data.get('courses', []))})", "value": courses_preview, "inline": False}
            ]
            return _reply(
                f"👤 {data['display_name']} (@{data['username']})",
                f"Duolingo User ID: `{data['user_id']}` • {data['plus_status']}",
                color=0x1CB0F6,
                fields=fields
            )

        if sub == "gephi":
            if not self.backend.plugins.is_enabled("gephi"):
                return _reply("⚠️ Gephi Plugin Disabled", "Enable the Gephi plugin in Settings -> Modular Plugins first.", color=0xFF4B4B)
            self.backend.sync_gephi_config()
            start_u = self.backend.settings.get("start_username", "")
            ok, msg = self.backend.gephi.sync_entire_database(self.backend.db, start_username=start_u)
            return _reply("📤 Gephi Full DB Sync" if ok else "⚠️ Gephi Sync Failed", msg, color=0x58CC02 if ok else 0xFF4B4B)

        if sub == "backfill":
            ok, msg = self.backend.start_backfill_streaks()
            return _reply("⚡ Backfill Missing Streaks", msg, color=0xF59E0B if ok else 0xFF4B4B)

        return _reply("❓ Unknown Command", f"Type **`{prefix} help`** to see all available commands.", color=0xF59E0B)