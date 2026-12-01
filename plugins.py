# File: plugins.py
"""
Modular Plugin Registry & Toggle Manager
========================================
Allows optional subsystems of the Duolingo Network Crawler to be turned ON or OFF
entirely via the Web UI (Settings -> Modular Plugins), settings JSON, or
Docker environment variables (`DUO_PLUGIN_<ID>=0`).
"""

import os


class PluginManager:
    """
    Manages the activation state of optional crawler plugins:
      - cluster : Tailscale Multi-Computer Distributed Crawling (cluster.py)
      - gephi   : Gephi Graph Streaming & PC Snapshot Sync (gephi.py)
      - discord : Discord Rich Embed Webhook, Periodic Updates & 2-Way Bot (discord_integration.py & discord_commands.py)
      - viewer  : Interactive User Profile Viewer Tab & API (profile_viewer.py)
      - exports : Graph & Edge List File Exports (.GEXF, .GraphML, .CSV, .HTML) (exporters.py)
    """

    PLUGIN_DEFINITIONS = [
        {
            "id": "cluster",
            "setting_key": "plugin_cluster_enabled",
            "env_var": "DUO_PLUGIN_CLUSTER",
            "name": "Tailscale Multi-Computer Cluster",
            "icon": "🌐",
            "module": "cluster.py",
            "description": "Distribute crawling across 2+ computers over Tailscale (Coordinator + Worker nodes)."
        },
        {
            "id": "gephi",
            "setting_key": "plugin_gephi_enabled",
            "env_var": "DUO_PLUGIN_GEPHI",
            "name": "Gephi Graph Streaming & Sync",
            "icon": "🕸️",
            "module": "gephi.py",
            "description": "Live node/edge streaming, on-demand PC Master Server push, and /api/gephi/stream pull endpoint."
        },
        {
            "id": "discord",
            "setting_key": "plugin_discord_enabled",
            "env_var": "DUO_PLUGIN_DISCORD",
            "name": "Discord Webhook & 2-Way Bot",
            "icon": "💬",
            "module": "discord_integration.py + discord_commands.py",
            "description": "Outgoing Discord Rich Embeds, periodic progress updates, and interactive !duo channel commands."
        },
        {
            "id": "viewer",
            "setting_key": "plugin_viewer_enabled",
            "env_var": "DUO_PLUGIN_VIEWER",
            "name": "User Profile Viewer Tab",
            "icon": "👤",
            "module": "profile_viewer.py",
            "description": "Interactive Duolingo profile lookup tab with course tables (including Chess/Math/Music) and clickable friends."
        },
        {
            "id": "exports",
            "setting_key": "plugin_exports_enabled",
            "env_var": "DUO_PLUGIN_EXPORTS",
            "name": "Graph & CSV File Exports",
            "icon": "📦",
            "module": "exporters.py",
            "description": "1-click browser downloads for .GEXF, .GraphML, Edge .CSV, and standalone interactive .HTML network maps."
        }
    ]

    def __init__(self, settings_manager):
        self.settings_mgr = settings_manager
        self._apply_env_overrides()

    def _apply_env_overrides(self):
        """Allows Docker environment variables like DUO_PLUGIN_CLUSTER=false to override settings on startup."""
        changed = False
        for p in self.PLUGIN_DEFINITIONS:
            env_val = os.environ.get(p["env_var"])
            if env_val is not None:
                enabled = env_val.strip().lower() not in ("0", "false", "no", "off")
                key = p["setting_key"]
                if self.settings_mgr.settings.get(key) != enabled:
                    self.settings_mgr.settings[key] = enabled
                    changed = True
        if changed:
            self.settings_mgr.save()

    def is_enabled(self, plugin_id):
        """Returns True if the given plugin ID ('cluster', 'gephi', 'discord', 'viewer', 'exports') is enabled."""
        for p in self.PLUGIN_DEFINITIONS:
            if p["id"] == plugin_id:
                return bool(self.settings_mgr.settings.get(p["setting_key"], True))
        return True

    def set_plugin_state(self, plugin_id, enabled):
        """Enables or disables a plugin and persists the change to settings JSON."""
        for p in self.PLUGIN_DEFINITIONS:
            if p["id"] == plugin_id:
                self.settings_mgr.save({p["setting_key"]: bool(enabled)})
                return True
        return False

    def get_all_plugins_status(self):
        """Returns a list of plugin metadata dicts with their current `enabled` state."""
        output = []
        for p in self.PLUGIN_DEFINITIONS:
            item = dict(p)
            item["enabled"] = bool(self.settings_mgr.settings.get(p["setting_key"], True))
            output.append(item)
        return output