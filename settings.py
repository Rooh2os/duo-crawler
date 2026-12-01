"""
Persistent Settings Manager (With Automatic Schema Migration)
=============================================================
Loads, saves, and automatically upgrades user settings stored in JSON.
"""

import json
import os


class SettingsManager:
    """
    Loads, saves, and automatically migrates user settings in a local JSON file.
    When new settings or format changes are introduced in future updates, old
    settings files are seamlessly upgraded without losing saved data (like JWT tokens).
    """

    CURRENT_SCHEMA_VERSION = 10

    DEFAULT_SETTINGS = {
        "schema_version": CURRENT_SCHEMA_VERSION,
        "start_username": "DuoOwl",
        "crawl_direction": "both",
        "crawl_order_mode": "lowest_depth_first",
        "use_depth_limit": True,
        "max_depth": 2,
        "use_profiles_limit": True,
        "max_profiles": 15,
        "infinite_crawl": False,
        "skip_scanned_profiles": True,
        "crawl_workers": 4,
        "use_simulation": False,
        "jwt_token": "",
        "request_delay_sec": 0.2,
        "db_filename": "duolingo_network.db",
        "gephi_streaming_enabled": False,
        "gephi_host": "192.168.1.100",
        "gephi_port": 8080,
        "gephi_workspace": "workspace1",
        "discord_webhook_enabled": False,
        "discord_webhook_url": "",
        "discord_log_level": "milestones",
        "discord_periodic_enabled": True,
        "discord_periodic_interval_sec": 120,
        "discord_periodic_profiles": 25,
        "discord_commands_enabled": False,
        "discord_bot_token": "",
        "discord_channel_id": "",
        "discord_command_prefix": "!duo"
    }

    # Maps legacy key names from older versions to the current schema keys
    LEGACY_KEY_MAP = {
        "username": "start_username",
        "crawl_mode": "crawl_direction",
        "depth": "max_depth",
        "max_users": "max_profiles",
        "infinite": "infinite_crawl",
        "sim_mode": "use_simulation",
        "jwt": "jwt_token"
    }

    def __init__(self, filepath="duolingo_crawler_settings.json"):
        self.filepath = filepath
        self.last_migration_note = ""
        self.settings = dict(self.DEFAULT_SETTINGS)
        self.settings = self.load()

    def load(self):
        """Loads settings from disk and migrates them if they use an older format."""
        if not os.path.exists(self.filepath):
            data = dict(self.DEFAULT_SETTINGS)
            self.save(data)
            self.last_migration_note = f"Created new settings file (Schema v{self.CURRENT_SCHEMA_VERSION})."
            return data

        try:
            with open(self.filepath, "r", encoding="utf-8") as f:
                raw_loaded = json.load(f)
            if not isinstance(raw_loaded, dict):
                raw_loaded = {}
        except Exception:
            raw_loaded = {}

        migrated_data, was_upgraded, old_ver = self._migrate(raw_loaded)
        if was_upgraded:
            self.save(migrated_data)
            self.last_migration_note = (
                f"Upgraded settings format from v{old_ver} → v{self.CURRENT_SCHEMA_VERSION}."
            )
        else:
            self.last_migration_note = (
                f"Loaded settings (Schema v{self.CURRENT_SCHEMA_VERSION})."
            )
        return migrated_data

    def _migrate(self, loaded_dict):
        """
        Upgrades older or partial settings dictionaries to CURRENT_SCHEMA_VERSION.
        1. Remaps any renamed legacy keys.
        2. Backfills any missing new settings with DEFAULT_SETTINGS.
        3. Coerces types safely so corrupted values fall back to defaults.
        """
        old_version = loaded_dict.get("schema_version", 1)
        was_upgraded = (old_version != self.CURRENT_SCHEMA_VERSION)

        working = dict(loaded_dict)

        # Step 1: Remap any legacy keys from older formats
        for old_key, new_key in self.LEGACY_KEY_MAP.items():
            if old_key in working and new_key not in working:
                working[new_key] = working.pop(old_key)
                was_upgraded = True

        # Step 2: Merge with DEFAULT_SETTINGS so new features always have valid keys
        merged = dict(self.DEFAULT_SETTINGS)
        for key, default_val in self.DEFAULT_SETTINGS.items():
            if key == "schema_version":
                continue
            if key in working and working[key] is not None:
                try:
                    if isinstance(default_val, bool):
                        merged[key] = bool(working[key])
                    elif isinstance(default_val, int):
                        merged[key] = int(working[key])
                    elif isinstance(default_val, float):
                        merged[key] = float(working[key])
                    else:
                        merged[key] = str(working[key])
                except (ValueError, TypeError):
                    merged[key] = default_val
                    was_upgraded = True
            else:
                was_upgraded = True

        merged["schema_version"] = self.CURRENT_SCHEMA_VERSION
        return merged, was_upgraded, old_version

    def save(self, new_settings=None):
        """Persists the current settings dictionary to disk as formatted JSON."""
        if not hasattr(self, "settings") or self.settings is None:
            self.settings = dict(self.DEFAULT_SETTINGS)
        if new_settings is not None:
            self.settings.update(new_settings)
        self.settings["schema_version"] = self.CURRENT_SCHEMA_VERSION
        try:
            with open(self.filepath, "w", encoding="utf-8") as f:
                json.dump(self.settings, f, indent=4)
        except Exception as e:
            print(f"Warning: Could not save settings to {self.filepath}: {e}")

    def reset_to_defaults(self):
        """Resets all settings to factory defaults and saves immediately."""
        self.settings = dict(self.DEFAULT_SETTINGS)
        self.save()
        return self.settings