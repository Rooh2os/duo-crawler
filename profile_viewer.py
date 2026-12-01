# File: profile_viewer.py
"""
User Profile Viewer Plugin
==========================
Handles on-demand Duolingo user profile lookups, merging V1/V2 courses
(including Chess, Math, and Music), formatting raw API fields, and saving
discovered connections into SQLite.
Can be toggled ON/OFF via `plugin_viewer_enabled`.
"""

import json
from datetime import datetime
from duolingo_client import DuolingoClient, normalize_course_entry


class ProfileViewerPlugin:
    """Encapsulates the interactive User Profile Viewer subsystem."""

    def __init__(self, backend):
        self.backend = backend

    def is_active(self):
        return self.backend.plugins.is_enabled("viewer")

    def lookup_profile(self, username):
        if not self.is_active():
            return {
                "ok": False,
                "message": "User Profile Viewer plugin is disabled in Settings -> Modular Plugins."
            }

        cfg = self.backend.settings
        client = DuolingoClient(
            jwt_token=cfg.get("jwt_token", ""),
            use_simulation=bool(cfg.get("use_simulation", False))
        )
        try:
            info = client.get_user_info(username)
            if not info:
                return {"ok": False, "message": f"User '{username}' was not found on Duolingo."}

            actual_username = info["username"]
            user_id = info["user_id"]
            streak = info["streak"]
            raw = info.get("raw_data", {})

            followers_list, following_list = [], []
            auth_warning = False
            if user_id:
                followers_list, following_list = client.get_connections(actual_username, user_id, mode="both")
                if not client.use_simulation and not client.has_jwt and not followers_list and not following_list:
                    auth_warning = True

            self.backend.db.save_crawl_step_batch(
                center_user=actual_username,
                center_id=user_id,
                center_streak=streak,
                center_raw=raw,
                followers_list=followers_list,
                following_list=following_list
            )
            self.backend.refresh_cached_counts()

            db_details = self.backend.db.get_user_details(actual_username)
            if not followers_list and db_details["followers"]:
                followers_list = [{"username": u, "user_id": "", "raw_data": {}} for u in db_details["followers"]]
            if not following_list and db_details["following"]:
                following_list = [{"username": u, "user_id": "", "raw_data": {}} for u in db_details["following"]]

            display_name = raw.get("name") or raw.get("displayName") or actual_username
            total_xp = raw.get("totalXp", 0)
            total_xp_fmt = f"{total_xp:,}" if isinstance(total_xp, int) else str(total_xp)
            learning_lang = raw.get("learningLanguage") or "--"
            from_lang = raw.get("fromLanguage") or "--"
            has_plus = raw.get("hasPlus") or raw.get("hasSuper") or False

            created_ts = raw.get("creationDate") or raw.get("created")
            if isinstance(created_ts, (int, float)) and created_ts > 100000:
                created_str = datetime.fromtimestamp(created_ts).strftime("%Y-%m-%d %H:%M:%S")
            else:
                created_str = str(created_ts) if created_ts else "Unknown"

            avatar_url = raw.get("picture") or raw.get("avatar") or ""
            if isinstance(avatar_url, str) and avatar_url.startswith("//"):
                avatar_url = "https:" + avatar_url
            if (
                isinstance(avatar_url, str)
                and avatar_url.startswith("http")
                and "/avatar" in avatar_url
                and not avatar_url.endswith(("/large", "/xlarge", "/medium"))
            ):
                avatar_url = avatar_url.rstrip("/") + "/xlarge"

            courses = raw.get("courses", []) if isinstance(raw.get("courses"), list) else []
            overview_lines = [
                f"Display Name          : {display_name}",
                f"Username              : @{actual_username}",
                f"Duolingo User ID      : {user_id}",
                f"Bio                   : {raw.get('bio') or '(None)'}",
                f"Account Created       : {created_str}",
                f"Profile Country       : {raw.get('profileCountry') or 'Not specified'}",
                f"Streak                : {streak} days",
                f"Total XP              : {total_xp_fmt} XP",
                f"Primary Language Pair : {from_lang} → {learning_lang}",
                f"Current Course ID     : {raw.get('currentCourseId') or '--'}",
                f"Super / Plus Member   : {'Yes' if has_plus else 'No'}",
                f"Following Count       : {len(following_list)}",
                f"Followers Count       : {len(followers_list)}",
                f"Total Courses         : {len(courses)}",
                "",
                "--- Courses Summary ---"
            ]
            courses_formatted = []
            for idx, c in enumerate(courses, 1):
                if not isinstance(c, dict):
                    continue
                c = normalize_course_entry(c)
                c_title = c.get("title") or c.get("id") or "Unknown"
                c_from = c.get("fromLanguage", "?")
                c_learn = c.get("learningLanguage", "?")
                c_xp = c.get("xp", 0)
                c_xp_fmt = f"{c_xp:,}" if isinstance(c_xp, int) else str(c_xp)
                c_crowns = c.get("crowns", 0)
                c_id = c.get("id", "")
                overview_lines.append(
                    f"  {idx}. {c_title} ({c_from} → {c_learn}) — {c_xp_fmt} XP | Crowns: {c_crowns} | ID: {c_id}"
                )
                courses_formatted.append({
                    "title": str(c_title),
                    "lang_pair": f"{c_from} → {c_learn}",
                    "xp_fmt": c_xp_fmt,
                    "crowns": c_crowns,
                    "id": str(c_id)
                })

            raw_entries = []
            for k in sorted(raw.keys()):
                v = raw[k]
                v_str = json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else str(v)
                raw_entries.append([str(k), v_str])

            def _fmt_friends(flist):
                out = []
                for item in flist:
                    u = item.get("username", "")
                    r = item.get("raw_data") or {}
                    dname = r.get("displayName") or r.get("name") or u
                    xp = r.get("totalXp", "")
                    xp_str = f"{xp:,}" if isinstance(xp, int) else (str(xp) if xp != "" else "--")
                    out.append({"username": u, "display_name": dname, "xp_fmt": xp_str})
                return out

            status_note = (
                f"⚠️ Loaded @{actual_username}, but Following/Followers require a valid JWT Token in Settings."
                if auth_warning else
                f"✔ Loaded @{actual_username} — {len(following_list)} Following | {len(followers_list)} Followers (Click any row to inspect)"
            )

            return {
                "ok": True,
                "username": actual_username,
                "display_name": display_name,
                "user_id": user_id,
                "streak": streak,
                "total_xp_formatted": total_xp_fmt,
                "learning_language": f"{from_lang} → {learning_lang}",
                "plus_status": "Super / Plus" if has_plus else "Free Tier",
                "avatar_url": avatar_url if avatar_url.startswith("http") else "",
                "overview_text": "\n".join(overview_lines),
                "courses": courses_formatted,
                "raw_entries": raw_entries,
                "following": _fmt_friends(following_list),
                "followers": _fmt_friends(followers_list),
                "status_note": status_note
            }
        except Exception as e:
            return {"ok": False, "message": str(e)}