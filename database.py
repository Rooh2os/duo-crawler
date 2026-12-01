"""
SQLite Database Manager
=======================
Handles saving and retrieving Duolingo user profiles, directed follow relationships,
and resumable crawl checkpoints using an indexed, persistent WAL connection.
"""

import json
import sqlite3
import threading
from datetime import datetime


def extract_best_streak(user_data, fallback=0):
    """
    Extracts a user's streak across all fields Duolingo uses in different API versions:
      1. Top-level 'streak'
      2. Nested 'streakData' -> 'currentStreak' -> 'length'
      3. Legacy 'site_streak'
    """
    if not isinstance(user_data, dict):
        return int(fallback or 0)

    candidates = [fallback or 0]

    top_streak = user_data.get("streak")
    if isinstance(top_streak, (int, float)):
        candidates.append(int(top_streak))

    site_streak = user_data.get("site_streak")
    if isinstance(site_streak, (int, float)):
        candidates.append(int(site_streak))

    streak_data = user_data.get("streakData")
    if isinstance(streak_data, dict):
        curr = streak_data.get("currentStreak")
        if isinstance(curr, dict):
            length = curr.get("length")
            if isinstance(length, (int, float)):
                candidates.append(int(length))
        elif isinstance(curr, (int, float)):
            candidates.append(int(curr))

    return max(candidates)


class DatabaseManager:
    """
    Handles saving and retrieving user profiles and follow relationships.
    Uses a persistent thread-safe SQLite connection with a hot RAM page cache,
    an in-memory known-users index, and a functional index on LOWER(username)
    for sub-millisecond batch writes even on profiles with 1,000+ connections.
    """

    def __init__(self, db_name="duolingo_network.db"):
        self.db_name = db_name
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_name, check_same_thread=False, timeout=30.0)
        # In-memory set of lowercase usernames that already have summary/full data stored in SQLite
        self._known_summary_users = set()
        self.init_db()

    def close(self):
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass

    def init_db(self):
        """Creates the required tables and indexes if they do not already exist."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA synchronous=NORMAL")
            cursor.execute("PRAGMA temp_store=MEMORY")
            cursor.execute("PRAGMA cache_size=-64000")

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    username TEXT PRIMARY KEY,
                    user_id TEXT,
                    streak INTEGER DEFAULT 0,
                    raw_json TEXT,
                    is_crawled INTEGER DEFAULT 0
                )
            """)
            cursor.execute("PRAGMA table_info(users)")
            columns = [row[1] for row in cursor.fetchall()]
            if "raw_json" not in columns:
                cursor.execute("ALTER TABLE users ADD COLUMN raw_json TEXT")
            if "is_crawled" not in columns:
                cursor.execute("ALTER TABLE users ADD COLUMN is_crawled INTEGER DEFAULT 0")

            # Functional index for fast case-insensitive username lookups
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_users_lower_username ON users(LOWER(username))")

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS follows (
                    follower TEXT,
                    following TEXT,
                    PRIMARY KEY (follower, following)
                )
            """)
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_follows_follower ON follows(follower)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_follows_following ON follows(following)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_follows_lower_follower ON follows(LOWER(follower))")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_follows_lower_following ON follows(LOWER(following))")

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS crawl_checkpoint (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    start_username TEXT,
                    queue_json TEXT,
                    visited_json TEXT,
                    queued_set_json TEXT,
                    updated_at TEXT
                )
            """)
            self._conn.commit()

            # Preload known usernames that already have user_id & raw_json so summary cards skip SELECTs
            cursor.execute("SELECT LOWER(username) FROM users WHERE user_id IS NOT NULL AND user_id != '' AND raw_json IS NOT NULL")
            self._known_summary_users = {r[0] for r in cursor.fetchall() if r[0]}

    def save_crawl_checkpoint(self, start_username, queue, visited, queued_set):
        """Saves the current BFS queue and visited set to SQLite so the crawl can be resumed."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("""
                INSERT OR REPLACE INTO crawl_checkpoint
                (id, start_username, queue_json, visited_json, queued_set_json, updated_at)
                VALUES (1, ?, ?, ?, ?, ?)
            """, (
                start_username,
                json.dumps(queue),
                json.dumps(list(visited)),
                json.dumps(list(queued_set)),
                datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            ))
            self._conn.commit()

    def load_crawl_checkpoint(self):
        """Loads a saved crawl checkpoint from SQLite if one exists and has items in the queue."""
        with self._lock:
            try:
                cursor = self._conn.cursor()
                cursor.execute("""
                    SELECT start_username, queue_json, visited_json, queued_set_json, updated_at
                    FROM crawl_checkpoint WHERE id = 1
                """)
                row = cursor.fetchone()
                if not row:
                    return None
                start_user, q_json, v_json, qs_json, updated_at = row
                queue = [tuple(item) for item in json.loads(q_json)]
                visited = set(json.loads(v_json))
                queued_set = set(json.loads(qs_json))
                if not queue:
                    return None
                return {
                    "start_username": start_user,
                    "queue": queue,
                    "visited": visited,
                    "queued_set": queued_set,
                    "updated_at": updated_at
                }
            except Exception:
                return None

    def clear_crawl_checkpoint(self):
        """Removes any saved crawl checkpoint from the database."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("DELETE FROM crawl_checkpoint")
            self._conn.commit()

    def _upsert_user_cursor(self, cursor, username, user_id="", streak=0, raw_data=None):
        """
        Internal helper to insert or update a user using an existing cursor/transaction.
        Skips redundant SQLite SELECTs when a user is already in _known_summary_users
        and the incoming payload is just a friend-list summary card.
        """
        low = username.lower()
        is_incoming_full = bool(
            raw_data and isinstance(raw_data, dict) and ("courses" in raw_data or "creationDate" in raw_data)
        )

        # O(1) RAM short-circuit: If we already stored this user and this is just a friend summary card, skip SQLite I/O
        if not is_incoming_full and low in self._known_summary_users:
            return

        cursor.execute(
            "SELECT username, user_id, streak, raw_json FROM users WHERE LOWER(username) = LOWER(?)",
            (username,)
        )
        existing = cursor.fetchone()
        incoming_streak = extract_best_streak(raw_data, fallback=streak)

        if existing:
            stored_uname, old_id, old_streak, old_json = existing

            if not is_incoming_full and old_json and old_id:
                self._known_summary_users.add(low)
                return

            old_dict = {}
            if old_json:
                try:
                    old_dict = json.loads(old_json)
                except Exception:
                    old_dict = {}

            if raw_data and isinstance(raw_data, dict):
                if ("courses" in old_dict or "creationDate" in old_dict) and not is_incoming_full:
                    merged = dict(raw_data)
                    merged.update(old_dict)
                else:
                    merged = dict(old_dict)
                    merged.update(raw_data)
                final_json = json.dumps(merged)
            else:
                final_json = old_json

            final_id = str(user_id) if user_id else (old_id or "")
            has_full_streak_field = bool(
                raw_data and isinstance(raw_data, dict) and ("streak" in raw_data or "streakData" in raw_data)
            )
            if has_full_streak_field:
                final_streak = incoming_streak
            else:
                final_streak = max(int(old_streak or 0), incoming_streak)

            cursor.execute("""
                UPDATE users
                SET username = ?, user_id = ?, streak = ?, raw_json = ?
                WHERE username = ?
            """, (username, final_id, final_streak, final_json, stored_uname))
            if final_id and final_json:
                self._known_summary_users.add(low)
        else:
            raw_json_str = json.dumps(raw_data) if raw_data else None
            final_id = str(user_id or "")
            cursor.execute("""
                INSERT INTO users (username, user_id, streak, raw_json)
                VALUES (?, ?, ?, ?)
            """, (username, final_id, int(incoming_streak), raw_json_str))
            if final_id and raw_json_str:
                self._known_summary_users.add(low)

    def add_user(self, username, user_id="", streak=0, raw_data=None):
        """Inserts or updates a user in the database."""
        with self._lock:
            cursor = self._conn.cursor()
            self._upsert_user_cursor(cursor, username, user_id, streak, raw_data)
            self._conn.commit()

    def save_crawl_step_batch(self, center_user, center_id, center_streak, center_raw,
                              followers_list, following_list):
        """Commits a crawled profile and all of its followers/following in ONE transaction."""
        with self._lock:
            cursor = self._conn.cursor()
            self._upsert_user_cursor(cursor, center_user, center_id, center_streak, center_raw)
            cursor.execute(
                "UPDATE users SET is_crawled = 1 WHERE LOWER(username) = LOWER(?)",
                (center_user,)
            )

            follow_edges = []
            for f_item in followers_list:
                f_name = f_item["username"]
                f_raw = f_item.get("raw_data") or {}
                self._upsert_user_cursor(
                    cursor, f_name,
                    user_id=f_item.get("user_id", ""),
                    streak=extract_best_streak(f_raw, 0),
                    raw_data=f_raw
                )
                if f_name != center_user:
                    follow_edges.append((f_name, center_user))

            for f_item in following_list:
                f_name = f_item["username"]
                f_raw = f_item.get("raw_data") or {}
                self._upsert_user_cursor(
                    cursor, f_name,
                    user_id=f_item.get("user_id", ""),
                    streak=extract_best_streak(f_raw, 0),
                    raw_data=f_raw
                )
                if center_user != f_name:
                    follow_edges.append((center_user, f_name))

            if follow_edges:
                cursor.executemany(
                    "INSERT OR IGNORE INTO follows (follower, following) VALUES (?, ?)",
                    follow_edges
                )
            self._conn.commit()

    def get_cached_scanned_user(self, username):
        """
        Checks if a user has already been scanned in the database.
        If so, returns their cached metadata and known followers/following lists
        so the crawler can pass over them in milliseconds without hitting Duolingo's API.
        """
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute(
                "SELECT username, user_id, streak, raw_json, is_crawled FROM users WHERE LOWER(username) = LOWER(?)",
                (username,)
            )
            row = cursor.fetchone()
            if not row:
                return None

            uname, uid, streak, raw_json, is_crawled = row
            raw_data = {}
            if raw_json:
                try:
                    raw_data = json.loads(raw_json)
                except Exception:
                    raw_data = {}

            has_full_profile = ("courses" in raw_data or "creationDate" in raw_data)
            if not is_crawled and not has_full_profile:
                return None

            cursor.execute(
                "SELECT follower FROM follows WHERE LOWER(following) = LOWER(?)",
                (uname,)
            )
            followers = [r[0] for r in cursor.fetchall()]

            cursor.execute(
                "SELECT following FROM follows WHERE LOWER(follower) = LOWER(?)",
                (uname,)
            )
            following = [r[0] for r in cursor.fetchall()]

            # For legacy rows saved before 'is_crawled' existed, require at least one stored edge
            if not is_crawled and not followers and not following:
                return None

            return {
                "username": uname,
                "user_id": uid or str(raw_data.get("id") or ""),
                "streak": extract_best_streak(raw_data, fallback=streak),
                "raw_data": raw_data,
                "followers": followers,
                "following": following
            }

    def get_uninspected_users(self):
        """Returns usernames that only have summary friend-card data without full profile inspection."""
        uninspected = []
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("SELECT username, raw_json FROM users")
            for uname, raw_json in cursor.fetchall():
                if not raw_json:
                    uninspected.append(uname)
                    continue
                try:
                    data = json.loads(raw_json)
                    if "courses" not in data and "creationDate" not in data:
                        uninspected.append(uname)
                except Exception:
                    uninspected.append(uname)
        return uninspected

    def get_counts(self):
        """Fast SQL count of users and follow connections."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM users")
            u_count = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM follows")
            f_count = cursor.fetchone()[0]
            return u_count, f_count

    def get_user_details(self, username):
        """Retrieves all stored info and social counts for a given username."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute(
                "SELECT username, user_id, streak, raw_json FROM users WHERE LOWER(username) = LOWER(?)",
                (username,)
            )
            row = cursor.fetchone()

            cursor.execute(
                "SELECT follower FROM follows WHERE LOWER(following) = LOWER(?)",
                (username,)
            )
            followers = [r[0] for r in cursor.fetchall()]

            cursor.execute(
                "SELECT following FROM follows WHERE LOWER(follower) = LOWER(?)",
                (username,)
            )
            following = [r[0] for r in cursor.fetchall()]

        if not row:
            return {
                "username": username,
                "user_id": "",
                "streak": 0,
                "raw_data": {},
                "followers": followers,
                "following": following
            }

        uname, uid, streak, raw_json = row
        raw_data = {}
        if raw_json:
            try:
                raw_data = json.loads(raw_json)
            except Exception:
                raw_data = {}

        return {
            "username": uname,
            "user_id": uid,
            "streak": extract_best_streak(raw_data, fallback=streak),
            "raw_data": raw_data,
            "followers": followers,
            "following": following
        }

    def add_follow(self, follower, following):
        """Records that 'follower' follows 'following' (Follower -> Following)."""
        if follower == following:
            return
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("""
                INSERT OR IGNORE INTO follows (follower, following)
                VALUES (?, ?)
            """, (follower, following))
            self._conn.commit()

    def get_all_relationships(self):
        """Returns a list of all (follower, following) tuples stored in the DB."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("SELECT follower, following FROM follows")
            return cursor.fetchall()

    def get_all_users_metadata(self):
        """Returns a dictionary of all users and their attributes for external graph exports."""
        users_meta = {}
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("SELECT username, user_id, streak, raw_json FROM users")
            for uname, uid, streak, raw_json in cursor.fetchall():
                raw = {}
                if raw_json:
                    try:
                        raw = json.loads(raw_json)
                    except Exception:
                        raw = {}
                is_full = ("courses" in raw or "creationDate" in raw)
                users_meta[uname] = {
                    "user_id": str(uid or raw.get("id") or ""),
                    "display_name": str(raw.get("name") or raw.get("displayName") or uname),
                    "streak": extract_best_streak(raw, fallback=streak),
                    "total_xp": int(raw.get("totalXp") or 0),
                    "learning_language": str(raw.get("learningLanguage") or "unknown"),
                    "profile_inspected": is_full
                }
        return users_meta

    def get_user_count(self):
        """Returns the total number of unique users in the database."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM users")
            return cursor.fetchone()[0]

    def clear_database(self):
        """Wipes all saved data from the database so you can start fresh."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("DELETE FROM follows")
            cursor.execute("DELETE FROM users")
            cursor.execute("DELETE FROM crawl_checkpoint")
            self._conn.commit()
            self._known_summary_users.clear()