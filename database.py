# File: database.py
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
from collections import deque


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
    Uses a persistent thread-safe SQLite connection with a 256MB RAM page cache,
    512MB memory-mapped I/O, incremental O(1) row counters (avoiding full-table
    COUNT(*) scans on multi-million-row graphs), and an in-memory known-users index.
    """

    def __init__(self, db_name="duolingo_network.db"):
        self.db_name = db_name
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_name, check_same_thread=False, timeout=30.0)
        # In-memory set of lowercase usernames that already have summary/full data stored in SQLite
        self._known_summary_users = set()
        # In-memory set of lowercase usernames that exist in the users table at all
        self._existing_users_set = set()
        # In-memory set of lowercase usernames that have already been fully crawled (for O(1) negative cache checks)
        self._crawled_users_set = set()
        # In-memory map of lowercase username -> user_id string so the crawler can skip the V1 lookup RTT
        self._user_id_map = {}
        # In-memory map of lowercase username -> minimum discovered hop depth (int)
        self._user_depth_map = {}
        # Incremental O(1) counters so get_counts() never runs a full B-tree scan during crawling
        self._total_users_count = 0
        self._total_edges_count = 0
        self.cache_ready = False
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
            cursor.execute("PRAGMA wal_autocheckpoint=4000")
            cursor.execute("PRAGMA busy_timeout=30000")
            # 256MB RAM cache + 512MB mmap so multi-million-edge B-trees stay in RAM
            cursor.execute("PRAGMA cache_size=-256000")
            cursor.execute("PRAGMA mmap_size=536870912")

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    username TEXT PRIMARY KEY,
                    user_id TEXT,
                    streak INTEGER DEFAULT 0,
                    raw_json TEXT,
                    is_crawled INTEGER DEFAULT 0,
                    depth INTEGER
                )
            """)
            cursor.execute("PRAGMA table_info(users)")
            columns = [row[1] for row in cursor.fetchall()]
            if "raw_json" not in columns:
                cursor.execute("ALTER TABLE users ADD COLUMN raw_json TEXT")
            if "is_crawled" not in columns:
                cursor.execute("ALTER TABLE users ADD COLUMN is_crawled INTEGER DEFAULT 0")
            if "depth" not in columns:
                cursor.execute("ALTER TABLE users ADD COLUMN depth INTEGER")

            # Functional index for fast case-insensitive username lookups
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_users_lower_username ON users(LOWER(username))")

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS follows (
                    follower TEXT,
                    following TEXT,
                    PRIMARY KEY (follower, following)
                )
            """)
            # Drop redundant idx_follows_follower (follower is already the leading column of PRIMARY KEY)
            cursor.execute("DROP INDEX IF EXISTS idx_follows_follower")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_follows_following ON follows(following)")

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

    def warmup_caches(self, log_fn=None):
        """
        Preloads lightweight username lookup sets and table counts into RAM without
        ever copying large raw_json strings into Python memory.
        Runs in a background thread at startup so the Web UI opens immediately.
        """
        if log_fn:
            log_fn("[🗄️] Warming up in-memory index from SQLite database...")

        with self._lock:
            cursor = self._conn.cursor()
            # SQLite evaluates raw_json flags in C so 0 bytes of raw_json are loaded into Python RAM
            cursor.execute("""
                SELECT
                    LOWER(username),
                    user_id,
                    (user_id IS NOT NULL AND user_id != '' AND raw_json IS NOT NULL),
                    CASE
                        WHEN is_crawled = 1 THEN 1
                        WHEN raw_json IS NOT NULL AND (
                            INSTR(raw_json, '"courses"') > 0 OR INSTR(raw_json, '"creationDate"') > 0
                        ) THEN 1
                        ELSE 0
                    END,
                    depth
                FROM users
            """)
            self._known_summary_users.clear()
            self._existing_users_set.clear()
            self._crawled_users_set.clear()
            self._user_id_map.clear()
            self._user_depth_map.clear()
            row_count = 0
            # Stream row-by-row with fetchmany() instead of fetchall() to keep RAM usage flat
            while True:
                rows = cursor.fetchmany(25000)
                if not rows:
                    break
                for low_u, uid, has_summary, is_cr, d_val in rows:
                    row_count += 1
                    if not low_u:
                        continue
                    self._existing_users_set.add(low_u)
                    if uid:
                        self._user_id_map[low_u] = str(uid)
                    if d_val is not None:
                        self._user_depth_map[low_u] = int(d_val)
                    if has_summary:
                        self._known_summary_users.add(low_u)
                    if is_cr:
                        self._crawled_users_set.add(low_u)

            self._total_users_count = row_count
            cursor.execute("SELECT COUNT(*) FROM follows")
            self._total_edges_count = cursor.fetchone()[0]
            self.cache_ready = True

        if log_fn:
            log_fn(
                f"[✔] Database ready: {self._total_users_count:,} users "
                f"({len(self._crawled_users_set):,} fully crawled) & "
                f"{self._total_edges_count:,} follow arrows loaded."
            )

    def get_known_user_id(self, username):
        """
        O(1) RAM lookup for a user's numeric Duolingo user_id (discovered when they
        appeared in someone else's followers/following list). Allows the API client
        to fetch V1, V2, followers, and following in a single parallel round-trip!
        """
        if not username:
            return ""
        return self._user_id_map.get(username.lower(), "")

    def save_crawl_checkpoint(self, start_username, queue, visited, queued_set=None):
        """
        Saves the current crawl queue and visited set to SQLite so the crawl can be resumed.
        Omits duplicating queued_set_json (which is derived from queue_json on load) to cut
        checkpoint serialization size and disk I/O in half on 500,000+ node frontier queues.
        """
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("""
                INSERT OR REPLACE INTO crawl_checkpoint
                (id, start_username, queue_json, visited_json, queued_set_json, updated_at)
                VALUES (1, ?, ?, ?, '[]', ?)
            """, (
                start_username,
                json.dumps(queue),
                json.dumps(list(visited)),
                datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            ))
            self._conn.commit()

    def load_crawl_checkpoint(self):
        """Loads a saved crawl checkpoint from SQLite if one exists and has items in the queue."""
        with self._lock:
            try:
                cursor = self._conn.cursor()
                cursor.execute("""
                    SELECT start_username, queue_json, visited_json, updated_at
                    FROM crawl_checkpoint WHERE id = 1
                """)
                row = cursor.fetchone()
                if not row:
                    return None
                start_user, q_json, v_json, updated_at = row
                queue = [tuple(item) for item in json.loads(q_json)]
                visited = set(json.loads(v_json))
                if not queue:
                    return None
                queued_set = {u.lower() for u, _ in queue}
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

    @staticmethod
    def _compact_summary_raw(raw_data):
        """
        Trims uninspected friend-card payloads down to essential fields so storing
        500,000+ peripheral neighbor cards does not bloat SQLite pages.
        """
        if not isinstance(raw_data, dict):
            return None
        if "courses" in raw_data or "creationDate" in raw_data:
            return raw_data
        compact = {}
        for k in ("id", "userId", "username", "name", "displayName", "totalXp", "streak", "learningLanguage"):
            if k in raw_data and raw_data[k] is not None:
                compact[k] = raw_data[k]
        return compact or raw_data

    def _upsert_user_cursor(self, cursor, username, user_id="", streak=0, raw_data=None, depth=None):
        """
        Internal helper to insert or update a user using an existing cursor/transaction.
        Skips redundant SQLite SELECTs when a user is already in _known_summary_users
        and the incoming payload is just a friend-list summary card.
        Always preserves the minimum (shallowest) non-negative hop depth.
        """
        low = username.lower()
        is_incoming_full = bool(
            raw_data and isinstance(raw_data, dict) and ("courses" in raw_data or "creationDate" in raw_data)
        )

        # O(1) RAM short-circuit: If we already stored this user and this is just a friend summary card, skip SQLite I/O
        if not is_incoming_full and low in self._known_summary_users:
            if depth is not None and depth >= 0:
                known_d = self._user_depth_map.get(low)
                if known_d is None or int(depth) < known_d:
                    cursor.execute(
                        "UPDATE users SET depth = ? WHERE LOWER(username) = LOWER(?) AND (depth IS NULL OR depth > ?)",
                        (int(depth), username, int(depth))
                    )
                    self._user_depth_map[low] = int(depth)
            return

        cursor.execute(
            "SELECT username, user_id, streak, raw_json, depth FROM users WHERE LOWER(username) = LOWER(?)",
            (username,)
        )
        existing = cursor.fetchone()
        incoming_streak = extract_best_streak(raw_data, fallback=streak)

        if existing:
            stored_uname, old_id, old_streak, old_json, old_depth = existing

            if old_depth is not None and depth is not None and depth >= 0:
                final_depth = min(int(old_depth), int(depth))
            elif depth is not None and depth >= 0:
                final_depth = int(depth)
            else:
                final_depth = int(old_depth) if old_depth is not None else None

            if not is_incoming_full and old_json and old_id:
                self._known_summary_users.add(low)
                if final_depth is not None and final_depth != old_depth:
                    cursor.execute("UPDATE users SET depth = ? WHERE username = ?", (final_depth, stored_uname))
                if final_depth is not None:
                    self._user_depth_map[low] = final_depth
                return

            old_dict = {}
            if old_json:
                try:
                    old_dict = json.loads(old_json)
                except Exception:
                    old_dict = {}

            if raw_data and isinstance(raw_data, dict):
                payload_to_merge = raw_data if is_incoming_full else (self._compact_summary_raw(raw_data) or raw_data)
                if ("courses" in old_dict or "creationDate" in old_dict) and not is_incoming_full:
                    merged = dict(payload_to_merge)
                    merged.update(old_dict)
                else:
                    merged = dict(old_dict)
                    merged.update(payload_to_merge)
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
                SET username = ?, user_id = ?, streak = ?, raw_json = ?, depth = ?
                WHERE username = ?
            """, (username, final_id, final_streak, final_json, final_depth, stored_uname))
            self._existing_users_set.add(low)
            if final_id:
                self._user_id_map[low] = final_id
            if final_depth is not None:
                self._user_depth_map[low] = final_depth
            if final_id and final_json:
                self._known_summary_users.add(low)
            if is_incoming_full:
                self._crawled_users_set.add(low)
        else:
            stored_raw = raw_data if is_incoming_full else self._compact_summary_raw(raw_data)
            raw_json_str = json.dumps(stored_raw) if stored_raw else None
            final_id = str(user_id or "")
            final_depth = int(depth) if (depth is not None and depth >= 0) else None
            c0 = self._conn.total_changes
            cursor.execute("""
                INSERT OR IGNORE INTO users (username, user_id, streak, raw_json, depth)
                VALUES (?, ?, ?, ?, ?)
            """, (username, final_id, int(incoming_streak), raw_json_str, final_depth))
            self._total_users_count += (self._conn.total_changes - c0)
            self._existing_users_set.add(low)
            if final_id:
                self._user_id_map[low] = final_id
            if final_depth is not None:
                self._user_depth_map[low] = final_depth
            if final_id and raw_json_str:
                self._known_summary_users.add(low)
            if is_incoming_full:
                self._crawled_users_set.add(low)

    def add_user(self, username, user_id="", streak=0, raw_data=None, depth=None):
        """Inserts or updates a user in the database."""
        with self._lock:
            cursor = self._conn.cursor()
            self._upsert_user_cursor(cursor, username, user_id, streak, raw_data, depth=depth)
            self._conn.commit()

    def save_crawl_step_batch(self, center_user, center_id, center_streak, center_raw,
                              followers_list, following_list, center_depth=None):
        """Commits a single crawled profile and all of its followers/following in ONE transaction."""
        self.save_multi_crawl_steps_batch([{
            "center_user": center_user,
            "center_id": center_id,
            "center_streak": center_streak,
            "center_raw": center_raw,
            "center_depth": center_depth,
            "followers_list": followers_list,
            "following_list": following_list
        }])

    def save_multi_crawl_steps_batch(self, steps_list):
        """
        High-Throughput Bulk Transaction Commit:
        Commits an entire batch of crawled profiles (from multi-threaded workers or
        Tailscale Cluster submissions) and all of their followers/following in ONE
        single SQLite transaction and ONE single WAL commit.
        """
        if not steps_list:
            return

        with self._lock:
            cursor = self._conn.cursor()
            follow_edges = []
            new_user_rows = []
            seen_new_in_batch = set()
            crawled_center_names = []

            def _process_neighbor(f_item, neighbor_depth=None):
                f_name = f_item["username"]
                f_low = f_name.lower()
                f_uid = str(f_item.get("user_id", "") or "")
                if f_uid and f_low not in self._user_id_map:
                    self._user_id_map[f_low] = f_uid
                if f_low in self._known_summary_users or f_low in seen_new_in_batch:
                    if neighbor_depth is not None and neighbor_depth >= 0:
                        known_d = self._user_depth_map.get(f_low)
                        if known_d is None or neighbor_depth < known_d:
                            self._user_depth_map[f_low] = neighbor_depth
                    return
                f_raw = self._compact_summary_raw(f_item.get("raw_data")) or {}
                f_streak = int(extract_best_streak(f_raw, 0))
                if f_low not in self._existing_users_set:
                    raw_str = json.dumps(f_raw) if f_raw else None
                    new_user_rows.append((f_name, f_uid, f_streak, raw_str, neighbor_depth))
                    seen_new_in_batch.add(f_low)
                    self._existing_users_set.add(f_low)
                    if neighbor_depth is not None and neighbor_depth >= 0:
                        self._user_depth_map[f_low] = neighbor_depth
                    if f_uid and raw_str:
                        self._known_summary_users.add(f_low)
                else:
                    self._upsert_user_cursor(
                        cursor, f_name, user_id=f_uid, streak=f_streak, raw_data=f_raw, depth=neighbor_depth
                    )

            for step in steps_list:
                center_user = step["center_user"]
                center_id = step.get("center_id", "")
                center_streak = step.get("center_streak", 0)
                center_raw = step.get("center_raw")
                center_depth = step.get("center_depth")
                neighbor_depth = (int(center_depth) + 1) if (center_depth is not None and int(center_depth) >= 0) else None
                followers_list = step.get("followers_list") or []
                following_list = step.get("following_list") or []

                self._upsert_user_cursor(
                    cursor, center_user, center_id, center_streak, center_raw, depth=center_depth
                )
                crawled_center_names.append((center_user,))
                self._crawled_users_set.add(center_user.lower())
                if center_id:
                    self._user_id_map[center_user.lower()] = str(center_id)

                for f_item in followers_list:
                    _process_neighbor(f_item, neighbor_depth=neighbor_depth)
                    f_name = f_item["username"]
                    if f_name != center_user:
                        follow_edges.append((f_name, center_user))

                for f_item in following_list:
                    _process_neighbor(f_item, neighbor_depth=neighbor_depth)
                    f_name = f_item["username"]
                    if center_user != f_name:
                        follow_edges.append((center_user, f_name))

            if crawled_center_names:
                cursor.executemany(
                    "UPDATE users SET is_crawled = 1 WHERE LOWER(username) = LOWER(?)",
                    crawled_center_names
                )

            if new_user_rows:
                c0 = self._conn.total_changes
                cursor.executemany(
                    "INSERT OR IGNORE INTO users (username, user_id, streak, raw_json, depth) VALUES (?, ?, ?, ?, ?)",
                    new_user_rows
                )
                self._total_users_count += (self._conn.total_changes - c0)

            if follow_edges:
                c0 = self._conn.total_changes
                cursor.executemany(
                    "INSERT OR IGNORE INTO follows (follower, following) VALUES (?, ?)",
                    follow_edges
                )
                self._total_edges_count += (self._conn.total_changes - c0)

            self._conn.commit()

    def get_cached_scanned_user(self, username):
        """
        Checks if a user has already been scanned in the database.
        Uses an O(1) RAM set check first so unscanned users never trigger a SQLite query.
        """
        if username.lower() not in self._crawled_users_set:
            return None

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
        """Instant O(1) return of total users and follow connections from RAM counters."""
        return self._total_users_count, self._total_edges_count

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
            c0 = self._conn.total_changes
            cursor.execute("""
                INSERT OR IGNORE INTO follows (follower, following)
                VALUES (?, ?)
            """, (follower, following))
            self._total_edges_count += (self._conn.total_changes - c0)
            self._conn.commit()

    def get_all_relationships(self):
        """Returns a list of all (follower, following) tuples stored in the DB."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("SELECT follower, following FROM follows")
            return cursor.fetchall()

    def get_all_users_metadata(self, start_username="", relationships=None):
        """
        Returns a dictionary of all users and their attributes (including `depth` and `depth_layer`)
        for Gephi streaming and external graph exports (.GEXF, .GraphML, .CSV, .HTML).
        If existing rows in SQLite were crawled before `depth` tracking was added (depth IS NULL),
        automatically computes shortest-path hop depth from `start_username` via a fast in-memory BFS.
        """
        users_meta = {}
        missing_depth_count = 0
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("SELECT username, user_id, streak, raw_json, depth FROM users")
            for uname, uid, streak, raw_json, d_val in cursor.fetchall():
                raw = {}
                if raw_json:
                    try:
                        raw = json.loads(raw_json)
                    except Exception:
                        raw = {}
                is_full = ("courses" in raw or "creationDate" in raw)
                if d_val is None:
                    missing_depth_count += 1
                users_meta[uname] = {
                    "user_id": str(uid or raw.get("id") or ""),
                    "display_name": str(raw.get("name") or raw.get("displayName") or uname),
                    "streak": extract_best_streak(raw, fallback=streak),
                    "total_xp": int(raw.get("totalXp") or 0),
                    "learning_language": str(raw.get("learningLanguage") or "unknown"),
                    "profile_inspected": is_full,
                    "depth": int(d_val) if d_val is not None else None
                }

        # Fast in-memory BFS fallback so pre-existing databases immediately get accurate depth layers
        start_low = (start_username or "").strip().lower()
        if missing_depth_count > 0:
            rels = relationships if relationships is not None else self.get_all_relationships()
            adj = {}
            for src, dst in rels:
                s_low = src.lower()
                d_low = dst.lower()
                adj.setdefault(s_low, []).append(d_low)
                adj.setdefault(d_low, []).append(s_low)

            bfs_depths = {}
            q = deque()
            if start_low:
                bfs_depths[start_low] = 0
                q.append(start_low)
            for uname, meta in users_meta.items():
                if meta["depth"] is not None and meta["depth"] >= 0:
                    u_low = uname.lower()
                    if u_low not in bfs_depths or meta["depth"] < bfs_depths[u_low]:
                        bfs_depths[u_low] = meta["depth"]
                        q.append(u_low)

            while q:
                curr = q.popleft()
                curr_d = bfs_depths[curr]
                for nxt in adj.get(curr, ()):
                    if nxt not in bfs_depths:
                        bfs_depths[nxt] = curr_d + 1
                        q.append(nxt)

            for uname, meta in users_meta.items():
                if meta["depth"] is None:
                    meta["depth"] = bfs_depths.get(uname.lower(), -1)

        for uname, meta in users_meta.items():
            d_int = int(meta["depth"]) if (meta["depth"] is not None and meta["depth"] >= 0) else -1
            meta["depth"] = d_int
            meta["depth_layer"] = f"Depth {d_int}" if d_int >= 0 else "Unknown"

        return users_meta

    def get_user_count(self):
        """Returns the total number of unique users in the database."""
        return self._total_users_count

    def clear_database(self):
        """Wipes all saved data from the database so you can start fresh."""
        with self._lock:
            cursor = self._conn.cursor()
            cursor.execute("DELETE FROM follows")
            cursor.execute("DELETE FROM users")
            cursor.execute("DELETE FROM crawl_checkpoint")
            self._conn.commit()
            self._known_summary_users.clear()
            self._existing_users_set.clear()
            self._crawled_users_set.clear()
            self._user_id_map.clear()
            self._user_depth_map.clear()
            self._total_users_count = 0
            self._total_edges_count = 0