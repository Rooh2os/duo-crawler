# File: duolingo_client.py
"""
Duolingo API & Simulation Client
================================
Fetches user profiles and parallel follower/following lists from Duolingo's API,
including the 2023-05-23 V2 profile endpoint required for Chess, Math, and Music courses.
"""

import random
from concurrent.futures import ThreadPoolExecutor
import requests
from requests.adapters import HTTPAdapter
from database import extract_best_streak


def normalize_course_entry(course):
    """
    Ensures both legacy language courses and newer 2023-05-23 non-language courses
    (Chess, Math, Music) have consistent 'title', 'subject', and 'learningLanguage' fields.
    """
    if not isinstance(course, dict):
        return course

    c = dict(course)
    subject = str(c.get("subject") or "").strip().lower()
    topic = str(c.get("topic") or "").strip()
    course_id = str(c.get("id") or "").strip()

    # Detect Chess / Math / Music from subject, topic, or course ID if title is omitted
    if not c.get("title"):
        if subject in ("chess", "math", "music"):
            c["title"] = subject.capitalize()
        elif topic:
            c["title"] = topic.replace("_", " ").title()
        elif "CHESS" in course_id.upper():
            c["title"] = "Chess"
            subject = subject or "chess"
        elif "MATH" in course_id.upper():
            c["title"] = "Math"
            subject = subject or "math"
        elif "MUSIC" in course_id.upper():
            c["title"] = "Music"
            subject = subject or "music"
        else:
            c["title"] = course_id or "Unknown Course"

    if not subject:
        if "CHESS" in course_id.upper():
            subject = "chess"
        elif "MATH" in course_id.upper():
            subject = "math"
        elif "MUSIC" in course_id.upper():
            subject = "music"
        else:
            subject = "language"
    c["subject"] = subject

    if not c.get("learningLanguage"):
        c["learningLanguage"] = subject if subject != "language" else "?"

    return c


def merge_course_lists(v1_courses, v2_courses):
    """
    Combines courses from /2017-06-30/users (which has 'crowns' & language titles)
    and /2023-05-23/users/{id} (which includes Chess, Math, and Music courses).
    """
    merged_by_id = {}
    order = []

    for c in (v1_courses or []):
        if not isinstance(c, dict):
            continue
        norm = normalize_course_entry(c)
        cid = norm.get("id") or norm.get("title")
        if cid:
            merged_by_id[cid] = norm
            order.append(cid)

    for c in (v2_courses or []):
        if not isinstance(c, dict):
            continue
        norm = normalize_course_entry(c)
        cid = norm.get("id") or norm.get("title")
        if not cid:
            continue
        if cid in merged_by_id:
            existing = dict(merged_by_id[cid])
            # Preserve crowns/title from v1 if v2 omitted them, while taking v2's latest XP & subject
            for k, v in norm.items():
                if v is not None and (k not in existing or existing[k] in (None, "", "?") or k in ("xp", "subject", "topic")):
                    existing[k] = v
            merged_by_id[cid] = normalize_course_entry(existing)
        else:
            merged_by_id[cid] = norm
            order.append(cid)

    return [merged_by_id[cid] for cid in order]


class DuolingoClient:
    """
    Fetches user information and follower/following lists.
    Uses a persistent pre-warmed ThreadPoolExecutor, large HTTP keep-alive connection
    pools, and 1-RTT speculative parallel fetching when `known_user_id` is available.
    """

    def __init__(self, jwt_token="", use_simulation=False, pool_maxsize=128):
        self.use_simulation = use_simulation
        self.session = requests.Session()
        adapter = HTTPAdapter(pool_connections=pool_maxsize, pool_maxsize=pool_maxsize)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/122.0.0.0 Safari/537.36",
            "Accept": "application/json",
            "Connection": "keep-alive"
        })

        # Persistent shared thread pool so we never pay OS thread creation/teardown overhead per profile
        self._io_pool = ThreadPoolExecutor(max_workers=max(32, pool_maxsize))

        clean_jwt = jwt_token.strip().strip('"').strip("'")
        if clean_jwt.lower().startswith("bearer "):
            clean_jwt = clean_jwt[7:].strip()
        if clean_jwt.lower().startswith("jwt_token="):
            clean_jwt = clean_jwt[10:].strip()

        self.has_jwt = bool(clean_jwt)
        if clean_jwt:
            self.session.headers.update({
                "Authorization": f"Bearer {clean_jwt}"
            })
            self.session.cookies.set("jwt_token", clean_jwt, domain=".duolingo.com")

    def _fetch_v2_raw(self, user_id):
        """Fetches raw V2 user dictionary (/2023-05-23/users/{user_id}) or returns None."""
        if not user_id:
            return None
        v2_url = f"https://www.duolingo.com/2023-05-23/users/{user_id}"
        try:
            resp = self.session.get(v2_url, timeout=6)
            if resp.status_code == 200:
                v2_data = resp.json()
                if isinstance(v2_data, dict):
                    return v2_data
        except Exception:
            pass
        return None

    @staticmethod
    def _merge_v2_into_user_data(user_data, v2_data):
        """Merges V2 courses (Chess, Math, Music) and streakData into V1 user_data."""
        v1_courses = user_data.get("courses") or []
        if isinstance(v2_data, dict):
            v2_courses = v2_data.get("courses") or []
            merged_courses = merge_course_lists(v1_courses, v2_courses)
            for k, v in v2_data.items():
                if k == "courses":
                    continue
                if v is not None and (k not in user_data or user_data[k] in (None, "", [], {})):
                    user_data[k] = v
            if v2_data.get("streakData"):
                user_data["streakData"] = v2_data["streakData"]
            if isinstance(v2_data.get("totalXp"), int) and v2_data["totalXp"] > int(user_data.get("totalXp") or 0):
                user_data["totalXp"] = v2_data["totalXp"]
            user_data["courses"] = merged_courses
            return user_data

        user_data["courses"] = merge_course_lists(v1_courses, [])
        return user_data

    def _enrich_with_v2_user_data(self, user_data, user_id):
        """
        Queries /2023-05-23/users/{user_id} to retrieve non-language courses
        (Chess, Math, Music) and richer streakData that /2017-06-30/users omits.
        """
        v2_data = self._fetch_v2_raw(user_id)
        return self._merge_v2_into_user_data(user_data, v2_data)

    def get_user_info(self, username, enrich_v2=True):
        """
        Looks up a username to get their full Duolingo profile data, optionally merging
        both the 2017-06-30 profile and the 2023-05-23 courses (Chess, Math, Music).
        """
        if self.use_simulation:
            return self._simulate_user_info(username)

        url = f"https://www.duolingo.com/2017-06-30/users?username={username}"
        try:
            response = self.session.get(url, timeout=8)
            response.raise_for_status()
            data = response.json()
            users = data.get("users", [])
            if not users:
                return None
            user_data = users[0]
            user_id = str(user_data.get("id", ""))

            if enrich_v2:
                user_data = self._enrich_with_v2_user_data(user_data, user_id)
            else:
                user_data["courses"] = merge_course_lists(user_data.get("courses") or [], [])

            best_streak = extract_best_streak(user_data, fallback=0)
            user_data["streak"] = best_streak
            return {
                "username": user_data.get("username", username),
                "user_id": user_id,
                "streak": best_streak,
                "raw_data": user_data
            }
        except Exception as e:
            raise RuntimeError(f"API Lookup Error for '{username}': {e}")

    def fetch_profile_and_connections(self, username, mode="both", log_fn=None, known_user_id=""):
        """
        Ultra-Fast Combined Fetcher:
        - Fast Path (1-RTT Speculative Parallel Fetch): Whenever `known_user_id` is already
          known from a friend card (>99% of profiles after Depth 0), fires V1 profile,
          V2 profile, Followers, and Following ALL SIMULTANEOUSLY in 1 single network
          round-trip (cutting latency per profile in half!).
        - Fallback Path (2-RTT): Queries V1 to discover `user_id`, then fires V2,
          Followers, and Following concurrently on the persistent `_io_pool`.
        """
        if self.use_simulation:
            info = self._simulate_user_info(username)
            followers, following = self.get_connections(username, info["user_id"], mode=mode, log_fn=log_fn)
            return info, followers, following

        clean_known_uid = str(known_user_id or "").strip()
        if clean_known_uid:
            v1_future = self._io_pool.submit(self.get_user_info, username, False)
            v2_future = self._io_pool.submit(self._fetch_v2_raw, clean_known_uid)
            conn_future = self._io_pool.submit(self.get_connections, username, clean_known_uid, mode, log_fn)

            info = v1_future.result()
            if not info:
                return None, [], []

            actual_username = info["username"]
            user_id = info["user_id"]
            user_data = info["raw_data"]

            if user_id == clean_known_uid:
                v2_data = v2_future.result()
                followers, following = conn_future.result()
                enriched_data = self._merge_v2_into_user_data(user_data, v2_data)
            else:
                v2_f2 = self._io_pool.submit(self._enrich_with_v2_user_data, user_data, user_id)
                conn_f2 = self._io_pool.submit(self.get_connections, actual_username, user_id, mode, log_fn)
                enriched_data = v2_f2.result()
                followers, following = conn_f2.result()

            best_streak = extract_best_streak(enriched_data, fallback=info["streak"])
            enriched_data["streak"] = best_streak
            info["streak"] = best_streak
            info["raw_data"] = enriched_data
            return info, followers, following

        info = self.get_user_info(username, enrich_v2=False)
        if not info:
            return None, [], []

        actual_username = info["username"]
        user_id = info["user_id"]
        user_data = info["raw_data"]

        v2_future = self._io_pool.submit(self._enrich_with_v2_user_data, user_data, user_id)
        conn_future = self._io_pool.submit(self.get_connections, actual_username, user_id, mode, log_fn)
        enriched_data = v2_future.result()
        followers, following = conn_future.result()

        best_streak = extract_best_streak(enriched_data, fallback=info["streak"])
        enriched_data["streak"] = best_streak
        info["streak"] = best_streak
        info["raw_data"] = enriched_data
        return info, followers, following

    def get_user_info_by_id(self, user_id):
        """Fallback lookup by numeric Duolingo user ID if a friend card lacks a username."""
        if self.use_simulation:
            return None
        url = f"https://www.duolingo.com/2017-06-30/users/{user_id}"
        try:
            response = self.session.get(url, timeout=10)
            if response.status_code == 200:
                user_data = response.json()
                if isinstance(user_data, dict) and user_data.get("username"):
                    uid = str(user_data.get("id", user_id))
                    user_data = self._enrich_with_v2_user_data(user_data, uid)
                    best_streak = extract_best_streak(user_data, fallback=0)
                    user_data["streak"] = best_streak
                    return {
                        "username": user_data.get("username"),
                        "user_id": uid,
                        "streak": best_streak,
                        "raw_data": user_data
                    }
        except Exception:
            pass
        return None

    def _simulate_user_info(self, username):
        """Generates a realistic full profile matching Duolingo's API schema (including Chess/Math/Music)."""
        rng = random.Random(username.lower())
        uid = abs(hash(username.lower())) % 900000000 + 100000000
        streak = rng.randint(0, 650)
        total_xp = rng.randint(450, 48000)

        sample_courses = [
            {"title": "Spanish", "subject": "language", "learningLanguage": "es", "fromLanguage": "en", "id": "DUOLINGO_ES_EN"},
            {"title": "Chess", "subject": "chess", "learningLanguage": "chess", "fromLanguage": "en", "id": "DUOLINGO_CHESS_EN"},
            {"title": "French", "subject": "language", "learningLanguage": "fr", "fromLanguage": "en", "id": "DUOLINGO_FR_EN"},
            {"title": "Math", "subject": "math", "learningLanguage": "math", "fromLanguage": "en", "id": "DUOLINGO_MATH_EN"},
            {"title": "Japanese", "subject": "language", "learningLanguage": "ja", "fromLanguage": "en", "id": "DUOLINGO_JA_EN"},
        ]
        chosen_courses = rng.sample(sample_courses, rng.randint(2, 3))
        courses_payload = []
        for idx, c in enumerate(chosen_courses):
            courses_payload.append({
                "authorId": "duolingo",
                "fromLanguage": c["fromLanguage"],
                "healthEnabled": True,
                "id": c["id"],
                "subject": c["subject"],
                "learningLanguage": c["learningLanguage"],
                "placementTestAvailable": False,
                "preload": False,
                "title": c["title"],
                "xp": total_xp // len(chosen_courses) if idx == 0 else rng.randint(100, 3000),
                "crowns": rng.randint(5, 120)
            })

        primary = courses_payload[0]
        raw_payload = {
            "id": uid,
            "username": username,
            "name": username.replace("_", " "),
            "bio": f"Learning {primary['title']} on Duolingo!",
            "streak": streak,
            "totalXp": total_xp,
            "fromLanguage": primary["fromLanguage"],
            "learningLanguage": primary["learningLanguage"],
            "currentCourseId": primary["id"],
            "courses": courses_payload,
            "hasPlus": rng.choice([True, False]),
            "creationDate": rng.randint(1450000000, 1700000000),
            "profileCountry": rng.choice(["US", "CA", "GB", "DE", "JP", "ES", None]),
            "emailVerified": True,
            "hasGoogleId": rng.choice([True, False]),
            "hasFacebookId": False,
            "hasAppleId": rng.choice([True, False]),
            "hasPhoneNumber": rng.choice([True, False]),
            "hasRecentActivity15": rng.choice([True, False]),
            "motivation": rng.choice(["travel", "school", "career", "brain training", "culture"]),
            "acquisitionSurveyReason": rng.choice(["friendsOrFamily", "socialMedia", "webSearch", "none"]),
            "roles": ["users"],
            "betaStatus": "INELIGIBLE",
            "picture": None
        }
        return {
            "username": username,
            "user_id": str(uid),
            "streak": streak,
            "raw_data": raw_payload
        }

    def _extract_users_from_payload(self, data, kind):
        """
        Extracts the list of user dicts from Duolingo's friends endpoint payload.
        Handles nested {'followers': {'users': [...]}} and {'following': {'users': [...]}}
        as well as flat {'users': [...]} or {'followers': [...]} structures.
        """
        if isinstance(data, list):
            return data
        if not isinstance(data, dict):
            return []

        section = data.get(kind)
        if isinstance(section, dict):
            users_list = section.get("users", [])
            if isinstance(users_list, list):
                return users_list
        elif isinstance(section, list):
            return section

        if isinstance(data.get("users"), list):
            return data.get("users")

        for val in data.values():
            if isinstance(val, dict) and isinstance(val.get("users"), list):
                return val.get("users")

        return []

    def get_connections(self, username, user_id, mode="both", log_fn=None):
        """
        Fetches the followers and/or following lists for a given user concurrently.
        Only queries the direction(s) needed by 'mode' ('followers', 'following', or 'both').
        """
        if self.use_simulation:
            sim_followers, sim_following = self._simulate_connections(username)
            fwers = [{"username": u, "user_id": "", "raw_data": None} for u in sim_followers] if mode in ("followers", "both") else []
            fwing = [{"username": u, "user_id": "", "raw_data": None} for u in sim_following] if mode in ("following", "both") else []
            return fwers, fwing

        results = {"followers": [], "following": []}
        kinds_to_fetch = []
        if mode in ("followers", "both"):
            kinds_to_fetch.append("followers")
        if mode in ("following", "both"):
            kinds_to_fetch.append("following")

        def _fetch_kind(kind):
            candidate_urls = [
                f"https://www.duolingo.com/2023-05-23/friends/users/{user_id}/{kind}?pageSize=500",
                f"https://www.duolingo.com/2017-06-30/friends/users/{user_id}/{kind}?pageSize=500&viewerId={user_id}"
            ]
            last_status = None
            for url in candidate_urls:
                try:
                    resp = self.session.get(url, timeout=6)
                    last_status = resp.status_code
                    if resp.status_code == 200:
                        data = resp.json()
                        raw_list = self._extract_users_from_payload(data, kind)
                        extracted = []
                        seen_usernames = set()

                        for u in raw_list:
                            if not isinstance(u, dict):
                                continue
                            uname = u.get("username")
                            uid = str(u.get("userId") or u.get("id") or "")

                            normalized_card = dict(u)
                            if uid and "id" not in normalized_card:
                                normalized_card["id"] = int(uid) if uid.isdigit() else uid
                            if "displayName" in normalized_card and "name" not in normalized_card:
                                normalized_card["name"] = normalized_card["displayName"]

                            if uname and uname.lower() not in seen_usernames:
                                seen_usernames.add(uname.lower())
                                normalized_card["username"] = uname
                                extracted.append({
                                    "username": uname,
                                    "user_id": uid,
                                    "raw_data": normalized_card
                                })

                        return kind, extracted, last_status
                except Exception as e:
                    if log_fn:
                        log_fn(f"  -> Warning querying {kind}: {e}")
            return kind, [], last_status

        if len(kinds_to_fetch) == 1:
            kind, extracted_list, last_status = _fetch_kind(kinds_to_fetch[0])
            results[kind] = extracted_list
            if not extracted_list and last_status in (401, 403) and log_fn:
                log_fn(
                    f"  -> [HTTP {last_status}] Duolingo rejected authentication for {kind}. "
                    f"Please check that your JWT token is valid and not expired."
                )
        elif len(kinds_to_fetch) == 2:
            fut_a = self._io_pool.submit(_fetch_kind, kinds_to_fetch[0])
            kind_b, list_b, status_b = _fetch_kind(kinds_to_fetch[1])
            kind_a, list_a, status_a = fut_a.result()
            for kind, extracted_list, last_status in ((kind_a, list_a, status_a), (kind_b, list_b, status_b)):
                results[kind] = extracted_list
                if not extracted_list and last_status in (401, 403) and log_fn:
                    log_fn(
                        f"  -> [HTTP {last_status}] Duolingo rejected authentication for {kind}. "
                        f"Please check that your JWT token is valid and not expired."
                    )

        return results["followers"], results["following"]

    def _simulate_connections(self, username):
        """Generates deterministic, realistic sample connections for testing."""
        sample_pool = [
            "DuoOwl", "Lily_Goth", "Zari_Sparkle", "Falstaff_Bear",
            "Junior_Champ", "Eddy_Runner", "Vikram_Chef", "Lin_Chill",
            "Lucy_Secret", "Bea_Smart", "Oscar_Art", "Polyglot_Sam",
            "Spanish_Queen", "Tokyo_Learner", "French_Toast"
        ]
        rng = random.Random(username.lower())
        procedural_users = [f"DuoLearner_{rng.randint(100, 9999)}" for _ in range(3)]
        pool = [u for u in (sample_pool + procedural_users) if u.lower() != username.lower()]

        num_followers = rng.randint(2, 4)
        num_following = rng.randint(2, 4)

        followers = rng.sample(pool, min(num_followers, len(pool)))
        following = rng.sample(pool, min(num_following, len(pool)))
        return followers, following