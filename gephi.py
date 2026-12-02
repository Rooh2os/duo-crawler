# File: gephi.py
"""
Gephi Graph Streaming & Sync Client
===================================
Supports both Pull Stream mode (Gephi connects to the Home Server) and
Push mode (Home Server pushes live or on-demand snapshots to Gephi's Master Server).
"""

import json
import requests


class GephiStreamer:
    """
    Supports two ways to sync with Gephi across a home network (LAN):
      1. Pull Stream Mode (Recommended for Home Servers): Gephi on your PC connects
         as a Client to http://<HOME-SERVER-IP>:8000/api/gephi/stream.
      2. Push Mode: The Home Server pushes events directly to Gephi's Master Server
         running on your PC at http://<PC-LAN-IP>:<port>/<workspace>?operation=updateGraph.
    """

    def __init__(self, host="192.168.1.100", port=8080, workspace="workspace1", enabled=False):
        self.host = (host or "192.168.1.100").strip()
        self.port = int(port or 8080)
        self.workspace = (workspace or "workspace1").strip().strip("/")
        self.enabled = enabled
        self.session = requests.Session()
        self.known_nodes = set()
        self.inspected_nodes = set()
        self.known_edges = set()
        self.canonical_names = {}
        self.node_depths = {}

    def configure(self, host="192.168.1.100", port=8080, workspace="workspace1", enabled=False):
        """Updates connection parameters on the fly."""
        new_host = (host or "192.168.1.100").strip()
        new_port = int(port or 8080)
        new_ws = (workspace or "workspace1").strip().strip("/")
        if (new_host, new_port, new_ws) != (self.host, self.port, self.workspace):
            self.known_nodes.clear()
            self.inspected_nodes.clear()
            self.known_edges.clear()
            self.canonical_names.clear()
            self.node_depths.clear()
        self.host = new_host
        self.port = new_port
        self.workspace = new_ws
        self.enabled = bool(enabled)

    def _get_url(self, workspace_override=None):
        ws = workspace_override or self.workspace
        return f"http://{self.host}:{self.port}/{ws}?operation=updateGraph"

    def _canonical_id(self, username):
        """Returns a case-consistent node ID so Gephi never creates duplicate case nodes."""
        low = username.strip().lower()
        if low not in self.canonical_names:
            self.canonical_names[low] = username.strip()
        return self.canonical_names[low]

    def _post_events(self, events):
        """
        Sends a list of Graph Streaming event dicts as newline-delimited JSON.
        Automatically falls back between 'workspace1' and 'workspace0' if a 404 occurs.
        """
        valid_events = [ev for ev in events if ev]
        if not valid_events:
            return True, "No events to send."

        payload = "\r\n".join(json.dumps(ev, ensure_ascii=False) for ev in valid_events) + "\r\n"
        candidate_workspaces = [self.workspace]
        if self.workspace.lower() == "workspace1":
            candidate_workspaces.append("workspace0")
        elif self.workspace.lower() == "workspace0":
            candidate_workspaces.append("workspace1")

        last_err = ""
        for ws in candidate_workspaces:
            url = self._get_url(workspace_override=ws)
            try:
                resp = self.session.post(
                    url,
                    data=payload.encode("utf-8"),
                    headers={"Content-Type": "application/json; charset=utf-8"},
                    timeout=5
                )
                if resp.status_code == 200:
                    if ws != self.workspace:
                        self.workspace = ws
                    return True, f"Connected to Gephi ({ws})"
                last_err = f"HTTP {resp.status_code} on {url}"
            except Exception as e:
                last_err = str(e)

        return False, last_err

    def test_connection(self):
        """Verifies that Gephi's Master Server is running and reachable."""
        ok, msg = self._post_events([{"dn": {"filter": "NONE_TEST"}}])
        return ok, msg

    def clear_workspace(self):
        """Deletes all nodes and edges currently inside the Gephi workspace."""
        self.known_nodes.clear()
        self.inspected_nodes.clear()
        self.known_edges.clear()
        self.canonical_names.clear()
        self.node_depths.clear()
        return self._post_events([{"dn": {"filter": "ALL"}}])

    def build_node_event(self, username, display_name="", user_id="", streak=0,
                         total_xp=0, learning_language="unknown", role="discovered", depth=None):
        """
        Builds an 'an' (Add Node) or 'cn' (Change Node) event with Duolingo attributes
        (including `depth` and `depth_layer` for layer visualization in Gephi)
        and RGB colors (0.0 - 1.0) recognized by Gephi.
        Never overwrites an already-inspected node's streak, learning_language, or shallower depth.
        """
        node_id = self._canonical_id(username)
        low = node_id.lower()

        if role in ("start", "inspected"):
            self.inspected_nodes.add(low)

        if role == "start" and depth is None:
            depth = 0

        if depth is not None and int(depth) >= 0:
            prev_d = self.node_depths.get(low)
            best_depth = min(prev_d, int(depth)) if prev_d is not None else int(depth)
            self.node_depths[low] = best_depth
        else:
            best_depth = self.node_depths.get(low, -1)

        if role == "start":
            r, g, b, size = 0.35, 0.80, 0.01, 22.0   # Duolingo Green (#58CC02)
        elif role == "inspected":
            r, g, b, size = 0.11, 0.69, 0.96, 16.0   # Duolingo Blue (#1CB0F6)
        else:
            r, g, b, size = 0.38, 0.78, 0.98, 11.0   # Light Blue for discovered neighbors

        attrs = {
            "label": node_id,
            "display_name": str(display_name or node_id),
            "user_id": str(user_id or ""),
            "streak": int(streak or 0),
            "total_xp": int(total_xp or 0),
            "learning_language": str(learning_language or "unknown"),
            "depth": int(best_depth),
            "depth_layer": f"Depth {best_depth}" if best_depth >= 0 else "Unknown",
            "profile_inspected": (low in self.inspected_nodes),
            "r": r,
            "g": g,
            "b": b,
            "size": size
        }

        if low not in self.known_nodes:
            self.known_nodes.add(low)
            return {"an": {node_id: attrs}}
        else:
            if role == "discovered":
                if low in self.inspected_nodes:
                    return None
                attrs.pop("r", None)
                attrs.pop("g", None)
                attrs.pop("b", None)
                attrs.pop("size", None)
                if not streak:
                    attrs.pop("streak", None)
                if not learning_language or learning_language == "unknown":
                    attrs.pop("learning_language", None)
                if not total_xp:
                    attrs.pop("total_xp", None)
                if best_depth < 0:
                    attrs.pop("depth", None)
                    attrs.pop("depth_layer", None)
            return {"cn": {node_id: attrs}}

    def build_edge_events(self, follower, following):
        """
        Builds any needed stub node events plus the 'ae' (Add Edge) event
        for a directed follow connection (follower -> following).
        """
        events = []
        src_id = self._canonical_id(follower)
        dst_id = self._canonical_id(following)
        if src_id == dst_id:
            return events

        if src_id.lower() not in self.known_nodes:
            ev = self.build_node_event(src_id, role="discovered")
            if ev:
                events.append(ev)
        if dst_id.lower() not in self.known_nodes:
            ev = self.build_node_event(dst_id, role="discovered")
            if ev:
                events.append(ev)

        edge_id = f"{src_id}->{dst_id}"
        edge_key = edge_id.lower()
        if edge_key not in self.known_edges:
            self.known_edges.add(edge_key)
            events.append({
                "ae": {
                    edge_id: {
                        "source": src_id,
                        "target": dst_id,
                        "directed": True,
                        "weight": 1.0
                    }
                }
            })
        return events

    def stream_events_if_enabled(self, events, log_fn=None):
        """Sends a batch of events to Gephi if live streaming is enabled."""
        valid_events = [ev for ev in events if ev]
        if not self.enabled or not valid_events:
            return True
        ok, msg = self._post_events(valid_events)
        if not ok and log_fn:
            log_fn(f"  -> [Gephi Stream Warning] Could not reach Gephi Master Server ({msg}).")
        return ok

    def build_full_database_events(self, db_manager, start_username=""):
        """
        Builds the complete list of Gephi Graph Streaming JSON events ('an' and 'ae')
        for every user and follow connection currently stored in SQLite.
        """
        relationships = db_manager.get_all_relationships()
        users_meta = db_manager.get_all_users_metadata(
            start_username=start_username, relationships=relationships
        )

        self.known_nodes.clear()
        self.inspected_nodes.clear()
        self.known_edges.clear()
        self.canonical_names.clear()
        self.node_depths.clear()

        start_low = (start_username or "").strip().lower()
        events = []

        for uname, meta in users_meta.items():
            if start_low and uname.lower() == start_low:
                role = "start"
            elif meta.get("profile_inspected"):
                role = "inspected"
            else:
                role = "discovered"

            ev = self.build_node_event(
                username=uname,
                display_name=meta.get("display_name", uname),
                user_id=meta.get("user_id", ""),
                streak=meta.get("streak", 0),
                total_xp=meta.get("total_xp", 0),
                learning_language=meta.get("learning_language", "unknown"),
                role=role,
                depth=meta.get("depth", -1)
            )
            if ev:
                events.append(ev)

        for follower, following in relationships:
            events.extend(self.build_edge_events(follower, following))

        return events, len(users_meta), len(relationships)

    def sync_entire_database(self, db_manager, start_username=""):
        """
        On-Demand Snapshot Push:
        Pushes all users and follow relationships from SQLite on the Home Server
        to Gephi's Master Server running on your PC.
        """
        events, num_users, num_edges = self.build_full_database_events(db_manager, start_username)
        if not events:
            return False, "Database is empty — run a crawl first."

        ok, msg = self._post_events(events)
        if ok:
            return True, f"Synced {num_users} users & {num_edges} edges to Gephi ({self.host}:{self.port}/{self.workspace})."
        return False, msg