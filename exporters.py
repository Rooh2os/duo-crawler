# File: exporters.py
"""
Graph & CSV File Exporters Plugin
=================================
Builds annotated NetworkX directed graphs from the SQLite database and exports:
  - .GEXF    (Gephi native format)
  - .GraphML (Cytoscape / yEd / Gephi format)
  - .CSV     (Directed edge list with streaks and XP)
  - .HTML    (Standalone interactive vis-network browser map)
Can be toggled ON/OFF via `plugin_exports_enabled`.
"""

import json
import networkx as nx


class GraphExporterPlugin:
    """Encapsulates all graph file export formats (.GEXF, .GraphML, .CSV, .HTML)."""

    def __init__(self, backend):
        self.backend = backend

    def is_active(self):
        return self.backend.plugins.is_enabled("exports")

    def build_annotated_digraph(self):
        start_u = self.backend.settings.get("start_username", "").strip()
        relationships = self.backend.db.get_all_relationships()
        users_meta = self.backend.db.get_all_users_metadata(
            start_username=start_u, relationships=relationships
        )
        G = nx.DiGraph()
        for uname, meta in users_meta.items():
            d_val = int(meta.get("depth", -1))
            G.add_node(
                uname,
                label=uname,
                user_id=meta["user_id"],
                display_name=meta["display_name"],
                streak=int(meta["streak"]),
                total_xp=int(meta["total_xp"]),
                learning_language=meta["learning_language"],
                depth=d_val,
                depth_layer=meta.get("depth_layer", f"Depth {d_val}" if d_val >= 0 else "Unknown")
            )
        for follower, following in relationships:
            if follower not in G:
                G.add_node(
                    follower, label=follower, streak=0, total_xp=0,
                    learning_language="unknown", depth=-1, depth_layer="Unknown"
                )
            if following not in G:
                G.add_node(
                    following, label=following, streak=0, total_xp=0,
                    learning_language="unknown", depth=-1, depth_layer="Unknown"
                )
            G.add_edge(follower, following)
        return G

    def export_gexf_bytes(self):
        G = self.build_annotated_digraph()
        lines = "\n".join(nx.generate_gexf(G))
        return lines.encode("utf-8")

    def export_graphml_bytes(self):
        G = self.build_annotated_digraph()
        lines = "\n".join(nx.generate_graphml(G))
        return lines.encode("utf-8")

    def export_csv_bytes(self):
        start_u = self.backend.settings.get("start_username", "").strip()
        relationships = self.backend.db.get_all_relationships()
        users_meta = self.backend.db.get_all_users_metadata(
            start_username=start_u, relationships=relationships
        )
        rows = ["Source,Target,Type,Source_Depth,Source_Streak,Source_XP,Target_Depth,Target_Streak,Target_XP"]
        for src, dst in relationships:
            s_meta = users_meta.get(src, {})
            t_meta = users_meta.get(dst, {})
            rows.append(
                f'"{src}","{dst}","Directed",{s_meta.get("depth", -1)},{s_meta.get("streak", 0)},{s_meta.get("total_xp", 0)},'
                f'{t_meta.get("depth", -1)},{t_meta.get("streak", 0)},{t_meta.get("total_xp", 0)}'
            )
        return ("\n".join(rows) + "\n").encode("utf-8")

    def export_html_bytes(self):
        G = self.build_annotated_digraph()
        start_u = self.backend.settings.get("start_username", "").strip().lower()
        nodes_js = []
        for n, attrs in G.nodes(data=True):
            is_start = (n.lower() == start_u)
            nodes_js.append({
                "id": n,
                "label": n,
                "title": (
                    f"@{n} | Depth: {attrs.get('depth', -1)} | "
                    f"Streak: {attrs.get('streak', 0)} | "
                    f"XP: {attrs.get('total_xp', 0):,} | "
                    f"Lang: {attrs.get('learning_language', '?')}"
                ),
                "color": "#58CC02" if is_start else "#1CB0F6",
                "size": 26 if is_start else 16
            })
        edges_js = [{"from": u, "to": v, "arrows": "to"} for u, v in G.edges()]
        html_doc = f"""<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Duolingo Social Network Graph ({G.number_of_nodes()} users)</title>
  <script type="text/javascript" src="https://unpkg.com/vis-network/standalone/umd/vis-network.min.js"></script>
  <style>
    body {{ margin: 0; background: #0f172a; color: #f8fafc; font-family: sans-serif; }}
    #mynetwork {{ width: 100vw; height: 100vh; }}
    .banner {{ position: fixed; top: 12px; left: 12px; z-index: 10; background: rgba(15,23,42,0.9);
               padding: 10px 16px; border-radius: 10px; border: 1px solid #334155; font-size: 13px; }}
  </style>
</head>
<body>
  <div class="banner">
    <strong>🦉 Duolingo Social Network</strong> — {G.number_of_nodes()} Users | {G.number_of_edges()} Follow Arrows
  </div>
  <div id="mynetwork"></div>
  <script>
    const nodes = new vis.DataSet({json.dumps(nodes_js)});
    const edges = new vis.DataSet({json.dumps(edges_js)});
    const container = document.getElementById('mynetwork');
    new vis.Network(container, {{ nodes, edges }}, {{
      nodes: {{ shape: 'dot', font: {{ color: '#f8fafc', size: 13 }} }},
      edges: {{ color: {{ color: '#64748b', highlight: '#58CC02' }}, smooth: {{ type: 'continuous' }} }},
      physics: {{ barnesHut: {{ gravitationalConstant: -3500, springLength: 130 }} }}
    }});
  </script>
</body>
</html>"""
        return html_doc.encode("utf-8")