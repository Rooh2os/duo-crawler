# 🦉 Duolingo Network Crawler & Profile Explorer

> ### 🤖 AI / Vibe-Coded Disclosure
> **This entire project was 100% vibe coded with Google Gemini.**  
> Every line of Python, SQLite batching logic, Tailwind CSS frontend HTML/JS, Gephi Graph Streaming integration, Discord Bot/Webhook controller, Tailscale Multi-Computer Cluster mode, modular plugin system, and Docker/GitHub Actions configuration was built iteratively through conversational prompts ("vibe coding"). Feel free to fork, inspect, and experiment with it!

---

A self-hosted, Dockerized **Duolingo follower/following network crawler**, **interactive profile explorer**, **Gephi graph streamer**, **two-way Discord bot/webhook controller**, and **Tailscale multi-computer distributed crawler** with a built-in Web UI and toggleable **Modular Plugin Architecture**.

Whether you want to map out how your Duolingo friends are connected, visualize massive language-learning clusters in **Gephi**, inspect user profiles (including **Chess**, **Math**, and **Music** courses), or combine 2+ computers over **Tailscale** into a distributed crawler cluster, this tool handles it out of the box.

---

## ✨ Features

* **🕷️ Fast, Multi-Threaded & Resumable Graph Scraper ($O(1)$ Bucketed Queue)**
  * **⚡ Parallel Multi-Threaded Crawling (1–16 Workers per Computer)**: Inspects multiple Duolingo profiles concurrently using a sliding-window thread pool, persistent HTTP keep-alive connection pooling, parallel V2 + friends API fetching, and bulk `executemany` SQLite writes.
  * **🗄️ Instant Web UI Startup & Non-Blocking SQLite Cache Warmup**: Opens port `8000` immediately and streams lightweight user index flags from SQLite in `25,000`-row chunks in the background (evaluating JSON flags in C so `0 bytes` of raw profile blobs are copied into Python RAM), plus $O(1)$ incremental row counters.
  * **🌐 Built-In Tailscale Multi-Computer Cluster Mode (`cluster.py`)**: Run the container on 2 (or more) computers over Tailscale at the same time! Computer 1 acts as the **Primary Coordinator Server** (holding the master SQLite database and $O(1)$ queue), while Computer 2 connects as a **Tailscale Worker Node** that leases batches of unvisited profiles, crawls Duolingo in parallel, and commits all results back to Computer 1.
  * **4 Traversal Modes (`crawl_queue.py`)**:
    * **Lowest Depth First (BFS)**: Strictly finishes all profiles at Depth 1 before moving to Depth 2, Depth 2 before Depth 3, etc.
    * **Deepest First (DFS)**: Follows a single chain of connections as deep as possible before backtracking.
    * **Standard FIFO Queue**: First-in, first-out discovery order.
    * **Random Walk**: Picks random profiles from the active queue.
  * **Flexible Stop Rules**: Stop by **Max Depth**, **Max Profiles**, **Both** (whichever hits first), or toggle **♾️ Infinite Crawl**.
  * **⏭️ Smart Cached Pass-Over**: Instantly passes over already-scanned accounts in milliseconds using cached SQLite connections—making it effortless to expand an existing crawl from Depth 2 $\rightarrow$ Depth 3+ without re-querying Duolingo's API.
  * **⏯️ Persistent SQLite Checkpoints**: Stop or pause a crawl anytime (or restart the Docker container) and click **Resume Crawl** to pick up right where you left off.
  * **🎯 Live Telemetry**: Tracks profiles crawled, current depth, **Current Depth Queue** (`Depth X Queue`), total queue size, connected Tailscale worker nodes, and total database users/follow arrows in real time.

* **🧩 Modular Plugin System (`plugins.py`)**
  * Toggle optional features **ON** or **OFF** live from **`⚙️ Settings` $\rightarrow$ `🧩 Modular Plugins Manager`** (or via Docker environment variables).
  * Disabling a plugin immediately shuts down its background tasks, disables its `/api/*` endpoints, and hides its UI controls from the Web UI.

* **👤 Interactive User Profile Viewer (`profile_viewer.py`)**
  * Look up any Duolingo username to inspect their streak, total XP, account creation date, country, Super/Plus status, and full raw API payload.
  * Merges Duolingo's legacy `/2017-06-30/users` endpoint with the newer `/2023-05-23/users/{id}` endpoint so non-language courses like **Chess**, **Math**, and **Music** show up alongside language courses.
  * Clickable **Following** and **Followers** tables with **Back / Forward** browser-style history navigation.

* **🕸️ Gephi Graph Streaming & 1-Click Exports (`gephi.py` & `exporters.py`)**
  * **On-Demand Pull Stream**: Connect Gephi directly to `http://<SERVER-IP>:8000/api/gephi/stream` to pull the entire graph across your local network or Tailscale with zero firewall setup.
  * **Live or Batch Master Server Push**: Stream nodes and directed edges live as the crawler runs, or push the entire database snapshot on demand.
  * **⚡ Backfill Missing Streaks (`backfill.py`)**: Fetch full profile and streak data for outer-edge frontier nodes without expanding the graph further.
  * **1-Click Exports**: Download `.GEXF` (Gephi), `.GraphML` (Cytoscape / yEd), `.CSV` (edge list), or a standalone interactive `.HTML` network map right from your browser.

* **💬 Discord Rich Embeds, Periodic Progress Updates & 2-Way Bot Commands (`discord_integration.py` & `discord_commands.py`)**
  * Streams color-coded **Discord Rich Embeds** for crawl starts, pauses, depth layer completions, batched profile inspections, and errors across 5 verbosity levels (`off`, `errors`, `milestones`, `normal`, `verbose`).
  * **⏱️ Periodic Progress Updates**: Posts automatic progress bar embeds with crawl speed (`profiles/min`), current depth queue, and database totals every $X$ seconds or every $Y$ profiles.
  * **🤖 Two-Way Discord Control**: Start, pause, resume, adjust worker threads, expand max depth, change log levels, and look up Duolingo profiles directly from a Discord channel (`!duo help`) with zero router port-forwarding required.

---

## 🗂️ Modular Project Architecture

Every subsystem and optional plugin lives in its own dedicated module:

| File | Role / Subsystem |
| :--- | :--- |
| `duolingo_crawler.py` | **Core Controller & Entry Point** — Orchestrates the sliding-window multi-threaded crawler loop and wires all modules together. |
| `web_server.py` | **HTTP Web Server & REST Router** — Serves `index.html` and routes `/api/*` requests while enforcing active plugin permissions. |
| `plugins.py` | **Modular Plugin Registry** — Manages live ON/OFF toggling and `DUO_PLUGIN_*` environment variable overrides for optional plugins. |
| `settings.py` | **Persistent Settings Manager** — Loads, saves, and automatically migrates `duolingo_crawler_settings.json` (Schema v12). |
| `database.py` | **SQLite WAL Database Manager** — Thread-safe SQLite manager with 256MB RAM cache, non-blocking background cache warmup, and $O(1)$ row counters. |
| `crawl_queue.py` | **$O(1)$ Depth-Bucketed Crawl Queue** — Hash-bucketed queue for instant $O(1)$ enqueueing, depth promotion, BFS/DFS/FIFO/Random popping, and depth counters. |
| `duolingo_client.py` | **Duolingo API & Simulation Client** — Pooled keep-alive HTTP client with concurrent V1 + V2 (Chess/Math/Music) profile and friend-list fetching. |
| `cluster.py` | **🌐 Plugin: Tailscale Distributed Cluster** — Coordinator lease/submit APIs and Worker Node loop for multi-computer crawling over Tailscale. |
| `gephi.py` | **🕸️ Plugin: Gephi Graph Streamer** — Live and on-demand Gephi Master Server push + `/api/gephi/stream` pull stream builder. |
| `discord_integration.py` | **💬 Plugin: Discord Webhook & Poller** — Rate-limited outgoing Rich Embed queue, activity log batcher, periodic timer, and channel poller. |
| `discord_commands.py` | **💬 Plugin: Discord Command Router** — Parses and executes interactive `!duo` commands and builds visual progress bar embeds. |
| `profile_viewer.py` | **👤 Plugin: User Profile Viewer** — Interactive profile lookup, course normalizer, and friend-card formatter for the Profile Viewer tab. |
| `exporters.py` | **📦 Plugin: Graph & CSV Exporters** — Generates `.GEXF`, `.GraphML`, `.CSV`, and standalone `.HTML` network visualizations via NetworkX. |
| `backfill.py` | **Frontier Streak Backfill Manager** — Background job that backfills full profile and streak data for outer-edge frontier nodes. |
| `index.html` | **Single-Page Web UI Frontend** — Responsive dark-mode Tailwind CSS interface with live telemetry, activity terminal, profile explorer, and plugin manager. |

---

## 🧩 Turning Plugins On or Off

You can enable or disable any of the 5 modular plugins at any time:

1. **In the Web UI**: Open **`⚙️ Settings` $\rightarrow$ `🧩 Modular Plugins Manager`** and check or uncheck any plugin. The UI and backend APIs update immediately without restarting the container.
2. **Via Docker Environment Variables** *(Optional)*: Pass any of these environment variables in `docker-compose.yml` (`1` = enabled, `0` = disabled):
   ```yaml
   environment:
     - DUO_PLUGIN_CLUSTER=1   # Tailscale Multi-Computer Cluster (cluster.py)
     - DUO_PLUGIN_GEPHI=1     # Gephi Graph Streaming & Sync (gephi.py)
     - DUO_PLUGIN_DISCORD=1   # Discord Webhook & 2-Way Bot (discord_integration.py)
     - DUO_PLUGIN_VIEWER=1    # User Profile Viewer Tab (profile_viewer.py)
     - DUO_PLUGIN_EXPORTS=1   # .GEXF, .GraphML, .CSV & .HTML Exports (exporters.py)
   ```

---

## 🌐 Running on 2+ Computers Simultaneously Over Tailscale

You can run the Docker container on **2 (or more) computers at the same time** over Tailscale so they work together on the exact same crawl queue and save everything into **one unified SQLite database** on your primary home server:

1. **Computer 1 (Primary Home Server, e.g., Tailscale IP `100.118.216.8`)**:
   * Run the Docker container normally on port `8000`.
   * Leave its role set to **`👑 Role: Primary Server (Master DB)`**.
   * Start or resume your crawl on Computer 1 as usual.
2. **Computer 2 (Second PC / Laptop on the Same Tailscale Network)**:
   * Run the exact same Docker container on Computer 2 (`docker compose up -d`).
   * Open Computer 2's Web UI (`http://localhost:8000`) and switch the dropdown at the top of the **🕷️ Scraper** card (or in **⚙️ Settings $\rightarrow$ Section 2**) to **`🔗 Role: Tailscale Worker Node`**.
   * Enter Computer 1's Tailscale URL:
     ```text
     http://100.118.216.8:8000
     ```
   * Click **`🔌 Test`** to verify the Tailscale link, then click **`▶ Start Worker Node`**.
3. **How They Coordinate Automatically**:
   * Computer 2 automatically inherits your JWT token from Computer 1, leases batches of unvisited profiles from Computer 1's active depth queue, crawls Duolingo concurrently using its own threads, and sends the results back over Tailscale to Computer 1's SQLite database.
   * On Computer 1's **🕷️ Scraper** tab (and in Discord `!duo status`), a live **🌐 Connected Tailscale Worker Nodes** box will appear showing each computer's name, Tailscale IP, active in-flight leases, and total profiles crawled.
   * If Computer 2 is closed or disconnected mid-crawl, Computer 1 automatically reclaims any unfinished leased profiles after 90 seconds so zero profiles are ever lost.

---

## 🚀 Quick Start (Docker Compose)

### Option 1: Run the Pre-Built Image from GitHub Container Registry (`ghcr.io`)

This repository includes a GitHub Actions workflow (`.github/workflows/docker-publish.yml`) that automatically builds `linux/amd64` and `linux/arm64` Docker images on every push to `main`.

Create a `docker-compose.yml` file anywhere on your server:

```yaml
services:
  duo-crawler:
    image: ghcr.io/<your-github-username>/<your-repo-name>:latest
    container_name: duo-crawler
    restart: unless-stopped
    ports:
      - "8000:8000"
    volumes:
      - ./data:/data
    environment:
      - DUO_DATA_DIR=/data
      - DUO_HOST=0.0.0.0
      - DUO_PORT=8000
```

Then run:
```bash
docker compose pull
docker compose up -d
```

Open your browser and visit `http://localhost:8000` (or `http://<YOUR-TAILSCALE-IP>:8000`). All persistent data—including your SQLite database (`duolingo_network.db`), resumable crawl checkpoints, and configuration (`duolingo_crawler_settings.json`)—is stored inside `./data/`.

### Option 2: Build & Run from Source

1. Clone this repository:
   ```bash
   git clone https://github.com/<YOUR-GITHUB-USERNAME>/<YOUR-REPO-NAME>.git
   cd <YOUR-REPO-NAME>
   ```
2. Build and start the container:
   ```bash
   docker build -t duo-crawler .
   docker run -d -p 8000:8000 -v $(pwd)/data:/data --name duo-crawler duo-crawler
   ```

---

## 🔑 How to Get Your Duolingo JWT Token

Duolingo requires a logged-in session token to view follower and following lists (public profile lookups and **Demo Simulation Mode** work without a token).

1. Log in to [duolingo.com](https://www.duolingo.com) in your web browser on your PC.
2. Press **`F12`** (or right-click $\rightarrow$ **Inspect**) to open Developer Tools.
3. Go to the **Application** tab (Chrome/Edge) or **Storage** tab (Firefox) $\rightarrow$ expand **Cookies** $\rightarrow$ click `https://www.duolingo.com`.
4. Find the cookie named **`jwt_token`**, copy its value, and paste it into **`⚙️ Settings` $\rightarrow$ Duolingo JWT Bearer Token** in the Web UI.

---

## 🕸️ Viewing the Graph in Gephi

Requires the free **Graph Streaming** plugin in Gephi (**Tools $\rightarrow$ Plugins $\rightarrow$ Available Plugins $\rightarrow$ Graph Streaming**).

Whenever you want to inspect your network on your desktop PC, choose any of these 3 methods:

### Method A: Connect Gephi to the Server's Pull Stream (Works Over LAN or Tailscale!)
1. Open Gephi on your PC and create a **New Project**.
2. In the lower-left **Streaming** tab, expand **Client** and double-click **Client** (or click **`+`**):
   * **Source URL:** `http://<TAILSCALE-OR-LAN-IP>:8000/api/gephi/stream`
   * **Stream Type:** `JSON`
3. Click **OK** — Gephi will immediately pull every user node, streak, total XP, learning language, and directed follow arrow.

### Method B: 1-Click `.GEXF` File Download
1. Click **`🌐 .GEXF`** on the **`🕷️ Scraper`** tab in your browser.
2. Open the downloaded `duolingo_network.gexf` file in Gephi via **File $\rightarrow$ Open**.

### Method C: Push Live or On-Demand to Gephi's Master Server
1. In Gephi on your PC, go to **Streaming $\rightarrow$ Master Server**, right-click **Master Server**, and click **Start**.
2. In the crawler Web UI (**`⚙️ Settings`**), click **`📍 Use My PC's IP`** to auto-detect your PC's Tailscale/LAN IP address.
3. Click **`🔌 Test Connection to PC`**, then click **`📤 Push Entire DB to Gephi Now`** (or check **🔴 Live Push to PC's Gephi While Crawling**).

---

## 💬 Discord Webhook & Interactive Bot Commands

| Command | Description |
| :--- | :--- |
| `!duo help` | Lists all available interactive Discord commands |
| `!duo status` | Posts a rich embed with live crawler stats, depth queue, Tailscale nodes & DB totals |
| `!duo start [username]` | Starts a new crawl (optionally setting a new starting username) |
| `!duo resume` | Resumes the saved crawl queue from the SQLite checkpoint |
| `!duo stop` | Stops the active crawl and saves the current checkpoint |
| `!duo depth <N\|off>` | Updates Max Depth limit on the fly (e.g., `!duo depth 3` then `!duo resume`) |
| `!duo profiles <N\|off>` | Updates Max Profiles limit on the fly |
| `!duo threads <1-16>` | Sets the number of parallel crawler worker threads |
| `!duo infinite <on\|off>` | Toggles Infinite Crawl mode |
| `!duo skip <on\|off>` | Toggles passing over already-scanned accounts |
| `!duo mode <both\|followers\|following>` | Changes the crawl direction |
| `!duo order <bfs\|dfs\|fifo\|random>` | Changes the queue traversal order mode |
| `!duo periodic <on\|off\|sec> [profiles]` | Configures periodic progress update embeds (e.g., `!duo periodic 60 20`) |
| `!duo loglevel <off\|errors\|milestones\|normal\|verbose>` | Changes the live Discord log verbosity level |
| `!duo user <username>` | Looks up any Duolingo user's profile, streak, XP & courses (including Chess) |
| `!duo gephi` | Pushes the entire SQLite database snapshot to Gephi on your PC |
| `!duo backfill` | Backfills missing streaks for unvisited outer-edge frontier profiles |

---

## ⚠️ Disclaimer

This is an unofficial, fan-made educational and data-visualization tool and is **not** affiliated with, endorsed by, or supported by Duolingo. Please use a reasonable request delay (`request_delay_sec`) and respect Duolingo's servers and terms of service.