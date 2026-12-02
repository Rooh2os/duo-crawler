# 🦉 Duolingo Network Crawler & Profile Explorer

> ### 🤖 AI / Vibe-Coded Disclosure
>
> **This entire project was 100% vibe coded with Google Gemini.**
>
> Every line of Python, SQLite batching logic, Tailwind CSS frontend HTML/JS, Gephi Graph Streaming integration, Discord Bot/Webhook controller, Tailscale Multi-Computer Cluster mode, modular plugin system, and Docker/GitHub Actions configuration was built iteratively through conversational prompts ("vibe coding"). Feel free to fork, inspect, and experiment with it!

A self-hosted, Dockerized **Duolingo follower/following network crawler**, **interactive profile explorer**, **Gephi graph streamer**, **two-way Discord `/` Slash Command bot/webhook controller**, and **Tailscale multi-computer distributed crawler** with a built-in Web UI and toggleable **Modular Plugin Architecture**.

Whether you want to map out how your Duolingo friends are connected, visualize massive language-learning clusters in **Gephi**, inspect user profiles (including **Chess**, **Math**, and **Music** courses), or combine 2+ computers over **Tailscale** into a distributed crawler cluster, this tool handles it out of the box.

---

## ✨ Features

* **🕷️ Ultra-Fast, Multi-Threaded & Resumable Graph Scraper ($O(1)$ Bucketed Queue)**

  * **⚡ Up to 64 Parallel Threads per Computer & 1-RTT Speculative API Fetching**: Inspects up to 64 Duolingo profiles concurrently per machine using a persistent pre-warmed thread pool and keep-alive connection pooling. Because discovered friend cards already contain numeric `userId`s, the crawler caches `username -> user_id` in RAM and fires **all 4 Duolingo endpoints (V1 profile, V2 Chess/Math/Music courses, Followers, and Following) simultaneously in a single network round-trip (1 RTT)**—cutting per-profile latency in half!

  * **🗄️ Instant Web UI Startup & Single-Transaction Bulk SQLite Writes**: Opens port `8000` immediately, streams lightweight index flags from SQLite in `25,000`-row chunks in the background, and commits multi-profile batches (from local worker threads or Tailscale cluster nodes) in **one single SQLite WAL transaction** (`save_multi_crawl_steps_batch`).

  * **🌐 Pipelined Tailscale Multi-Computer Cluster Mode (`cluster.py`)**: Run the container on 2 (or more) computers over Tailscale at the same time! Computer 1 acts as the **Primary Coordinator Server**, while Computer 2 connects as a **Tailscale Worker Node** using a **double-buffered sliding-window pipeline** (prefetching lease batches up to 128 profiles ahead while asynchronously submitting `gzip`-compressed results in the background so worker threads never pause for Tailscale network round-trips). Starting or resuming a crawl on Computer 1 **automatically starts all connected Worker Nodes** and reports per-server `profiles/min` speeds.

  * **4 Traversal Modes (`crawl_queue.py`)**:

    * **Lowest Depth First (BFS)**: Strictly finishes all profiles at Depth 1 before moving to Depth 2, Depth 2 before Depth 3, etc.

    * **Deepest First (DFS)**: Follows a single chain of connections as deep as possible before backtracking.

    * **Standard FIFO Queue**: First-in, first-out discovery order.

    * **Random Walk**: Picks random profiles from the active queue.

  * **Flexible Stop Rules**: Stop by **Max Depth**, **Max Profiles**, **Both** (whichever hits first), or toggle **♾️ Infinite Crawl**.

  * **⏭️ Smart Cached Pass-Over**: Instantly passes over already-scanned accounts in milliseconds using cached SQLite connections—making it effortless to expand an existing crawl from Depth 2 $\rightarrow$ Depth 3+ without re-querying Duolingo's API.

  * **⏯️ Persistent SQLite Checkpoints**: Stop or pause a crawl anytime (or restart the Docker container) and click **Resume Crawl** to pick up right where you left off.

  * **🎯 Live Telemetry**: Tracks profiles crawled, current depth, **Current Depth Queue** (`Depth X Queue`), total queue size, connected Tailscale worker nodes with per-server `profiles/min`, and total database users/follow arrows in real time.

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

* **💬 Universal Discord Integration — Bot, Webhook, or Both (`discord_integration.py` & `discord_commands.py`)**

  * **Universal Delivery**: All Rich Embed updates (crawl starts, pauses, depth layer completions, periodic progress reports, batched profile inspections, and command replies) post universally to your **Discord Bot Channel**, your **Outgoing Webhook**, or **both** if both are configured.

  * **⏱️ Periodic Progress Updates**: Posts automatic progress bar embeds with crawl speed (`profiles/min` total and per Tailscale cluster server), current depth queue, and database totals every $X$ seconds or every $Y$ profiles.

  * **🤖 Native Discord `/` Slash Commands**: If you configure a Discord Bot, it registers native `/duo` slash commands (plus shortcuts like `/status`, `/start`, `/resume`, `/stop`, `/user`, `/depth`, `/threads`) in your Discord server with zero router port-forwarding required.

---

## 🗂️ Modular Project Architecture

Every subsystem and optional plugin lives in its own dedicated module:

| File | Role / Subsystem |
| :--- | :--- |
| `duolingo_crawler.py` | **Core Controller & Entry Point** — Orchestrates the sliding-window multi-threaded crawler loop and wires all modules together. |
| `web_server.py` | **HTTP Web Server & REST Router** — Serves `index.html`, decompresses `gzip` cluster batches, logs HTTP access events to `docker logs`, and routes `/api/*` requests. |
| `plugins.py` | **Modular Plugin Registry** — Manages live ON/OFF toggling and `DUO_PLUGIN_*` environment variable overrides for optional plugins. |
| `settings.py` | **Persistent Settings Manager** — Loads, saves, and automatically migrates `duolingo_crawler_settings.json` (Schema v13). |
| `database.py` | **SQLite WAL Database Manager** — Thread-safe SQLite manager with 256MB RAM cache, in-memory `user_id` cache, single-transaction multi-profile batch commits, and $O(1)$ row counters. |
| `crawl_queue.py` | **$O(1)$ Depth-Bucketed Crawl Queue** — Hash-bucketed queue for instant $O(1)$ enqueueing, depth promotion, BFS/DFS/FIFO/Random popping, and depth counters. |
| `duolingo_client.py` | **Duolingo API & Simulation Client** — Pooled keep-alive HTTP client with persistent `_io_pool` and 1-RTT speculative V1 + V2 + friends fetching. |
| `cluster.py` | **🌐 Plugin: Tailscale Distributed Cluster** — Coordinator lease/submit APIs, double-buffered sliding-window worker pipeline, async gzip submitter, and per-server `profiles/min` speed tracking. |
| `gephi.py` | **🕸️ Plugin: Gephi Graph Streamer** — Live and on-demand Gephi Master Server push + `/api/gephi/stream` pull stream builder. |
| `discord_integration.py` | **💬 Plugin: Universal Discord Bot & Webhook Manager** — Universal Webhook + Bot Channel Rich Embed dispatcher, native `/` Slash Command registrar, and Gateway WebSocket interaction listener. |
| `discord_commands.py` | **💬 Plugin: Discord Command Router** — Parses and executes `/duo` slash commands and builds visual progress bar embeds. |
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
     - DUO_PLUGIN_DISCORD=1   # Discord Bot / Webhook (discord_integration.py)
     - DUO_PLUGIN_VIEWER=1    # User Profile Viewer Tab (profile_viewer.py)
     - DUO_PLUGIN_EXPORTS=1   # .GEXF, .GraphML, .CSV & .HTML Exports (exporters.py)
   ```

---

## 🌐 Running on 2+ Computers Simultaneously Over Tailscale

You can run the Docker container on **2 (or more) computers at the same time** over Tailscale so they work together on the exact same crawl queue and save everything into **one unified SQLite database** on your primary home server:

1. **Computer 1 (Primary Home Server, e.g., Tailscale IP `100.118.216.8`)**:
   * Run the Docker container normally on port `8000`.
   * Leave its role set to **`👑 Role: Primary Server (Master DB)`**.
2. **Computer 2 (Second PC / Laptop on the Same Tailscale Network)**:
   * Run the exact same Docker container on Computer 2 (`docker compose up -d`).
   * Open Computer 2's Web UI (`http://localhost:8000`) and switch the dropdown at the top of the **🕷️ Scraper** card (or in **⚙️ Settings $\rightarrow$ Section 2**) to **`🔗 Role: Tailscale Worker Node`**.
   * Enter Computer 1's Tailscale URL:
     ```text
     http://100.118.216.8:8000
     ```
   * Computer 2 will immediately link to Computer 1 in **`🔗 Standby (Auto-Starts with Master)`** mode!
3. **Start or Stop Everything from Computer 1 (or Discord)**:
   * Whenever you click **`▶ Start New Crawl`** or **`⏯ Resume Crawl`** on Computer 1 (or run `/duo start` or `/duo resume` in Discord), **Computer 1 automatically wakes and starts all connected Worker Nodes**!
   * Computer 2 automatically inherits your JWT token from Computer 1, prefetches batches of unvisited profiles (with pre-resolved `user_id`s for 1-RTT crawling), crawls Duolingo continuously using its own sliding-window threads (up to 64 threads), and streams `gzip`-compressed results back to Computer 1's SQLite database in the background.
   * When you click **`⏹ Stop`** on Computer 1 (or when the crawl finishes), all connected Worker Nodes automatically pause and return to Standby mode.
   * On Computer 1's **🕷️ Scraper** tab (and in Discord `/duo status` and periodic progress embeds), a live **🌐 Cluster Server Speeds (Profiles/Min)** section displays each computer's name, Tailscale IP, active in-flight leases, `profiles/min` rate, and total profiles crawled.
4. **Switching Which Computer is the Master (1-Click Settings Export / Import)**:
   * In **`⚙️ Settings` $\rightarrow$ Section 4**, click **`📤 Export Settings (.JSON)`** on your current Master computer to download your complete configuration.
   * On the other computer, open **`⚙️ Settings` $\rightarrow$ Section 4**, set **`Role after import`** to **`👑 Force Primary Server (Make this computer Master)`**, and click **`📥 Import Settings (.JSON)`**.

---

## 🚀 Quick Start (Docker Compose)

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

Open your browser and visit `http://localhost:8000` (or `http://<YOUR-TAILSCALE-IP>:8000`).

---

## 🔑 How to Get Your Duolingo JWT Token

Duolingo requires a logged-in session token to view follower and following lists (public profile lookups and **Demo Simulation Mode** work without a token).

1. Log in to [duolingo.com](https://www.duolingo.com) in your web browser on your PC.
2. Press **`F12`** (or right-click $\rightarrow$ **Inspect**) to open Developer Tools.
3. Go to the **Application** tab (Chrome/Edge) or **Storage** tab (Firefox) $\rightarrow$ expand **Cookies** $\rightarrow$ click `https://www.duolingo.com`.
4. Find the cookie named **`jwt_token`**, copy its value, and paste it into **`⚙️ Settings`** $\rightarrow$ **Duolingo JWT Bearer Token** in the Web UI.

---

## 🤖 How to Set Up Discord (Universal Bot & Webhook Support)

> **💡 Universal Delivery — Use a Bot, a Webhook, or Both!**
>
> * Every Discord notification (start/stop milestones, depth completions, periodic progress bars, batched activity logs, and command replies) uses a **universal dispatcher**:
>   * If you configure **only a Discord Bot**, all updates and `/duo` slash commands post through your Bot Channel.
>   * If you configure **only a Webhook URL**, all updates post through your Webhook.
>   * If you configure **both a Webhook URL and a Discord Bot**, all updates automatically post to **both**!

### Option 1: Discord Bot (Two-Way `/duo` Slash Commands + Automatic Status Updates)

1. **Create the Application in Discord**:
   * Open the [Discord Developer Portal](https://discord.com/developers/applications) and click **New Application**.
2. **Invite the Bot to Your Server via Discord's `Installation` Tab**:
   * In the left sidebar of the Discord Developer Portal, click **Installation**.
   * Under **Installation Contexts**, check **`Guild Install`** (Discord Server install) and uncheck **`User Install`**.
   * Under **Default Install Settings** $\rightarrow$ **Guild Install**, add the **`applications.commands`** and **`bot`** scopes, and select **`View Channels`**, **`Send Messages`**, **`Embed Links`**, and **`Read Message History`** permissions.
   * Click **Save Changes**, then copy and open the **Install Link** shown on that page to add the bot to your Discord server.
3. **Copy Your Bot Token & Channel ID into the Crawler**:
   * In the Discord Developer Portal, go to the **Bot** tab, click **Reset Token**, and paste the token into **`⚙️ Settings`** $\rightarrow$ **Section 5B (`Discord Bot Token`)**.
   * In Discord, right-click your text channel, click **Copy Channel ID** (with Developer Mode enabled in Discord's Advanced settings), and paste it into **`⚙️ Settings`** $\rightarrow$ **Section 5B (`Discord Channel ID`)**.
   * Check **`🤖 Enable Native Discord /duo Slash Commands & Channel Listener`** (in Section 5B) and check **`💬 Send Automatic Discord Rich Embed Updates`** (in Section 5A).
   * Click **`⚡ Register / Slash Commands`**.

### Option 2: Outgoing Webhook (Can Be Used Alone or Alongside the Bot)

1. In your Discord server, click the **⚙️ Edit Channel** gear icon next to the text channel where you want crawler updates posted.
2. Click **Integrations** $\rightarrow$ **Webhooks** $\rightarrow$ **New Webhook**.
3. Give it a name (e.g., `Duolingo Crawler`), click **Copy Webhook URL**, and paste it into **`⚙️ Settings`** $\rightarrow$ **Section 5A (`Discord Webhook URL`)** in the crawler Web UI.
4. Check **`💬 Send Automatic Discord Rich Embed Updates`** and click **`📨 Send Test Message to Discord`**.

---

## 💬 Discord `/` Slash Commands Cheat Sheet

| Slash Command | Shortcut | Description |
| :--- | :--- | :--- |
| `/duo help` | — | Lists all available Discord `/` slash commands |
| `/duo status` | `/status` | Posts a rich embed with live crawler stats, depth queue, per-server Tailscale speeds & DB totals |
| `/duo start [username]` | `/start` | Starts a new crawl on the Master & Worker nodes (optionally setting a new starting username) |
| `/duo resume` | `/resume` | Resumes the saved crawl queue on the Master & Worker nodes from the SQLite checkpoint |
| `/duo stop` | `/stop` | Stops the active crawl across Master & Worker nodes and saves the current checkpoint |
| `/duo depth <value>` | `/depth` | Updates Max Depth limit on the fly (e.g., `/duo depth 3` then `/duo resume`) |
| `/duo profiles <value>` | — | Updates Max Profiles limit on the fly |
| `/duo threads <1-64>` | `/threads` | Sets the number of parallel crawler worker threads (up to 64 per computer) |
| `/duo infinite <on|off>` | — | Toggles Infinite Crawl mode |
| `/duo skip <on|off>` | — | Toggles passing over already-scanned accounts |
| `/duo mode <direction>` | — | Changes the crawl direction (`both`, `followers`, `following`) |
| `/duo order <mode>` | — | Changes the queue traversal order mode (`bfs`, `dfs`, `fifo`, `random`) |
| `/duo periodic <interval> [profiles]` | — | Configures periodic progress update embeds (e.g., `/duo periodic 60 20`) |
| `/duo loglevel <level>` | — | Changes the live Discord log verbosity level |
| `/duo user <username>` | `/user` | Looks up any Duolingo user's profile, streak, XP & courses (including Chess) |
| `/duo gephi` | — | Pushes the entire SQLite database snapshot to Gephi on your PC |
| `/duo backfill` | — | Backfills missing streaks for unvisited outer-edge frontier nodes |

---

## ⚠️ Disclaimer

This tool is an independent, open-source educational project and is not affiliated with, endorsed by, or connected to Duolingo, Inc.
