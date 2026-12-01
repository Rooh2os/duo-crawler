# 🦉 Duolingo Network Crawler & Profile Explorer

> ### 🤖 AI / Vibe-Coded Disclosure
> **This entire project was 100% vibe coded with Google Gemini.**  
> Every line of Python, SQLite batching logic, Tailwind CSS frontend HTML/JS, Gephi Graph Streaming integration, Discord Bot/Webhook controller, and Docker/GitHub Actions configuration was built iteratively through conversational prompts ("vibe coding"). Feel free to fork, inspect, and experiment with it!

---

A self-hosted, Dockerized **Duolingo follower/following network crawler**, **interactive profile explorer**, **Gephi graph streamer**, and **two-way Discord bot/webhook controller** with a built-in Web UI.

Whether you want to map out how your Duolingo friends are connected, visualize massive language-learning clusters in **Gephi**, inspect user profiles (including **Chess**, **Math**, and **Music** courses), or control a 24/7 home-server crawl from **Discord**, this tool handles it out of the box.

---

## ✨ Features

* **🕷️ Fast, Multi-Threaded & Resumable Graph Scraper ($O(1)$ Bucketed Queue)**
  * **⚡ Parallel Multi-Threaded Crawling (1–16 Workers)**: Inspects multiple Duolingo profiles concurrently with persistent HTTP keep-alive connection pooling, parallel V2 + friends API fetching, and bulk `executemany` SQLite writes.
  * **4 Traversal Modes**:
    * **Lowest Depth First (BFS)**: Strictly finishes all profiles at Depth 1 before moving to Depth 2, Depth 2 before Depth 3, etc.
    * **Deepest First (DFS)**: Follows a single chain of connections as deep as possible before backtracking.
    * **Standard FIFO Queue**: First-in, first-out discovery order.
    * **Random Walk**: Picks random profiles from the active queue.
  * **Flexible Stop Rules**: Stop by **Max Depth**, **Max Profiles**, **Both** (whichever hits first), or toggle **♾️ Infinite Crawl**.
  * **⏭️ Smart Cached Pass-Over**: Instantly passes over already-scanned accounts in milliseconds using cached SQLite connections—making it effortless to expand an existing crawl from Depth 2 $\rightarrow$ Depth 3+ without re-querying Duolingo's API.
  * **⏯️ Persistent SQLite Checkpoints**: Stop or pause a crawl anytime (or restart the Docker container) and click **Resume Crawl** to pick up right where you left off.
  * **🎯 Live Telemetry**: Tracks profiles crawled, current depth, **Current Depth Queue** (`Depth X Queue`), total queue size, and total database users/follow arrows in real time.

* **👤 Interactive User Profile Viewer**
  * Look up any Duolingo username to inspect their streak, total XP, account creation date, country, Super/Plus status, and full raw API payload.
  * Merges Duolingo's legacy `/2017-06-30/users` endpoint with the newer `/2023-05-23/users/{id}` endpoint so non-language courses like **Chess**, **Math**, and **Music** show up alongside language courses.
  * Clickable **Following** and **Followers** tables with **Back / Forward** browser-style history navigation.

* **🕸️ Gephi Graph Streaming & 1-Click Exports**
  * **On-Demand Pull Stream**: Connect Gephi directly to `http://<SERVER-IP>:8000/api/gephi/stream` to pull the entire graph across your local network with zero firewall setup.
  * **Live or Batch Master Server Push**: Stream nodes and directed edges live as the crawler runs, or push the entire database snapshot on demand.
  * **⚡ Backfill Missing Streaks**: Fetch full profile and streak data for outer-edge frontier nodes without expanding the graph further.
  * **1-Click Exports**: Download `.GEXF` (Gephi), `.GraphML` (Cytoscape / yEd), `.CSV` (edge list), or a standalone interactive `.HTML` network map right from your browser.

* **💬 Discord Rich Embeds, Periodic Progress Updates & 2-Way Bot Commands**
  * Streams color-coded **Discord Rich Embeds** for crawl starts, pauses, depth layer completions, batched profile inspections, and errors across 5 verbosity levels (`off`, `errors`, `milestones`, `normal`, `verbose`).
  * **⏱️ Periodic Progress Updates**: Posts automatic progress bar embeds with crawl speed (`profiles/min`), current depth queue, and database totals every $X$ seconds or every $Y$ profiles.
  * **🤖 Two-Way Discord Control**: Start, pause, resume, adjust worker threads, expand max depth, change log levels, and look up Duolingo profiles directly from a Discord channel (`!duo help`) with zero router port-forwarding required.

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

Open your browser and visit `http://localhost:8000` (or `http://<YOUR-SERVER-LAN-IP>:8000` if running on a home server). All persistent data—including your SQLite database (`duolingo_network.db`), resumable crawl checkpoints, and configuration (`duolingo_crawler_settings.json`)—is stored inside `./data/`.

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

*(Want to test the app offline first? Check **Use Demo Simulation Mode** in the **⚙️ Settings** tab to crawl realistic synthetic profiles with zero authentication!)*

---

## 🕸️ Viewing the Graph in Gephi

Requires the free **Graph Streaming** plugin in Gephi (**Tools $\rightarrow$ Plugins $\rightarrow$ Available Plugins $\rightarrow$ Graph Streaming**).

You don't need Gephi open while crawling. Whenever you want to inspect your network on your desktop PC, choose any of these 3 methods:

### Method A: Connect Gephi to the Server's Pull Stream (Easiest for Home Servers)
1. Open Gephi on your PC and create a **New Project**.
2. In the lower-left **Streaming** tab, expand **Client** and double-click **Client** (or click **`+`**):
   * **Source URL:** `http://<SERVER-IP>:8000/api/gephi/stream`
   * **Stream Type:** `JSON`
3. Click **OK** — Gephi will immediately pull every user node, streak, total XP, learning language, and directed follow arrow.

### Method B: 1-Click `.GEXF` File Download
1. Click **`🌐 Download .GEXF`** on the **`🕷️ Scraper`** tab in your browser.
2. Open the downloaded `duolingo_network.gexf` file in Gephi via **File $\rightarrow$ Open**.

### Method C: Push Live or On-Demand to Gephi's Master Server
1. In Gephi on your PC, go to **Streaming $\rightarrow$ Master Server**, right-click **Master Server**, and click **Start**.
2. In the crawler Web UI (**`⚙️ Settings`**), click **`📍 Use My PC's IP`** to auto-detect your PC's LAN IP address.
3. Click **`🔌 Test Connection to PC`**, then click **`📤 Push Entire DB to Gephi Now`** (or check **🔴 Live Push to PC's Gephi While Crawling**).

> **💡 Recommended Gephi Layout:** Run **ForceAtlas 2** with **LinLog mode** and **Prevent Overlap** checked (Scaling `15–25`, Gravity `1.0`), then finish with **Noverlap** and **Label Adjust**.

---

## 💬 Discord Webhook & Interactive Bot Commands

### 1. Outgoing Rich Embeds & Periodic Progress Updates
1. In Discord, open **Channel Settings $\rightarrow$ Integrations $\rightarrow$ Webhooks $\rightarrow$ New Webhook** and copy the Webhook URL.
2. Paste it into **`⚙️ Settings` $\rightarrow$ Section 4** in the Web UI and check **💬 Enable Outgoing Discord Webhook Rich Embeds**.
3. Choose your **Log Verbosity Level** (`off`, `errors`, `milestones`, `normal`, or `verbose`) and configure **⏱️ Periodic Crawl Progress Embeds** (e.g., every `120` seconds or every `25` profiles).

### 2. Two-Way Interactive Bot Commands (`!duo`)
To control the crawler directly from a Discord channel (works behind home NAT without port forwarding):
1. Create a bot in the [Discord Developer Portal](https://discord.com/developers/applications), enable **Message Content Intent** under the **Bot** tab, and invite it to your server with `View Channels`, `Send Messages`, and `Read Message History`.
2. Paste your **Bot Token** and **Channel ID** into Section 4B of the **`⚙️ Settings`** tab and check **🤖 Listen for Interactive Commands in Discord Channel**.

| Command | Description |
| :--- | :--- |
| `!duo help` | Lists all available interactive Discord commands |
| `!duo status` | Posts a rich embed with live crawler stats, current depth queue & DB totals |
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

## 📁 Project Architecture

```text
duo-crawler/
├── .github/
│   └── workflows/
│       └── docker-publish.yml  # GitHub Actions workflow for multi-arch GHCR Docker builds
├── .gitignore                  # Protects tokens, local settings JSON & SQLite DBs from Git
├── Dockerfile                  # Python 3.12 container definition
├── docker-compose.yml          # Docker Compose service & persistent ./data volume
├── index.html                  # Single-Page Web UI Frontend (Tailwind CSS & Vanilla JS)
├── duolingo_crawler.py         # HTTP server, REST API endpoints & multi-threaded O(1) CrawlQueue
├── duolingo_client.py          # Duolingo V1 + V2 API client & offline simulation engine
├── discord_integration.py      # Discord rich embed streamer, periodic timer & 2-way bot poller
├── database.py                 # Indexed WAL SQLite manager, RAM user cache & crawl checkpoints
├── gephi.py                    # Gephi live & on-demand graph streaming client
└── settings.py                 # Persistent settings manager with automatic schema migration
```

---

## ⚠️ Disclaimer

This is an unofficial, fan-made educational and data-visualization tool and is **not** affiliated with, endorsed by, or supported by Duolingo. Please use a reasonable request delay (`request_delay_sec`) and respect Duolingo's servers and terms of service.