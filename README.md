

# 🔄 IG Username Swapper Bot

> **High-performance, async Telegram bot for automated Instagram username swapping via cookie session management.**

<div align="center">

![Python](https://img.shields.io/badge/Python-3.10+-blue?logo=python&logoColor=white)
![AsyncIO](https://img.shields.io/badge/Async-IO-green?logo=python&logoColor=white)
![Telegram](https://img.shields.io/badge/Telegram-Bot-API-blue?logo=telegram&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Ready-blue?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-yellow.svg)

</div>

## 📖 Overview

This tool automates the complex process of swapping Instagram usernames by leveraging concurrent HTTP requests, proxy rotation, and session cookie manipulation. It operates entirely through a Telegram interface, allowing users to manage multiple sessions and execute high-speed "grab" attempts.

### ⚡ Key Features
*   **Async Architecture:** Built with `asyncio` and `aiohttp` for non-blocking, high-concurrency performance.
*   **Smart Proxy Rotation:** Automatically rotates proxies per request to bypass rate limits.
*   **Multi-Session Support:** Accepts multiple main account cookies to unlock parallel grabbing paths.
*   **Real-Time Feedback:** Live status updates via Telegram during the swap process.
*   **Docker Ready:** One-command deployment with Docker Compose.

---

## 🏗️ Workflow Architecture

The bot follows a precise sequence to maximize the probability of securing a target username.


graph TD
    A[User Input via Telegram] -->|Paste Cookies| B(Session Manager)
    B --> C{Validate Sessions}
    C -->|Invalid| D[Error: Bad Cookie Format]
    C -->|Valid| E[Pre-Warm Connections]
    
    E --> F[Release Target Username]
    F -->|Move to Backup| G[Target Username Freed]
    
    G --> H[Concurrent Grab Burst]
    H -->|Proxy Rotation| I[Hammer /edit_profile]
    I --> J{Success?}
    
    J -->|Yes| K[Verify via GET /current_user]
    J -->|No| L[Retry / Fail]
    
    K --> M[Swap Successful ✅]
    L --> N[Swap Failed ❌]



## 🛠️ Tech Stack

<div align="center">

| Category | Technology |
| :--- | :--- |
| **Core Language** | ![Python](https://img.shields.io/badge/-Python-3776AB?logo=python&logoColor=white) |
| **Async Framework** | ![AsyncIO](https://img.shields.io/badge/-AsyncIO-3776AB?logo=python&logoColor=white) |
| **HTTP Client** | ![Aiohttp](https://img.shields.io/badge/-Aiohttp-2C5BB4?logo=aiohttp&logoColor=white) |
| **Bot Interface** | ![Telegram](https://img.shields.io/badge/-Telegram_Bot_API-2CA5E0?logo=telegram&logoColor=white) |
| **Containerization** | ![Docker](https://img.shields.io/badge/-Docker-2496ED?logo=docker&logoColor=white) |
| **State Management** | ![Redis](https://img.shields.io/badge/-Redis_DC0F1E?logo=redis&logoColor=white) *(Optional)* |

</div>

---

## 🚀 Quick Start

### Prerequisites
*   Python 3.10+
*   Docker & Docker Compose (optional)

### Option 1: Local Installation


# 1. Clone the repository
git clone <your-repo-url>
cd ig-swapper

# 2. Configure environment
cp .env.example .env
# Edit .env if you need to change BOT_TOKEN or STATE_DIR

# 3. Install dependencies
pip install -r requirements.txt

# 4. Run the bot
python main.py


### Option 2: Docker Deployment


# Start services in detached mode
docker compose up -d

# View logs
docker compose logs -f


---

## 🍪 Getting Session Cookies

To operate the bot, you need valid session cookies from Instagram.

1.  Log in to [instagram.com](https://www.instagram.com) in your browser.
2.  Open Developer Tools (**F12**).
3.  Go to **Application** → **Cookies** → `https://www.instagram.com`.
4.  Locate and copy the values for:
    *   `sessionid`
    *   `csrftoken`
    *   `ds_user_id`
    *   `mid`
5.  Format them as a single string:
    ```text
    sessionid=XXX; csrftoken=YYY; ds_user_id=123; mid=ZZZ
    ```
6.  Paste this string into the Telegram bot when prompted.

> **Note:** You can paste multiple main sessions (comma or newline separated) to enable the multi-grabber path. All main sessions must belong to the same Instagram account.

---

## 🎮 Usage Guide

1.  Start the bot on Telegram (`/start`).
2.  Tap **Main Session** → Paste your cookie string(s).
3.  Tap **Target Session** → Paste the cookie of the account currently holding the desired username.
4.  Tap **Run** → Enter the number of threads (e.g., `200`).
5.  Watch the live status updates until you see:
    *   ✅ **Username Swapped Success**
    *   ❌ **Swap Failed**

---

## 📊 Swap Probability & Performance

Success is a race against Instagram's rate limiting. While no method guarantees 100% success, optimized configurations yield the following realistic outcomes:

| Configuration | Estimated Success Rate |
| :--- | :--- |
| **Direct Connection** (Fresh accounts, uncontested name) | 65–80% |
| **Free Proxies** (Auto-fetched) | 25–40% |
| **Paid Residential/Mobile Proxies** | 70–90% |

### Optimization Strategies
*   **Pre-warming:** Establishes connections before the release.
*   **Parallel Release:** Attempts to free the username from multiple angles.
*   **Immediate Grab Bursts:** High-frequency requests immediately after release.
*   **Per-Request Proxy Rotation:** Prevents IP-based throttling.

---

## 📈 Scaling

For high-volume operations or multiple replicas:

1.  Set `REDIS_URL` in your `.env` file to enable distributed state management.
2.  Mount a shared volume at `/tmp/bot_state` to persist filesystem data across restarts.


# docker-compose.yml example snippet
volumes:
  - ./bot_state:/tmp/bot_state
environment:
  - REDIS_URL=redis://redis:6379


---

## ⚖️ Legal Disclaimer

> **Important:** This bot automates actions against Instagram's platform.
>
> *   You are solely responsible for complying with **Instagram's Terms of Use** and any applicable local laws.
> *   Use this tool **only on accounts you own**.
> *   The developers assume no liability for account bans, suspensions, or legal consequences resulting from the use of this software.

