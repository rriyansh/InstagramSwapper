
from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import random
import re
import signal
import string
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

import aiohttp
from telegram import Update, ReplyKeyboardMarkup, KeyboardButton
from telegram.error import BadRequest, RetryAfter
from telegram.ext import (
    Application, CommandHandler, ContextTypes,
    MessageHandler, filters,
)


BOT_TOKEN = os.getenv("BOT_TOKEN", "YOUR_BOT_TOKEN")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
STATE_DIR = Path(os.getenv("STATE_DIR", "/tmp/bot_state"))
MAX_CONCURRENT_LOGINS = int(os.getenv("MAX_CONCURRENT_LOGINS", "20"))
MAX_CONCURRENT_SWAPS = int(os.getenv("MAX_CONCURRENT_SWAPS", "50"))
COOKIE_HEALTH_INTERVAL = int(os.getenv("COOKIE_HEALTH_INTERVAL", "300"))
PROXY_HEALTH_INTERVAL = int(os.getenv("PROXY_HEALTH_INTERVAL", "180"))
PROXY_RELOAD_INTERVAL = int(os.getenv("PROXY_RELOAD_INTERVAL", "600"))
HTTP_CONNECT_TIMEOUT = float(os.getenv("HTTP_CONNECT_TIMEOUT", "10"))
HTTP_READ_TIMEOUT = float(os.getenv("HTTP_READ_TIMEOUT", "30"))
HTTP_POOL_SIZE = int(os.getenv("HTTP_POOL_SIZE", "300"))
MAX_THREADS_PER_SWAP = int(os.getenv("MAX_THREADS_PER_SWAP", "200"))
USER_RATE_LIMIT = int(os.getenv("USER_RATE_LIMIT", "3"))
USER_RATE_WINDOW = float(os.getenv("USER_RATE_WINDOW", "10"))
REDIS_URL = os.getenv("REDIS_URL", "").strip()

# swap-engine tuning
PREWARM_CONNECTIONS = int(os.getenv("PREWARM_CONNECTIONS", "30"))
RELEASE_PARALLEL = int(os.getenv("RELEASE_PARALLEL", "2"))
RELEASE_ROUNDS = int(os.getenv("RELEASE_ROUNDS", "3"))
BURST_TIMEOUT = float(os.getenv("BURST_TIMEOUT", "3.0"))
RETRY_BURST_TIMEOUT = float(os.getenv("RETRY_BURST_TIMEOUT", "4.0"))
RETRY_DEADLINE = float(os.getenv("RETRY_DEADLINE", "8.0"))
RETRY_GAP = float(os.getenv("RETRY_GAP", "0.3"))
MAX_MAIN_SESSIONS = int(os.getenv("MAX_MAIN_SESSIONS", "5"))

PREFIX = "꩜ "
BUTTONS = {"main session", "target session", "run", "close"}
STATE_FILE = STATE_DIR / "state.json"

_redis_client = None  # type: ignore[var-annotated]


# ===================================================================== #
# 2. LOGGING
# ===================================================================== #

class _JsonFmt(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        p = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(record.created)),
            "lvl": record.levelname,
            "src": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            p["exc"] = self.formatException(record.exc_info)
        return json.dumps(p, ensure_ascii=False)


_h = logging.StreamHandler(sys.stdout)
_h.setFormatter(_JsonFmt())
_root = logging.getLogger()
_root.handlers.clear()
_root.addHandler(_h)
_root.setLevel(LOG_LEVEL)
for _n in ("httpx", "httpcore", "aiohttp", "telegram.ext.Application", "telegram.Bot"):
    logging.getLogger(_n).setLevel(logging.WARNING)

log = logging.getLogger("ig_swapper")


def mask(s: Optional[str], n: int = 6) -> str:
    if not s:
        return "<none>"
    return s[:n] + "..." if len(s) > n else s


# ===================================================================== #
# 3. EXCEPTIONS + USER MESSAGES
# ===================================================================== #

class BotError(Exception):
    def __init__(self, msg: str = "") -> None:
        super().__init__(msg)


class LoginError(BotError):
    def __init__(self, msg: str = "") -> None:
        super().__init__(msg)


class InvalidCredentials(LoginError):
    def __init__(self, msg: str = "") -> None:
        super().__init__(msg)


class RateLimited(LoginError):
    def __init__(self, msg: str = "") -> None:
        super().__init__(msg)


class TwoFARequired(LoginError):
    def __init__(self, msg: str = "") -> None:
        super().__init__(msg)


class CheckpointRequired(LoginError):
    def __init__(self, msg: str = "") -> None:
        super().__init__(msg)


class NoHealthyCookieError(BotError):
    def __init__(self, msg: str = "") -> None:
        super().__init__(msg)


class NoHealthyProxyError(BotError):
    def __init__(self, msg: str = "") -> None:
        super().__init__(msg)


def user_msg(exc: Exception) -> str:
    if isinstance(exc, InvalidCredentials):
        return "invalid session. please try again."
    if isinstance(exc, RateLimited):
        return "instagram is rate limiting us. wait a minute and retry."
    if isinstance(exc, TwoFARequired):
        return "2fa required. finish two-factor in the app first."
    if isinstance(exc, CheckpointRequired):
        return "checkpoint required. open the instagram app and verify."
    if isinstance(exc, NoHealthyCookieError):
        return "no healthy cookies available right now."
    if isinstance(exc, NoHealthyProxyError):
        return "no working proxies available right now."
    return "invalid session. please try again."


# ===================================================================== #
# 4. STATE MANAGER
# ===================================================================== #

class StateManager:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = asyncio.Lock()
        self._writable = True
        self._last_err = 0.0
        self._data: Dict[str, Any] = {}
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            self._writable = False
            log.warning("state dir unavailable, memory-only: %s", e)
        if path.exists() and self._writable:
            try:
                self._data = json.loads(path.read_text())
            except Exception as e:
                log.warning("state load failed: %s", e)

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self._data[key] = value

    async def flush(self) -> None:
        if not self._writable and _redis_client is None:
            return
        async with self._lock:
            payload = json.dumps(self._data, indent=2)
            if self._writable:
                try:
                    tmp = self.path.with_suffix(".tmp")
                    await asyncio.to_thread(tmp.write_text, payload)
                    os.replace(tmp, self.path)
                except OSError as e:
                    now = time.time()
                    if now - self._last_err > 60:
                        self._last_err = now
                        log.warning("state flush failed (memory-only): %s", e)
                        self._writable = False
            if _redis_client is not None:
                try:
                    await _redis_client.set("ig_swapper_state", payload)
                except Exception as e:
                    log.warning("redis flush failed: %s", e)


async def _init_redis() -> None:
    global _redis_client
    if not REDIS_URL:
        return
    try:
        import redis.asyncio as aioredis  # type: ignore
        client = aioredis.from_url(REDIS_URL, decode_responses=True)
        await client.ping()
        _redis_client = client
        log.info("redis connected")
    except Exception as e:
        log.warning("redis unavailable, local state only: %s", e)
        _redis_client = None


# ===================================================================== #
# 5. COOKIE POOL
# ===================================================================== #

class CookieEntry:
    __slots__ = ("value", "status", "last_check", "fail_count", "in_use")

    def __init__(self, value: str) -> None:
        self.value = value
        self.status = "unknown"
        self.last_check = 0.0
        self.fail_count = 0
        self.in_use = 0


class CookiePool:
    def __init__(self) -> None:
        self._cookies: List[CookieEntry] = []
        self._lock = asyncio.Lock()

    async def load(self) -> None:
        raw = os.getenv("COOKIES", "").strip()
        if raw:
            try:
                arr = json.loads(raw)
                if isinstance(arr, list):
                    for c in arr:
                        if isinstance(c, str) and c.strip():
                            self._cookies.append(CookieEntry(c.strip()))
                else:
                    raise json.JSONDecodeError("not a list", raw, 0)
            except json.JSONDecodeError:
                for line in raw.splitlines():
                    if line.strip():
                        self._cookies.append(CookieEntry(line.strip()))
        f = STATE_DIR / "cookies.txt"
        if f.exists():
            try:
                text = await asyncio.to_thread(f.read_text)
                for line in text.splitlines():
                    line = line.strip()
                    if line and not line.startswith("#"):
                        self._cookies.append(CookieEntry(line))
            except Exception as e:
                log.warning("cookies.txt read failed: %s", e)
        log.info("cookie pool loaded: %d entries", len(self._cookies))

    async def health_check(self, ig: "IGClient") -> None:
        for c in list(self._cookies):
            try:
                ok = await ig.ping(c.value)
                c.status = "alive" if ok else "dead"
                c.last_check = time.time()
                if ok:
                    c.fail_count = 0
            except Exception as e:
                log.debug("cookie health err: %s", e)

    def count(self) -> int:
        return len(self._cookies)

    def alive_count(self) -> int:
        return sum(1 for c in self._cookies if c.status == "alive")

    def snapshot(self) -> Dict[str, int]:
        return {
            "total": self.count(),
            "alive": self.alive_count(),
            "dead": sum(1 for c in self._cookies if c.status == "dead"),
        }


# ===================================================================== #
# 6. PROXY POOL
# ===================================================================== #

class ProxyPool:
    def __init__(self) -> None:
        self._proxies: List[str] = []
        self._blacklist: Dict[str, float] = {}
        self._fails: Dict[str, int] = {}
        self._lock = asyncio.Lock()

    async def load_from_env(self) -> None:
        raw = os.getenv("PROXIES", "").strip()
        loaded = 0
        for line in raw.splitlines():
            line = line.strip()
            if line and line not in self._proxies:
                self._proxies.append(line)
                loaded += 1
        if loaded:
            log.info("proxies loaded from env: %d", loaded)

    async def fetch_free(self) -> None:
        fetched: List[str] = []
        try:
            to = aiohttp.ClientTimeout(total=12)
            async with aiohttp.ClientSession(timeout=to) as s:
                async with s.get(
                    "https://proxylist.geonode.com/api/proxy-list?"
                    "filterLastChecked=10&page=1&limit=100"
                    "&sort_by=lastChecked&sort_type=desc"
                ) as r:
                    if r.status == 200:
                        data = await r.json()
                        for it in data.get("data", []):
                            ip, port = it.get("ip"), it.get("port")
                            if ip and port:
                                fetched.append(f"http://{ip}:{port}")
        except Exception as e:
            log.warning("free proxy fetch (geonode) failed: %s", e)
        if not fetched:
            try:
                to = aiohttp.ClientTimeout(total=12)
                async with aiohttp.ClientSession(timeout=to) as s:
                    async with s.get(
                        "https://api.proxyscrape.com/v2/?request=getproxies"
                        "&protocol=http&timeout=10000&country=all&ssl=all&anonymity=all"
                    ) as r:
                        if r.status == 200:
                            text = await r.text()
                            for line in text.splitlines():
                                line = line.strip()
                                if line and ":" in line:
                                    fetched.append(f"http://{line}")
            except Exception as e:
                log.warning("free proxy fetch (proxyscrape) failed: %s", e)
        async with self._lock:
            added = 0
            for p in fetched:
                if p not in self._proxies:
                    self._proxies.append(p)
                    added += 1
        log.info("proxy pool: %d total (+%d)", len(self._proxies), added)

    async def get(self) -> Optional[str]:
        async with self._lock:
            now = time.time()
            avail = [p for p in self._proxies if self._blacklist.get(p, 0) < now]
            if not avail:
                return None
            return random.choice(avail)

    async def get_batch(self, n: int) -> List[Optional[str]]:
        out: List[Optional[str]] = []
        async with self._lock:
            now = time.time()
            avail = [p for p in self._proxies if self._blacklist.get(p, 0) < now]
            if not avail:
                return [None] * n
            for i in range(n):
                out.append(avail[i % len(avail)])
        return out

    async def report_fail(self, proxy: str) -> None:
        async with self._lock:
            self._fails[proxy] = self._fails.get(proxy, 0) + 1
            if self._fails[proxy] >= 3:
                self._blacklist[proxy] = time.time() + 120
                self._fails[proxy] = 0

    async def report_ok(self, proxy: str) -> None:
        async with self._lock:
            self._fails[proxy] = 0

    def count(self) -> int:
        return len(self._proxies)

    def available_count(self) -> int:
        now = time.time()
        return sum(1 for p in self._proxies if self._blacklist.get(p, 0) < now)


# ===================================================================== #
# 7. RATE LIMITER
# ===================================================================== #

class TokenBucket:
    def __init__(self, rate: int, per: float) -> None:
        self.rate = rate
        self.per = per
        self._b: Dict[int, Tuple[float, float]] = {}
        self._lock = asyncio.Lock()

    async def acquire(self, uid: int) -> bool:
        async with self._lock:
            now = time.time()
            tokens, last = self._b.get(uid, (float(self.rate), now))
            elapsed = now - last
            tokens = min(self.rate, tokens + elapsed * self.rate / self.per)
            if tokens >= 1:
                self._b[uid] = (tokens - 1, now)
                return True
            self._b[uid] = (tokens, now)
            return False


# ===================================================================== #
# 8. IG CLIENT
# ===================================================================== #

def make_headers(cookie_str: str) -> Dict[str, str]:
    cookies: Dict[str, str] = {}
    for part in (cookie_str or "").strip().split(";"):
        part = part.strip()
        if "=" in part:
            k, v = part.split("=", 1)
            cookies[k.strip()] = v.strip()
    return {
        "User-Agent": (
            "Instagram 275.0.0.27.98 Android (31/12; 420dpi; 1080x2280; "
            "samsung; SM-G973F; beyond1lte; exynos9820; en_US; 458229258)"
        ),
        "Accept": "*/*",
        "Accept-Language": "en-US",
        "Accept-Encoding": "gzip, deflate",
        "X-IG-App-ID": "936619743392459",
        "X-IG-Capabilities": "3brTvw==",
        "X-IG-Connection-Type": "WIFI",
        "X-CSRFToken": cookies.get("csrftoken", ""),
        "X-MID": cookies.get("mid", ""),
        "X-IG-WWW-Claim": "0",
        "X-Instagram-AJAX": "1",
        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
        "Cookie": cookie_str or "",
        "Referer": "https://www.instagram.com/accounts/edit/",
        "Origin": "https://www.instagram.com",
        "Connection": "keep-alive",
    }


def gen_username() -> str:
    consonants = "bcdfghjklmnpqrstvwxyz"
    vowels = "aeiou"
    length = random.randint(7, 10)
    word = "".join(
        random.choice(consonants if i % 2 == 0 else vowels + consonants)
        for i in range(length)
    )
    suffix = "".join(
        random.choices(string.digits + string.ascii_lowercase, k=random.randint(4, 6))
    )
    return f"{word}_{suffix}"


class IGClient:
    def __init__(
        self,
        http: aiohttp.ClientSession,
        login_sem: asyncio.Semaphore,
        proxy_pool: ProxyPool,
    ) -> None:
        self._http = http
        self._login_sem = login_sem
        self._proxies = proxy_pool

    # ---------------------------------------------------------------- #
    # login with retry + classification
    # ---------------------------------------------------------------- #
    async def login(self, cookie_str: str) -> Tuple[str, Optional[str]]:
        async with self._login_sem:
            last: Optional[BaseException] = None
            for attempt in range(4):
                try:
                    return await self._login_once(cookie_str)
                except (InvalidCredentials, TwoFARequired, CheckpointRequired):
                    raise
                except RateLimited as e:
                    last = e
                    await asyncio.sleep(min(60 + attempt * 10, 90))
                except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                    last = e
                    await asyncio.sleep(0.5 * (2 ** attempt))
                except LoginError as e:
                    last = e
                    await asyncio.sleep(0.5 * (2 ** attempt))
                except Exception as e:
                    last = e
                    await asyncio.sleep(0.5 * (2 ** attempt))
            raise LoginError(f"login failed: {last}")

    async def _login_once(self, cookie_str: str) -> Tuple[str, Optional[str]]:
        headers = make_headers(cookie_str)
        proxy = await self._proxies.get()
        kw: Dict[str, Any] = {"proxy": proxy} if proxy else {}
        try:
            async with self._http.get(
                "https://www.instagram.com/api/v1/accounts/current_user/?edit=true",
                headers=headers,
                allow_redirects=False,
                timeout=aiohttp.ClientTimeout(total=HTTP_CONNECT_TIMEOUT + 5),
                **kw,
            ) as r:
                if proxy:
                    if r.status == 200:
                        await self._proxies.report_ok(proxy)
                    elif r.status >= 500:
                        await self._proxies.report_fail(proxy)
                if r.status == 200:
                    try:
                        data = await r.json()
                    except Exception:
                        raise LoginError("bad json")
                    user = data.get("user") or {}
                    uname = user.get("username")
                    pk = user.get("pk") or user.get("pk_id")
                    if uname:
                        return uname, (str(pk) if pk else None)
                    raise CheckpointRequired("no user in response")
                if r.status == 401:
                    raise InvalidCredentials("401")
                if r.status in (301, 302, 303):
                    raise InvalidCredentials("redirect")
                if r.status == 403:
                    raise CheckpointRequired("403")
                if r.status == 429:
                    raise RateLimited("429")
                raise LoginError(f"http {r.status}")
        except (InvalidCredentials, TwoFARequired, CheckpointRequired, RateLimited, LoginError):
            raise
        except asyncio.TimeoutError:
            if proxy:
                await self._proxies.report_fail(proxy)
            raise
        except aiohttp.ClientError:
            if proxy:
                await self._proxies.report_fail(proxy)
            raise

    # ---------------------------------------------------------------- #
    # lightweight health ping
    # ---------------------------------------------------------------- #
    async def ping(self, cookie_str: str) -> bool:
        try:
            async with self._http.get(
                "https://www.instagram.com/api/v1/accounts/current_user/?edit=true",
                headers=make_headers(cookie_str),
                timeout=aiohttp.ClientTimeout(total=10),
                allow_redirects=False,
            ) as r:
                return r.status == 200
        except Exception:
            return False

    # ---------------------------------------------------------------- #
    # pre-warm - fire GETs through each proxy so TCP+TLS is warm
    # ---------------------------------------------------------------- #
    async def prewarm(self, cookies: List[str], n: int) -> None:
        if not cookies or n <= 0:
            return
        tasks = []
        for i in range(n):
            cookie = cookies[i % len(cookies)]
            proxy = await self._proxies.get()
            tasks.append(self._prewarm_one(cookie, proxy))
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _prewarm_one(self, cookie: str, proxy: Optional[str]) -> None:
        try:
            kw: Dict[str, Any] = {"proxy": proxy} if proxy else {}
            async with self._http.get(
                "https://www.instagram.com/api/v1/accounts/current_user/?edit=true",
                headers=make_headers(cookie),
                timeout=aiohttp.ClientTimeout(total=6),
                allow_redirects=False,
                **kw,
            ) as r:
                await r.read()
        except Exception:
            return

    # ---------------------------------------------------------------- #
    # one POST to /edit_profile
    # ---------------------------------------------------------------- #
    async def _try_change_fast(
        self,
        cookie: str,
        new_username: str,
        proxy: Optional[str],
        timeout: float,
    ) -> str:
        headers = make_headers(cookie)
        payload = f"username={new_username}"
        kw: Dict[str, Any] = {"proxy": proxy} if proxy else {}
        try:
            async with self._http.post(
                "https://www.instagram.com/api/v1/accounts/edit_profile/",
                data=payload,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=timeout),
                **kw,
            ) as r:
                if proxy:
                    if r.status == 200:
                        await self._proxies.report_ok(proxy)
                    elif r.status >= 500:
                        await self._proxies.report_fail(proxy)
                if r.status == 200:
                    try:
                        data = await r.json()
                    except Exception:
                        return "err"
                    got = (data.get("user") or {}).get("username", "")
                    return "ok" if got == new_username else "fail"
                if r.status == 429:
                    return "rl"
                if r.status in (400, 422):
                    return "fail"
                if r.status in (401, 403):
                    return "auth"
                return f"http_{r.status}"
        except asyncio.TimeoutError:
            if proxy:
                await self._proxies.report_fail(proxy)
            return "timeout"
        except aiohttp.ClientError:
            if proxy:
                await self._proxies.report_fail(proxy)
            return "net"
        except asyncio.CancelledError:
            raise
        except Exception:
            return "err"

    # ---------------------------------------------------------------- #
    # parallel release - fire RELEASE_PARALLEL at once, up to RELEASE_ROUNDS
    # ---------------------------------------------------------------- #
    async def fast_release(
        self,
        cookie: str,
    ) -> Tuple[bool, Optional[str]]:
        for round_idx in range(RELEASE_ROUNDS):
            names = [gen_username() for _ in range(RELEASE_PARALLEL)]
            proxies = await self._proxies.get_batch(RELEASE_PARALLEL)
            tasks: List[asyncio.Task[Tuple[int, str]]] = []
            for i, name in enumerate(names):
                proxy = proxies[i] if i < len(proxies) else None
                tasks.append(
                    asyncio.create_task(
                        self._release_wrap(i, cookie, name, proxy)
                    )
                )
            try:
                winner: Optional[str] = None
                for fut in asyncio.as_completed(tasks, timeout=6.0):
                    try:
                        idx, r = await fut
                    except Exception:
                        continue
                    if r == "ok":
                        winner = names[idx]
                        break
                if winner is not None:
                    return True, winner
            except asyncio.TimeoutError:
                log.debug("release round %d timed out", round_idx)
            finally:
                for t in tasks:
                    if not t.done():
                        t.cancel()
            await asyncio.sleep(0.3 * (round_idx + 1))
        return False, None

    async def _release_wrap(
        self,
        idx: int,
        cookie: str,
        name: str,
        proxy: Optional[str],
    ) -> Tuple[int, str]:
        try:
            r = await self._try_change_fast(cookie, name, proxy, timeout=4.0)
            return idx, r
        except asyncio.CancelledError:
            raise
        except Exception:
            return idx, "err"

    # ---------------------------------------------------------------- #
    # grab burst - fire N concurrent POSTs, cancel on first success
    # ---------------------------------------------------------------- #
    async def grab_burst(
        self,
        cookies: List[str],
        target_username: str,
        threads: int,
        timeout: float,
    ) -> Dict[str, Any]:
        if not cookies:
            return {"ok": False, "attempts": 0, "rl": 0, "fails": 0}
        proxies = await self._proxies.get_batch(threads)

        tasks: List[asyncio.Task[str]] = []
        for i in range(threads):
            cookie = cookies[i % len(cookies)]
            proxy = proxies[i] if i < len(proxies) else None
            tasks.append(
                asyncio.create_task(
                    self._try_change_fast(cookie, target_username, proxy, timeout)
                )
            )

        rl = 0
        fails = 0
        ok = False
        try:
            for fut in asyncio.as_completed(tasks, timeout=timeout + 2.0):
                try:
                    r = await fut
                except asyncio.TimeoutError:
                    fails += 1
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception:
                    fails += 1
                    continue
                if r == "ok":
                    ok = True
                    break
                if r == "rl":
                    rl += 1
                elif r == "auth":
                    fails += 1
                else:
                    fails += 1
        except asyncio.TimeoutError:
            log.debug("grab burst global timeout")
        finally:
            for t in tasks:
                if not t.done():
                    t.cancel()

        return {"ok": ok, "attempts": len(tasks), "rl": rl, "fails": fails}


# ===================================================================== #
# 9. USER SESSIONS
# ===================================================================== #

def _b64e(v: Optional[str]) -> Optional[str]:
    return None if v is None else base64.b64encode(v.encode()).decode()


def _b64d(v: Optional[str]) -> Optional[str]:
    if v is None:
        return None
    try:
        return base64.b64decode(v.encode()).decode()
    except Exception:
        return None


def _b64e_json(v: Any) -> Optional[str]:
    if v is None:
        return None
    return base64.b64encode(json.dumps(v).encode()).decode()


def _b64d_json(v: Optional[str]) -> Any:
    if v is None:
        return None
    try:
        return json.loads(base64.b64decode(v.encode()).decode())
    except Exception:
        return None


class UserSessions:
    def __init__(self, state: StateManager) -> None:
        self._state = state
        self._data: Dict[int, Dict[str, Any]] = {}
        self._lock = asyncio.Lock()
        for k, v in (state.get("users") or {}).items():
            try:
                uid = int(k)
            except (ValueError, TypeError):
                continue
            restored_sessions = _b64d_json(v.get("main_sessions")) or []
            self._data[uid] = {
                "main_session": _b64d(v.get("main_session")),
                "main_sessions": restored_sessions,
                "target_session": _b64d(v.get("target_session")),
                "main_username": v.get("main_username"),
                "target_username": v.get("target_username"),
                "main_user_id": v.get("main_user_id"),
                "target_user_id": v.get("target_user_id"),
                "waiting_for": None,
            }

    def get(self, uid: int) -> Dict[str, Any]:
        if uid not in self._data:
            self._data[uid] = {
                "main_session": None,
                "main_sessions": [],
                "target_session": None,
                "main_username": None,
                "target_username": None,
                "main_user_id": None,
                "target_user_id": None,
                "waiting_for": None,
            }
        return self._data[uid]

    def clear(self, uid: int) -> None:
        self._data.pop(uid, None)

    async def persist(self) -> None:
        async with self._lock:
            out: Dict[str, Any] = {}
            for uid, s in self._data.items():
                out[str(uid)] = {
                    "main_session": _b64e(s.get("main_session")),
                    "main_sessions": _b64e_json(s.get("main_sessions") or []),
                    "target_session": _b64e(s.get("target_session")),
                    "main_username": s.get("main_username"),
                    "target_username": s.get("target_username"),
                    "main_user_id": s.get("main_user_id"),
                    "target_user_id": s.get("target_user_id"),
                }
            self._state.set("users", out)
        await self._state.flush()


# ===================================================================== #
# 10. GLOBAL RUNTIME
# ===================================================================== #

class Runtime:
    http: Optional[aiohttp.ClientSession] = None
    state: Optional[StateManager] = None
    users: Optional[UserSessions] = None
    cookies: Optional[CookiePool] = None
    proxies: Optional[ProxyPool] = None
    ig: Optional[IGClient] = None
    limiter: Optional[TokenBucket] = None
    login_sem: Optional[asyncio.Semaphore] = None
    swap_sem: Optional[asyncio.Semaphore] = None
    running_swaps: Dict[int, "asyncio.Task[None]"] = {}
    bg_tasks: List["asyncio.Task[None]"] = []


RT = Runtime()


# ===================================================================== #
# 11. HELPERS
# ===================================================================== #

SESSION_RE = re.compile(r"^[A-Za-z0-9_\-:.;=,\s%/]{10,4096}$")


def validate_session_id(s: str) -> bool:
    if not s:
        return False
    s = s.strip()
    if "\n" in s or "\r" in s or "\x00" in s:
        return False
    return bool(SESSION_RE.match(s))


def main_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton("run"), KeyboardButton("close")],
            [KeyboardButton("main session"), KeyboardButton("target session")],
        ],
        resize_keyboard=True,
    )


async def safe_edit(msg: Any, text: str) -> None:
    try:
        await msg.edit_text(text)
    except RetryAfter as e:
        try:
            await asyncio.sleep(e.retry_after)
            await msg.edit_text(text)
        except Exception:
            return
    except BadRequest:
        return
    except Exception as e:
        log.debug("edit err: %s", e)


async def _reply(update: Update, text: str, **kw: Any) -> None:
    if update.message:
        try:
            await update.message.reply_text(text, **kw)
        except Exception as e:
            log.debug("reply err: %s", e)


# ===================================================================== #
# 12. SWAP ENGINE
# ===================================================================== #

async def _run_swap(update: Update, uid: int, threads: int) -> None:
    if RT.users is None or RT.ig is None:
        return
    s = RT.users.get(uid)

    main_sessions: List[Dict[str, Any]] = list(s.get("main_sessions") or [])
    if not main_sessions and s.get("main_session"):
        main_sessions = [
            {
                "cookie": s["main_session"],
                "username": s.get("main_username"),
                "ig_id": s.get("main_user_id"),
            }
        ]
    main_cookies = [m["cookie"] for m in main_sessions]
    main_user = main_sessions[0]["username"] if main_sessions else None

    target_cookie = s.get("target_session")
    target_user = s.get("target_username")
    target_id = s.get("target_user_id")
    main_id = main_sessions[0].get("ig_id") if main_sessions else None

    if not main_cookies or not target_cookie or not target_user:
        await _reply(update, f"{PREFIX}pls set your target session or main session.")
        return

    if main_id and target_id and str(main_id) == str(target_id):
        await _reply(update, f"{PREFIX}pls set your target session or main session.")
        return

    status = await update.message.reply_text(
        f"{PREFIX}initializing swap...\n\n"
        f"main session: @{main_user}\n"
        f"target session: @{target_user}\n\n"
        f"attempt: 0\nr/s: 0\nrate limit: 0"
    )

    # ------------------------------------------------------------------ #
    # pre-flight validation + pre-warm
    # ------------------------------------------------------------------ #
    try:
        u1, _ = await RT.ig.login(main_cookies[0])
    except LoginError:
        await safe_edit(status, f"{PREFIX}invalid session. please try again.")
        return
    try:
        u2, _ = await RT.ig.login(target_cookie)
    except LoginError:
        await safe_edit(status, f"{PREFIX}invalid session. please try again.")
        return

    if u1 != main_user or u2 != target_user:
        await safe_edit(status, f"{PREFIX}swap failed. username may have been taken. try again.")
        return

    await RT.ig.prewarm(main_cookies, n=PREWARM_CONNECTIONS)

    # ------------------------------------------------------------------ #
    # release
    # ------------------------------------------------------------------ #
    released, rel_name = await RT.ig.fast_release(target_cookie)
    if not released:
        await safe_edit(status, f"{PREFIX}failed to release target username. try again.")
        return

    # fire the grab burst BEFORE the status edit - the Telegram API call
    # latency is completely overlapped with the grab
    first_grab = asyncio.create_task(
        RT.ig.grab_burst(main_cookies, target_user, threads, BURST_TIMEOUT)
    )

    await safe_edit(
        status,
        f"{PREFIX}target released. grabbing username now...\n\n"
        f"main session: @{main_user}\n"
        f"target session: @{target_user}\n\n"
        f"attempt: 0\nr/s: 0\nrate limit: 0"
    )

    # ------------------------------------------------------------------ #
    # grab loop
    # ------------------------------------------------------------------ #
    total_attempts = 0
    total_rl = 0
    total_fails = 0
    swapped = False
    last_edit = time.time()

    try:
        result = await first_grab
    except asyncio.CancelledError:
        raise
    except Exception:
        result = {"ok": False, "attempts": threads, "rl": 0, "fails": threads}
    total_attempts += result["attempts"]
    total_rl += result["rl"]
    total_fails += result["fails"]
    swapped = bool(result["ok"])

    if not swapped:
        deadline = time.time() + RETRY_DEADLINE
        while uid in RT.running_swaps and time.time() < deadline:
            t0 = time.time()
            try:
                result = await RT.ig.grab_burst(
                    main_cookies, target_user, threads, RETRY_BURST_TIMEOUT
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                result = {"ok": False, "attempts": 0, "rl": 0, "fails": 0}
            elapsed = max(time.time() - t0, 1e-6)
            total_attempts += result["attempts"]
            total_rl += result["rl"]
            total_fails += result["fails"]
            if result["ok"]:
                swapped = True
                break

            now = time.time()
            if now - last_edit >= 1.0:
                last_edit = now
                rps = round(result["attempts"] / elapsed, 1) if result["attempts"] else 0.0
                await safe_edit(
                    status,
                    f"{PREFIX}grabbing...\n\n"
                    f"main session: @{main_user}\n"
                    f"target session: @{target_user}\n\n"
                    f"attempt: {total_attempts}\nr/s: {rps}\nrate limit: {total_rl}"
                )
            await asyncio.sleep(RETRY_GAP)

    # ------------------------------------------------------------------ #
    # finish
    # ------------------------------------------------------------------ #
    if uid not in RT.running_swaps:
        await safe_edit(status, f"{PREFIX}swap stopped by user.")
        return

    if not swapped:
        await safe_edit(status, f"{PREFIX}swap failed. username may have been taken. try again.")
        return

    verified = False
    for cookie in main_cookies:
        for _ in range(2):
            try:
                u, _pk = await RT.ig.login(cookie)
                if u == target_user:
                    verified = True
                    break
            except Exception:
                pass
            await asyncio.sleep(0.2)
        if verified:
            break

    if verified:
        s["main_username"] = target_user
        s["target_username"] = rel_name
        if main_sessions:
            main_sessions[0]["username"] = target_user
        await RT.users.persist()
        await safe_edit(
            status,
            f"{PREFIX}username swapped success.\n\n"
            f"target released as: @{rel_name}"
        )
    else:
        await safe_edit(
            status,
            f"{PREFIX}swap failed. username may have been taken. try again."
        )


async def _swap_task(update: Update, uid: int, threads: int) -> None:
    try:
        assert RT.swap_sem is not None
        async with RT.swap_sem:
            await _run_swap(update, uid, threads)
    except asyncio.CancelledError:
        raise
    except Exception:
        log.debug("swap crashed", exc_info=True)
        await _reply(update, f"{PREFIX}use the buttons below.", reply_markup=main_kb())
    finally:
        RT.running_swaps.pop(uid, None)


# ===================================================================== #
# 13. TELEGRAM HANDLERS
# ===================================================================== #

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    try:
        u = update.effective_user
        if not u or RT.limiter is None:
            return
        if not await RT.limiter.acquire(u.id):
            await _reply(update, f"{PREFIX}use the buttons below.", reply_markup=main_kb())
            return
        name = f"@{u.username}" if u.username else u.first_name
        await _reply(
            update,
            f"{PREFIX}welcome to instagram username swapper bot.\n\n"
            f"hi: {name}\n"
            f"use me for swap your username.\n\n"
            f"coded - @riyanshV",
            reply_markup=main_kb(),
        )
    except Exception:
        log.debug("start crashed", exc_info=True)


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    try:
        await _reply(
            update,
            f"{PREFIX}help\n\n"
            f"/login <session_id> - set a session\n"
            f"/status - see your sessions\n"
            f"/swap - start a swap\n"
            f"/cookies - cookie pool info\n"
            f"/help - this message\n\n"
            f"or use the buttons below.",
            reply_markup=main_kb(),
        )
    except Exception:
        log.debug("help crashed", exc_info=True)


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    try:
        u = update.effective_user
        if not u or RT.users is None:
            return
        s = RT.users.get(u.id)
        c = RT.cookies.snapshot() if RT.cookies else {"total": 0, "alive": 0, "dead": 0}
        p = RT.proxies.count() if RT.proxies else 0
        pa = RT.proxies.available_count() if RT.proxies else 0
        main_count = len(s.get("main_sessions") or [])
        await _reply(
            update,
            f"{PREFIX}status\n\n"
            f"main sessions: {main_count}\n"
            f"target session: {'set' if s.get('target_session') else 'not set'}\n"
            f"swap running: {'yes' if u.id in RT.running_swaps else 'no'}\n"
            f"cookies: {c['alive']}/{c['total']} alive\n"
            f"proxies: {pa}/{p} usable",
        )
    except Exception:
        log.debug("status crashed", exc_info=True)


async def cmd_cookies(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    try:
        c = RT.cookies.snapshot() if RT.cookies else {"total": 0, "alive": 0, "dead": 0}
        await _reply(
            update,
            f"{PREFIX}cookie pool\n\n"
            f"total: {c['total']}\n"
            f"alive: {c['alive']}\n"
            f"dead: {c['dead']}",
        )
    except Exception:
        log.debug("cookies crashed", exc_info=True)


async def cmd_login(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    try:
        u = update.effective_user
        if not u or RT.limiter is None or RT.users is None or RT.ig is None:
            return
        if not await RT.limiter.acquire(u.id):
            await _reply(update, f"{PREFIX}use the buttons below.", reply_markup=main_kb())
            return
        args = context.args or []
        if not args:
            await _reply(update, f"{PREFIX}usage: /login <session_id>")
            return
        session_id = " ".join(args).strip()
        if not validate_session_id(session_id):
            await _reply(update, f"{PREFIX}invalid session. please try again.")
            return
        s = RT.users.get(u.id)
        slot = "target_session" if (s.get("main_session") or s.get("main_sessions")) else "main_session"
        m = await update.message.reply_text(f"{PREFIX}validating session...")
        try:
            uname, ig_id = await RT.ig.login(session_id)
        except LoginError:
            await safe_edit(m, f"{PREFIX}invalid session. please try again.")
            return
        if slot == "main_session":
            s["main_session"] = session_id
            s["main_sessions"] = [{"cookie": session_id, "username": uname, "ig_id": ig_id}]
            s["main_username"] = uname
            s["main_user_id"] = ig_id
            label = "main"
        else:
            s["target_session"] = session_id
            s["target_username"] = uname
            s["target_user_id"] = ig_id
            label = "target"
        await RT.users.persist()
        await safe_edit(m, f"{PREFIX}login complete — @{uname} ({label} session)")
    except Exception:
        log.debug("login crashed", exc_info=True)


async def cmd_swap(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    try:
        u = update.effective_user
        if not u or RT.limiter is None or RT.users is None:
            return
        if not await RT.limiter.acquire(u.id):
            await _reply(update, f"{PREFIX}use the buttons below.", reply_markup=main_kb())
            return
        s = RT.users.get(u.id)
        if not (s.get("main_session") or s.get("main_sessions")) or not s.get("target_session"):
            await _reply(update, f"{PREFIX}pls set your target session or main session.")
            return
        if u.id in RT.running_swaps:
            await _reply(update, f"{PREFIX}swap already running. tap close to stop.")
            return
        s["waiting_for"] = "threads"
        await _reply(
            update,
            f"{PREFIX}how many threads? (1-200)\n\n"
            f"recommended: 100-150",
        )
    except Exception:
        log.debug("swap crashed", exc_info=True)


async def _set_main_sessions(update: Update, s: Dict[str, Any], text: str) -> None:
    if RT.ig is None or RT.users is None:
        return
    parts = [p.strip() for p in re.split(r"[\n,]+", text) if p.strip()]
    valid_input = [p for p in parts if validate_session_id(p)][:MAX_MAIN_SESSIONS]
    if not valid_input:
        await _reply(update, f"{PREFIX}invalid session. please try again.")
        return
    m = await update.message.reply_text(f"{PREFIX}validating session...")
    validated: List[Dict[str, Any]] = []
    for cookie in valid_input:
        try:
            uname, ig_id = await RT.ig.login(cookie)
            validated.append({"cookie": cookie, "username": uname, "ig_id": ig_id})
        except LoginError:
            continue
    if not validated:
        await safe_edit(m, f"{PREFIX}invalid session. please try again.")
        return
    s["main_sessions"] = validated
    s["main_session"] = validated[0]["cookie"]
    s["main_username"] = validated[0]["username"]
    s["main_user_id"] = validated[0]["ig_id"]
    await RT.users.persist()
    await safe_edit(
        m,
        f"{PREFIX}login complete — @{validated[0]['username']} (main session)",
    )


async def _set_target_session(update: Update, s: Dict[str, Any], text: str) -> None:
    if RT.ig is None or RT.users is None:
        return
    if not validate_session_id(text):
        await _reply(update, f"{PREFIX}invalid session. please try again.")
        return
    m = await update.message.reply_text(f"{PREFIX}validating session...")
    try:
        uname, ig_id = await RT.ig.login(text)
    except LoginError:
        await safe_edit(m, f"{PREFIX}invalid session. please try again.")
        return
    s["target_session"] = text
    s["target_username"] = uname
    s["target_user_id"] = ig_id
    await RT.users.persist()
    await safe_edit(m, f"{PREFIX}login complete — @{uname} (target session)")


async def _start_swap_with_threads(
    update: Update, s: Dict[str, Any], uid: int, text: str
) -> None:
    try:
        threads = int(text.strip())
    except ValueError:
        await _reply(update, f"{PREFIX}enter a valid number between 1 and 200.")
        return
    if threads < 1 or threads > MAX_THREADS_PER_SWAP:
        await _reply(update, f"{PREFIX}enter a valid number between 1 and 200.")
        return
    if uid in RT.running_swaps:
        await _reply(update, f"{PREFIX}swap already running. tap close to stop.")
        return
    RT.running_swaps[uid] = asyncio.create_task(_swap_task(update, uid, threads))


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    try:
        if not update.message or not update.message.text:
            return
        u = update.effective_user
        if not u or RT.limiter is None or RT.users is None:
            return
        if not await RT.limiter.acquire(u.id):
            await _reply(update, f"{PREFIX}use the buttons below.", reply_markup=main_kb())
            return
        text = update.message.text.strip()
        low = text.lower()
        s = RT.users.get(u.id)

        if s.get("waiting_for") and low in BUTTONS:
            s["waiting_for"] = None

        wf = s.get("waiting_for")
        if wf == "main_session":
            s["waiting_for"] = None
            await _set_main_sessions(update, s, text)
            return
        if wf == "target_session":
            s["waiting_for"] = None
            await _set_target_session(update, s, text)
            return
        if wf == "threads":
            s["waiting_for"] = None
            await _start_swap_with_threads(update, s, u.id, text)
            return

        if low == "main session":
            s["waiting_for"] = "main_session"
            await _reply(update, f"{PREFIX}send your main instagram session cookie.")
        elif low == "target session":
            s["waiting_for"] = "target_session"
            await _reply(update, f"{PREFIX}send your target instagram session cookie.")
        elif low == "run":
            if not (s.get("main_session") or s.get("main_sessions")) or not s.get("target_session"):
                await _reply(update, f"{PREFIX}pls set your target session or main session.")
                return
            if u.id in RT.running_swaps:
                await _reply(update, f"{PREFIX}swap already running. tap close to stop.")
                return
            s["waiting_for"] = "threads"
            await _reply(
                update,
                f"{PREFIX}how many threads? (1-200)\n\n"
                f"recommended: 100-150",
            )
        elif low == "close":
            if u.id in RT.running_swaps:
                RT.running_swaps.pop(u.id, None)
                await _reply(update, f"{PREFIX}swap stopped. processing off.")
            else:
                RT.users.clear(u.id)
                await RT.users.persist()
                await _reply(
                    update,
                    f"{PREFIX}sessions cleared.",
                    reply_markup=main_kb(),
                )
        else:
            await _reply(update, f"{PREFIX}use the buttons below.", reply_markup=main_kb())
    except Exception:
        log.debug("handle_text crashed", exc_info=True)


async def _error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    log.debug("handler error", exc_info=context.error)
    if isinstance(update, Update) and update.message:
        await _reply(update, f"{PREFIX}use the buttons below.", reply_markup=main_kb())


# ===================================================================== #
# 14. BACKGROUND LOOPS
# ===================================================================== #

async def _cookie_health_loop() -> None:
    while True:
        try:
            await asyncio.sleep(COOKIE_HEALTH_INTERVAL)
            if RT.cookies and RT.ig:
                await RT.cookies.health_check(RT.ig)
                log.info("cookie health: %s", RT.cookies.snapshot())
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("cookie health loop err: %s", e)


async def _proxy_health_loop() -> None:
    last_reload = 0.0
    while True:
        try:
            await asyncio.sleep(PROXY_HEALTH_INTERVAL)
            now = time.time()
            if now - last_reload > PROXY_RELOAD_INTERVAL and RT.proxies:
                await RT.proxies.fetch_free()
                last_reload = now
            if RT.proxies:
                log.info(
                    "proxy pool: %d total, %d available",
                    RT.proxies.count(),
                    RT.proxies.available_count(),
                )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("proxy health loop err: %s", e)


async def _state_flush_loop() -> None:
    while True:
        try:
            await asyncio.sleep(30)
            if RT.users:
                await RT.users.persist()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("state flush loop err: %s", e)


# ===================================================================== #
# 15. LIFECYCLE
# ===================================================================== #

async def _post_init(app: Application) -> None:
    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        log.warning("cannot create STATE_DIR, will use memory-only: %s", e)

    await _init_redis()

    RT.state = StateManager(STATE_FILE)
    RT.users = UserSessions(RT.state)
    RT.proxies = ProxyPool()
    await RT.proxies.load_from_env()
    await RT.proxies.fetch_free()
    RT.cookies = CookiePool()
    await RT.cookies.load()

    connector = aiohttp.TCPConnector(
        limit=HTTP_POOL_SIZE,
        ttl_dns_cache=300,
        force_close=False,
        enable_cleanup_closed=True,
    )
    timeout = aiohttp.ClientTimeout(
        total=HTTP_CONNECT_TIMEOUT + HTTP_READ_TIMEOUT,
        connect=HTTP_CONNECT_TIMEOUT,
        sock_read=HTTP_READ_TIMEOUT,
    )
    RT.http = aiohttp.ClientSession(connector=connector, timeout=timeout)
    RT.login_sem = asyncio.Semaphore(MAX_CONCURRENT_LOGINS)
    RT.swap_sem = asyncio.Semaphore(MAX_CONCURRENT_SWAPS)
    RT.limiter = TokenBucket(USER_RATE_LIMIT, USER_RATE_WINDOW)
    RT.ig = IGClient(RT.http, RT.login_sem, RT.proxies)

    RT.bg_tasks = [
        asyncio.create_task(_cookie_health_loop(), name="cookie_health"),
        asyncio.create_task(_proxy_health_loop(), name="proxy_health"),
        asyncio.create_task(_state_flush_loop(), name="state_flush"),
    ]
    log.info(
        "runtime ready: cookies=%d proxies=%d",
        RT.cookies.count(),
        RT.proxies.count(),
    )


async def _post_shutdown(app: Application) -> None:
    for t in RT.bg_tasks:
        t.cancel()
    for t in RT.bg_tasks:
        try:
            await t
        except (asyncio.CancelledError, Exception):
            continue
    RT.bg_tasks.clear()

    for uid, t in list(RT.running_swaps.items()):
        t.cancel()
    RT.running_swaps.clear()

    if RT.users is not None:
        try:
            await RT.users.persist()
        except Exception as e:
            log.warning("final persist failed: %s", e)

    if RT.http is not None:
        try:
            await RT.http.close()
        except Exception as e:
            log.warning("http close failed: %s", e)

    if _redis_client is not None:
        try:
            await _redis_client.close()
        except Exception as e:
            log.warning("redis close failed: %s", e)


# ===================================================================== #
# 16. ENTRY POINT
# ===================================================================== #

async def _async_main() -> None:
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("login", cmd_login))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("swap", cmd_swap))
    app.add_handler(CommandHandler("cookies", cmd_cookies))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))
    app.add_error_handler(_error_handler)

    await app.initialize()
    await _post_init(app)
    await app.start()
    assert app.updater is not None
    await app.updater.start_polling(drop_pending_updates=True)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError) as e:
            log.debug("signal handler unavailable for %s: %s", sig, e)

    log.info("bot running")
    try:
        await stop_event.wait()
    finally:
        log.info("shutting down")
        try:
            await app.updater.stop()
        except Exception as e:
            log.warning("updater stop failed: %s", e)
        try:
            await app.stop()
        except Exception as e:
            log.warning("app stop failed: %s", e)
        try:
            await _post_shutdown(app)
        except Exception as e:
            log.warning("post shutdown failed: %s", e)
        try:
            await app.shutdown()
        except Exception as e:
            log.warning("app shutdown failed: %s", e)


def main() -> None:
    try:
        asyncio.run(_async_main())
    except KeyboardInterrupt:
        log.info("keyboard interrupt")


if __name__ == "__main__":
    main()
