import feedparser
import requests
from bs4 import BeautifulSoup
import json
import re
import os
import time
import hashlib
import random
import base64
import socket
import subprocess
import threading
import unicodedata
from collections import Counter, OrderedDict
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
import openai
from openai import OpenAI
from pydantic import BaseModel, Field
from typing import List, Literal, Optional
from email.utils import parsedate_to_datetime
from calendar import timegm

OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY", "")
OPENAI_API_KEY2 = os.environ.get("OPENAI_API_KEY2", "")
if not OPENAI_API_KEY:
    raise RuntimeError("OPENAI_API_KEY environment variable is required")

VYZYVATEL_API_KEY = os.environ.get("VYZYVATEL_API_KEY", "")
VYZYVATEL_SET_ID = os.environ.get("VYZYVATEL_SET_ID", "")
DISCORD_WEBHOOK_URL = os.environ.get("DISCORD_WEBHOOK_URL", "")
DISCORD_DASHBOARD_MSG_ID = os.environ.get("DISCORD_DASHBOARD_MSG_ID", "")
DRY_RUN = os.environ.get("DRY_RUN", "").lower() in ("1", "true", "yes")

RSS_FEEDS = [
    "https://www.seznamzpravy.cz/rss",
    "https://www.novinky.cz/rss",
    "https://cnn.iprima.cz/rss",
    "https://ct24.ceskatelevize.cz/rss",
    "https://www.irozhlas.cz/rss/irozhlas",
    "https://www.irozhlas.cz/rss/irozhlas/section/zpravy-svet",
    "https://www.irozhlas.cz/rss/irozhlas/section/zpravy-domov",
    "https://www.denik.cz/rss/zpravy.html",
    "https://servis.idnes.cz/rss.aspx?c=zpravodaj",
    "https://zpravy.aktualne.cz/rss/?lp=1",
    "https://www.ceskenoviny.cz/sluzby/rss/zpravy.php",
    "https://servis.lidovky.cz/rss.aspx",
    "https://www.tyden.cz/rss",
    "https://www.info.cz/rss",
    "https://denikn.cz/rss",
    "https://hn.cz/?m=rss",
    "https://www.e15.cz/rss",
    "https://www.penize.cz/rss",
    "https://www.kurzy.cz/zpravy/util/forext.dat?type=rss",
    "https://cc.cz/feed/",
    "https://vtm.zive.cz/rss",
    "https://www.zive.cz/rss/",
    "https://www.lupa.cz/rss/aktuality/",
    "https://www.reflex.cz/rss",
    "https://sport.ceskatelevize.cz/rss",
    "https://www.parlamentnilisty.cz/export/rss.aspx",
    "https://www.blesk.cz/rss",
    "https://servis.idnes.cz/rss.aspx?c=sport",
    "https://servis.idnes.cz/rss.aspx?c=kultura",
    "https://servis.idnes.cz/rss.aspx?c=technet",
    "https://servis.idnes.cz/rss.aspx?c=ekonomika",
    "https://www.irozhlas.cz/rss/irozhlas/section/sport",
    "https://www.irozhlas.cz/rss/irozhlas/section/kultura",
    "https://www.irozhlas.cz/rss/irozhlas/section/veda-technologie",
    "https://www.ceskenoviny.cz/sluzby/rss/svet.php",
    "https://www.sport.cz/rss",
    "https://isport.blesk.cz/rss",
    "https://www.root.cz/rss/zpravicky/",
    "https://www.cnews.cz/feed/",
    "https://vesmir.cz/cz/rss.html",
    "https://www.zdravotnickydenik.cz/feed/",
]

SCRAPE_HOURS_BACK = 25
MAX_ENTRIES_PER_FEED = 0
MAX_ARTICLE_CHARS = 3500
FULL_ARTICLE_MIN_CHARS = 1000  # shorter RSS content = teaser, fetch the whole article
MAX_FULL_ARTICLES = 300        # cap on article downloads per run
MAX_SUMMARY_CHARS = 100_000    # cap on facts sent to the premium model
SCRAPE_WORKERS = 12
SCRAPE_TIMEOUT = 12
CHUNK_CHARS = 60_000


def _model_list(env_name: str, default: str) -> list[str]:
    """Comma-separated model names; later ones are fallbacks."""
    names = os.environ.get(env_name, "") or default
    return [n.strip() for n in names.split(",") if n.strip()]


# OpenAI first (complimentary data-sharing tokens), then Experiential Labs ("xp:" prefix):
# its free tier, which never charges, and only then paid cheap models (need credits).
_XP_FALLBACKS = ("xp:gpt-6-luna:free,xp:deepseek-flash-latest:free,"
                 "xp:gpt-6-luna,xp:claude-haiku-5.5,xp:glm-5.3-flash")
MINI_MODELS = _model_list("MINI_MODELS", "gpt-5.4-mini,gpt-5.4-nano," + _XP_FALLBACKS)
PREMIUM_MODELS = _model_list("PREMIUM_MODELS", "gpt-5.4,gpt-5.2," + _XP_FALLBACKS)
MINI_MODEL = MINI_MODELS[0]
PREMIUM_MODEL = PREMIUM_MODELS[0]
NUM_PICK = 20
NUM_OPEN = 20   # distance questions: number, text and map together
MAX_TEXT = 6    # ceilings, number questions fill the rest
MAX_MAP = 3
OUTPUT_DIR = "daily_questions"
OUTPUT_FILENAME = "questions_{date}.json"
API_TIMEOUT = 300
API_RETRIES = 3
CLEANUP_DAYS = 7
PREMIUM_TOKEN_BUDGET = 200_000  # Stay safely under 250K free limit per key

WG_CONF_BASE64 = os.environ.get("WG_CONF_BASE64", "")
WG_CONF_FILE = "/tmp/wg.conf"
PROXY_URL = "socks5://127.0.0.1:1080"
PROXY_HOST = "127.0.0.1"
PROXY_PORT = 1080
_wireproxy_active = False

# Domains where direct HTTP scraping never works (JS-only SPA)
SKIP_SCRAPE_DOMAINS = {"www.seznamzpravy.cz"}

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14.4; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36 Edg/123.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64; rv:125.0) Gecko/20100101 Firefox/125.0",
]

client1 = OpenAI(api_key=OPENAI_API_KEY, timeout=API_TIMEOUT)
client2 = OpenAI(api_key=OPENAI_API_KEY2, timeout=API_TIMEOUT) if OPENAI_API_KEY2 else None
XP_API_KEY = os.environ.get("XP_API_KEY", "")
# Free tier allows 10 requests/minute: let the SDK wait out 429s, and keep few calls in flight
xp_client = OpenAI(api_key=XP_API_KEY, base_url="https://api.experientiallabs.ai/v1",
                   timeout=API_TIMEOUT, max_retries=5) if XP_API_KEY else None
_xp_slots = threading.Semaphore(2)

_token_usage = {"client1": 0, "client2": 0, "xp": 0}
_mini_token_usage = {"client1": 0, "client2": 0, "xp": 0}


_last_llm_error = ""
_models_used: dict[str, Counter] = {}
_models_lock = threading.Lock()


def _targets(model: str, preferred: str) -> tuple[str, list[tuple]]:
    """Map a configured model name to (API model slug, clients that can serve it)."""
    if model.startswith("xp:"):
        return model[3:], [("xp", xp_client)] if xp_client else []
    clients = [(n, c) for n, c in (("client1", client1), ("client2", client2)) if c is not None]
    clients.sort(key=lambda item: item[0] != preferred)
    return model, clients


def _create(name: str, c: OpenAI, model: str, parse: bool, params: dict):
    create = c.beta.chat.completions.parse if parse else c.chat.completions.create
    if name != "xp":
        return create(model=model, **params)
    params = dict(params)
    params.pop("temperature", None)  # several of these models reject sampling controls
    if "max_completion_tokens" in params:
        params["max_tokens"] = params.pop("max_completion_tokens")
    with _xp_slots:
        return create(model=model, **params)


def llm_call(models: list[str], preferred: str = "client1", parse: bool = False,
             budgeted: bool = False, **kwargs) -> tuple:
    """Call the first model and API key that works. Returns (response, client_name, model)."""
    global _last_llm_error
    for label in models:
        model, clients = _targets(label, preferred)
        if budgeted:
            # The token budget protects the OpenAI keys only; Experiential has its own limits
            clients = [(n, c) for n, c in clients if n == "xp" or _token_usage[n] < PREMIUM_TOKEN_BUDGET]
        for name, c in clients:
            params = dict(kwargs)
            for attempt in range(1, API_RETRIES + 1):
                try:
                    resp = _create(name, c, model, parse, params)
                    message = resp.choices[0].message
                    if (message.parsed is None) if parse else (not message.content):
                        raise ValueError("empty response")
                    stage = "Otázky" if parse else "Fakta"
                    with _models_lock:
                        _models_used.setdefault(stage, Counter())[label] += 1
                    return resp, name, label
                except Exception as e:
                    _last_llm_error = f"{label} ({name}): {type(e).__name__}: {e}"
                    log(f"  [WARN] {_last_llm_error}")
                    if isinstance(e, openai.BadRequestError) and "temperature" in str(e) and "temperature" in params:
                        del params["temperature"]
                        continue
                    # Retrying the same request cannot fix these, move on
                    if isinstance(e, (openai.NotFoundError, openai.AuthenticationError,
                                      openai.PermissionDeniedError, openai.BadRequestError)):
                        break
                    # The xp client already waited and retried on its own
                    if name == "xp" and isinstance(e, openai.APIStatusError):
                        break
                    if attempt < API_RETRIES:
                        time.sleep(5 * attempt)
    raise RuntimeError(f"All models failed. Last error: {_last_llm_error or 'no usable model or API key'}")


def _check_models() -> int:
    """Send a tiny request to every configured model. Returns the number of failures."""
    failures = 0
    for label in dict.fromkeys(PREMIUM_MODELS + MINI_MODELS):
        model, clients = _targets(label, "client1")
        if not clients:
            log(f"  [SKIP] {label} — no API key configured")
        for name, c in clients:
            try:
                _create(name, c, model, False, {"messages": [{"role": "user", "content": "hi"}],
                                                "max_completion_tokens": 16})
                log(f"  [OK] {name} ({label})")
            except Exception as e:
                log(f"  [ERR] {name} ({label}) - {type(e).__name__}: {e}")
                failures += 1
    return failures


def preflight_check():
    """Verify API connections."""
    log("Checking API connections...")
    _check_models()
    log("")


class Question(BaseModel):
    content: str = Field(description="Question text.")
    questionType: Literal["pick", "number", "text", "map"] = Field(description="Question type.")
    correctAnswer: str = Field(description="Correct answer. number: integer string. text: variants separated by ;. map: place as 'Town, Country'.")
    wrongAnswers: Optional[List[str]] = Field(default_factory=list, description="3 fake answers (only for pick type).")


class QuizResponse(BaseModel):
    questions: List[Question]


os.makedirs(OUTPUT_DIR, exist_ok=True)
DEBUG_LOG_FILE = os.path.join(OUTPUT_DIR, f"debug_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.log")


def log(msg):
    timestamp = datetime.now().strftime('%H:%M:%S')
    line = f"[{timestamp}] {msg}"
    print(line)
    with open(DEBUG_LOG_FILE, "a", encoding="utf-8") as f:
        f.write(line + "\n")


PAYWALL_PHRASES = [
    "Zajímají vás další kvalitní článk", "Chcete vědět, co se děje",
    "Odebírejte nejlepší newsletter", "Abyste mohli pokračovat",
    "Tento článek je zamčený", "Předplaťte si", "Přihlaste se pro přístup",
    "Registrujte se zdarma", "Tento obsah je dostupný pouze",
    "Získejte přístup k celému článku", "Vyzkoušejte Premium",
    "Už mám předplatné", "Přihlásit se přes", "Pokračujte ve čtení",
    "Článek je jen pro předplatitele", "Zbytek článku je pouze pro",
    "Odemknout článek", "Celý článek čtěte na", "Premium obsah",
    "Tento článek je placený", "Kupte si digitální předplatné",
]

_GARBAGE_PATTERNS = [
    (re.compile(r"Přejít k obsahu.*?východiska", re.S), ""),
    (re.compile(r"ISSN: \d{4}-\d{4}.*?play", re.S), ""),
    (re.compile(r"(ČTĚTE TAKÉ|MOHLO BY VÁS ZAJÍMAT|DÁLE ČTĚTE|Přečtěte si také).*?(\n|$)", re.IGNORECASE), ""),
    (re.compile(r"Zdroj: [A-Za-z0-9, /\.\-]+"), ""),
    (re.compile(r"(Souhlas s cookies|Používáme cookies|Nastavení cookies).*?(\n|$)", re.IGNORECASE), ""),
    (re.compile(r"(Reklama|Inzerce|Komerční sdělení)\s*", re.IGNORECASE), ""),
    (re.compile(r"\s+"), " "),
]


def clean_garbage(text: str) -> str:
    """Remove known paywall sentences and clutter patterns.

    Paywall phrases are surgically removed (the sentence containing them)
    rather than truncating everything after the first match.
    """
    if not text:
        return ""

    # Remove individual sentences that contain paywall phrases
    for phrase in PAYWALL_PHRASES:
        if phrase not in text:
            continue
        # Walk through all occurrences and blank the surrounding sentence
        parts = text.split(phrase)
        cleaned_parts = []
        for i, part in enumerate(parts):
            if i == 0:
                # Keep everything up to the last sentence boundary before the phrase
                last_dot = max(part.rfind(". "), part.rfind("! "), part.rfind("? "))
                cleaned_parts.append(part[:last_dot + 1] if last_dot > 0 else part)
            else:
                # Skip to the first sentence boundary after the phrase
                first_dot = min(
                    (part.find(". ") if part.find(". ") >= 0 else len(part)),
                    (part.find("! ") if part.find("! ") >= 0 else len(part)),
                    (part.find("? ") if part.find("? ") >= 0 else len(part)),
                )
                cleaned_parts.append(part[first_dot + 2:] if first_dot < len(part) else "")
        text = " ".join(p for p in cleaned_parts if p.strip())

    for pattern, replacement in _GARBAGE_PATTERNS:
        text = pattern.sub(replacement, text)
    return text.strip()


def get_entry_date(entry) -> datetime | None:
    """Extract and parse the publication datetime from an RSS entry."""
    for field in ("published_parsed", "updated_parsed"):
        tp = entry.get(field)
        if tp:
            try:
                return datetime.fromtimestamp(timegm(tp), tz=timezone.utc)
            except Exception:
                pass
    for field in ("published", "updated"):
        raw = entry.get(field, "")
        if raw:
            # Try RFC 2822 first (most RSS feeds)
            try:
                return parsedate_to_datetime(raw)
            except Exception:
                pass
            # Try ISO 8601 (tyden.cz, info.cz, some others)
            try:
                dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt
            except Exception:
                pass
    return None


def is_recent(entry, cutoff: datetime) -> bool:
    """Check if the article was published after the cutoff time."""
    dt = get_entry_date(entry)
    if dt is None:
        # No date available (e.g. denikn.cz) — assume recent since it's in the feed
        return True
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt >= cutoff


SESSION = requests.Session()

_scrape_errors: dict[str, Counter] = {}

_domain_locks: dict[str, threading.Semaphore] = {}
_domain_locks_lock = threading.Lock()


def _get_domain(url: str) -> str:
    """Extract domain from URL."""
    try:
        return url.split("/")[2]
    except (IndexError, AttributeError):
        return "unknown"


def _get_domain_sem(url: str) -> threading.Semaphore:
    """Get or create a per-domain semaphore (max 2 concurrent)."""
    domain = _get_domain(url)
    with _domain_locks_lock:
        if domain not in _domain_locks:
            _domain_locks[domain] = threading.Semaphore(2)
    return _domain_locks[domain]


def _random_headers(url: str) -> dict:
    """Generate realistic browser headers with rotated User-Agent."""
    domain = _get_domain(url)
    return {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "cs-CZ,cs;q=0.9,en;q=0.5",
        "Accept-Encoding": "gzip, deflate",
        "DNT": "1",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-User": "?1",
        "Referer": f"https://{domain}/",
    }


def _track_error(url: str, error_type: str):
    """Record a scrape error for the given URL's domain."""
    domain = _get_domain(url)
    if domain not in _scrape_errors:
        _scrape_errors[domain] = Counter()
    _scrape_errors[domain][error_type] += 1


def _write_wg_conf() -> bool:
    """Decode WG_CONF_BASE64 env var and write wireproxy config file."""
    if not WG_CONF_BASE64:
        return False
    try:
        conf = base64.b64decode(WG_CONF_BASE64).decode()
        # wireproxy expects CIDR notation for addresses (e.g. /32, /128)
        import re as _re
        def _fix_cidr(m):
            addr = m.group(1).strip()
            parts = [a.strip() for a in addr.split(",")]
            fixed = []
            for p in parts:
                if "/" not in p:
                    fixed.append(f"{p}/32" if ":" not in p else f"{p}/128")
                else:
                    fixed.append(p)
            return f"Address = {', '.join(fixed)}"
        conf = _re.sub(r"Address\s*=\s*(.+)", _fix_cidr, conf)
        # wireproxy needs a [Socks5] section to open the SOCKS5 proxy port
        if "[Socks5]" not in conf and "[socks5]" not in conf.lower():
            conf += f"\n\n[Socks5]\nBindAddress = {PROXY_HOST}:{PROXY_PORT}\n"
        with open(WG_CONF_FILE, "w") as f:
            f.write(conf)
        return True
    except Exception as e:
        log(f"  [WARN] Failed to write wg.conf: {e}")
        return False


def start_wireproxy() -> bool:
    """Start wireproxy SOCKS5 tunnel using Cloudflare WARP config."""
    global _wireproxy_active
    if _wireproxy_active:
        return True
    if not _write_wg_conf():
        log("  [INFO] WG_CONF_BASE64 not set, proxy fallback disabled")
        return False

    log("  [INFO] Starting wireproxy tunnel...")
    try:
        subprocess.run(["killall", "wireproxy"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except FileNotFoundError:
        pass
    time.sleep(1)
    try:
        wp_log = os.path.join(OUTPUT_DIR, "wireproxy.log")
        wp_err = open(wp_log, "w")
        subprocess.Popen(
            ["wireproxy", "-c", WG_CONF_FILE],
            stdout=wp_err, stderr=wp_err
        )
    except FileNotFoundError:
        log("  [WARN] wireproxy binary not found, proxy fallback disabled")
        return False

    for _ in range(15):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex((PROXY_HOST, PROXY_PORT)) == 0:
                try:
                    proxies = {"http": PROXY_URL, "https": PROXY_URL}
                    ip = requests.get("http://api.ipify.org", proxies=proxies, timeout=5).text.strip()
                    log(f"  [OK] Wireproxy active, IP: {ip}")
                except Exception:
                    log(f"  [OK] Wireproxy port open")
                _wireproxy_active = True
                return True
        time.sleep(1)

    try:
        with open(os.path.join(OUTPUT_DIR, "wireproxy.log"), "r") as f:
            for line in f.read().strip().split("\n")[:10]:
                log(f"  [WIREPROXY] {line}")
    except Exception:
        pass
    log("  [WARN] Wireproxy failed to start within 15s")
    return False


def _paragraph_text(node) -> str:
    texts = [p.get_text().strip() for p in node.find_all("p")]
    return " ".join(t for t in texts if len(t) > 20)


def _json_ld_body(soup) -> str:
    """articleBody from structured data, if the page publishes it."""
    for script in soup.find_all("script", type="application/ld+json"):
        try:
            stack = [json.loads(script.string or "")]
        except ValueError:
            continue
        while stack:
            item = stack.pop()
            if isinstance(item, list):
                stack.extend(item)
            elif isinstance(item, dict):
                body = item.get("articleBody")
                if isinstance(body, str) and len(body) >= 200:
                    return BeautifulSoup(body, "html.parser").get_text(" ", strip=True)
                stack.extend(item.values())
    return ""


def _extract_html_text(html: str) -> str:
    """Extract article text from HTML content."""
    soup = BeautifulSoup(html, "html.parser")
    text = _json_ld_body(soup)
    if not text:
        for tag in soup.find_all(["script", "style", "nav", "footer", "aside", "header", "form", "iframe"]):
            tag.decompose()
        # Pages often wrap teasers in <article> too, so take the one with the most text
        text = max((_paragraph_text(a) for a in soup.find_all("article")), key=len, default="")
        if len(text) < 500:
            text = max(text, _paragraph_text(soup), key=len)
    return text[:MAX_ARTICLE_CHARS] if MAX_ARTICLE_CHARS else text


_walled_domains: set = set()  # sites that answered with a cookie consent page this run


def _is_consent_wall(requested_url: str, final_url: str) -> bool:
    if "nastaveni-souhlasu" not in final_url:
        return False
    _walled_domains.add(_get_domain(requested_url))
    return True


def scrape_article_text(url: str) -> str:
    """Download and extract raw text from an article URL with proxy fallback."""
    domain = _get_domain(url)

    # Skip domains that are known JS-only SPAs
    if domain in SKIP_SCRAPE_DOMAINS:
        return ""

    headers = _random_headers(url)
    sem = _get_domain_sem(url)

    # Add jitter between requests to same domain
    time.sleep(random.uniform(0.3, 1.0))

    sem.acquire()
    try:
        # Pass 1: direct request
        try:
            res = SESSION.get(url, headers=headers, timeout=SCRAPE_TIMEOUT, allow_redirects=True)
            if res.status_code in (403, 429):
                raise requests.HTTPError(response=res)
            res.raise_for_status()
            if "text/html" not in res.headers.get("Content-Type", ""):
                _track_error(url, "non_html")
                return ""
            if _is_consent_wall(url, res.url):
                _track_error(url, "consent_wall")
                return ""
            return _extract_html_text(res.text)
        except (requests.HTTPError, requests.Timeout, requests.ConnectionError):
            pass

        # Start wireproxy on-demand on first blocked request
        if not _wireproxy_active and WG_CONF_BASE64:
            start_wireproxy()

        if _wireproxy_active:
            try:
                proxies = {"http": PROXY_URL, "https": PROXY_URL}
                res = SESSION.get(url, headers=headers, timeout=SCRAPE_TIMEOUT,
                                  allow_redirects=True, proxies=proxies)
                res.raise_for_status()
                if "text/html" not in res.headers.get("Content-Type", ""):
                    _track_error(url, "non_html")
                    return ""
                if _is_consent_wall(url, res.url):
                    _track_error(url, "consent_wall")
                    return ""
                return _extract_html_text(res.text)
            except requests.Timeout:
                _track_error(url, "timeout_proxy")
                return ""
            except requests.HTTPError as e:
                _track_error(url, f"http_{e.response.status_code}_proxy")
                return ""
            except requests.ConnectionError:
                _track_error(url, "connection_proxy")
                return ""
            except Exception as e:
                _track_error(url, f"{type(e).__name__}_proxy")
                return ""

        # No proxy available, track the original error
        _track_error(url, "blocked_no_proxy")
        return ""
    except Exception as e:
        _track_error(url, type(e).__name__)
        return ""
    finally:
        sem.release()


def _get_rss_content(entry) -> str:
    """Extract the best available content from RSS entry fields."""
    # 1. Try content:encoded (full article HTML — e.g., CNN Prima)
    content_list = entry.get("content", [])
    if content_list:
        for c in content_list:
            value = c.get("value", "")
            if len(value) > 200:
                soup = BeautifulSoup(value, "html.parser")
                return soup.get_text(separator=" ", strip=True)

    # 2. Try summary/description (most feeds have this)
    summary = entry.get("summary", "") or entry.get("description", "")
    if summary:
        # Strip HTML tags if present
        if "<" in summary:
            soup = BeautifulSoup(summary, "html.parser")
            summary = soup.get_text(separator=" ", strip=True)
        return summary.strip()

    return ""


def scrape_single_entry(entry) -> dict | None:
    """Process a single RSS entry into structured content.

    Order: RSS content → HTTP scrape → RSS summary fallback.
    """
    url = entry.get("link", "")
    domain = _get_domain(url)

    # 1. Try RSS content first (free, instant, no HTTP needed)
    rss_content = clean_garbage(_get_rss_content(entry))

    # 2. If RSS carries the whole article, use it directly
    title = entry.get("title", "")
    if len(rss_content) >= FULL_ARTICLE_MIN_CHARS:
        return {"title": title, "content": rss_content[:MAX_ARTICLE_CHARS]}

    # 3. Otherwise download the article, within the per-run cap
    if domain not in SKIP_SCRAPE_DOMAINS | _walled_domains and _take_download_slot():
        scraped = clean_garbage(scrape_article_text(url))
        if len(scraped) >= 200 and len(scraped) > len(rss_content):
            return {"title": title, "content": scraped}

    # 4. Fall back to the RSS teaser
    if len(rss_content) >= 80:
        return {"title": title, "content": rss_content}

    return None


_download_lock = threading.Lock()
_downloads_left = MAX_FULL_ARTICLES


def _take_download_slot() -> bool:
    global _downloads_left
    with _download_lock:
        _downloads_left -= 1
        return _downloads_left >= 0


def _fetch_feed(url: str):
    """Download one RSS feed."""
    res = SESSION.get(url, timeout=SCRAPE_TIMEOUT, headers={
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "application/rss+xml, application/xml, text/xml, */*",
    })
    res.raise_for_status()
    return feedparser.parse(res.content)


_pending_seen_urls: set = set()


SEEN_URLS_FILE = os.path.join(OUTPUT_DIR, "seen_urls.json")


def _load_seen_urls() -> set:
    """Load previously scraped article URLs (kept for 3 days)."""
    try:
        with open(SEEN_URLS_FILE, "r") as f:
            data = json.load(f)
        cutoff = time.time() - 3 * 86400
        # Filter out entries older than 3 days
        fresh = {url: ts for url, ts in data.items() if ts > cutoff}
        return set(fresh.keys())
    except (FileNotFoundError, json.JSONDecodeError):
        return set()


def _save_seen_urls(urls: set):
    """Save scraped article URLs with timestamps."""
    try:
        existing = {}
        try:
            with open(SEEN_URLS_FILE, "r") as f:
                existing = json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            pass
        now = time.time()
        for url in urls:
            if url not in existing:
                existing[url] = now
        # Prune entries older than 3 days
        cutoff = now - 3 * 86400
        pruned = {u: t for u, t in existing.items() if t > cutoff}
        with open(SEEN_URLS_FILE, "w") as f:
            json.dump(pruned, f)
    except Exception:
        pass


def fetch_daily_news() -> str:
    """Download fresh articles from RSS feeds and format them as text."""
    log("[1/6] Downloading fresh articles...")
    cutoff = datetime.now(timezone.utc) - timedelta(hours=SCRAPE_HOURS_BACK)
    log(f"  [INFO] Articles since {cutoff.strftime('%Y-%m-%d %H:%M')} UTC ({SCRAPE_HOURS_BACK}h back)")

    seen_urls = _load_seen_urls()
    log(f"  [INFO] {len(seen_urls)} previously seen article URLs loaded")

    entries_to_scrape = []
    skipped_seen = 0
    queued: set[str] = set()
    with ThreadPoolExecutor(max_workers=SCRAPE_WORKERS) as pool:
        feed_jobs = [(url, pool.submit(_fetch_feed, url)) for url in RSS_FEEDS]
    for url, job in feed_jobs:
        source = url.split("/")[2]
        try:
            feed = job.result()
            recent = [e for e in feed.entries if is_recent(e, cutoff)]
            if MAX_ENTRIES_PER_FEED:
                recent = recent[:MAX_ENTRIES_PER_FEED]
            # Skip articles from previous runs and ones another feed already listed
            fresh = []
            for e in recent:
                link = e.get("link", "")
                if link in seen_urls or link in queued:
                    skipped_seen += 1
                else:
                    queued.add(link)
                    fresh.append(e)
            log(f"  [OK] {source}: {len(fresh)}/{len(feed.entries)} (skipped {len(recent) - len(fresh)} seen)")
            entries_to_scrape.extend(fresh)
        except Exception as e:
            log(f"  [ERR] {source}: {type(e).__name__}: {e}")

    # Spread the download cap evenly across sources
    random.shuffle(entries_to_scrape)
    global _downloads_left
    _downloads_left = MAX_FULL_ARTICLES
    _walled_domains.clear()

    log(f"  [INFO] {len(entries_to_scrape)} new articles to download (skipped {skipped_seen} already seen)")

    _scrape_errors.clear()
    results: list[dict] = []
    seen_hashes: set[str] = set()
    with ThreadPoolExecutor(max_workers=SCRAPE_WORKERS) as pool:
        futures = {pool.submit(scrape_single_entry, e): e for e in entries_to_scrape}
        for future in as_completed(futures):
            result = future.result()
            if not result:
                continue
            # Hash beginning + middle + end for better collision resistance on wire stories
            c = result["content"]
            sample = c[:300] + c[len(c) // 2 : len(c) // 2 + 300] + c[-300:]
            h = hashlib.md5(sample.encode()).hexdigest()
            if h in seen_hashes:
                continue
            seen_hashes.add(h)
            results.append(result)

    if _scrape_errors:
        total_errors = sum(sum(c.values()) for c in _scrape_errors.values())
        log(f"  [INFO] Scrape errors: {total_errors} total across {len(_scrape_errors)} domains:")
        for domain in sorted(_scrape_errors, key=lambda d: sum(_scrape_errors[d].values()), reverse=True):
            log(f"    {domain}: {dict(_scrape_errors[domain])}")

    before = len(results)
    results = _title_dedup(results)
    log(f"  [INFO] {before} articles -> {len(results)} after deduplication (content + title)")

    # Marked as seen only after facts are extracted, so a failed run loses nothing
    _pending_seen_urls.clear()
    _pending_seen_urls.update(e.get("link", "") for e in entries_to_scrape if e.get("link"))

    data = "\n\n".join(f"TITLE: {r['title']}\nCONTENT: {r['content']}\n---" for r in results)
    log(f"  [INFO] {len(data):,} characters gathered")
    return data


def _title_words(title: str) -> set[str]:
    """Normalize title to a word set (lowercase, no punctuation, ignore short words)."""
    words = re.sub(r"[^\w\s]", "", title.lower()).split()
    return {w for w in words if len(w) > 2}


def _title_dedup(articles: list[dict], threshold: float = 0.40) -> list[dict]:
    """Merge articles with similar titles. Combines content, keeps longest title."""
    kept: list[dict] = []
    kept_words: list[set[str]] = []
    for article in articles:
        words = _title_words(article["title"])
        if not words:
            kept.append(article)
            kept_words.append(set())
            continue

        merged = False
        for i, existing_words in enumerate(kept_words):
            if not existing_words:
                continue
            overlap = len(words & existing_words) / len(words | existing_words)
            if overlap >= threshold:
                existing = kept[i]
                if len(article["title"]) > len(existing["title"]):
                    existing["title"] = article["title"]
                if article["content"] not in existing["content"]:
                    combined = existing["content"] + " " + article["content"]
                    existing["content"] = combined[:MAX_ARTICLE_CHARS]
                kept_words[i] = existing_words | words
                merged = True
                break

        if not merged:
            kept.append(article)
            kept_words.append(words)
    return kept


MINI_SYSTEM_PROMPT = """\
You are a precise data analyst. Your ONLY task is to extract hard facts from the text.
The output format is bullet-point Markdown, one fact = one line starting with "- ".
OUTPUT LANGUAGE MUST BE CZECH.

STRICT RULES:
1. Extract ONLY verifiable facts: specific numbers, names, dates, places, results, scores, statistics, prices.
2. ABSOLUTELY NO HALLUCINATIONS. Do not embellish or interpret anything.
   If the text says "fire" - write "fire" (or "požár"), NOT "attack".
   If there is no specific number in the text - DO NOT invent one.
3. PRESERVE EXACT CONTEXT: Who, what, where, when, why, how. Do not abbreviate at the expense of accuracy.
   Wrong: "41 mrtvých v baru ve Švýcarsku"
   Right: "Při požáru v baru Le Constellation v Crans-Montana ve Švýcarsku zahynulo 41 lidí, příčinou byla zábavní pyrotechnika"
4. PRESERVE THE NATURE OF EVENT: Distinguish attack vs accident, fire vs explosion, murder vs death.
5. EVERY FACT MUST BE UNIQUE - do not repeat the same information in different words.
6. Topics: politics, economy, sports, tech, culture, science, society - everything is relevant.
7. Filter ONLY: extreme graphical violence and explicit sexual content.
8. NO introductions, summaries, comments, personal opinions. JUST raw facts.
9. Cover the entire input uniformly from start to finish."""


def extract_facts(raw_text: str) -> str:
    """Extract hard facts from articles via GPT chunking."""
    log("[2/6] Fact Extraction...")
    chunks: list[str] = []
    for i in range(0, len(raw_text), CHUNK_CHARS):
        chunk = raw_text[i : i + CHUNK_CHARS]
        if i + CHUNK_CHARS < len(raw_text):
            sep = chunk.rfind("---")
            if sep > CHUNK_CHARS * 0.5:
                chunk = chunk[: sep + 3]
            else:
                nl = chunk.rfind("\n")
                if nl > CHUNK_CHARS * 0.7:
                    chunk = chunk[:nl]
        chunks.append(chunk)

    log(f"  [INFO] {len(chunks)} chunk(s) - starting parallel extraction...")

    def process_chunk(idx, chunk):
        resp, client_name, _ = llm_call(
            MINI_MODELS,
            messages=[
                {"role": "system", "content": MINI_SYSTEM_PROMPT},
                {"role": "user", "content": f"Extract ALL facts.\n\nDATA:\n{chunk}"},
            ],
            max_completion_tokens=16_000,
        )
        content = resp.choices[0].message.content
        if resp.usage:
            _mini_token_usage[client_name] += resp.usage.total_tokens
        log(f"  [OK] Chunk {idx}/{len(chunks)} completed.")
        return content

    all_facts: list[str] = ["" for _ in chunks]
    with ThreadPoolExecutor(max_workers=min(10, len(chunks))) as pool:
        futures = {pool.submit(process_chunk, idx, chunk): idx for idx, chunk in enumerate(chunks, 1)}
        for future in as_completed(futures):
            idx = futures[future]
            try:
                all_facts[idx - 1] = future.result()
            except Exception as e:
                log(f"  [ERR] Chunk {idx} error: {e}")

    merged = "\n\n".join(filter(None, all_facts))
    log(f"  [INFO] Facts: {len(merged):,} total characters after extraction.")
    return merged



CATEGORIZE_SYSTEM_PROMPT = """\
You are a news editor preparing material for a pub quiz. Your task is to take a raw list of facts and produce a STRUCTURED, CATEGORIZED, DEDUPLICATED summary.

OUTPUT LANGUAGE: CZECH.

PROCESS:
1. Read ALL input facts from start to finish.
2. Remove exact duplicates and near-duplicates (same event described differently — keep the most detailed version).
3. Assign each fact to exactly one category.
4. Within each category, sort facts by IMPACT and INTERESTINGNESS:
   - TOP: Events affecting many people, shocking statistics, viral/bizarre incidents, major decisions, record-breaking numbers.
   - BOTTOM: Routine events, minor updates, expected outcomes.

MANDATORY CATEGORIES (use all that have facts):
## POLITIKA
## EKONOMIKA
## SPORT
## TECHNOLOGIE
## KULTURA A MÉDIA
## VĚDA A ZDRAVÍ
## SPOLEČNOST A KRIMINALITA
## SVĚT

FORMAT:
- Use Markdown headers (##) for categories.
- Each fact is one bullet point starting with "- ".
- Keep ALL meaningful facts — do NOT summarize or shorten them. Preserve names, numbers, places, dates.
- Merge duplicates by combining details into one richer bullet point.
- If a fact contains multiple distinct pieces of information, keep them together.

RULES:
- NO hallucinations. Do not add any information that is not in the input.
- NO commentary, no introductions, no conclusions.
- Preserve the EXACT nature of events (fire ≠ attack, death ≠ murder, resignation ≠ firing).
- Every fact from the input must appear in the output (unless it's a duplicate)."""


def _merge_categorized_chunks(chunk_results: list[str]) -> str:
    """Merge multiple categorized outputs by concatenating facts under each category header.
    
    Flexibly handles various LLM output formats:
    - Headers: ## Title, # Title, ### Title, **Title**, ALL CAPS TITLE
    - Bullets: - fact, * fact, • fact, 1. fact, 1) fact
    Falls back to raw concatenation if parsing finds nothing.
    """
    categories: OrderedDict[str, list[str]] = OrderedDict()
    current_cat = "## OSTATNÍ"
    
    # Regex for detecting headers
    header_re = re.compile(
        r"^(?:#{1,4}\s+(.+?)#*\s*$|"               # ## Header ## or ## Header
        r"\*\*\s*(.+?)\s*\*\*\s*$|"                  # **Header**
        r"([A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ ]{5,})\s*:?\s*$)"    # ALL CAPS HEADER (Czech)
    )
    # Regex for detecting bullet points
    bullet_re = re.compile(r"^\s*(?:[-*•–]|\d+[.)]\s)\s*(.+)")
    
    for chunk_text in chunk_results:
        for line in chunk_text.split("\n"):
            stripped = line.strip()
            if not stripped:
                continue
            
            # Try header match
            header_match = header_re.match(stripped)
            if header_match:
                cat_name = next((g for g in header_match.groups() if g is not None), "").strip()
                if cat_name:
                    current_cat = f"## {cat_name.upper()}"
                    if current_cat not in categories:
                        categories[current_cat] = []
                    continue
            
            # Try bullet match
            bullet_match = bullet_re.match(stripped)
            if bullet_match:
                fact_text = bullet_match.group(1).strip()
                if len(fact_text) > 10:
                    if current_cat not in categories:
                        categories[current_cat] = []
                    categories[current_cat].append(f"- {fact_text}")
    
    # Dedup within each category
    result_lines = []
    for cat, facts in categories.items():
        seen = set()
        unique_facts = []
        for fact in facts:
            normalized = fact.lower().strip()
            if normalized not in seen:
                seen.add(normalized)
                unique_facts.append(fact)
        if unique_facts:
            result_lines.append(f"\n{cat}")
            result_lines.extend(unique_facts)
    
    merged = "\n".join(result_lines)
    
    # Fallback: if parser found almost nothing, just concatenate raw chunks
    total_input_lines = sum(1 for c in chunk_results for l in c.split("\n") if l.strip())
    parsed_facts = sum(1 for l in result_lines if l.strip().startswith("- "))
    
    if parsed_facts < total_input_lines * 0.1 and total_input_lines > 20:
        log(f"  [WARN] Parser only found {parsed_facts}/{total_input_lines} lines — format mismatch, using raw concatenation")
        return "\n\n---\n\n".join(chunk_results)
    
    return merged


CATEGORY_KEYWORDS = {
    "SPORT": {
        "fotbal", "hokej", "tenis", "liga", "zápas", "gól", "trenér", "hráč", "hráčka",
        "olymp", "fifa", "uefa", "extraliga", "bundesliga", "premier", "champions",
        "mistrovství", "medaile", "semifinále", "finále", "čtvrtfinále", "turnaj",
        "skóre", "výhra", "prohra", "remíza", "branky", "brankář", "střelec",
        "atletika", "plavání", "lyžování", "biatlon", "formule", "moto", "cyklisti",
        "basketbal", "volejbal", "handball", "florbal", "baseball", "golf",
        "sparťan", "slávista", "plzeň", "baník", "sparta", "slavia", "bohemians",
        "nhl", "nba", "f1", "wta", "atp", "ufc", "boxing", "mma",
        "reprezentace", "národní tým", "přestup", "draft", "playoff",
        "stadion", "olympiáda", "paralymp", "sport", "sportov",
    },
    "POLITIKA": {
        "vláda", "ministr", "ministerstvo", "parlament", "zákon", "prezident",
        "volby", "strana", "poslanec", "senát", "sněmovna", "koalice", "opozice",
        "premiér", "kancléř", "politický", "politika", "mandát", "hlasování",
        "referendum", "novela", "ústavní", "legislativ", "vyhlášk",
        "babiš", "fiala", "pavel", "zeman", "ano", "spd", "motorist",
        "piráti", "stan", "ods", "top09", "čssd", "ksčm",
        "zastupitel", "starosta", "hejtman", "radnice", "radní",
    },
    "EKONOMIKA": {
        "miliard", "milion", "inflace", "hdp", "banka", "akcie", "burza",
        "kurz", "firma", "export", "import", "daň", "rozpočet", "cena",
        "ekonomika", "ekonomický", "tržby", "zisk", "ztráta", "dluh",
        "úrok", "hypotéka", "investice", "investor", "startup",
        "čnb", "ecb", "fed", "koruna", "euro", "dolar",
        "nezaměstnanost", "mzda", "plat", "důchod", "obchod",
        "energi", "plyn", "ropa", "benzín", "nafta", "elektřin",
        "nemovitost", "bydlení", "nájem", "reality",
    },
    "TECHNOLOGIE": {
        "ai", "umělá inteligence", "aplikace", "software", "hardware",
        "google", "apple", "microsoft", "meta", "amazon", "tesla", "nvidia",
        "startup", "digitální", "kyber", "robot", "procesor", "čip",
        "internet", "online", "web", "cloud", "blockchain", "krypto",
        "bitcoin", "openai", "chatgpt", "smartphone", "iphone", "android",
        "technolog", "inovace", "patent", "vývoj", "programátor",
        "sociální síť", "facebook", "instagram", "tiktok", "twitter",
        "5g", "satelit", "spacex", "raketa", "databáz", "algorit",
    },
    "KULTURA A MÉDIA": {
        "film", "herec", "herečka", "režisér", "koncert", "festival",
        "kniha", "muzeum", "výstava", "galerie", "divadlo", "opera",
        "seriál", "album", "kapela", "zpěvák", "zpěvačka", "hudba",
        "oscar", "český lev", "grammy", "cena", "nominace",
        "netflix", "hbo", "disney", "kino", "premiéra", "předpremiér",
        "fotograf", "malíř", "sochař", "umělec", "umění",
        "bestseller", "spisovatel", "nakladatel", "vydavatel",
        "komiks", "anime", "podcast", "youtuber", "influencer",
        "televizní", "televize", "rozhlas", "rádio", "média",
    },
    "VĚDA A ZDRAVÍ": {
        "studie", "vědci", "výzkum", "nasa", "esa", "rakovina",
        "léčba", "lék", "vakcína", "klima", "vesmír", "dinosaur",
        "experiment", "objev", "patent", "laborato", "univerzit",
        "nemocnice", "pacient", "lékař", "operace", "transplant",
        "epidemi", "pandemi", "virus", "baktéri", "antibiot",
        "psycholog", "psychiatr", "deprese", "zdraví", "zdravotn",
        "fosíli", "archeolog", "evoluce", "genom", "dna", "gen",
        "klimatick", "emise", "uhlík", "teplota", "počasí",
        "asteroid", "planeta", "hvězda", "galaxie", "teleskop",
    },
    "SPOLEČNOST A KRIMINALITA": {
        "policie", "policist", "nehoda", "soud", "trest", "vězení",
        "požár", "záchrana", "hasič", "migrace", "uprchlík", "protest",
        "kriminalit", "vražda", "krádež", "loupež", "podvod", "korupce",
        "obžalovan", "odsouzen", "zatčen", "obviněn", "vyšetřován",
        "nehoda", "havárie", "výbuch", "exploze", "záplava", "povodeň",
        "demonstrace", "stávka", "žhářství", "vandalismus",
        "drog", "dealer", "pašování", "organizovan", "mafie",
        "záchranář", "ambulance", "zranění", "oběť", "přepadení",
        "smrtelná", "tragédie", "katastrofa", "evakuace",
    },
    "SVĚT": {
        "usa", "rusko", "ukrajina", "nato", "eu", "čína", "válka",
        "summit", "ambasád", "diplomat", "trump", "putin", "zelenskyj",
        "írán", "izrael", "palestin", "gaza", "hamás", "hizballáh",
        "afghánistán", "severní korea", "pchjongjang", "kimčongun",
        "pentagon", "kreml", "bílý dům", "kongres", "senát",
        "sankce", "embargo", "příměří", "mírová", "jednání",
        "unie", "aliance", "pakt", "smlouva", "rezoluce", "osn",
        "uprchlíci", "humanitární", "pomoc", "krize",
        "biden", "macron", "scholz", "merkel", "orbán",
        "blízký východ", "asie", "afrika", "latinská amerika",
    },
}


def _categorize_by_keywords(facts: list[str]) -> tuple[dict[str, list[str]], list[str]]:
    """Assign facts to categories using keyword matching.

    Returns (categorized dict, unmatched list).
    """
    categorized: dict[str, list[str]] = {cat: [] for cat in CATEGORY_KEYWORDS}
    unmatched: list[str] = []

    for fact in facts:
        fact_lower = fact.lower()
        best_cat = None
        best_score = 0

        for cat, keywords in CATEGORY_KEYWORDS.items():
            score = sum(1 for kw in keywords if kw in fact_lower)
            if score > best_score:
                best_score = score
                best_cat = cat

        if best_cat and best_score > 0:
            categorized[best_cat].append(fact)
        else:
            unmatched.append(fact)

    return categorized, unmatched


def _categorize_unmatched_llm(unmatched: list[str]) -> dict[str, list[str]]:
    """Send unmatched facts to the mini model for categorization (single API call)."""
    if not unmatched:
        return {}

    categories_list = ", ".join(CATEGORY_KEYWORDS.keys())
    prompt = (
        f"Assign each fact to exactly one of these categories: {categories_list}\n\n"
        f"Output format — use ## headers and - bullets:\n"
        f"## CATEGORY NAME\n- fact\n- fact\n\n"
        f"Facts to categorize:\n" + "\n".join(f"- {f}" for f in unmatched)
    )

    try:
        resp, client_name, _ = llm_call(
            MINI_MODELS,
            messages=[
                {"role": "system", "content": "You are a news categorizer. Assign each fact to exactly one category. Output in Markdown with ## headers and - bullets. CZECH language."},
                {"role": "user", "content": prompt},
            ],
            max_completion_tokens=16_000,
        )
        content = resp.choices[0].message.content or ""
        if resp.usage:
            _mini_token_usage[client_name] += resp.usage.total_tokens

        # Strip markdown code fences
        content = re.sub(r"^```(?:markdown|md)?\s*\n?", "", content)
        content = re.sub(r"\n?```\s*$", "", content)

        # Parse the response into categories
        result: dict[str, list[str]] = {}
        current_cat = None
        for line in content.split("\n"):
            line = line.strip()
            if line.startswith("## "):
                current_cat = line[3:].strip().upper()
            elif line.startswith("- ") and current_cat:
                if current_cat not in result:
                    result[current_cat] = []
                result[current_cat].append(line[2:].strip())

        log(f"  [OK] LLM categorized {len(unmatched)} unmatched facts into {len(result)} categories")
        return result
    except Exception as e:
        log(f"  [WARN] LLM categorization of unmatched facts failed: {e}")
        return {"SVĚT": unmatched}  # Fallback: dump into SVĚT


def _dedup_category_facts(facts: list[str], threshold: float = 0.55) -> list[str]:
    """Deduplicate facts within a category using Jaccard similarity."""
    if not facts:
        return facts

    kept: list[tuple[set[str], str]] = []
    stop = {"kdo", "kde", "kdy", "jak", "jaký", "jaká", "jaké", "který", "která",
            "které", "kolik", "byl", "byla", "bylo", "pro", "při", "pod",
            "nad", "mezi", "nebo", "ale", "tak", "již", "jen", "ještě"}

    for fact in facts:
        words = {w for w in re.sub(r"[^\w\s]", "", fact.lower()).split()
                 if len(w) > 2 and w not in stop}
        if not words:
            kept.append((set(), fact))
            continue

        is_dup = False
        for existing_words, _ in kept:
            if existing_words:
                overlap = len(words & existing_words) / len(words | existing_words)
                if overlap >= threshold:
                    is_dup = True
                    break
        if not is_dup:
            kept.append((words, fact))

    return [fact for _, fact in kept]


def categorize_facts(raw_facts: str) -> str:
    """Hybrid categorization: Python keywords first, the mini model for unmatched."""
    log("[3/6] Categorizing & Prioritizing Facts (hybrid)...")

    # Parse bullet facts from extraction output
    facts = []
    for line in raw_facts.split("\n"):
        line = line.strip()
        if line.startswith("- "):
            facts.append(line[2:].strip())

    if not facts:
        log("  [WARN] No bullet facts found in input, using raw text.")
        return raw_facts

    log(f"  [INFO] {len(facts)} facts to categorize...")

    # Pass 1: Python keyword matching (instant)
    categorized, unmatched = _categorize_by_keywords(facts)
    matched_count = sum(len(v) for v in categorized.values())
    log(f"  [OK] Keywords matched {matched_count}/{len(facts)} facts, {len(unmatched)} unmatched")

    # Pass 2: the mini model for unmatched (one small API call)
    if unmatched:
        log(f"  [INFO] Sending {len(unmatched)} unmatched facts to {MINI_MODEL}...")
        llm_results = []
        for i in range(0, len(unmatched), 150):
            llm_results.extend(_categorize_unmatched_llm(unmatched[i : i + 150]).items())

        # Merge LLM results into main categories
        for cat, cat_facts in llm_results:
            # Map LLM category names to our standard names
            matched_key = None
            for key in categorized:
                if key in cat or cat in key:
                    matched_key = key
                    break
            if matched_key:
                categorized[matched_key].extend(cat_facts)
            else:
                # Unknown category from LLM — dump into SVĚT
                categorized["SVĚT"].extend(cat_facts)

    # Deduplicate within each category
    for cat in categorized:
        categorized[cat] = _dedup_category_facts(categorized[cat])

    # Keep the premium model's input within budget, trimming all categories evenly
    size = sum(len(f) + 3 for facts_ in categorized.values() for f in facts_)
    if size > MAX_SUMMARY_CHARS:
        share = MAX_SUMMARY_CHARS / size
        for cat, cat_facts in categorized.items():
            keep = int(len(cat_facts) * share)
            picked = sorted(random.sample(range(len(cat_facts)), keep))
            categorized[cat] = [cat_facts[i] for i in picked]
        log(f"  [INFO] Facts trimmed from {size:,} to about {MAX_SUMMARY_CHARS:,} characters")

    # Build output in same format as before
    output_lines = []
    total_facts = 0
    category_count = 0
    for cat in CATEGORY_KEYWORDS:
        cat_facts = categorized.get(cat, [])
        if cat_facts:
            output_lines.append(f"## {cat}")
            for fact in cat_facts:
                output_lines.append(f"- {fact}")
            output_lines.append("")
            total_facts += len(cat_facts)
            category_count += 1

    log(f"  [OK] {total_facts} facts in {category_count} categories")

    # Sanity check: if we lost too much data, fall back to raw facts
    if total_facts < 50:
        log(f"  [WARN] Only {total_facts} facts survived — too few, using raw facts")
        return raw_facts

    return "\n".join(output_lines)



def _build_quiz_prompt():
    now = datetime.now()
    return f"""\
You are a creator of a DIFFICULT pub quiz for smart people. Today's date is {now.strftime("%d. %m. %Y")}. 

The input contains CATEGORIZED FACTS from today's news, organized by category (## headers) with the most impactful facts listed first in each category. USE THIS STRUCTURE — pick questions from ALL categories.

═══════════════════════════════════════════════
★★★ CRITICAL: FULL COVERAGE ★★★
═══════════════════════════════════════════════
You MUST read the ENTIRE input from start to finish BEFORE generating any questions.
DO NOT generate questions while reading — first read everything, then pick the best facts.

The facts are organized into CATEGORIES with ## headers. You MUST use facts from ALL categories, not just the first few.

MANDATORY PROCESS:
1. Read ALL categories and ALL facts completely.
2. From EACH category, identify the most surprising/specific facts with concrete details (numbers, names, places).
3. Ensure you have candidate questions from every category before writing anything.
4. Write questions, distributing them evenly across categories.

QUANTITIES (strictly follow!):
- EXACTLY {NUM_PICK}x "pick" (multiple choice from 4 options) - do these FIRST.
- EXACTLY {NUM_OPEN} open questions, made of:
  - up to {MAX_TEXT}x "text" (player types a short answer)
  - up to {MAX_MAP}x "map" (player clicks the place on a world map)
  - "number" (answer is an integer) for all the rest
- "text" and "map" are ceilings. Use one only when the facts give a really good question, otherwise write a "number" question.
- TOTAL {NUM_PICK + NUM_OPEN} questions.

FORMAT:
- pick: correctAnswer + exactly 3 believable wrongAnswers.
- number: correctAnswer is an INTEGER as a string (no decimals!). wrongAnswers = [].
- text: correctAnswer holds 1 to 5 equally correct spellings separated by ";", each at most 20 characters. wrongAnswers = [].
- map: correctAnswer is the place as "Town or landmark, Country" in Czech. wrongAnswers = [].

RULES FOR TEXT QUESTIONS:
- Only names of people, places, organisations, works and unambiguous terms. NEVER numbers, dates, times or yes/no.
- The question must make clear what to type (first name, surname, full name, abbreviation...).
- The answer is in the basic form (1st case). Capital letters and diacritics do not matter, do not list such variants.

RULES FOR MAP QUESTIONS:
- The answer is one precise point: a town, village, building or landmark. NEVER a country, region, river or sea.
- The question asks where something happened or stands and MUST NOT name that place.
- Players know the answer only roughly, so prefer places with a clear story in the facts.

═══════════════════════════════════════════════
CATEGORY BALANCE (MANDATORY — VIOLATION = FAILURE):
═══════════════════════════════════════════════
You MUST cover AT LEAST 6 different categories out of these 8:
  sport, politics, economy, tech, culture/media, science, society/crime, world

HARD LIMITS:
- MAX 4 questions from any single category.
- MIN 1 question from at least 6 categories.
- PRIORITIZE events with large public impact: widely discussed stories, shocking statistics, major decisions affecting many people, viral/bizarre incidents. These make the best quiz questions because players are likely to have heard about them but not remember the details.
- Do NOT exhaust your question budget on war/politics/economy alone. Spread it out.

═══════════════════════════════════════════════
DIFFICULTY:
═══════════════════════════════════════════════
Questions MUST be HARD. Goal: average person answers max 30-40% correctly.
A good question requires knowledge of a SPECIFIC detail from the text that a normal person wouldn't know.

★ BANNED QUESTION TYPES (generating a single one is a FATAL FAILURE):

1. SELF-ANSWERING QUESTIONS (answer is in the question):
   ✗ "Which CZECH team beat the Japanese?" -> "Czech team" (answer IS in the question!)
   ✓ "Which team won the friendly para ice hockey match against Japan?" -> "Czechia" (wrongAnswers: Canada, Finland, Sweden)

2. BINARY / TRIVIAL QUESTIONS (can be deduced logically):
   ✗ "Who won the Slavia-Sparta derby?" -> only 2 real options
   ✓ "What was the final score of the Prague football derby?" -> "2:1" (wrongAnswers: 1:0, 3:2, 0:0)

3. GENERALLY KNOWN QUESTIONS (everyone knows without reading news):
   ✗ "Who is the US president?" -> trivial
   ✓ "What percentage of tariffs did the US impose on Chinese goods?" -> specific number

4. VAGUE / TOO BROAD QUESTIONS:
   ✗ "Which country is facing problems?" -> too vague
   ✓ "In which Swiss town did the deadly nightclub fire break out?" -> specific detail

★ HOW TO CREATE A GOOD QUESTION:
- Ask for a SPECIFIC detail: person's name, place name, exact number, specific result.
- Ask about secondary details, not WHAT happened, but WHERE, WHEN, AT WHAT COST.

═══════════════════════════════════════════════
★★★ MANDATORY: FULL CONTEXT IN EVERY QUESTION ★★★
═══════════════════════════════════════════════
Every question MUST be self-contained. A reader who hasn't seen the news must understand WHAT DOMAIN the question is about just from reading it.

REQUIRED CONTEXT (include whichever apply):
- SPORT: Always name the specific sport/discipline (football, ice hockey, tennis, biathlon...) and competition/league if relevant.
- POLITICS: Name the country or institution.
- ECONOMY: Name the company, sector, or country.
- SCIENCE/TECH: Name the field or technology.
- CULTURE: Name the medium (film, book, music, TV...).
- CRIME/SOCIETY: Name the city/region and type of event.

★ EXAMPLES:
  ✗ "Jaké bylo skóre zápasu Sparta vs Plzeň?" (which sport??)
  ✓ "Jaké bylo skóre fotbalového zápasu Sparta vs Plzeň v české lize?"

  ✗ "Kdo vyhrál turnaj v Indian Wells?" (which sport??)
  ✓ "Kdo vyhrál tenisový turnaj WTA v Indian Wells?"

  ✗ "Kolik lidí zemřelo při útoku?" (where? what kind?)
  ✓ "Kolik lidí zemřelo při raketovém útoku na Charkov na Ukrajině?"

  ✗ "Jaký výsledek měl zápas s Finskem?" (what sport? what competition?)
  ✓ "Jakým výsledkem skončil zápas české hokejové reprezentace s Finskem na Channel One Cupu?"

★ EVERY QUESTION STANDS ALONE. The game shows questions one at a time, in random order.
  NEVER refer to another question or to something not stated in this one ("těchto", "z nich", "zmíněný").
  ✗ "Kolik z těchto dronů Ukrajina zneškodnila?"
  ✓ "Rusko v noci vyslalo na Ukrajinu 229 dronů. Kolik jich ukrajinská obrana zneškodnila?"

★ THE QUESTION MUST AGREE WITH ITS ANSWERS.
  ✗ "Jaký náskok má Sparta na vedoucí Slavii?" (Slavia leads, so Sparta has a deficit: "Jakou ztrátu")
  ✗ "Který americký politik řekl..." with four British politicians as options

QUALITY RULES:
- FACTUAL ACCURACY is CRITICAL. Do not mix up sports, names, disciplines.
- NO YEARS IN QUESTIONS: Questions are daily, so current year is implied.
- NO DUPLICATES: Each question MUST be about a different topic/event.

RULES FOR PICK QUESTIONS:
- All 4 answers MUST be BELIEVABLE.
- NEVER use answers that logically make no sense in the context.
- Correct + wrong answers must be from the SAME category (footballers, cities, etc.).

RULES FOR NUMBER QUESTIONS:
- Answer is an INTEGER as string. wrongAnswers = [].
- BANNED: 0, 1, 2 (trivial) and over 100 000 (unguessable).
- IDEAL range: 3 - 100 000. Age, score, percentages, prices in thousands, attendance.

STYLE & LANGUAGE:
- ALL EXPORTED QUESTIONS AND ANSWERS MUST BE STRICTLY IN CZECH LANGUAGE.
- Concise, human, with humor where appropriate.
- No parentheses, no references to "article" or "text".
- MAXIMUM 150 CHARACTERS per question. If longer, rephrase to be shorter.
- ABSOLUTELY BANNED PHRASES in questions: "podle titulku", "podle textu", "dle textu", "podle článku", "v textu", "v článku", "titulkem". Questions must be SELF-CONTAINED — the reader has NO article. Write as if asking a pub quiz question to someone who reads news.

FINAL CHECK (perform before submitting!):
1. Is the answer enclosed right in the text of the question? -> YES means delete it.
2. Could an average person guess it without reading news? -> YES means delete it.
3. Does the question realistically have only 2 possible answers? -> YES means rephrase it.
4. Do I have questions from at least 6 different categories? -> NO means replace duplicates from overrepresented categories.
5. Can the reader tell the domain/sport/country/field from the question alone? -> NO means add the missing context.
6. Does the question contain "podle", "dle", "v textu", "v článku"? -> YES means rewrite it as a standalone question.
7. Is the question longer than 150 characters? -> YES means shorten it."""


def _question_words(text: str) -> set[str]:
    """Normalize question into a set of words for semantic deduplication."""
    words = re.sub(r"[^\w\s]", "", text.lower()).split()
    stop = {"kdo", "kde", "kdy", "jak", "jaký", "jaká", "jaké", "který", "která",
            "které", "kolik", "byl", "byla", "bylo", "pro", "při", "pod",
            "nad", "mezi", "nebo", "ale", "tak", "již", "jen", "ještě"}
    return {w for w in words if len(w) > 2 and w not in stop}


def _fold(text: str) -> str:
    """Lowercase without diacritics, the way the game compares text answers."""
    decomposed = unicodedata.normalize("NFD", text.lower())
    return " ".join("".join(c for c in decomposed if not unicodedata.combining(c)).split())


def _text_variants(answer: str) -> list[str]:
    """Accepted spellings the API will take, or [] when the answer is unusable."""
    variants: dict[str, str] = {}
    for part in answer.split(";"):
        part = " ".join(part.split())
        if part and len(part) <= 20 and not any(c.isdigit() for c in part):
            variants.setdefault(_fold(part), part)
    return list(variants.values())[:5]


_geocode_cache: dict[str, str | None] = {}


def _geocode(place: str) -> str | None:
    """'lat,lng' of a town or landmark from OpenStreetMap. Models cannot be trusted with coordinates."""
    if place in _geocode_cache:
        return _geocode_cache[place]
    result = None
    try:
        time.sleep(1.1)  # Nominatim allows one request per second
        res = requests.get(
            "https://nominatim.openstreetmap.org/search",
            params={"q": place, "format": "jsonv2", "limit": 1},
            headers={"User-Agent": "daily-quiz-bot/1.0"}, timeout=15,
        )
        res.raise_for_status()
        hits = res.json()
        too_big = {"continent", "country", "state", "region", "county", "ocean", "sea", "river", "archipelago"}
        if hits and hits[0].get("addresstype") not in too_big:
            result = f"{float(hits[0]['lat']):.5f},{float(hits[0]['lon']):.5f}"
    except Exception as e:
        log(f"  [WARN] Geocoding '{place}' failed: {type(e).__name__}: {e}")
        return None
    _geocode_cache[place] = result
    return result


REVIEW_SYSTEM_PROMPT = """\
You proofread Czech pub quiz questions. Each is shown to players ALONE, in random order, with no article.
Flag a question only if it has one of these defects:
1. It cannot be understood alone: it refers to something it never states, or does not say which event is meant.
2. It contradicts itself, e.g. asks about a lead ("náskok") over whoever is in first place.
3. It does not match its answers, e.g. asks for an American but the options are British.
4. Broken Czech that changes or hides the meaning.
The news is recent and may be newer than your knowledge. NEVER flag a question because you cannot verify its facts
or because an answer surprises you. Hard questions are wanted.
Return the flagged questions with their number and a short reason. Return an empty list if all are fine."""


class Defect(BaseModel):
    number: int
    reason: str


class ReviewResponse(BaseModel):
    defects: List[Defect]


def _review_questions(questions: list[dict]) -> list[dict]:
    """Drop questions a proofreading pass finds broken. Keeps all of them if the pass fails."""
    if not questions:
        return questions
    listing = "\n".join(
        json.dumps({"number": i, "question": q["content"], "type": q["questionType"],
                    "correct": q["correctAnswer"], "wrong": q.get("wrongAnswers") or []}, ensure_ascii=False)
        for i, q in enumerate(questions, 1)
    )
    try:
        resp, client_name, _ = llm_call(
            PREMIUM_MODELS, preferred="client2", parse=True, budgeted=True,
            messages=[
                {"role": "system", "content": REVIEW_SYSTEM_PROMPT},
                {"role": "user", "content": listing},
            ],
            response_format=ReviewResponse,
            max_completion_tokens=8_000,
        )
    except Exception as e:
        log(f"  [WARN] Question review failed, keeping all: {e}")
        return questions
    if resp.usage:
        _token_usage[client_name] += resp.usage.total_tokens
    defects = {d.number: d.reason for d in resp.choices[0].message.parsed.defects}
    for number, reason in defects.items():
        if 1 <= number <= len(questions):
            log(f"  [WARN] Blocked (review: {reason}): {questions[number - 1]['content'][:80]}")
    return [q for i, q in enumerate(questions, 1) if i not in defects]


def _validate_questions(questions: list[dict]) -> list[dict]:
    """Filter out duplicate and low-quality questions."""
    seen_contents: set[str] = set()
    seen_answers: set[str] = set()
    kept_questions: list[tuple[set[str], dict]] = []
    valid: list[dict] = []

    nsfw_pattern = re.compile(
        r"\b(?:kure?v|p[ií]č|mrd|jeb|hovn|srát|srač|čurák|kokot|úchyl|porno|vražedn|sebevraž|znásiln)\b",
        re.IGNORECASE
    )

    # Banned phrases that reference source text
    article_ref_pattern = re.compile(
        r"podle (titulku|textu|článku)|dle (textu|článku)|v textu|v článku|titulkem",
        re.IGNORECASE
    )

    # Questions are played one at a time, so they cannot point back at each other
    back_ref_pattern = re.compile(r"\b(těchto|těmto|těmito|zmíněn\w*|zmiňovan\w*|uveden(ý|á|é|ého|ém|ých))\b",
                                  re.IGNORECASE)

    for q in questions:
        # 0a) NSFW check
        if nsfw_pattern.search(q["content"]):
            log(f"  [WARN] Blocked (NSFW filter): {q['content'][:60]}...")
            continue

        # 0b) Article reference check
        if article_ref_pattern.search(q["content"]):
            log(f"  [WARN] Blocked (article ref): {q['content'][:60]}...")
            continue

        if back_ref_pattern.search(q["content"]):
            log(f"  [WARN] Blocked (refers elsewhere): {q['content'][:60]}...")
            continue

        # 0c) Length check (max 150 chars)
        if len(q["content"]) > 150:
            log(f"  [WARN] Blocked (too long, {len(q['content'])} chars): {q['content'][:60]}...")
            continue

        # 1) Exact textual duplication
        normalized = re.sub(r"\s+", " ", q["content"].lower().strip())
        if normalized in seen_contents:
            log(f"  [WARN] Duplicate (text): {q['content'][:60]}...")
            continue
        seen_contents.add(normalized)

        # 2) Semantic duplication (Jaccard similarity)
        q_words = _question_words(q["content"])
        is_semantic_dup = False
        if q_words:
            for existing_words, existing_q in kept_questions:
                if not existing_words:
                    continue
                overlap = len(q_words & existing_words) / len(q_words | existing_words)
                if overlap >= 0.55:
                    log(f"  [WARN] Duplicate (semantic): '{q['content'][:40]}' ~ '{existing_q['content'][:40]}'")
                    is_semantic_dup = True
                    break
        if is_semantic_dup:
            continue

        # 3) Answer duplication
        answer_key = f"{q['questionType']}:{q['correctAnswer'].strip().lower()}"
        if answer_key in seen_answers:
            log(f"  [WARN] Duplicate (answer '{q['correctAnswer']}'): {q['content'][:60]}...")
            continue
        seen_answers.add(answer_key)

        # 4) Pick format validation
        if q["questionType"] == "pick":
            wa = q.get("wrongAnswers", [])
            if not wa or len(wa) != 3:
                log(f"  [WARN] Invalid Pick format ({len(wa or [])} wrong answers): {q['content'][:60]}...")
                continue
            # Check correct answer not duplicated in wrong answers
            ca_lower = q["correctAnswer"].strip().lower()
            if ca_lower in {w.strip().lower() for w in wa}:
                log(f"  [WARN] Correct answer duplicated in wrongAnswers: {q['content'][:60]}...")
                continue

        # 5) Number format validation
        if q["questionType"] == "number":
            try:
                num = float(q["correctAnswer"])
                q["correctAnswer"] = str(int(round(num)))
                num_int = int(q["correctAnswer"])
                if num_int < 3 or num_int > 100_000:
                    log(f"  [WARN] Number out of bounds ({num_int}): {q['content'][:60]}...")
                    continue
            except (ValueError, TypeError):
                log(f"  [WARN] Number cannot be parsed: {q['correctAnswer']}")
                continue

        # 5b) Text and map checks. One invalid question makes the API reject the whole batch.
        if q["questionType"] == "text":
            variants = _text_variants(q["correctAnswer"])
            if not variants or any(_fold(v) in _fold(q["content"]) for v in variants if len(v) > 2):
                log(f"  [WARN] Unusable text answer '{q['correctAnswer']}': {q['content'][:60]}...")
                continue
            q["correctAnswer"] = ";".join(variants)
        if q["questionType"] == "map" and not q.get("place"):
            place = q["correctAnswer"].strip()
            name = _fold(place.split(",")[0])
            coords = None if name in _fold(q["content"]) else _geocode(place)
            if not coords:
                log(f"  [WARN] Unusable map place '{place}': {q['content'][:60]}...")
                continue
            q["place"], q["correctAnswer"] = place, coords

        # 6) Self-answering check: if correctAnswer appears verbatim in the question
        if q["correctAnswer"].lower() in q["content"].lower() and len(q["correctAnswer"]) > 2:
            log(f"  [WARN] Self-answering (answer in question): {q['content'][:60]}...")
            continue

        kept_questions.append((q_words, q))
        valid.append(q)

    return valid


def _generate_gpt_questions(summary: str, quiz_prompt: str, use_secondary: bool = False) -> list[dict]:
    """Generate questions via GPT model using available client."""
    preferred = "client2" if use_secondary else "client1"
    client_name = preferred
    log(f"  [INFO] Generating questions using {PREMIUM_MODEL}...")
    all_q: list[dict] = []

    for attempt in range(1, 4):
        need_total = (NUM_PICK + NUM_OPEN) - len(all_q)
        if need_total <= 0:
            break

        if attempt > 1:
            log(f"  [INFO] GPT generation attempt {attempt}: requesting {need_total} questions...")
            prompt = f"I still need {need_total} questions. Generate ONLY these.\n\n{summary}"
        else:
            prompt = summary

        resp, client_name, _ = llm_call(
            PREMIUM_MODELS, preferred=preferred, parse=True, budgeted=True,
            messages=[
                {"role": "system", "content": quiz_prompt},
                {"role": "user", "content": prompt},
            ],
            response_format=QuizResponse,
            max_completion_tokens=24_000,
            temperature=0.7,
        )

        parsed = resp.choices[0].message.parsed
        if parsed is None:
            log(f"  [WARN] GPT parsed=None (attempt {attempt}), skipping...")
            continue

        new_q = [q.model_dump() for q in parsed.questions]
        if resp.usage:
            tokens = resp.usage.total_tokens
            _token_usage[client_name] += tokens
            log(f"  [INFO] {client_name} tokens: {tokens:,} (total: {_token_usage[client_name]:,})")
        all_q.extend(new_q)
        log(f"  [INFO] GPT: +{len(new_q)} -> total {len(all_q)}")

    log(f"  [OK] Generated {len(all_q)} questions via {client_name}")
    return all_q


def generate_questions(summary: str) -> list[dict]:
    """Generate, validate and backfill questions via GPT."""
    _token_usage["client1"] = 0
    _token_usage["client2"] = 0
    _token_usage["xp"] = 0
    budget_info = f"2x {PREMIUM_TOKEN_BUDGET:,}" if client2 else f"{PREMIUM_TOKEN_BUDGET:,}"
    log(f"[4/6] Generating Questions ({PREMIUM_MODEL}, budget: {budget_info} tokens)...")
    quiz_prompt = _build_quiz_prompt()

    judged = _generate_gpt_questions(summary, quiz_prompt)
    validated = _validate_questions(_review_questions(judged))

    final_pick = [q for q in validated if q["questionType"] == "pick"]
    final_open = _take_open([], validated)

    MAX_BACKFILL = 3
    for backfill in range(1, MAX_BACKFILL + 1):
        need_p = NUM_PICK - len(final_pick)
        need_o = NUM_OPEN - len(final_open)
        if need_p <= 0 and need_o <= 0:
            break

        # Budget guard — stop backfilling if we're running low
        remaining = max(
            PREMIUM_TOKEN_BUDGET - _token_usage["client1"],
            (PREMIUM_TOKEN_BUDGET - _token_usage["client2"]) if client2 else 0
        )
        if remaining < 30_000 and not xp_client:
            log(f"  [INFO] Budget too low for backfill ({remaining:,} tokens remaining). Stopping.")
            break

        parts = []
        if need_p > 0:
            parts.append(f"{need_p} pick")
        if need_o > 0:
            parts.append(f"{need_o} number")
        log(f"  [INFO] Backfill {backfill}/{MAX_BACKFILL}: missing {' + '.join(parts)}...")

        # Send short topic keywords instead of full question text to save tokens
        existing_topics = ', '.join(
            ' '.join(q['content'].split()[:6]) for q in final_pick + final_open
        )
        backfill_prompt = (
            f"I still need EXACTLY {' and '.join(parts)} questions. "
            f"Generate ONLY these, on DIFFERENT topics than what I already have: "
            f"{existing_topics}\n\n{summary}"
        )

        try:
            resp, client_name, _ = llm_call(
                PREMIUM_MODELS, preferred="client2", parse=True, budgeted=True,
                messages=[
                    {"role": "system", "content": quiz_prompt},
                    {"role": "user", "content": backfill_prompt},
                ],
                response_format=QuizResponse,
                max_completion_tokens=24_000,
                temperature=0.7,
            )

            if resp.usage:
                _token_usage[client_name] += resp.usage.total_tokens
                log(f"  [INFO] {client_name} budget: {_token_usage[client_name]:,}/{PREMIUM_TOKEN_BUDGET:,}")

            parsed = resp.choices[0].message.parsed
            if parsed is None:
                continue
            new_q = _review_questions([q.model_dump() for q in parsed.questions])

            # Validate against ALL existing questions (not just the new batch)
            combined_for_validation = final_pick + final_open + new_q
            all_valid = _validate_questions(combined_for_validation)

            # Only keep the truly new ones that survived validation
            existing_set = {re.sub(r"\s+", " ", q["content"].lower().strip()) for q in final_pick + final_open}
            new_valid = [q for q in all_valid if re.sub(r"\s+", " ", q["content"].lower().strip()) not in existing_set]

            final_pick.extend(q for q in new_valid if q["questionType"] == "pick")
            final_open = _take_open(final_open, new_valid)
            log(f"  [INFO] Backfill: +{len(new_valid)} -> {len(final_pick)}pick {len(final_open)}open")
        except RuntimeError as e:
            log(f"  [WARN] Backfill stopped: {e}")
            break
        except Exception as e:
            log(f"  [ERR] Backfill error: {e}")

    # Strict verification
    final_pick = final_pick[:NUM_PICK]
    final = final_pick + final_open
    types = ", ".join(f"{n} {t}" for t, n in Counter(q["questionType"] for q in final).items())

    if len(final_pick) < NUM_PICK or len(final_open) < NUM_OPEN:
        log(f"  [WARN] TARGET NOT MET! Wanted {NUM_PICK}+{NUM_OPEN}={NUM_PICK+NUM_OPEN}, "
            f"got {len(final)} ({types}) after {MAX_BACKFILL} backfill attempts")
    else:
        log(f"  [OK] Target met: {len(final)} questions ({types})")

    return final


def _take_open(current: list[dict], candidates: list[dict]) -> list[dict]:
    """Add number, text and map questions while respecting their ceilings."""
    chosen = list(current)
    ceilings = {"number": NUM_OPEN, "text": MAX_TEXT, "map": MAX_MAP}
    counts = Counter(q["questionType"] for q in chosen)
    for q in candidates:
        kind = q["questionType"]
        if kind in ceilings and len(chosen) < NUM_OPEN and counts[kind] < ceilings[kind]:
            chosen.append(q)
            counts[kind] += 1
    return chosen


def upload_to_vyzyvatel(questions: list[dict]) -> None:
    """Upload generated questions in bulk to Vyzyvatel API."""
    if not VYZYVATEL_API_KEY or not VYZYVATEL_SET_ID:
        log("  [WARN] Vyzyvatel API key or Set ID not set, skipping upload.")
        return

    log(f"[5/6] Uploading {len(questions)} questions to Vyzyvatel (Set ID: {VYZYVATEL_SET_ID})")

    url = f"https://be.vyzyvatel.com/api/sets/{VYZYVATEL_SET_ID}/questions/batch"
    headers = {
        "Authorization": f"Bearer {VYZYVATEL_API_KEY}",
        "Content-Type": "application/json"
    }

    payload_questions = []
    for q in questions:
        pq = {
            "content": q["content"][:150],
            "questionType": q["questionType"],
            "correctAnswer": str(q["correctAnswer"])[:22] if q["questionType"] == "number" else str(q["correctAnswer"])[:100]
        }
        if q["questionType"] == "pick":
            pq["wrongAnswers"] = [str(wa)[:100] for wa in q.get("wrongAnswers", [])][:4]

        payload_questions.append(pq)

    batch_data = {"questions": payload_questions}

    try:
        response = requests.post(url, json=batch_data, headers=headers, timeout=30)
        if response.status_code == 201:
            result = response.json()
            log(f"  [OK] Successfully created {result.get('count', '?')} questions in the set!")
        else:
            log(f"  [ERR] Upload failed: {response.status_code} - {response.text}")
    except Exception as e:
        log(f"  [ERR] Fatal upload error: {type(e).__name__}: {e}")


def cleanup_old_questions(days_old: int = CLEANUP_DAYS) -> None:
    """Fetch questions from the set and delete those older than the specified number of days."""
    if not VYZYVATEL_API_KEY or not VYZYVATEL_SET_ID:
        log("  [WARN] Vyzyvatel API key or Set ID not set, skipping cleanup.")
        return

    log(f"[6/6] Cleaning up questions older than {days_old} days (Set ID: {VYZYVATEL_SET_ID})...")

    get_url = f"https://be.vyzyvatel.com/api/sets/{VYZYVATEL_SET_ID}/questions"
    delete_url = f"https://be.vyzyvatel.com/api/sets/{VYZYVATEL_SET_ID}/questions/batch"
    headers = {
        "Authorization": f"Bearer {VYZYVATEL_API_KEY}",
        "Content-Type": "application/json"
    }

    try:
        res = requests.get(get_url, headers=headers, timeout=30)
        if res.status_code != 200:
            log(f"  [ERR] Cannot fetch questions for cleanup: {res.status_code} - {res.text}")
            return

        data = res.json()
        questions = data if isinstance(data, list) else data.get("questions", [])

        if not questions:
            log("  [INFO] Set is empty, nothing to clean up.")
            return

        cutoff_date = datetime.now(timezone.utc) - timedelta(days=days_old)
        ids_to_delete = []

        for q in questions:
            q_id = q.get("id")
            updated_str = q.get("updatedAt")
            if not q_id or not updated_str:
                continue

            try:
                updated_dt = datetime.fromisoformat(str(updated_str).replace('Z', '+00:00'))
                if updated_dt.tzinfo is None:
                    updated_dt = updated_dt.replace(tzinfo=timezone.utc)
                if updated_dt < cutoff_date:
                    ids_to_delete.append(q_id)
            except Exception:
                pass

        if not ids_to_delete:
            log(f"  [OK] No questions older than {days_old} days found.")
            return

        log(f"  [INFO] Found {len(ids_to_delete)} old questions to delete.")

        for i in range(0, len(ids_to_delete), 500):
            chunk = ids_to_delete[i:i + 500]
            del_res = requests.delete(delete_url, json={"questionIds": chunk}, headers=headers, timeout=30)
            if del_res.status_code == 200:
                log(f"  [OK] Deleted {del_res.json().get('deletedCount', len(chunk))} old questions.")
            else:
                log(f"  [ERR] Delete error: {del_res.status_code} - {del_res.text}")

    except Exception as e:
        log(f"  [ERR] Fatal cleanup error: {type(e).__name__}: {e}")



def send_discord_report(timings: dict, questions: list[dict], error_count: int, scrape_errors: dict, fact_count: int, category_count: int):
    """Send a pipeline summary embed to Discord webhook."""
    if not DISCORD_WEBHOOK_URL:
        return
    
    today = datetime.now().strftime("%Y-%m-%d")
    types = Counter(q["questionType"] for q in questions)
    type_text = ", ".join(f"{types[t]} {t}" for t in ("pick", "number", "text", "map") if types[t]) or "0"
    total_time = timings.get("total", 0)
    
    # Status
    if len(questions) >= 40 and error_count == 0:
        color = 0x2ECC71  # Green
        status = "✅ Success"
    elif len(questions) >= 35:
        color = 0xF39C12  # Orange
        status = "⚠️ Partial"
    else:
        color = 0xE74C3C  # Red
        status = "❌ Failed"
    
    # Scrape error summary
    scrape_lines = []
    for domain, errors in sorted(scrape_errors.items(), key=lambda x: sum(x[1].values()), reverse=True):
        scrape_lines.append(f"`{domain}`: {dict(errors)}")
    scrape_text = "\n".join(scrape_lines[:5]) if scrape_lines else "None"
    
    # Token usage (premium)
    token_lines = []
    for name, used in _token_usage.items():
        if name == "client2" and not client2:
            continue
        if name == "xp":
            if used:
                token_lines.append(f"`xp`: {used:,}")
            continue
        pct = round(used / PREMIUM_TOKEN_BUDGET * 100) if PREMIUM_TOKEN_BUDGET else 0
        bar = "█" * (pct // 10) + "░" * (10 - pct // 10)
        token_lines.append(f"`{name}`: {used:,} / {PREMIUM_TOKEN_BUDGET:,} ({pct}%) {bar}")
    token_text = "\n".join(token_lines) if token_lines else "N/A"

    # Token usage (mini)
    mini_budget = 2_500_000
    mini_total = sum(v for name, v in _mini_token_usage.items() if name != "xp")
    mini_pct = round(mini_total / mini_budget * 100) if mini_budget else 0
    mini_bar = "█" * (mini_pct // 10) + "░" * (10 - mini_pct // 10)
    mini_text = f"`total`: {mini_total:,} / {mini_budget:,} ({mini_pct}%) {mini_bar}"
    
    if _mini_token_usage["xp"]:
        mini_text += f"\n`xp`: {_mini_token_usage['xp']:,}"

    embed = {
        "title": f"📰 Daily Quiz — {today}",
        "color": color,
        "fields": [
            {
                "name": "Status",
                "value": status,
                "inline": True,
            },
            {
                "name": "Questions",
                "value": f"**{len(questions)}**/40 ({type_text})",
                "inline": True,
            },
            {
                "name": "Errors",
                "value": str(error_count),
                "inline": True,
            },
            {
                "name": "⏱️ Timing",
                "value": (
                    f"Scraping: `{timings.get('scrape', 0):.0f}s`\n"
                    f"Extraction: `{timings.get('extract', 0):.0f}s`\n"
                    f"Categorization: `{timings.get('categorize', 0):.0f}s`\n"
                    f"Generation: `{timings.get('generate', 0):.0f}s`\n"
                    f"**Total: `{total_time:.0f}s` ({total_time/60:.1f}min)**"
                ),
                "inline": False,
            },
            {
                "name": "📊 Data",
                "value": f"Facts: {fact_count} in {category_count} categories",
                "inline": True,
            },
            {
                "name": "🔑 Premium Tokens",
                "value": token_text,
                "inline": False,
            },
            {
                "name": "🔑 Mini Tokens",
                "value": mini_text,
                "inline": False,
            },
        ],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    
    model_lines = [
        f"{stage}: " + ", ".join(f"`{label}` ×{n}" for label, n in used.most_common())
        for stage, used in _models_used.items()
    ]
    embed["fields"].insert(3, {"name": "🧠 Modely", "value": "\n".join(model_lines)[:1000] or "žádný neodpověděl", "inline": False})

    if len(questions) < 40 and _last_llm_error:
        embed["fields"].insert(4, {"name": "⚠️ Poslední chyba modelu", "value": _last_llm_error[:1000], "inline": False})

    # Add scrape errors field only if there were errors
    if scrape_lines:
        embed["fields"].append({
            "name": "🔴 Scrape Errors",
            "value": scrape_text,
            "inline": False,
        })
    
    try:
        resp = requests.post(
            DISCORD_WEBHOOK_URL,
            json={"embeds": [embed]},
            timeout=10,
        )
        if resp.status_code in (200, 204):
            log(f"  [OK] Discord notification sent.")
        else:
            log(f"  [ERR] Discord webhook: {resp.status_code} - {resp.text[:100]}")
    except Exception as e:
        log(f"  [ERR] Discord webhook error: {type(e).__name__}: {e}")


def update_discord_dashboard(stats: dict):
    """Update a persistent Discord message with a stats dashboard (last 7 runs)."""
    if not DISCORD_WEBHOOK_URL or not DISCORD_DASHBOARD_MSG_ID:
        return

    runs = stats.get("runs", [])[-7:]

    if runs:
        lines = []
        for run in reversed(runs):
            date = run.get("date", "?")
            q_total = run.get("questions", 0)
            status = "✅" if q_total >= 40 else "⚠️" if q_total >= 35 else "❌"
            total_time = run.get("total", 0)
            t1 = run.get("tokens_client1", 0)
            t2 = run.get("tokens_client2", 0)
            lines.append(
                f"{status} **{date}** | {q_total}/40 | "
                f"{total_time:.0f}s | "
                f"t1:{t1:,} t2:{t2:,}"
            )
        avg_questions = sum(r.get("questions", 0) for r in runs) / len(runs)
        avg_time = sum(r.get("total", 0) for r in runs) / len(runs)
        success_rate = sum(1 for r in runs if r.get("questions", 0) >= 40) / len(runs) * 100
    else:
        lines = ["No runs yet — waiting for first pipeline run"]
        avg_questions = 0
        avg_time = 0
        success_rate = 0

    embed = {
        "title": "📊 Quiz Pipeline Dashboard",
        "color": 0x3498DB,
        "description": (
            f"**Last {len(runs)} runs** | "
            f"Avg: {avg_questions:.0f}/40 questions | "
            f"Avg time: {avg_time:.0f}s ({avg_time/60:.1f}min) | "
            f"Success: {success_rate:.0f}%"
        ),
        "fields": [
            {
                "name": "Recent Runs",
                "value": "\n".join(lines) if lines else "No data",
                "inline": False,
            },
            {
                "name": "Config",
                "value": (
                    f"Feeds: {len(RSS_FEEDS)} | "
                    f"Schedule: {SCHEDULE_HOUR:02d}:{SCHEDULE_MINUTE:02d} → {PUBLISH_HOUR:02d}:{PUBLISH_MINUTE:02d} | "
                    f"Budget: {PREMIUM_TOKEN_BUDGET:,}/key | "
                    f"Proxy: {'✅' if _wireproxy_active else '❌'}"
                ),
                "inline": False,
            },
        ],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "footer": {"text": "Auto-updated after each pipeline run"},
    }

    # Extract webhook ID and token from webhook URL to edit the message
    # Webhook URL format: https://discord.com/api/webhooks/{id}/{token}
    try:
        parts = DISCORD_WEBHOOK_URL.rstrip("/").split("/")
        webhook_id = parts[-2]
        webhook_token = parts[-1]
        edit_url = f"https://discord.com/api/webhooks/{webhook_id}/{webhook_token}/messages/{DISCORD_DASHBOARD_MSG_ID}"

        resp = requests.patch(
            edit_url,
            json={"embeds": [embed]},
            timeout=10,
        )
        if resp.status_code == 200:
            log(f"  [OK] Dashboard message updated.")
        else:
            log(f"  [WARN] Dashboard update: {resp.status_code} - {resp.text[:100]}")
    except Exception as e:
        log(f"  [WARN] Dashboard update error: {type(e).__name__}: {e}")


def run_dry_test():
    """Test all external connections without generating anything."""
    log("=== DRY RUN — Testing connections ===")
    errors = 0

    # 1. Wireproxy
    log("[1/5] Wireproxy tunnel...")
    if start_wireproxy():
        log("  [OK] Wireproxy is active")
    else:
        log("  [SKIP] Wireproxy not configured or failed")

    # 2. LLM APIs
    log("[2/5] Model connections...")
    errors += _check_models()

    # 3. RSS feeds
    log("[3/5] RSS feeds...")
    ok_feeds = 0
    for url in RSS_FEEDS:
        source = _get_domain(url)
        try:
            res = SESSION.get(url, timeout=SCRAPE_TIMEOUT, headers={
                "User-Agent": random.choice(USER_AGENTS),
                "Accept": "application/rss+xml, application/xml, text/xml, */*",
            })
            feed = feedparser.parse(res.content)
            log(f"  [OK] {source}: {len(feed.entries)} entries")
            ok_feeds += 1
        except Exception as e:
            log(f"  [ERR] {source}: {type(e).__name__}: {e}")
            errors += 1
    log(f"  [INFO] {ok_feeds}/{len(RSS_FEEDS)} feeds accessible")

    # 4. Test scraping a few articles (one per approach)
    log("[4/5] Test scraping...")
    try:
        headers = _random_headers("https://www.denik.cz/")
        res = SESSION.get("https://www.denik.cz/", headers=headers, timeout=SCRAPE_TIMEOUT)
        log(f"  [OK] www.denik.cz (direct): HTTP {res.status_code}")
    except Exception as e:
        log(f"  [ERR] www.denik.cz (direct): {type(e).__name__}: {e}")
        errors += 1
    if _wireproxy_active:
        try:
            proxies = {"http": PROXY_URL, "https": PROXY_URL}
            res = SESSION.get("http://api.ipify.org", proxies=proxies, timeout=5)
            log(f"  [OK] Proxy IP: {res.text.strip()}")
        except Exception as e:
            log(f"  [WARN] Proxy IP check failed: {type(e).__name__} (non-critical)")

    # 5. Vyzyvatel API
    log("[5/5] Vyzyvatel API...")
    if VYZYVATEL_API_KEY and VYZYVATEL_SET_ID:
        try:
            vyz_url = f"https://be.vyzyvatel.com/api/sets/{VYZYVATEL_SET_ID}/questions"
            headers = {"Authorization": f"Bearer {VYZYVATEL_API_KEY}"}
            res = requests.get(vyz_url, headers=headers, timeout=10)
            if res.status_code == 200:
                data = res.json()
                q_count = len(data) if isinstance(data, list) else len(data.get("questions", []))
                log(f"  [OK] Vyzyvatel: {q_count} questions in set {VYZYVATEL_SET_ID}")
            else:
                log(f"  [ERR] Vyzyvatel: HTTP {res.status_code}")
                errors += 1
        except Exception as e:
            log(f"  [ERR] Vyzyvatel: {type(e).__name__}: {e}")
            errors += 1
    else:
        log("  [SKIP] Missing VYZYVATEL_API_KEY or VYZYVATEL_SET_ID")

    # 6. Discord dashboard edit
    if DISCORD_WEBHOOK_URL and DISCORD_DASHBOARD_MSG_ID:
        log("[6/6] Discord dashboard message edit...")
        stats = _load_stats()
        try:
            update_discord_dashboard(stats)
        except Exception as e:
            log(f"  [ERR] Dashboard: {type(e).__name__}: {e}")
            errors += 1
    else:
        log("[6/6] Discord dashboard... [SKIP] Missing webhook URL or message ID")

    log(f"\n=== DRY RUN COMPLETE — {errors} error(s) ===")
    if errors == 0:
        log("All systems operational. Ready for production.")
    else:
        log(f"Fix {errors} error(s) before deploying.")

    return errors


SCHEDULE_HOUR = 11      # Pipeline starts at 11:00 Prague time
SCHEDULE_MINUTE = 0
PUBLISH_HOUR = 12       # Upload to Vyzyvatel at 12:00 Prague time
PUBLISH_MINUTE = 0
STATS_FILE = os.path.join(OUTPUT_DIR, "pipeline_stats.json")

try:
    from zoneinfo import ZoneInfo
except ImportError:
    from backports.zoneinfo import ZoneInfo

PRAGUE_TZ = ZoneInfo("Europe/Prague")


def _next_run_time() -> datetime:
    """Calculate the next scheduled run time (today or tomorrow at SCHEDULE_HOUR:SCHEDULE_MINUTE Prague time)."""
    now = datetime.now(PRAGUE_TZ)
    target = now.replace(hour=SCHEDULE_HOUR, minute=SCHEDULE_MINUTE, second=0, microsecond=0)
    if now >= target:
        target += timedelta(days=1)
    return target


def _wait_until_publish_time():
    """Sleep until PUBLISH_HOUR:PUBLISH_MINUTE Prague time. If already past, return immediately."""
    now = datetime.now(PRAGUE_TZ)
    target = now.replace(hour=PUBLISH_HOUR, minute=PUBLISH_MINUTE, second=0, microsecond=0)
    wait = (target - now).total_seconds()
    if wait > 0:
        log(f"  [INFO] Questions ready. Waiting {wait:.0f}s until {PUBLISH_HOUR:02d}:{PUBLISH_MINUTE:02d} to publish...")
        time.sleep(wait)
    else:
        log(f"  [INFO] Past publish time ({PUBLISH_HOUR:02d}:{PUBLISH_MINUTE:02d}), uploading immediately.")


def _load_stats() -> dict:
    """Load historical pipeline stats from JSON file."""
    try:
        with open(STATS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {"runs": []}


def _save_stats(stats: dict):
    """Save pipeline stats, keeping last 30 runs."""
    stats["runs"] = stats["runs"][-30:]
    with open(STATS_FILE, "w", encoding="utf-8") as f:
        json.dump(stats, f, ensure_ascii=False, indent=2)


def _log_stats_summary(stats: dict):
    """Log average and min/max times from historical runs."""
    runs = stats.get("runs", [])
    if len(runs) < 2:
        return
    
    log(f"  [STATS] Historical averages ({len(runs)} runs):")
    
    for key, label in [
        ("total", "Total pipeline"),
        ("scrape", "Scraping"),
        ("extract", "Fact extraction"),
        ("categorize", "Categorization"),
        ("generate", "Question generation"),
    ]:
        values = [r.get(key, 0) for r in runs if r.get(key)]
        if not values:
            continue
        avg = sum(values) / len(values)
        lo, hi = min(values), max(values)
        log(f"    {label}: avg {avg:.0f}s | min {lo:.0f}s | max {hi:.0f}s")
    
    q_counts = [r.get("questions", 0) for r in runs if r.get("questions")]
    if q_counts:
        log(f"    Questions: avg {sum(q_counts)/len(q_counts):.1f} | min {min(q_counts)} | max {max(q_counts)}")
    
    err_counts = [r.get("errors", 0) for r in runs]
    if err_counts:
        log(f"    Errors per run: avg {sum(err_counts)/len(err_counts):.1f} | max {max(err_counts)}")


def run_pipeline():
    """Execute the full quiz pipeline once with step timing."""
    global DEBUG_LOG_FILE
    today = datetime.now().strftime("%Y-%m-%d")
    DEBUG_LOG_FILE = os.path.join(OUTPUT_DIR, f"debug_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.log")
    
    timings = {}
    error_count = 0
    fact_count = 0
    category_count = 0
    questions = []
    pipeline_start = time.time()

    # Reset per-run state
    global _last_llm_error
    _last_llm_error = ""
    _mini_token_usage["client1"] = 0
    _mini_token_usage["client2"] = 0
    _mini_token_usage["xp"] = 0
    _models_used.clear()

    # Cleanup old debug files (>7 days)
    for f in os.listdir(OUTPUT_DIR):
        if f.startswith("debug_"):
            path = os.path.join(OUTPUT_DIR, f)
            try:
                if os.path.getmtime(path) < time.time() - 7 * 86400:
                    os.remove(path)
            except OSError:
                pass

    log(f"=== Daily Quiz Pipeline - {today} ===")
    log(f"Debug log: {DEBUG_LOG_FILE}")
    log(f"Config: schedule={SCHEDULE_HOUR:02d}:{SCHEDULE_MINUTE:02d}, publish={PUBLISH_HOUR:02d}:{PUBLISH_MINUTE:02d}, "
        f"feeds={len(RSS_FEEDS)}, budget={PREMIUM_TOKEN_BUDGET:,}/key, proxy={'yes' if WG_CONF_BASE64 else 'no'}")
    
    # Load and show historical stats
    stats = _load_stats()
    _log_stats_summary(stats)
    
    preflight_check()

    # Step 1: Scrape
    t = time.time()
    raw = fetch_daily_news()
    timings["scrape"] = round(time.time() - t, 1)
    log(f"  [TIME] Scraping: {timings['scrape']}s")
    
    if not raw.strip():
        log("[ERR] No fresh articles found.")
        error_count += 1
        send_discord_report(timings, [], error_count, dict(_scrape_errors), 0, 0)
        return

    with open(os.path.join(OUTPUT_DIR, f"debug_1_raw_articles_{today}.txt"), "w", encoding="utf-8") as f:
        f.write(raw)

    # Step 2: Extract facts
    t = time.time()
    facts = extract_facts(raw)
    timings["extract"] = round(time.time() - t, 1)
    log(f"  [TIME] Fact extraction: {timings['extract']}s")
    
    if not facts.strip():
        log("[ERR] No facts extracted.")
        error_count += 1
        send_discord_report(timings, [], error_count, dict(_scrape_errors), 0, 0)
        return

    _save_seen_urls(_pending_seen_urls)

    with open(os.path.join(OUTPUT_DIR, f"debug_2_extracted_facts_{today}.txt"), "w", encoding="utf-8") as f:
        f.write(facts)

    # Step 3: Categorize
    t = time.time()
    categorized = categorize_facts(facts)
    timings["categorize"] = round(time.time() - t, 1)
    log(f"  [TIME] Categorization: {timings['categorize']}s")
    
    if not categorized.strip():
        log("[ERR] Categorization produced no output, using raw facts.")
        categorized = facts
        error_count += 1

    # Count facts and categories from categorized output
    fact_count = sum(1 for l in categorized.split("\n") if l.strip().startswith("- "))
    category_count = sum(1 for l in categorized.split("\n") if l.strip().startswith("## "))

    with open(os.path.join(OUTPUT_DIR, f"debug_3_categorized_facts_{today}.txt"), "w", encoding="utf-8") as f:
        f.write(categorized)

    # Step 4: Generate questions
    t = time.time()
    questions = generate_questions(categorized)
    timings["generate"] = round(time.time() - t, 1)
    log(f"  [TIME] Question generation: {timings['generate']}s")

    out_file = os.path.join(OUTPUT_DIR, OUTPUT_FILENAME.format(date=today))
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump({
            "date": today,
            "generated_at": datetime.now().isoformat(),
            "questions": questions,
        }, f, ensure_ascii=False, indent=2)
    log(f"  [INFO] Saved to {out_file}")

    # Wait for publish time (12:00) before uploading
    _wait_until_publish_time()

    # Step 5: Upload
    t = time.time()
    upload_to_vyzyvatel(questions)
    timings["upload"] = round(time.time() - t, 1)

    # Step 6: Cleanup
    cleanup_old_questions()

    # Final summary
    timings["total"] = round(time.time() - pipeline_start, 1)
    types = Counter(q["questionType"] for q in questions)
    
    log(f"")
    log(f"  ┌─────────────────────────────────────┐")
    log(f"  │        PIPELINE SUMMARY              │")
    log(f"  ├─────────────────────────────────────┤")
    log(f"  │  Scraping:       {timings['scrape']:>7.1f}s           │")
    log(f"  │  Extraction:     {timings['extract']:>7.1f}s           │")
    log(f"  │  Categorization: {timings['categorize']:>7.1f}s           │")
    log(f"  │  Generation:     {timings['generate']:>7.1f}s           │")
    log(f"  │  Upload:         {timings.get('upload', 0):>7.1f}s           │")
    log(f"  │  ─────────────────────────           │")
    log(f"  │  TOTAL:          {timings['total']:>7.1f}s           │")
    log(f"  │  Questions:  {types['pick']:>3}p + {len(questions) - types['pick']:>3} open = {len(questions):>3}/40 │")
    log(f"  │  Facts:      {fact_count:>4} in {category_count} categories  │")
    log(f"  │  Errors:         {error_count:>4}                │")
    for name, used in _token_usage.items():
        if (name == "client2" and not client2) or (name == "xp" and not used):
            continue
        log(f"  │  {name}: {used:>7,} / {PREMIUM_TOKEN_BUDGET:,} tkn │")
    log(f"  └─────────────────────────────────────┘")
    
    # Save stats for historical tracking
    run_stats = {
        "date": today,
        "questions": len(questions),
        "errors": error_count,
        "facts": fact_count,
        "categories": category_count,
        "tokens_client1": _token_usage["client1"],
        "tokens_client2": _token_usage["client2"],
        **timings,
    }
    stats["runs"].append(run_stats)
    _save_stats(stats)
    
    # Send Discord notification
    send_discord_report(timings, questions, error_count, dict(_scrape_errors), fact_count, category_count)

    # Update persistent dashboard message
    update_discord_dashboard(stats)

    log(f"=== Completed at {datetime.now(PRAGUE_TZ).strftime('%H:%M:%S')} Prague time ===")


if __name__ == "__main__":
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    log(f"=== Quiz Scheduler Started ===")
    log(f"Schedule: pipeline at {SCHEDULE_HOUR:02d}:{SCHEDULE_MINUTE:02d}, publish at {PUBLISH_HOUR:02d}:{PUBLISH_MINUTE:02d} Prague time")

    # Dry-run mode — test all connections and exit
    if DRY_RUN:
        run_dry_test()
        log("Dry run complete. Container idle — disable DRY_RUN and redeploy for production.")
        while True:
            time.sleep(86400)

    def _today_lockfile() -> str:
        return os.path.join(OUTPUT_DIR, f".last_run_{datetime.now(PRAGUE_TZ).strftime('%Y-%m-%d')}")

    def _already_ran_today() -> bool:
        return os.path.exists(_today_lockfile())

    def _mark_ran_today():
        open(_today_lockfile(), "w").close()
        for f in os.listdir(OUTPUT_DIR):
            if f.startswith(".last_run_") and f != os.path.basename(_today_lockfile()):
                try:
                    os.remove(os.path.join(OUTPUT_DIR, f))
                except OSError:
                    pass

    # No run-on-deploy — always wait for scheduled time
    log(f"  [INFO] Waiting for scheduled time. No run-on-deploy.")

    # Infinite scheduler loop
    while True:
        next_run = _next_run_time()
        wait_seconds = (next_run - datetime.now(PRAGUE_TZ)).total_seconds()
        log(f"=== Next run: {next_run.strftime('%Y-%m-%d %H:%M')} Prague time (sleeping {wait_seconds/3600:.1f}h) ===")

        try:
            time.sleep(max(0, wait_seconds))

            # Double-check lockfile in case of NTP drift, signal resume, etc.
            if _already_ran_today():
                log(f"  [INFO] Already ran today (lockfile exists). Skipping.")
                continue

            # Create lockfile BEFORE running — prevents re-runs on crash/restart
            _mark_ran_today()
            run_pipeline()
        except KeyboardInterrupt:
            log("\n[WARN] Interrupted by user.")
            exit(130)
        except Exception as e:
            log(f"[FATAL] Pipeline error: {type(e).__name__}: {e}")
            continue
