import calendar
import json
import os
import re
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from urllib.parse import (
    parse_qsl,
    quote_plus,
    unquote,
    urldefrag,
    urlencode,
    urljoin,
    urlparse,
    urlsplit,
    urlunsplit,
)

import feedparser
import requests
import urllib3
from bs4 import BeautifulSoup
from google import genai
from google.genai import types
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    from meltwater_imap import fetch_meltwater_items
except ImportError:
    fetch_meltwater_items = None

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

TELEGRAM_TOKEN = os.environ["GEORGIA_TELEGRAM_TOKEN"].strip()
CHAT_ID = os.environ["GEORGIA_CHAT_ID"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()

SEEN_FILE = "georgia_seen.json"
MAX_SEEN_ITEMS = 50000
LOOKBACK_HOURS = 12.0
MAX_ARTICLES_PER_RUN = 10
MAX_ARTICLE_CHARS = 25000
MAX_FALLBACK_CHARS = 12000
RECENT_SENT_FILE = "georgia_recent_sent.json"
RECENT_SENT_HOURS = 48.0       # Վերջին 48 ժամում ուղարկված նյութերի հետ համեմատել
MAX_RECENT_SENT = 40           # Առավելագույնը վերջին 40 նյութը
SEND_DUPLICATE_NOTICE = False  # False = լուռ բաց թողնել, True = մեկ տողանոց «Վերատպում․..» նշում
MAX_LINKS_PER_HTML_SITE = 60
REQUEST_TIMEOUT = (5, 8)  # 5 վրկ միացում, 8 վրկ ընթերցում
MAX_WORKERS = 8           # Զուգահեռ սկանավորում՝ արագ ու անվտանգ

# Եթե HTML կայքը տա 403 / timeout / 0 հղում (JS-ով էջ), ավտոմատ կօգտվի Google News RSS-ից
ENABLE_GOOGLE_NEWS_FALLBACK = True

# Meltwater Smart Alerts (Gmail IMAP) ինտեգրացիա
ENABLE_MELTWATER_IMAP = True
MELTWATER_IMAP_LABEL = "MW-Georgia"
MELTWATER_MAX_EMAILS = 30

# Եթե թարգմանության մեջ հայտնաբերվի չթարգմանված վրացատառ բառ կամ հայերեն բառին կպած լատինատառ,
# կանի 1 կարճ սրբագրական կանչ FILTER_MODELS-ով՝ մինչև կույր տառադարձումը (մաքուր տեքստերի դեպքում 0 լրացուցիչ հարցում)
ENABLE_LEAK_PROOFREAD = True

# Երկրորդ փուլի ստուգում (round-robin բաշխում բոլոր կայքերի միջև)
ENABLE_SECONDARY_FILTER = True
MAX_SECONDARY_FETCHES = 40
MAX_SECONDARY_PER_SITE = 5

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ka-GE,ka;q=0.9,en;q=0.5",
}

# 1-ին փուլ՝ արագ և մեծ լիմիտով զտիչ (SKIP և DUPLICATE ստուգման համար)
FILTER_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
]

# 2-րդ փուլ՝ որակյալ թարգմանություն (միայն զտիչն անցած իրական նոր նյութերի համար)
TRANSLATE_MODELS = [
    "gemini-helium",
    "gemini-4-hydrogen",
    "gemini-3.8-flash",
    "gemini-3.6-flash",
    "gemini-3.5-flash",
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
]

DEFAULT_MODEL_TIMEOUT_MS = 40000  # Պահեստային՝ ցուցակում չնշված մոդելների համար
MODEL_TIMEOUTS_MS = {
    "gemini-helium": 120000,        # 120 վրկ
    "gemini-4-hydrogen": 100000,    # 100 վրկ
    "gemini-3.8-flash": 60000,      # 60 վրկ
    "gemini-3.6-flash": 45000,      # 45 վրկ
    "gemini-3.5-flash": 45000,      # 45 վրկ
    "gemini-3.5-flash-lite": 30000, # 30 վրկ
    "gemini-3.1-flash-lite": 30000, # 30 վրկ
}


def get_model_timeout_ms(model_name):
    return MODEL_TIMEOUTS_MS.get(model_name, DEFAULT_MODEL_TIMEOUT_MS)

# Հիմնական բանալի բառեր (արմատային regex՝ վրացերեն հոլովված ձևերն ու TRIPP-ը բռնելու համար)
PRIMARY_PATTERNS = [
    r"სომხეთ",
    r"სომეხ",
    r"სომხურ",
    r"ერევან",
    r"ერევნ",
    r"ფაშინიან",
    r"მირზოიან",
    r"ზანგეზურ",
    r"სიუნიქ",
    r"მეღრი",
    r"არცახ",
    r"ყარაბაღ",
    r"სადახლო",
    r"ბაგრატაშენ",
    r"მშვიდობის\s+გზაჯვარედინ",
    r"ტრამპის\s+გზ",
    r"ტრამპის\s+მარშრუტ",
    r"ტრამპის\s+დერეფ",
    r"(?<![a-z0-9])tripp(?![a-z0-9])",
    r"(?<![ა-ჰ])ტრიპპ(?![ა-ჰ])",
    r"ბაქო[\s\-–—]+თბილისი[\s\-–—]+ყარს",
    r"(?<![ა-ჰ])ლარს(?:ი|ს|მა|ზე|ში|თან|ამდე)",
]

# 2-րդ փուլի ուղղորդող բառեր (մաքրված՝ առանց «საზღვარგარეთ», «განსაზღვრული», «კასპის მუნიციპალიტეტი» կեղծ համընկնումների)
SECONDARY_PATTERNS = [
    r"სამხრეთ\s+კავკასი",
    r"კავკასი",
    r"დერეფან",
    r"დერეფნ",
    r"ტრანზიტ",
    r"რკინიგზ",
    r"ანაკლი",
    r"სასაზღვრო",
    r"სახელმწიფო\s+საზღვ",
    r"ნავთობსადენ",
    r"გაზსადენ",
    r"საბაჟო",
    r"კასპიის",
    r"მეზობელ",
    r"ტრამპ",
    r"აზერბაიჯან",
    r"ბაქო",
    r"ნახიჩევან",
    r"ირან",
    r"რუს",
]

PRIMARY_REGEX = re.compile("|".join(PRIMARY_PATTERNS))
SECONDARY_REGEX = re.compile("|".join(SECONDARY_PATTERNS))

# Հաստատված գործող վրացալեզու RSS հոսքեր
RSS_FEEDS = {
    "Netgazeti": "https://netgazeti.ge/feed/",
    "Batumelebi": "https://batumelebi.ge/feed/",
    "Civil.ge": "https://wp.civil.ge/ka/feed/",
}

# Հաստատված գործող ուղիղ HTML կայքեր (խափանման դեպքում ավտոմատ կանցնեն Google News RSS-ին)
HTML_SOURCES = {
    "Imedinews": "https://imedinews.ge/ge/",
    "Formula News": "https://formulanews.ge/",
    "On.ge": "https://on.ge/",
    "Kvira.ge": "https://kvira.ge/",
    "Ajara TV": "https://ajaratv.ge/",
    "News.ge": "https://news.ge/",
    "MFA.gov.ge": "https://mfa.gov.ge/news",
    "Police.ge": "https://police.ge/news",
    "Commersant": "https://commersant.ge/",
    "InterPressNews": "https://www.interpressnews.ge/ka/",
    "Apsny.ge": "https://www.apsny.ge/",
    "Aktual.ge": "https://aktual.ge/",
    "GHN.ge": "https://ghn.ge/",
    "Transcor.ge": "https://transcor.ge/",
    "FrontNews.ge": "https://frontnews.ge/",
    "Mtavari": "https://mtavari.tv/",
    "Info9.ge": "https://info9.ge/",
    "NewPosts.ge": "https://newposts.ge/",
    "Saqinform.ge": "http://www.saqinform.ge/",
    "BP.ge": "https://bp.ge/",
    "Alia.ge": "https://www.alia.ge/",
    "Publika.ge": "https://publika.ge/",
    "Forbes.ge": "https://forbes.ge/",
    "RealPolitika.ge": "https://realpolitika.ge/",
    "Primetime.ge": "https://www.primetime.ge/",
    "iPress.ge": "https://ipress.ge/",
    "GBC.ge": "https://gbc.ge/",
    "GeoTimes.ge": "https://geotimes.ge/",
    "BusinessInsider.ge": "https://www.businessinsider.ge/?lng=geo",
}

# Google News RSS-ով վրացերեն արդյունք տվող կայքեր (մնացած փակ/JS կայքերը ծածկված են Meltwater-ով և Telegram-ով)
GOOGLE_NEWS_SITES = {
    "1TV.ge": "1tv.ge",
    "Gov.ge": "gov.ge",
}

# Հաստատված հանրային վրացալեզու Telegram ալիքներ (առանց @-ի)
TELEGRAM_CHANNELS = [
    "RadioTavisupleba",
    "rustavi2_news",
    "SputnikSaqartvelo",
    "businessmediageo",
    "Netgazeti_Batumelebi",
    "sulinfoge",
    "tvPirveli_ge",
    "MtavariNow",
    "InterPressNews",
]

SKIP_PATH_PARTS = (
    "/tag/",
    "/tags/",
    "/category/",
    "/author/",
    "/search",
    "/login",
    "/register",
    "/contact",
    "/about",
    "/privacy",
    "/terms",
    "/policy",
    "/cookie",
    "/archive",
    "/rss",
    "/feed",
    "/sitemap",
    "/video",
    "/photo",
    "/gallery",
    "/audio",
    "/podcast",
    "/live",
    "/tv-guide",
    "/show/",
    ".pdf",
    ".jpg",
    ".jpeg",
    ".png",
    ".webp",
    ".gif",
    ".mp4",
    ".mp3",
    ".zip",
)

ARTICLE_BODY_SELECTORS = (
    "[itemprop='articleBody']",
    "div.article-body",
    "div.article-content",
    "div.article-text",
    "div.entry-content",
    "div.post-content",
    "div.news-content",
    "div.news-text",
    "div.news-body",
    "div.text-content",
    "div.story-body",
    "div.detail-text",
    "div.content-text",
)

GEORGIAN_TO_ARMENIAN = {
    "ა": "ա", "ბ": "բ", "გ": "գ", "დ": "դ", "ე": "ե",
    "ვ": "վ", "ზ": "զ", "თ": "թ", "ი": "ի", "კ": "կ",
    "ლ": "լ", "მ": "մ", "ნ": "ն", "ო": "ո", "პ": "պ",
    "ჟ": "ժ", "რ": "ր", "ს": "ս", "ტ": "տ", "უ": "ու",
    "ფ": "փ", "ქ": "ք", "ღ": "ղ", "ყ": "ղ", "შ": "շ",
    "ჩ": "չ", "ც": "ց", "ძ": "ձ", "წ": "ծ", "ჭ": "ճ",
    "ხ": "խ", "ჯ": "ջ", "ჰ": "հ",
}
GEORGIAN_LEAK_RE = re.compile(r"[\u10A0-\u10FF\u1C90-\u1CBF]+")
MIXED_SCRIPT_LEAK_RE = re.compile(r"[\u0531-\u0587][A-Za-z]|[A-Za-z][\u0531-\u0587]")

_thread_local = threading.local()


def get_session():
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        retry = Retry(
            total=1,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(["GET"]),
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=4, pool_maxsize=4)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        session.headers.update(HEADERS)
        _thread_local.session = session
    return session


def smart_get(url, timeout=REQUEST_TIMEOUT):
    session = get_session()
    try:
        return session.get(url, timeout=timeout, allow_redirects=True)
    except requests.exceptions.SSLError:
        return session.get(url, timeout=timeout, allow_redirects=True, verify=False)
    except requests.exceptions.ConnectionError:
        time.sleep(0.4)
        return session.get(url, timeout=timeout, allow_redirects=True)


def normalize_georgian(text):
    if not text:
        return ""
    text = text.replace("\u00a0", " ").replace("\u200c", " ")
    return " ".join(text.split()).lower()


def clean_georgian_leaks(text):
    if not text:
        return ""
    # Մաքրում է անտեսանելի zero-width սիմվոլները (օր.՝ \u200b)
    text = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", text)

    def repl(match):
        chunk = match.group(0)
        start = match.start()
        at_word_start = start == 0 or not ("\u0531" <= text[start - 1] <= "\u0587")
        is_upper = 0x1C90 <= ord(chunk[0]) <= 0x1CBF
        out = []
        for idx, ch in enumerate(chunk.lower()):
            if idx == 0 and at_word_start and ch == "ო":
                arm = "օ"
            elif idx == 0 and at_word_start and ch == "ე":
                arm = "է"
            else:
                arm = GEORGIAN_TO_ARMENIAN.get(ch, "")
            out.append(arm)
        converted = "".join(out)
        if is_upper and converted:
            converted = converted[0].upper() + converted[1:]
        return converted

    return GEORGIAN_LEAK_RE.sub(repl, text)


def has_script_leak(text):
    if not text:
        return False
    return bool(GEORGIAN_LEAK_RE.search(text) or MIXED_SCRIPT_LEAK_RE.search(text))


def normalize_url(url):
    if not url:
        return ""
    url = url.strip()
    try:
        parts = urlsplit(url)
        host = parts.netloc.lower()
        if host.startswith("www."):
            host = host[4:]
        clean_query = urlencode(
            [(k, v) for k, v in parse_qsl(parts.query) if not k.lower().startswith("utm_")]
        )
        path = unquote(parts.path).rstrip("/")
        return urlunsplit(("https", host, path, clean_query, ""))
    except Exception:
        return url.rstrip("/")


def display_url(url):
    if not url:
        return ""
    url = url.strip()
    try:
        parts = urlsplit(url)
        clean_query = urlencode(
            [(k, v) for k, v in parse_qsl(parts.query) if not k.lower().startswith("utm_")]
        )
        path = unquote(parts.path).rstrip("/")
        return urlunsplit((parts.scheme.lower() or "https", parts.netloc.lower(), path, clean_query, ""))
    except Exception:
        return url.rstrip("/")


def matches_keywords(text):
    return bool(PRIMARY_REGEX.search(normalize_georgian(text)))


def matches_secondary_keywords(text):
    return bool(SECONDARY_REGEX.search(normalize_georgian(text)))


def build_screen_excerpt(text, head_chars=2500, tail_window=2500, max_plain=4500):
    text = (text or "").strip()
    if len(text) <= max_plain:
        return text

    scan_start = max(0, head_chars - 150)
    rest = text[scan_start:]
    if not matches_keywords(rest):
        return text[:max_plain]

    chunk_size = 400
    hit_offset = None
    pos = 0
    while pos < len(rest):
        chunk = rest[pos : pos + chunk_size + 120]
        if matches_keywords(chunk):
            hit_offset = pos
            break
        pos += chunk_size

    if hit_offset is None:
        return text[:max_plain]

    abs_hit = scan_start + hit_offset
    start = max(head_chars, abs_hit - 700)
    if start <= head_chars:
        return text[: min(len(text), head_chars + tail_window)]

    end = min(len(text), start + tail_window)
    head = text[:head_chars].rstrip()
    snippet = text[start:end].strip()
    return f"{head}\n\n[...]\n\n{snippet}"


def classify_length_tag(item_type, is_full_text, text_len):
    if item_type in ("tg", "mw_social"):
        return "կարճ լուր / սոցցանց"
    if not is_full_text or text_len < 900:
        return "կարճ լուր / լիդ"
    return "լրիվ հոդված"


def base_source_priority(item):
    item_type = item.get("type", "")
    source = item.get("source", "")
    if item_type == "mw_social":
        return 3
    if item_type == "tg":
        return 2
    if "(via Google News)" in source:
        return 1
    return 0


def resolve_candidate_text(item):
    is_full_text = True
    if item.get("prefetched_text"):
        full_text = item["prefetched_text"]
        is_full_text = item.get("is_full_text", True)
    elif item["type"] in ("web", "mw_news"):
        full_text, _, is_full_text = fetch_article_text(
            item["fetch_url"], fallback_text=item["fallback_text"]
        )
    else:
        full_text = item["fallback_text"]
        is_full_text = True
    item["resolved_text"] = full_text
    item["resolved_is_full"] = is_full_text
    return item


def final_source_priority(item):
    tier = base_source_priority(item)
    if tier == 0 and not item.get("resolved_is_full", False):
        return 1
    return tier


def clean_html(raw_html):
    if not raw_html:
        return ""
    return BeautifulSoup(raw_html, "html.parser").get_text(" ", strip=True)


def normalize_host(url):
    if "://" not in url:
        return url.lower().removeprefix("www.").strip("/")
    return urlparse(url).netloc.lower().removeprefix("www.")


def is_same_site(candidate_url, base_url):
    cand_host = normalize_host(candidate_url)
    base_host = normalize_host(base_url)
    if not cand_host or not base_host:
        return False
    return (
        cand_host == base_host
        or cand_host.endswith("." + base_host)
        or base_host.endswith("." + cand_host)
    )


def is_valid_article_link(link, base_url):
    parsed = urlparse(link)
    if parsed.scheme not in ("http", "https"):
        return False
    if not is_same_site(link, base_url):
        return False
    path = parsed.path.lower().rstrip("/")
    if path in ("", "/ka", "/ge", "/en", "/ru", "/am", "/az"):
        return False
    if any(part in path for part in SKIP_PATH_PARTS):
        return False
    if normalize_url(link) == normalize_url(base_url):
        return False
    return True


def load_seen_urls():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    ordered = list(dict.fromkeys(normalize_url(str(x)) for x in data if x))
                    return ordered, set(ordered)
        except Exception as e:
            print(f"Warning: could not read {SEEN_FILE}: {type(e).__name__}")
    return [], set()


def add_seen(url, seen_list, seen_set):
    norm = normalize_url(url)
    if norm and norm not in seen_set:
        seen_set.add(norm)
        seen_list.append(norm)


def touch_seen_urls(touched_keys, seen_list, seen_set):
    """HTML կայքերի գլխավոր էջում դեռ մնացած արդեն տեսած հղումները տեղափոխում է ցուցակի վերջ,
    որպեսզի georgia_seen.json-ից դուրս չմղվեն և օրեր անց նորից չուղարկվեն։"""
    valid = [k for k in dict.fromkeys(touched_keys) if k in seen_set]
    if not valid:
        return seen_list
    valid_set = set(valid)
    return [u for u in seen_list if u not in valid_set] + valid


def save_seen_urls(seen_list):
    trimmed = seen_list[-MAX_SEEN_ITEMS:]
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(trimmed, f, ensure_ascii=False, indent=2)


def load_recent_sent():
    if os.path.exists(RECENT_SENT_FILE):
        try:
            with open(RECENT_SENT_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    cutoff_ts = time.time() - RECENT_SENT_HOURS * 3600
                    fresh = [
                        item for item in data
                        if isinstance(item, dict)
                        and item.get("digest")
                        and float(item.get("ts", 0)) >= cutoff_ts
                    ]
                    return fresh[-MAX_RECENT_SENT:]
        except Exception as e:
            print(f"Warning: could not read {RECENT_SENT_FILE}: {type(e).__name__}")
    return []


def save_recent_sent(recent_list):
    cutoff_ts = time.time() - RECENT_SENT_HOURS * 3600
    trimmed = [
        item for item in recent_list
        if isinstance(item, dict) and float(item.get("ts", 0)) >= cutoff_ts
    ][-MAX_RECENT_SENT:]
    with open(RECENT_SENT_FILE, "w", encoding="utf-8") as f:
        json.dump(trimmed, f, ensure_ascii=False, indent=2)


def call_gemini_models(
    client,
    models,
    prompt,
    exhausted_models,
    retries_per_model=1,
    temperature=None,
    transient_failures=None,
):
    last_err = None
    for model_name in models:
        if model_name in exhausted_models:
            continue
        timeout_ms = get_model_timeout_ms(model_name)
        config_kwargs = {
            "http_options": types.HttpOptions(
                timeout=timeout_ms,
                retry_options=types.HttpRetryOptions(attempts=1),
            )
        }
        if temperature is not None:
            config_kwargs["temperature"] = temperature
        gen_config = types.GenerateContentConfig(**config_kwargs)

        for attempt in range(retries_per_model):
            t0 = time.time()
            try:
                response = client.models.generate_content(
                    model=model_name,
                    contents=prompt,
                    config=gen_config,
                )
                if response and response.text:
                    print(f"Success with model: {model_name} ({time.time() - t0:.1f}s)")
                    return response.text.strip()
            except Exception as e:
                elapsed = time.time() - t0
                err_str = str(e)
                print(
                    f"Model {model_name} (attempt {attempt + 1}/{retries_per_model}, "
                    f"{elapsed:.1f}s/{timeout_ms // 1000}s) failed: {err_str[:250]}"
                )
                last_err = e
                err_low = err_str.lower()
                is_permanent = (
                    "429" in err_str
                    or "RESOURCE_EXHAUSTED" in err_str
                    or "404" in err_str
                    or "NOT_FOUND" in err_str
                    or "400" in err_str
                    or "INVALID_ARGUMENT" in err_str
                    or "not supported" in err_low
                )
                is_transient = (
                    "503" in err_str
                    or "UNAVAILABLE" in err_str
                    or "504" in err_str
                    or "DEADLINE_EXCEEDED" in err_str
                    or "timeout" in err_low
                )
                if is_permanent:
                    exhausted_models.add(model_name)
                    print(f"Model marked unavailable for this run: {model_name}")
                    break
                if is_transient:
                    if transient_failures is not None:
                        transient_failures[model_name] = transient_failures.get(model_name, 0) + 1
                        if transient_failures[model_name] >= 2:
                            exhausted_models.add(model_name)
                            print(f"Model marked unavailable after repeated transient errors: {model_name}")
                    break
                if attempt < retries_per_model - 1:
                    time.sleep(4 * (attempt + 1))

    print(f"Զգուշացում․ չհաջողվեց ստանալ պատասխան մոդելներից։ Վերջին սխալը՝ {last_err}")
    return None


def parse_screen_result(raw_text, recent_items):
    text = (raw_text or "").strip()
    if not text:
        return {"status": "new"}

    first_line, _, rest = text.partition("\n")
    first_clean = first_line.strip().strip("*#` ")

    if first_clean.upper().strip(".! ") == "SKIP" and len(rest.strip()) < 100:
        return {"status": "skip"}

    if recent_items and first_clean.upper().startswith("DUPLICATE"):
        after_colon = first_clean.split(":", 1)[1].strip() if ":" in first_clean else first_clean
        m = re.search(r"\b(\d+)\b", after_colon)
        if m:
            idx = int(m.group(1))
            if 1 <= idx <= len(recent_items):
                reason = after_colon.split("|", 1)[1].strip() if "|" in after_colon else ""
                return {
                    "status": "duplicate",
                    "ref_item": recent_items[idx - 1],
                    "reason": clean_georgian_leaks(reason),
                }

    return {"status": "new"}


def parse_translation_result(raw_text):
    text = (raw_text or "").strip()
    if not text:
        return None

    first_line, _, rest = text.partition("\n")
    first_clean = first_line.strip().strip("*#` ")

    if first_clean.upper().startswith("DIGEST:"):
        digest = first_clean.split(":", 1)[1].strip()
        body = rest.strip()
        if not body:
            return None
        if not digest:
            digest = " ".join(body.split())[:220]
        return {"text": body, "digest": digest[:300]}

    fallback_digest = " ".join(text.split())[:220]
    return {"text": text, "digest": fallback_digest}


def extract_best_article_text(html_bytes):
    soup = BeautifulSoup(html_bytes, "html.parser")
    for tag in soup(["script", "style", "noscript", "nav", "header", "footer", "aside", "form", "iframe"]):
        tag.decompose()

    candidates = []

    def collect_from(node):
        if not node:
            return
        paragraphs = [
            p.get_text(" ", strip=True)
            for p in node.find_all("p")
            if len(p.get_text(" ", strip=True)) > 20
        ]
        text = "\n".join(paragraphs).strip()
        if len(text) < 120:
            raw_lines = [
                line.strip()
                for line in node.get_text("\n", strip=True).splitlines()
                if len(line.strip()) > 25
            ]
            alt_text = "\n".join(raw_lines).strip()
            if len(alt_text) > len(text):
                text = alt_text
        if text:
            candidates.append(text)

    for sel in ARTICLE_BODY_SELECTORS:
        for node in soup.select(sel):
            collect_from(node)

    if not candidates or max(len(c) for c in candidates) < 200:
        for node in soup.find_all(["article", "main"]):
            collect_from(node)

    if not candidates or max(len(c) for c in candidates) < 200:
        all_p = [
            p.get_text(" ", strip=True)
            for p in soup.find_all("p")
            if len(p.get_text(" ", strip=True)) > 25
        ]
        if all_p:
            candidates.append("\n".join(all_p).strip())

    if not candidates:
        return ""
    return max(candidates, key=len)


def fetch_article_text(url, fallback_text=""):
    fallback_trimmed = fallback_text[:MAX_FALLBACK_CHARS]
    if "news.google.com" in urlparse(url).netloc.lower():
        return fallback_trimmed, True, False
    try:
        resp = smart_get(url, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            print(f"Article HTTP {resp.status_code} (fallback to lead): {url}")
            return fallback_trimmed, False, False
        full_text = extract_best_article_text(resp.content)
        if len(full_text) >= 100:
            return full_text[:MAX_ARTICLE_CHARS], True, True
        print(f"Article body too short ({len(full_text)} chars, fallback to lead): {url}")
        return fallback_trimmed, True, False
    except Exception as e:
        print(f"Error fetching full article (fallback to lead) {url}: {type(e).__name__}")
        return fallback_trimmed, False, False


def scan_single_rss(source, url, cutoff, seen_set):
    try:
        resp = smart_get(url, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            return {"ok": False, "source": source, "primary": [], "secondary": [], "skipped": [], "touched": [], "error": f"HTTP {resp.status_code}"}
        feed = feedparser.parse(resp.content)
        primary = []
        secondary = []
        skipped = []
        for entry in feed.entries[:30]:
            raw_link = (entry.get("link") or "").strip()
            if not raw_link:
                continue
            seen_key = normalize_url(raw_link)
            if not seen_key or seen_key in seen_set:
                continue

            parsed_time = entry.get("published_parsed") or entry.get("updated_parsed")
            published = None
            if parsed_time:
                published = datetime.fromtimestamp(calendar.timegm(parsed_time), tz=timezone.utc)
            if published and published < cutoff:
                continue

            title = clean_html(entry.get("title", ""))
            summary = clean_html(entry.get("summary", "") or entry.get("description", ""))
            content_val = ""
            if entry.get("content") and isinstance(entry.get("content"), list):
                content_val = clean_html(entry["content"][0].get("value", ""))
            combined = f"{title}\n{summary}\n{content_val}".strip()

            item_data = {
                "type": "web",
                "source": source,
                "title": title,
                "fallback_text": combined[:MAX_FALLBACK_CHARS],
                "prefetched_text": None,
                "url": display_url(raw_link),
                "fetch_url": raw_link,
                "seen_key": seen_key,
                "published_ts": published.timestamp() if published else 0.0,
            }
            if matches_keywords(combined):
                primary.append(item_data)
            elif ENABLE_SECONDARY_FILTER and matches_secondary_keywords(combined):
                secondary.append(item_data)
            else:
                skipped.append(seen_key)

        return {"ok": True, "source": source, "total": len(feed.entries), "primary": primary, "secondary": secondary, "skipped": skipped, "touched": [], "error": None}
    except Exception as e:
        return {"ok": False, "source": source, "primary": [], "secondary": [], "skipped": [], "touched": [], "error": type(e).__name__}


GNEWS_KA_QUERY = (
    "(სომხეთი OR სომხეთის OR სომხეთს OR სომხეთში OR სომხური "
    "OR ერევანი OR ფაშინიანი OR ზანგეზურის OR ლარსი OR ლარსზე)"
)


def fetch_google_news_rss_fallback(source, site_url_or_domain, seen_set):
    domain = normalize_host(site_url_or_domain)
    if not domain:
        return {"ok": False, "source": f"{source} (GNews)", "total": 0, "fresh": 0, "primary": [], "secondary": [], "skipped": [], "touched": [], "error": "no domain"}
    # Վրացերեն բանալի բառերով որոնումը ստիպում է Google News-ին բերել կայքերի վրացերեն բաժինը՝ անգլերենի փոխարեն
    query = quote_plus(f"site:{domain} {GNEWS_KA_QUERY} when:2d")
    gnews_url = f"https://news.google.com/rss/search?q={query}&hl=ka&gl=GE&ceid=GE:ka"
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
    primary = []
    skipped = []
    fresh_count = 0
    try:
        resp = smart_get(gnews_url, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            return {"ok": False, "source": f"{source} (GNews)", "total": 0, "fresh": 0, "primary": [], "secondary": [], "skipped": [], "touched": [], "error": f"HTTP {resp.status_code}"}
        feed = feedparser.parse(resp.content)
        for entry in feed.entries:
            raw_link = (entry.get("link") or "").strip()
            if not raw_link:
                continue
            seen_key = normalize_url(raw_link)
            if not seen_key or seen_key in seen_set:
                continue
            parsed_time = entry.get("published_parsed") or entry.get("updated_parsed")
            published = None
            if parsed_time:
                published = datetime.fromtimestamp(calendar.timegm(parsed_time), tz=timezone.utc)
                if published < cutoff:
                    continue
            fresh_count += 1
            title = clean_html(entry.get("title", ""))
            summary = clean_html(entry.get("summary", "") or entry.get("description", ""))
            combined = f"{title}\n{summary}".strip()
            if GEORGIAN_LEAK_RE.search(combined) and matches_keywords(combined):
                primary.append({
                    "type": "web",
                    "source": f"{source} (via Google News)",
                    "title": title,
                    "fallback_text": combined[:MAX_FALLBACK_CHARS],
                    "prefetched_text": combined[:MAX_FALLBACK_CHARS],
                    "is_full_text": False,
                    "url": display_url(raw_link),
                    "fetch_url": raw_link,
                    "seen_key": seen_key,
                    "published_ts": published.timestamp() if published else 0.0,
                })
            else:
                skipped.append(seen_key)
        return {
            "ok": True,
            "source": f"{source} (GNews)",
            "total": len(feed.entries),
            "fresh": fresh_count,
            "primary": primary,
            "secondary": [],
            "skipped": skipped,
            "touched": [],
            "error": None,
        }
    except Exception as e:
        return {"ok": False, "source": f"{source} (GNews)", "total": 0, "fresh": 0, "primary": [], "secondary": [], "skipped": [], "touched": [], "error": type(e).__name__}


def scan_single_html(source, url, seen_set):
    try:
        resp = smart_get(url, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            if ENABLE_GOOGLE_NEWS_FALLBACK:
                fb = fetch_google_news_rss_fallback(source, url, seen_set)
                fb["used_gnews"] = True
                fb["html_error"] = f"HTTP {resp.status_code}"
                return fb
            return {"ok": False, "source": source, "primary": [], "secondary": [], "skipped": [], "touched": [], "error": f"HTTP {resp.status_code}", "used_gnews": False}

        soup = BeautifulSoup(resp.content, "html.parser")
        for tag in soup(["script", "style", "noscript", "nav", "footer", "form"]):
            tag.decompose()

        link_titles = {}
        for a in soup.find_all("a", href=True):
            raw_href = a["href"].strip()
            if not raw_href or raw_href.startswith(("javascript:", "mailto:", "tel:", "#")):
                continue
            full_url, _ = urldefrag(urljoin(resp.url, raw_href))
            if not is_valid_article_link(full_url, resp.url):
                continue
            title = " ".join(a.get_text(" ", strip=True).split())
            if len(title) < 20:
                continue
            key = normalize_url(full_url)
            prev = link_titles.get(key)
            if prev is None or len(title) > len(prev[1]):
                link_titles[key] = (full_url, title)

        if not link_titles:
            if ENABLE_GOOGLE_NEWS_FALLBACK:
                fb = fetch_google_news_rss_fallback(source, url, seen_set)
                fb["used_gnews"] = True
                fb["html_error"] = "0 links (JS page)"
                return fb
            return {"ok": False, "source": source, "primary": [], "secondary": [], "skipped": [], "touched": [], "error": "0 links", "used_gnews": False}

        primary = []
        secondary = []
        skipped = []
        touched = []
        unseen_count = 0
        for seen_key, (raw_link, title) in link_titles.items():
            if seen_key in seen_set:
                touched.append(seen_key)
                continue
            if unseen_count >= MAX_LINKS_PER_HTML_SITE:
                continue
            unseen_count += 1
            item_data = {
                "type": "web",
                "source": source,
                "title": title,
                "fallback_text": title[:MAX_FALLBACK_CHARS],
                "prefetched_text": None,
                "url": display_url(raw_link),
                "fetch_url": raw_link,
                "seen_key": seen_key,
                "published_ts": 0.0,
            }
            if matches_keywords(title):
                primary.append(item_data)
            elif ENABLE_SECONDARY_FILTER and matches_secondary_keywords(title):
                secondary.append(item_data)
            else:
                skipped.append(seen_key)

        return {
            "ok": True,
            "source": source,
            "total": len(link_titles),
            "unseen": unseen_count,
            "primary": primary,
            "secondary": secondary,
            "skipped": skipped,
            "touched": touched,
            "error": None,
            "used_gnews": False,
        }
    except Exception as e:
        if ENABLE_GOOGLE_NEWS_FALLBACK:
            fb = fetch_google_news_rss_fallback(source, url, seen_set)
            fb["used_gnews"] = True
            fb["html_error"] = type(e).__name__
            return fb
        return {"ok": False, "source": source, "primary": [], "secondary": [], "skipped": [], "touched": [], "error": type(e).__name__, "used_gnews": False}


def select_round_robin_candidates(candidates_by_site, max_total, max_per_site):
    selected = []
    deferred = 0
    site_names = list(candidates_by_site.keys())
    idx_map = {name: 0 for name in site_names}

    while len(selected) < max_total:
        progressed = False
        for name in site_names:
            if len(selected) >= max_total:
                break
            idx = idx_map[name]
            bucket = candidates_by_site[name]
            if idx < len(bucket) and idx < max_per_site:
                selected.append(bucket[idx])
                idx_map[name] = idx + 1
                progressed = True
        if not progressed:
            break

    for name in site_names:
        deferred += max(0, len(candidates_by_site[name]) - idx_map[name])

    return selected, deferred


def check_secondary_item(item):
    full_text, fetched_ok, is_full = fetch_article_text(
        item["fetch_url"], fallback_text=item["fallback_text"]
    )
    if not fetched_ok:
        return None, item
    if matches_keywords(full_text):
        item["prefetched_text"] = full_text
        item["is_full_text"] = is_full
        return True, item
    return False, item


def fetch_web_matches(hours=LOOKBACK_HOURS, seen_set=None):
    if seen_set is None:
        seen_set = set()
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)

    rss_results = []
    html_results = []
    gnews_direct_results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        rss_futs = [executor.submit(scan_single_rss, src, url, cutoff, seen_set) for src, url in RSS_FEEDS.items()]
        html_futs = [executor.submit(scan_single_html, src, url, seen_set) for src, url in HTML_SOURCES.items()]
        gnews_futs = (
            [executor.submit(fetch_google_news_rss_fallback, src, domain, seen_set) for src, domain in GOOGLE_NEWS_SITES.items()]
            if ENABLE_GOOGLE_NEWS_FALLBACK
            else []
        )
        for f in as_completed(rss_futs):
            rss_results.append(f.result())
        for f in as_completed(html_futs):
            html_results.append(f.result())
        for f in as_completed(gnews_futs):
            gnews_direct_results.append(f.result())

    rss_ok = 0
    for r in rss_results:
        if r["ok"]:
            rss_ok += 1
            print(f"RSS OK {r['source']}: entries={r['total']}, pri={len(r['primary'])}, sec={len(r['secondary'])}")
        else:
            print(f"RSS FAIL {r['source']}: {r['error']}")

    html_ok = 0
    gnews_ok = 0
    for r in html_results:
        if r.get("used_gnews"):
            if r["ok"]:
                gnews_ok += 1
                print(
                    f"GNews OK {r['source']} (HTML {r.get('html_error')}): "
                    f"entries={r['total']}, fresh={r.get('fresh', 0)}, pri={len(r['primary'])}"
                )
            else:
                print(f"HTML+GNews FAIL {r['source']}: HTML={r.get('html_error')}, GNews={r['error']}")
        elif r["ok"]:
            html_ok += 1
            print(f"HTML OK {r['source']}: links={r['total']}, new={r['unseen']}, pri={len(r['primary'])}, sec={len(r['secondary'])}")
        else:
            print(f"HTML FAIL {r['source']}: {r['error']}")

    for r in sorted(gnews_direct_results, key=lambda x: x["source"]):
        if r["ok"]:
            gnews_ok += 1
            print(
                f"GNews OK {r['source']}: entries={r['total']}, "
                f"fresh={r.get('fresh', 0)}, pri={len(r['primary'])}"
            )
        else:
            print(f"GNews FAIL {r['source']}: {r['error']}")

    matched = []
    skipped_keys = []
    touched_keys = []
    batch_keys = set()
    secondary_by_site = defaultdict(list)
    seen_secondary_keys = set()

    for res in rss_results + html_results + gnews_direct_results:
        for item in res["primary"]:
            key = item["seen_key"]
            if key not in batch_keys:
                batch_keys.add(key)
                matched.append(item)
        for item in res["secondary"]:
            key = item["seen_key"]
            if key not in batch_keys and key not in seen_secondary_keys:
                seen_secondary_keys.add(key)
                secondary_by_site[item["source"]].append(item)
        for key in res["skipped"]:
            if key not in batch_keys:
                skipped_keys.append(key)
        for key in res.get("touched", []):
            touched_keys.append(key)

    selected_secondary, deferred_secondary = select_round_robin_candidates(
        secondary_by_site,
        max_total=MAX_SECONDARY_FETCHES,
        max_per_site=MAX_SECONDARY_PER_SITE,
    )

    sec_hits = 0
    if selected_secondary:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [executor.submit(check_secondary_item, item) for item in selected_secondary]
            for f in as_completed(futures):
                hit, item = f.result()
                if hit is None:
                    # Հոդվածը չհաջողվեց բացել՝ չենք նշում որպես seen, հաջորդ անգամ կփորձի
                    continue
                key = item["seen_key"]
                batch_keys.add(key)
                if hit:
                    sec_hits += 1
                    matched.append(item)
                else:
                    skipped_keys.append(key)

    matched_keys = {m["seen_key"] for m in matched}
    final_skipped = [
        k for k in dict.fromkeys(skipped_keys)
        if k not in matched_keys and (k not in seen_secondary_keys or k in batch_keys)
    ]

    print(
        f"Web summary: RSS={rss_ok}/{len(RSS_FEEDS)}, HTML={html_ok}/{len(HTML_SOURCES)}, "
        f"GNews={gnews_ok}/{len(GOOGLE_NEWS_SITES) + (len(HTML_SOURCES) - html_ok)}, "
        f"matched={len(matched)} (sec_hits={sec_hits}), "
        f"sec_checked={len(selected_secondary)}/{MAX_SECONDARY_FETCHES}, "
        f"sec_deferred={deferred_secondary}, html_touched={len(dict.fromkeys(touched_keys))}"
    )
    return matched, final_skipped, touched_keys


def scan_single_telegram(channel, cutoff, seen_set):
    channel = channel.strip().lstrip("@")
    if not channel:
        return {"ok": False, "channel": channel, "matched": [], "skipped": [], "error": "empty"}
    url = f"https://t.me/s/{channel}"
    try:
        resp = smart_get(url, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            return {"ok": False, "channel": channel, "matched": [], "skipped": [], "error": f"HTTP {resp.status_code}"}
        soup = BeautifulSoup(resp.text, "html.parser")
        messages = soup.select(".tgme_widget_message_wrap")[-20:]
        matched = []
        skipped = []
        batch_local = set()

        for msg in messages:
            link_el = msg.select_one("a.tgme_widget_message_date")
            if not link_el or not link_el.has_attr("href"):
                continue
            raw_link = link_el["href"].strip()
            seen_key = normalize_url(raw_link)
            if not seen_key or seen_key in seen_set or seen_key in batch_local:
                continue

            time_el = msg.select_one("time.time")
            msg_dt = None
            if time_el and time_el.has_attr("datetime"):
                try:
                    iso_str = time_el["datetime"].replace("Z", "+00:00")
                    msg_dt = datetime.fromisoformat(iso_str)
                    if msg_dt.tzinfo is None:
                        msg_dt = msg_dt.replace(tzinfo=timezone.utc)
                    msg_dt = msg_dt.astimezone(timezone.utc)
                except ValueError:
                    msg_dt = None
            if msg_dt and msg_dt < cutoff:
                continue

            text_el = msg.select_one(".tgme_widget_message_text")
            text = text_el.get_text(" ", strip=True) if text_el else ""
            if not text:
                continue

            batch_local.add(seen_key)
            if matches_keywords(text):
                matched.append({
                    "type": "tg",
                    "source": f"Telegram @{channel}",
                    "title": "",
                    "fallback_text": text[:MAX_FALLBACK_CHARS],
                    "prefetched_text": None,
                    "url": display_url(raw_link),
                    "fetch_url": raw_link,
                    "seen_key": seen_key,
                    "published_ts": msg_dt.timestamp() if msg_dt else 0.0,
                })
            else:
                skipped.append(seen_key)

        return {"ok": True, "channel": channel, "matched": matched, "skipped": skipped, "error": None}
    except Exception as e:
        return {"ok": False, "channel": channel, "matched": [], "skipped": [], "error": type(e).__name__}


def fetch_telegram_matches(hours=LOOKBACK_HOURS, seen_set=None):
    if seen_set is None:
        seen_set = set()
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)

    results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(scan_single_telegram, ch, cutoff, seen_set) for ch in TELEGRAM_CHANNELS]
        for f in as_completed(futures):
            results.append(f.result())

    matched = []
    skipped = []
    ok_count = 0
    for res in results:
        if res["ok"]:
            ok_count += 1
            matched.extend(res["matched"])
            skipped.extend(res["skipped"])
        else:
            print(f"TG FAIL @{res['channel']}: {res['error']}")

    print(f"TG summary: channels_ok={ok_count}/{len(TELEGRAM_CHANNELS)}, matched={len(matched)}")
    return matched, list(dict.fromkeys(skipped))


def fetch_meltwater_matches(seen_set=None):
    if not ENABLE_MELTWATER_IMAP:
        return []
    if fetch_meltwater_items is None:
        print("MW IMAP: skipped (meltwater_imap.py not found)")
        return []
    if seen_set is None:
        seen_set = set()

    raw_items = fetch_meltwater_items(
        label=MELTWATER_IMAP_LABEL,
        seen_urls=None,
        max_emails=MELTWATER_MAX_EMAILS,
    )

    matched = []
    batch_keys = set()
    now_ts = time.time()

    for item in raw_items:
        raw_link = (item.get("url") or "").strip()
        if not raw_link:
            print(f"MW DROP (no url): {item.get('source')}")
            continue

        is_news = item.get("alert_source") == "news"
        doc_id = (item.get("doc_id") or "").strip()
        seen_key = normalize_url(raw_link)

        # Սոցցանցերում (հատկապես Facebook-ում) տարբեր գրառումներ կարող են նույն էջի URL-ն ունենալ․
        # կցում ենք Meltwater-ի եզակի documentId-ն, որ նույն էջի հաջորդ գրառումները չկորչեն
        if not is_news and doc_id and seen_key:
            sep = "&" if "?" in seen_key else "?"
            seen_key = normalize_url(f"{seen_key}{sep}mw_doc={doc_id}")

        if not seen_key:
            print(f"MW DROP (bad url): {raw_link}")
            continue
        if seen_key in seen_set:
            print(f"MW DROP (already seen): {item.get('source')} | {raw_link}")
            continue
        if seen_key in batch_keys:
            print(f"MW DROP (batch dup): {item.get('source')} | {raw_link}")
            continue
        batch_keys.add(seen_key)

        origin_type = (item.get("origin_type") or "").lower()
        title = (item.get("title") or "").strip()
        summary = (item.get("summary") or "").strip()

        if is_news:
            fallback_text = f"{title}\n{summary}".strip() if summary else title
            item_type = "mw_news"
        else:
            # X/Facebook գրառումներում ամբողջ տեքստն արդեն summary-ում է
            if origin_type in ("twitter", "x", "facebook") and summary:
                title = ""
                fallback_text = summary
            else:
                fallback_text = (
                    f"{title}\n{summary}".strip()
                    if (summary and summary != title)
                    else (title or summary)
                )
            item_type = "mw_social"

        if not fallback_text:
            print(f"MW DROP (empty text): {item.get('source')} | {raw_link}")
            continue

        matched.append({
            "type": item_type,
            "source": item.get("source") or "Meltwater",
            "title": title,
            "fallback_text": fallback_text[:MAX_FALLBACK_CHARS],
            "prefetched_text": None,
            "url": display_url(raw_link),
            "fetch_url": raw_link,
            "seen_key": seen_key,
            "published_ts": now_ts,
        })

    print(f"MW summary ({MELTWATER_IMAP_LABEL}): matched={len(matched)}")
    return matched


def screen_news_with_gemini(
    client,
    filter_models,
    source,
    title,
    article_text,
    recent_items,
    exhausted_models,
    length_tag="լրիվ հոդված",
    transient_failures=None,
):
    recent_items = recent_items or []
    excerpt = build_screen_excerpt(article_text)

    dup_block = ""
    new_step_num = 3
    if recent_items:
        new_step_num = 4
        lines = []
        for i, item in enumerate(recent_items, 1):
            chars_part = f" | {item['chars']} նիշ" if item.get("chars") else ""
            lines.append(
                f"{i}. [{item.get('source', '')} | {item.get('length_tag', 'նյութ')}{chars_part}] {item.get('digest', '')}"
            )
        dup_block = f"""
3. Կրկնության կանոն (DUPLICATE) — վերջին 48 ժամում արդեն ուղարկված նյութերի կարճ ամփոփումների ցանկ (ամեն տողը մեկ նյութի սեղմ բովանդակությունն է, ոչ թե ամբողջական տեքստը)․
{chr(10).join(lines)}

- Համարիր DUPLICATE, երբ սա ցուցակում արդեն եղած նույն խոսնակի նույն հայտարարության, նույն հանդիպման կամ նույն իրադարձության վերատպումն ու վերաշարադրանքն է։ Նույն ելույթի երկրորդական մանրամասները նոր նյութ չեն դարձնում։
- Եթե ընթացիկ նյութը նշված է որպես [կարճ լուր / սոցցանց] կամ [կարճ լուր / լիդ] (օր.՝ Facebook/X/Telegram-ի 1–2 նախադասանոց գրառում, հանդիպման կարճ ազդարարում, լուսանկարի մակագրություն կամ նույն այցից/ճեպազրույցից առանձնացված արարողակարգային/ընդհանուր մեջբերում), իսկ ցուցակում արդեն կա նույն խոսնակի, նույն հանդիպման կամ նույն այցի մասին նյութ՝ պարտադիր համարիր DUPLICATE (նույնիսկ եթե տվյալ մեջբերումը բառացի չկա ամփոփման տողում)․ պատասխանիր NEW միայն այն դեպքում, երբ գրառումը պարունակում է էականորեն նոր քաղաքական հայտարարություն, կոնկրետ նոր փաստ կամ նոր իրադարձություն։
- Պատասխանիր NEW, եթե ցուցակում եղած նախորդ նյութը նշված է որպես [կարճ լուր / սոցցանց] կամ [կարճ լուր / լիդ], իսկ ընթացիկ նյութը լրիվ հոդված է՝ էական նոր փաստերով, թվերով, մեջբերումներով կամ վերլուծությամբ։
- Պատասխանիր NEW նաև, եթե սա նոր իրադարձություն է, այլ պաշտոնյայի/փորձագետի արձագանք է կամ նոր զարգացում է։
- Եթե կրկնություն է, պատասխանիր ՄԻԱՅՆ մեկ տողով՝
DUPLICATE: <համարը> | <2-5 բառով նյութի էությունը հայերեն, առանց վրացատառերի>
"""

    prompt = f"""
Ստուգիր ներքևում տրված վրացական լրատվական նյութը և որոշիր՝ այն բաց թողնել (SKIP), կրկնություն է (DUPLICATE), թե նոր կարևոր նյութ է (NEW)։

1. Առաջնահերթ պահպանման կանոն (ԵՐԲԵՔ մի՛ արա SKIP — այս կետը գերակայում է միայն 2-րդ կետի SKIP կանոններին, ԲԱՅՑ չի չեղարկում կրկնության (DUPLICATE) ստուգումը, և գործում է ՄԻԱՅՆ այն դեպքում, երբ նյութն իրականում առնչվում է Հայաստանին, Հարավային Կովկասին կամ Վրաստանով ու տարածաշրջանով անցնող տարանցիկ միջանցքներին/սահմանային անցակետերին).
ԵՐԲԵՔ մի՛ արա SKIP, եթե նյութը համապատասխանում է ստորև նշվածներից որևէ մեկին՝
- Հայաստանին, Հարավային Կովկասին կամ տարածաշրջանային տարանցմանը վերաբերող վրացական հարթակի սեփական վերլուծություն է (օր.՝ «Տրանսկոր», Civil.ge, Netgazeti և այլն) կամ վրացի պաշտոնյայի, քաղաքական գործչի, փորձագետի, բիզնեսի ներկայացուցչի արձագանք/մեկնաբանություն է։
- Վերաբերում է Վրաստան–Հայաստան երկկողմ հարաբերություններին, փոխայցերին, Վրաստանի միջով կամ Հարավային Կովկասի տարանցմանը, սահմանային անցակետերին (Վերին Լարս, Սադախլո, Բագրատաշեն), Բաքու–Թբիլիսի–Կարս երկաթուղուն, Փոթիի/Բաթումիի/Անակլիայի նավահանգիստներին, «Միջին միջանցքին», «Զանգեզուրի միջանցք»/«Թրամփի ուղի»/TRIPP կամ «Խաղաղության խաչմերուկ» նախագծերի ազդեցությանը Վրաստանի ու տարածաշրջանի վրա, կամ ՀՀ պաշտոնյան ուղիղ խոսում է Վրաստանի մասին / հարցազրույց է տալիս վրացական լրատվամիջոցին։
- Վերաբերում է միջազգային կառույցներում (ԵԱՀԿ, ԵՄ, ՄԱԿ, ԵԽԽՎ և այլն) Վրաստանի քվեարկություններին, արգելափակումներին կամ դիրքորոշումներին Հայաստանին և Հարավային Կովկասին առնչվող հարցերում։
- Տեքստը շատ կարճ է (միայն վերնագիր կամ կարճ լիդ՝ չբացված էջից, Google News-ից կամ Meltwater-ից), և թեման առնչվում է Հայաստանին, Հարավային Կովկասին կամ տարածաշրջանային տարանցմանը/սահմանային անցակետերին․ եթե կարճ տեքստից ակնհայտ չէ, որ սա պարզապես հայկական կամ երրորդ երկրի լուրի զուտ վերատպում է, մի՛ արա SKIP (բայց պարտադիր ստուգիր կրկնության կանոնով՝ արդյոք արդեն ուղարկված նյութի կրկնություն չէ)։

2. Զտման կանոն (SKIP).
Եթե նյութը չի ընկնում 1-ին կետի պահպանվող թեմաների մեջ, պատասխանիր ՄԻԱՅՆ մեկ բառով՝ SKIP, եթե նյութը համապատասխանում է ստորև նշվածներից որևէ մեկին․
- Նյութում բոլորովին չեն հիշատակվում Հայաստանը, Հարավային Կովկասի տարանցիկ միջանցքները կամ սահմանային անցակետերը (օր․՝ զուտ Վրաստանի ներքաղաքական վեճեր, Վրաստան–ԵՄ/ԱՄՆ ներքին թեմաներ, տոնական շնորհավորանքներ կամ ընդհանուր միջազգային լուրեր՝ առանց Հայաստանի և տարածաշրջանային տարանցման հետ կապի)։
- Զուտ սպորտային է (ֆուտբոլ, ըմբշամարտ, շախմատ, մրցաշարեր), շոու-բիզնեսի/ժամանցի մասին է, կենցաղային/քրեական պատահար է՝ առանց միջպետական կամ սահմանային նշանակության, կամ Հայաստանը/Երևանը/հայերին հիշատակում է միայն պատահական, ոչ էական համատեքստում։
- Սոցցանցի (Facebook, X, YouTube) անձնական, կենցաղային, տուրիստական, գովազդային կամ շարքային օգտատիրոջ ոչ քաղաքական/ոչ փորձագիտական գրառում կամ մեկնաբանություն է (օր․՝ ճամփորդության/տոների պլաններ, հյուրանոցի/տուրի գովազդ, աշխատանք փնտրել, առօրյա զրույց)․ բացի քաղաքական գործիչների, պաշտոնյաների, դիվանագետների, լրագրողների, փորձագետների և պաշտոնական էջերի քաղաքական գրառումներից (նույնիսկ եթե դրանք կարճ են կամ հեգնական)։
- Հայկական մամուլի կամ երրորդ երկրների մամուլի (օր.՝ ռուսական/արևմտյան գործակալություններ, Կրեմլի հայտարարություններ, հայկական կամ ադրբեջանական կայքեր) ուղիղ վրացերեն թարգմանություն/վերատպում է, կամ բացառապես ՀՀ կամ երրորդ երկրի պաշտոնյաների (օր.՝ Փաշինյան, Ալեն Սիմոնյան, Նարիշկին, Պեսկով) հայտարարությունների վերաշարադրանք է՝ ԱՌԱՆՑ վրացական պաշտոնական արձագանքի, վրացի փորձագետի/վերլուծաբանի մեկնաբանության, վրացական խմբագրական վերլուծության կամ Վրաստանի շահերի/տարանցման/սահմանների հետ ուղիղ կապի։
{dup_block}
{new_step_num}. Եթե նյութը կարևոր է և կրկնություն չէ, պատասխանիր ՄԻԱՅՆ մեկ բառով՝ NEW։
- Ոչ մի այլ տեքստ կամ բացատրություն մի՛ գրիր։

Աղբյուր՝ {source}
Տեքստի կարգավիճակ՝ {length_tag} ({len(article_text)} նիշ)
Վերնագիր՝ {title}
Տեքստ՝
{excerpt}
"""
    raw = call_gemini_models(
        client,
        filter_models,
        prompt,
        exhausted_models,
        temperature=0.0,
        transient_failures=transient_failures,
    )
    return parse_screen_result(raw, recent_items)

def proofread_script_leaks(client, filter_models, text, exhausted_models, transient_failures=None):
    prompt = f"""
Սրբագրիր ստորև բերված հայերեն տեքստը՝ ուղղելով ՄԻԱՅՆ չթարգմանված վրացերեն բառերը (հասարակ բառերը թարգմանիր գրական հայերենով՝ օր․՝ «მცდარი» → «սխալ/կեղծ», իսկ հատուկ անունները գրիր հայատառ), հայերեն բառերի ներսում սխալմամբ խառնված լատինատառերը և ակնհայտ տառասխալները։
- Մի՛ փոխիր տեքստի իմաստը, կառուցվածքը, թվերը, ամսաթվերը կամ պարբերությունները։
- Վերադարձրու ՄԻԱՅՆ ուղղված հայերեն տեքստը՝ առանց մեկնաբանությունների և առանց markdown նշանների։

Տեքստ՝
{text}
"""
    fixed = call_gemini_models(
        client,
        filter_models,
        prompt,
        exhausted_models,
        temperature=0.0,
        transient_failures=transient_failures,
    )
    if fixed and len(fixed) >= len(text) * 0.6:
        return fixed
    return text


def format_news_with_gemini(
    client,
    translate_models,
    source,
    title,
    article_text,
    exhausted_models,
    transient_failures=None,
):
    prompt = f"""
Թարգմանիր և խտացված, մոնիթորինգային-վերլուծական հայերենով ներկայացրու ստորև տրված վրացական նյութը՝ առանց տառացի թարգմանության և առանց ավելորդ ծավալի, բայց անփոփոխ պահպանելով բոլոր էական փաստերը, թվերը, դիրքորոշումներն ու քաղաքական-տնտեսական շեշտադրումները։

Թեմատիկ առաջնահերթություն (շատ կարևոր).
- Եթե հոդվածը, հարցազրույցը կամ մամուլի ասուլիսը բազմաթեմա է (օր․՝ Վրաստանի ներքաղաքական վեճեր, ԵՄ/ԱՄՆ հարաբերություններ, այլ երկրների թեմաներ), ԲԱՅՑ մեջը կա հատված Հայաստանի, Հարավային Կովկասի, Վրաստան–Հայաստան հարաբերությունների, Վերին Լարսի/սահմանային անցակետերի, տարանցիկ միջանցքների («Միջին միջանցք», «Բաքու–Թբիլիսի–Կարս», «Զանգեզուրի միջանցք», «Թրամփի ուղի» / TRIPP, «Խաղաղության խաչմերուկ») կամ միջազգային կառույցներում (ԵԱՀԿ, ԵՄ, ՄԱԿ) Հայաստանին առնչվող դիրքորոշումների մասին, ապա՝
  - գլխավոր ուշադրությունն ու ծավալը հատկացրու հենց այդ թեմատիկ հատվածին․ պարտադիր հիշատակիր կոնկրետ հարցը կամ տերմինը և ճշգրիտ փոխանցիր բոլոր նրբերանգներն ու ուղերձները,
  - մնացած՝ մեր թեմայի հետ կապ չունեցող ներքին կամ կողմնակի թեմաները մի՛ ծավալիր (բավարարվիր 1 սեղմ նախադասությամբ՝ միայն համատեքստը պարզ դարձնելու համար, կամ բաց թող երկրորդական մանրամասները)։

Ծավալը և կառուցվածքը (պահպանիր լակոնիկությունը, բայց մի՛ կորցրու կարևոր բովանդակությունը).
- Ամբողջ տեքստը պետք է տեղավորվի ՄԵԿ Telegram հաղորդագրության մեջ (առավելագույնը մինչև 3500 նիշ)․
  - սովորական լուրերը՝ մոտ 400–1200 նիշ (ըստ իմաստի՝ 1–6 պարբերություն),
  - միջին ծավալի վերլուծական հոդվածներն ու հարցազրույցները՝ ամփոփ, մոտ 1500–2200 նիշ,
  - առանձնապես ծավալուն, բազմաշերտ վերլուծությունները, համաժողովների ամփոփումները, զեկույցներն ու մեծ հարցազրույցները՝ մինչև 3000–3500 նիշ՝ խմբավորելով գլխավոր եզրակացությունները, կարևոր թվերը, սակագները, ժամկետներն ու տարածաշրջանային ռիսկերը (առանց կրկնվող բացատրությունների կամ ամեն բանախոսի ամբողջ ելույթը վերաշարադրելու)։
- Մի՛ կրճատիր կարևոր թվերը, անունները, սակագները, իրավական/քաղաքական ձևակերպումներն ու առանցքային փաստարկները միայն փոքր ծավալ ստանալու համար, բայց նաև մի՛ «ջուր լցրու» կարճ կամ կրկնվող նյութերի վրա։
- Պաշտոնական, դիվանագիտական կամ օպերատիվ լուր․ ուղիղ սկսիր պաշտոնյայից կամ դեպքից (մի՛ գրիր «... լրատվամիջոցը հաղորդում է», եթե աղբյուրի նշումն իմաստային կարևորություն չունի), շարադրիր տրամաբանորեն բաժանված պարբերություններով (կարճ լուրը՝ 1–3, ավելի հարուստ պաշտոնական հաղորդագրությունը՝ 2–6 պարբերություն՝ առանց մեկական նախադասության մասնատման)․ ընդհանուր մասը ներկայացրու անուղղակի խոսքով, իսկ բնագրում եղած առավել կարևոր, առանցքային կամ քաղաքականապես սուր մեջբերումները պարտադիր փոխանցիր չակերտավոր ուղիղ խոսքով՝ «...»,- ձևաչափով (օր.՝ «...»,- նշել է նախարարը։ կամ «...»,- ընդգծել է նա։)։
- Վերլուծական հոդված, հարցազրույց, քննարկում կամ համաժողով․ 1–2 նախադասությամբ նշիր լրատվամիջոցը, հեղինակին/խոսնակին և գլխավոր թեզը, ապա ձևաչափն ընտրիր ըստ նյութի խտության՝
  - Եթե նյութը միաթեմա է, փոքր/միջին ծավալի է, կարճ հարցազրույց/մեկնաբանություն է, կամ բազմաթեմա ասուլիսից առանձնացվել է միայն մեր թեմային վերաբերող հատվածը՝ շարադրիր 2–6 կապակցված պարբերությամբ (առանց գծիկների)՝ առավել կարևոր ձևակերպումները պահելով չակերտավոր ուղիղ խոսքով։
  - Գծիկներով (-) ներկայացրու ՄԻԱՅՆ այն դեպքում, երբ բնագիրը ծավալուն, բազմաշերտ վերլուծություն, զեկույց, համաժողով կամ մեծ հարցազրույց է՝ մի քանի տարբեր ենթաթեմաներով, թվերով ու փաստարկներով․ այդ դեպքում գրիր ըստ ժանրի համապատասխան ներածական՝ առանց շեղ գծի (օր.՝ «Հոդվածի հիմնական շեշտադրումներն են՝», «Հարցազրույցի հիմնական շեշտադրումներն են՝», «Ասուլիսի հիմնական շեշտադրումներն են՝» կամ «Համաժողովի հիմնական շեշտադրումներն են՝») և ներկայացրու 4–7 սեղմ գծիկով (-) (առանձնապես ծավալուն նյութերի դեպքում՝ մինչև 8–10 գծիկով)՝ ամեն կետը 1–2 խիտ նախադասությամբ, առանցքային հատվածներում պահպանելով նաև չակերտավոր ուղիղ մեջբերումներ և առանց ամեն կետում «Հեղինակը նշում է» կրկնելու։
- Եթե տրված տեքստը շատ կարճ է (միայն վերնագիր կամ լիդ), ճշգրիտ թարգմանիր եղածը՝ առանց որևէ բան հորինելու։

Լեզու, հապավումներ և խմբագրական կանոններ.
- Ամբողջ տեքստը գրիր ԲԱՑԱՌԱՊԵՍ գրական հայերենով և հայատառ․ բոլոր հասարակ վրացերեն բառերը պարտադիր թարգմանիր գրական հայերենով (ԵՐԲԵՔ մի՛ թող վրացերեն հասարակ բառը և մի՛ տառադարձիր այն հայատառ՝ օր.՝ «მცდარი»-ն թարգմանիր «սխալ/կեղծ», «ტელევიზიები»-ն՝ «հեռուստաընկերություններ»)։ Հայատառ տառադարձիր ՄԻԱՅՆ հատուկ անունները՝ անձնանունները, տեղանունները, գերատեսչությունների ու վրացական լրատվամիջոցների անվանումները (օր.՝ «TV Պիրվելի», «Տրանսկոր», «Ճորոխ», «Լոճինի»)։ Չօգտագործես ոչ մի վրացերեն տառ, հայերեն բառերի ներսում ոչ մի լատինատառ չխառնես, և հետևիր, որ բառերի արանքում բացատները չկորչեն։
- Հայտնի կառույցների և պետությունների անունները գրիր ընդունված հայերեն հապավումներով՝ ՀՀ, ՌԴ, ԱՄՆ, ԵՄ, ՄԱԿ, ՆԱՏՕ, ԵԱՏՄ, ԱՊՀ, ՀՀ ԱԳՄԱ նախարարություն / ՀՀ ԱԳՄԱ նախարար (Հայաստանի արտաքին գործերի և միջազգային առևտրի նախարարություն/նախարար՝ մի՛ փոխիր «ԱԳՆ»-ով և փակագծերում պարզաբանում մի՛ ավելացրու), մյուս երկրների համար՝ ԱԳՆ / ԱԳ նախարար (կամ արտգործնախարար), ՊՆ, ՆԳՆ, ԱԽ, ՊԱԾ (Վրաստանի պետական անվտանգության ծառայություն), ԿԲ, ԶԼՄ։ Մի՛ հորինիր սեփական կամ անհասկանալի հապավումներ։ Լատինատառ թող միայն միջազգային հապավումներն ու օտարալեզու ընկերությունների անունները (TRIPP, TDC, DFC, G20, EIB, TCRC, PPP, TEU, TV) և առաջին տողի DIGEST: բառը։
- Պահպանիր ընդունված ձևերն ու չակերտները՝ «Զանգեզուրի միջանցք» (պարտադիր չակերտներով), «Թրամփի ուղի», «Խաղաղության խաչմերուկ», «Միջին միջանցք», «Բաքու–Թբիլիսի–Կարս», «Վերին Լարս», «Մեկ գոտի, մեկ ճանապարհ»։
- Մի՛ մեղմացրու և մի՛ խեղաթյուրիր խոսնակի կամ հեղինակի քաղաքական ձևակերպումները, նախազգուշացումները կամ գնահատականները․ փոխանցիր ճշգրիտ և չեզոք՝ վերագրելով աղբյուրին/խոսնակին, առանց քո սեփական մեկնաբանությունների։
- Առանց էմոջիների, markdown նշանների (** կամ ##), URL հղումների և ավելորդ ներածությունների։ Մի՛ հորինիր ոչ մի փաստ, որը չկա բնագրում։

Պատասխանի առաջին տողը.
- Ամենաառաջին տողը պարտադիր սկսիր լատինատառ DIGEST: բառով և մեկ կարճ նախադասությամբ ամփոփիր գլխավորը (առաջնահերթ՝ Հայաստանին/Կովկասին/տարանցմանը վերաբերող մասը)՝
DIGEST: <խոսնակը կամ լրատվամիջոցը, գլխավոր փաստն ու առանցքային թիվը/թեման>
- Ապա թող մեկ դատարկ տող և նոր շարադրիր հայերեն նյութը։

Աղբյուր՝ {source}
Վերնագիր՝ {title}
Տեքստ՝
{article_text}
"""
    raw = call_gemini_models(
        client,
        translate_models,
        prompt,
        exhausted_models,
        temperature=0.15,
        transient_failures=transient_failures,
    )
    parsed = parse_translation_result(raw)
    if not parsed:
        return None
    if ENABLE_LEAK_PROOFREAD and has_script_leak(parsed["text"]):
        print(f"Script leak detected in translation, proofreading: {source}")
        parsed["text"] = proofread_script_leaks(
            client,
            FILTER_MODELS,
            parsed["text"],
            exhausted_models,
            transient_failures=transient_failures,
        )
    parsed["text"] = clean_georgian_leaks(parsed["text"])
    parsed["digest"] = clean_georgian_leaks(parsed["digest"])
    return parsed


def send_telegram(text):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    ok = True
    remaining = text.strip()
    while remaining:
        if len(remaining) <= 4000:
            chunk, remaining = remaining, ""
        else:
            split_at = remaining.rfind("\n", 0, 4000)
            if split_at == -1:
                split_at = 4000
            chunk, remaining = remaining[:split_at], remaining[split_at:].lstrip("\n")

        try:
            resp = requests.post(
                url,
                json={
                    "chat_id": CHAT_ID,
                    "text": chunk,
                    "disable_web_page_preview": True,
                },
                timeout=20,
            )
            if resp.status_code != 200:
                print(f"Telegram send error: {resp.status_code} {resp.text[:300]}")
                ok = False
        except Exception as e:
            print(f"Telegram request failed: {type(e).__name__}")
            ok = False
    return ok


if __name__ == "__main__":
    started = time.time()
    seen_list, seen_set = load_seen_urls()
    recent_list = load_recent_sent()

    web_matches, web_skipped, html_touched = fetch_web_matches(
        hours=LOOKBACK_HOURS, seen_set=seen_set
    )
    tg_matches, tg_skipped = fetch_telegram_matches(hours=LOOKBACK_HOURS, seen_set=seen_set)
    mw_matches = fetch_meltwater_matches(seen_set=seen_set)

    # HTML կայքերի գլխավոր էջում դեռ մնացած արդեն տեսած հղումները թարմացնում ենք ցուցակի վերջում
    if html_touched:
        seen_list = touch_seen_urls(html_touched, seen_list, seen_set)

    for skipped in web_skipped + tg_skipped:
        add_seen(skipped, seen_list, seen_set)

    all_matches = []
    seen_in_run = set()
    for item in web_matches + tg_matches + mw_matches:
        key = item["seen_key"]
        if key not in seen_in_run:
            seen_in_run.add(key)
            all_matches.append(item)

    # 1. Նախ առաջնահերթություն ենք տալիս կայքերին (web/mw_news -> GNews -> TG -> սոցցանց)
    all_matches.sort(
        key=lambda x: (base_source_priority(x), -x.get("published_ts", 0.0))
    )

    if not all_matches:
        save_seen_urls(seen_list)
        print(f"Վրացական աղբյուրներում բանալի բառերով նոր հրապարակումներ չկան։ ({time.time() - started:.1f} վրկ)")
        raise SystemExit(0)

    print(f"Գտնվել է բանալի բառերին համապատասխան {len(all_matches)} նոր նյութ։")

    # 2. Ընտրված խմբաքանակի հոդվածների բուն տեքստը զուգահեռ քաշում ենք և
    #    կայքերի ներսում ամենածավալուն (մանրամասն) հոդվածները դնում ամենաառաջինը
    batch = all_matches[:MAX_ARTICLES_PER_RUN]
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        list(executor.map(resolve_candidate_text, batch))

    batch.sort(
        key=lambda x: (
            final_source_priority(x),
            -len(x.get("resolved_text", "")),
            -x.get("published_ts", 0.0),
        )
    )

    client = genai.Client(
        api_key=GEMINI_API_KEY,
        http_options=types.HttpOptions(
            timeout=35000,
            retry_options=types.HttpRetryOptions(attempts=1),
        ),
    )

    exhausted_models = set()
    transient_failures = {}
    sent_count = 0
    skipped_by_ai = 0
    dup_count = 0
    for item in batch:
        full_text = item["resolved_text"]
        is_full_text = item["resolved_is_full"]
        length_tag = classify_length_tag(item["type"], is_full_text, len(full_text))

        # Փուլ 1․ արագ/մեծ լիմիտով զտիչ (SKIP և DUPLICATE ստուգում)
        screened = screen_news_with_gemini(
            client,
            FILTER_MODELS,
            item["source"],
            item["title"],
            full_text,
            recent_list,
            exhausted_models,
            length_tag=length_tag,
            transient_failures=transient_failures,
        )

        if screened["status"] == "skip":
            print(f"AI SKIP: {item['source']} | {item['url']}")
            add_seen(item["seen_key"], seen_list, seen_set)
            save_seen_urls(seen_list)
            skipped_by_ai += 1
            continue

        if screened["status"] == "duplicate":
            dup_count += 1
            ref = screened["ref_item"]
            ref_source = ref.get("source", "նախկին աղբյուր")
            label = screened["reason"] or ref.get("digest", "")[:90]
            print(f"DUPLICATE: {item['source']} == {ref_source} | {item['url']}")

            if SEND_DUPLICATE_NOTICE:
                notice = f"Վերատպում ({label}՝ նույնը՝ {ref_source})․ {item['source']}\n{item['url']}"
                if send_telegram(notice):
                    add_seen(item["seen_key"], seen_list, seen_set)
                    save_seen_urls(seen_list)
                    time.sleep(1)
            else:
                add_seen(item["seen_key"], seen_list, seen_set)
                save_seen_urls(seen_list)
            continue

        # Փուլ 2․ որակյալ թարգմանություն միայն իրական նոր նյութերի համար
        translated = format_news_with_gemini(
            client,
            TRANSLATE_MODELS,
            item["source"],
            item["title"],
            full_text,
            exhausted_models,
            transient_failures=transient_failures,
        )
        if not translated:
            continue

        note = (
            "\n(ծանուցում․ հոդվածի ամբողջական էջը չի բացվել, թարգմանված է միայն կարճ լիդը)"
            if item["type"] in ("web", "mw_news") and not is_full_text and len(full_text) < 1200
            else ""
        )
        final_msg = f"{translated['text']}{note}\n{item['url']}"
        if send_telegram(final_msg):
            add_seen(item["seen_key"], seen_list, seen_set)
            save_seen_urls(seen_list)
            recent_list.append({
                "ts": round(time.time(), 1),
                "date": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                "source": item["source"],
                "length_tag": length_tag,
                "chars": len(full_text),
                "title": item["title"],
                "digest": translated["digest"],
                "url": item["url"],
            })
            save_recent_sent(recent_list)
            sent_count += 1
            time.sleep(1)

    save_seen_urls(seen_list)
    save_recent_sent(recent_list)
    print(
        f"Ավարտվեց՝ ուղարկվեց {sent_count}, AI SKIP={skipped_by_ai}, կրկնություն={dup_count}, "
        f"սպառված մոդելներ={sorted(exhausted_models)}, ընդամենը {time.time() - started:.1f} վրկ։"
    )
