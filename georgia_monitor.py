import calendar
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote_plus, urldefrag, urljoin, urlparse

import feedparser
import requests
from bs4 import BeautifulSoup
from google import genai
from google.genai import types

TELEGRAM_TOKEN = os.environ["GEORGIA_TELEGRAM_TOKEN"].strip()
CHAT_ID = os.environ["GEORGIA_CHAT_ID"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()

SEEN_FILE = "georgia_seen.json"
MAX_SEEN_ITEMS = 10000
LOOKBACK_HOURS = 3.0
MAX_ARTICLES_PER_RUN = 10
MAX_ARTICLE_CHARS = 25000
MAX_FALLBACK_CHARS = 12000
MAX_LINKS_PER_HTML_SITE = 60
REQUEST_TIMEOUT = (4, 6)  # 4 վրկ միացում, 6 վրկ ընթերցում

# Եթե HTML կայքը տա 403 / timeout / 0 հղում (JS-ով էջ), ավտոմատ կօգտվի Google News RSS-ից
ENABLE_GOOGLE_NEWS_FALLBACK = True

# Երկրորդ փուլի ստուգում (եթե վերնագրում ուղիղ բառը չկա, բայց կա SECONDARY_PATTERNS՝
# բացում է հոդվածն ու ներսում փնտրում PRIMARY_PATTERNS բառերը)
ENABLE_SECONDARY_FILTER = True
MAX_SECONDARY_FETCHES = 10

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ka-GE,ka;q=0.9,en;q=0.5",
}

# Ամենաարագ և թարգմանության/ամփոփման համար հարմար անվճար մոդելները դրված են առաջինը
CANDIDATE_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
    "gemini-3.6-flash",
    "gemini-3.8-flash",
    "gemini-4-hydrogen",
]

# Հիմնական բանալի բառեր — ՄԻԱՅՆ վրացերեն (արմատային regex՝ հոլովված ձևերն էլ բռնելու համար)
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
    r"ტრამპის\s+გზ",
    r"ტრამპის\s+მარშრუტ",
    r"ტრამპის\s+დერეფ",
    r"(?<![ა-ჰ])ირან",
    r"ყარაბაღ",
    r"შუა\s+დერეფ",
    r"ბაქო[\s\-–]+თბილისი[\s\-–]+ყარს",
    r"(?<![ა-ჰ])ლარს(?:ი|ს|მა|ზე|ში|თან|ამდე)",
    r"ზემო\s+ლარს",
    r"სტეფანწმინდა[\s\-–]+ლარს",
]

# 2-րդ փուլի ուղղորդող բառեր — ՄԻԱՅՆ վրացերեն
SECONDARY_PATTERNS = [
    r"სამხრეთ\s+კავკასი",
    r"კავკასი",
    r"აზერბაიჯან",
    r"(?<![ა-ჰ])ბაქო",
    r"ნახიჩევან",
    r"დერეფან",
    r"დერეფნ",
    r"ტრანზიტ",
    r"თურქეთ",
    r"ანკარ",
    r"რუსეთ",
    r"რკინიგზ",
    r"ანაკლი",
    r"საზღვარ",
    r"საზღვრ",
    r"ნავთობსადენ",
    r"გაზსადენ",
    r"საბაჟო",
    r"კასპი",
    r"საგარეო\s+საქმეთა",
]

PRIMARY_REGEX = re.compile("|".join(PRIMARY_PATTERNS))
SECONDARY_REGEX = re.compile("|".join(SECONDARY_PATTERNS))

# Հաստատված վրացալեզու RSS հոսքեր
RSS_FEEDS = {
    "Netgazeti": "https://netgazeti.ge/feed/",
    "Batumelebi": "https://batumelebi.ge/feed/",
    "Jnews.ge": "https://ka.jnews.ge/feed/",
}

# Վրացական լրատվական և պաշտոնական կայքեր (ուղիղ HTML ընթերցում + Google News RSS fallback)
HTML_SOURCES = {
    "1TV.ge": "https://1tv.ge/",
    "Imedinews": "https://imedinews.ge/ge/",
    "Formula News": "https://formulanews.ge/",
    "BM.ge": "https://bm.ge/",
    "BPN.ge": "https://www.bpn.ge/",
    "On.ge": "https://on.ge/",
    "Tabula": "https://tabula.ge/ge",
    "TV Pirveli": "https://tvpirveli.ge/ka/",
    "Kviris Palitra": "https://kvirispalitra.ge/",
    "Kvira.ge": "http://kvira.ge",
    "Ajara TV": "https://ajaratv.ge/",
    "News.ge": "https://news.ge/",
    "GFSIS": "https://gfsis.org/category/%E1%83%9E%E1%83%A3%E1%83%91%E1%83%9A%E1%83%98%E1%83%99%E1%83%90%E1%83%AA%E1%83%98%E1%83%94%E1%83%91%E1%83%98/",
    "Gov.ge": "https://www.gov.ge/index.php?lang_id=geo&sec_id=291",
    "President.ge": "https://president.ge/",
    "Parliament.ge": "https://parliament.ge/",
    "MFA.gov.ge": "https://mfa.gov.ge/news",
    "MOD.gov.ge": "https://mod.gov.ge/ge",
    "Police.ge": "https://police.ge/news",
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


def normalize_georgian(text):
    if not text:
        return ""
    text = text.replace("\u00a0", " ").replace("\u200c", " ")
    return " ".join(text.split()).lower()


def matches_keywords(text):
    return bool(PRIMARY_REGEX.search(normalize_georgian(text)))


def matches_secondary_keywords(text):
    return bool(SECONDARY_REGEX.search(normalize_georgian(text)))


def clean_html(raw_html):
    if not raw_html:
        return ""
    return BeautifulSoup(raw_html, "html.parser").get_text(" ", strip=True)


def normalize_host(url):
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
    if link.rstrip("/") == base_url.rstrip("/"):
        return False
    return True


def load_seen_urls():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    ordered = list(dict.fromkeys(str(x).strip() for x in data if x))
                    return ordered, set(ordered)
        except Exception as e:
            print(f"Warning: could not read {SEEN_FILE}: {type(e).__name__}")
    return [], set()


def add_seen(url, seen_list, seen_set):
    if url and url not in seen_set:
        seen_set.add(url)
        seen_list.append(url)


def save_seen_urls(seen_list):
    trimmed = seen_list[-MAX_SEEN_ITEMS:]
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(trimmed, f, ensure_ascii=False, indent=2)


def fetch_article_text(url, fallback_text=""):
    fallback_trimmed = fallback_text[:MAX_FALLBACK_CHARS]
    if "news.google.com" in urlparse(url).netloc.lower():
        return fallback_trimmed, True
    try:
        resp = requests.get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            print(f"Article HTTP {resp.status_code}: {url}")
            return fallback_trimmed, False
        soup = BeautifulSoup(resp.content, "html.parser")
        for tag in soup(["script", "style", "noscript", "nav", "header", "footer", "aside", "form"]):
            tag.decompose()

        container = soup.find("article") or soup.find("main") or soup
        paragraphs = [
            p.get_text(" ", strip=True)
            for p in container.find_all("p")
            if len(p.get_text(" ", strip=True)) > 25
        ]
        full_text = "\n".join(paragraphs).strip()
        if len(full_text) >= 80:
            return full_text[:MAX_ARTICLE_CHARS], True
        return fallback_trimmed, True
    except Exception as e:
        print(f"Error fetching full article {url}: {type(e).__name__}")
        return fallback_trimmed, False


def fetch_rss_matches(hours=LOOKBACK_HOURS, seen_set=None):
    if seen_set is None:
        seen_set = set()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(hours=hours)
    matched = []
    skipped_urls = []
    batch_urls = set()
    secondary_fetches = 0

    for source, url in RSS_FEEDS.items():
        try:
            resp = requests.get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                print(f"RSS HTTP {resp.status_code}: {source}")
                continue
            feed = feedparser.parse(resp.content)
            for entry in feed.entries[:25]:
                link = (entry.get("link") or "").strip()
                if not link or link in seen_set or link in batch_urls:
                    continue

                parsed_time = entry.get("published_parsed") or entry.get("updated_parsed")
                published = None
                if parsed_time:
                    published = datetime.fromtimestamp(
                        calendar.timegm(parsed_time), tz=timezone.utc
                    )
                if published and published < cutoff:
                    continue

                title = clean_html(entry.get("title", ""))
                summary = clean_html(entry.get("summary", "") or entry.get("description", ""))
                content_val = ""
                if entry.get("content") and isinstance(entry.get("content"), list):
                    content_val = clean_html(entry["content"][0].get("value", ""))
                combined = f"{title}\n{summary}\n{content_val}".strip()

                if matches_keywords(combined):
                    batch_urls.add(link)
                    matched.append({
                        "type": "web",
                        "source": source,
                        "title": title,
                        "fallback_text": combined[:MAX_FALLBACK_CHARS],
                        "prefetched_text": None,
                        "url": link,
                    })
                elif ENABLE_SECONDARY_FILTER and matches_secondary_keywords(combined):
                    if secondary_fetches >= MAX_SECONDARY_FETCHES:
                        continue
                    secondary_fetches += 1
                    full_text, fetched_ok = fetch_article_text(
                        link, fallback_text=combined[:MAX_FALLBACK_CHARS]
                    )
                    if not fetched_ok:
                        continue
                    batch_urls.add(link)
                    if matches_keywords(full_text):
                        matched.append({
                            "type": "web",
                            "source": source,
                            "title": title,
                            "fallback_text": combined[:MAX_FALLBACK_CHARS],
                            "prefetched_text": full_text,
                            "url": link,
                        })
                    else:
                        skipped_urls.append(link)
                else:
                    batch_urls.add(link)
                    skipped_urls.append(link)
        except Exception as e:
            print(f"Error fetching RSS {source}: {type(e).__name__}")

    return matched, skipped_urls, secondary_fetches


def fetch_google_news_rss_fallback(source, site_url, seen_set=None, batch_urls=None):
    if seen_set is None:
        seen_set = set()
    if batch_urls is None:
        batch_urls = set()
    domain = normalize_host(site_url)
    if not domain:
        return [], []
    query = quote_plus(f"site:{domain} when:1d")
    gnews_url = f"https://news.google.com/rss/search?q={query}&hl=ka&gl=GE&ceid=GE:ka"
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
    matched = []
    skipped_urls = []
    try:
        resp = requests.get(gnews_url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            print(f"GNews fallback HTTP {resp.status_code}: {source}")
            return [], []
        feed = feedparser.parse(resp.content)
        print(f"GNews fallback {source} ({domain}): {len(feed.entries)} entries")
        for entry in feed.entries[:30]:
            link = (entry.get("link") or "").strip()
            if not link or link in seen_set or link in batch_urls:
                continue
            parsed_time = entry.get("published_parsed") or entry.get("updated_parsed")
            if parsed_time:
                published = datetime.fromtimestamp(
                    calendar.timegm(parsed_time), tz=timezone.utc
                )
                if published < cutoff:
                    continue
            title = clean_html(entry.get("title", ""))
            summary = clean_html(entry.get("summary", "") or entry.get("description", ""))
            combined = f"{title}\n{summary}".strip()
            batch_urls.add(link)
            if matches_keywords(combined):
                matched.append({
                    "type": "web",
                    "source": f"{source} (via Google News)",
                    "title": title,
                    "fallback_text": combined[:MAX_FALLBACK_CHARS],
                    "prefetched_text": combined[:MAX_FALLBACK_CHARS],
                    "url": link,
                })
            else:
                skipped_urls.append(link)
    except Exception as e:
        print(f"GNews fallback error {source}: {type(e).__name__}")
    return matched, skipped_urls


def fetch_html_matches(seen_set=None, secondary_fetches_used=0):
    if seen_set is None:
        seen_set = set()
    matched = []
    skipped_urls = []
    batch_urls = set()
    secondary_fetches = secondary_fetches_used

    for source, url in HTML_SOURCES.items():
        used_fallback = False
        try:
            resp = requests.get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                print(f"HTML HTTP {resp.status_code}: {source}")
                if ENABLE_GOOGLE_NEWS_FALLBACK:
                    fb_m, fb_s = fetch_google_news_rss_fallback(
                        source, url, seen_set=seen_set, batch_urls=batch_urls
                    )
                    matched.extend(fb_m)
                    skipped_urls.extend(fb_s)
                continue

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
                title = normalize_georgian(a.get_text(" ", strip=True))
                if len(title) < 20:
                    continue
                prev = link_titles.get(full_url, "")
                if len(title) > len(prev):
                    link_titles[full_url] = title

            if not link_titles:
                print(f"HTML 0 links found (likely JS-only page): {source}")
                used_fallback = True
            else:
                unseen_count = 0
                for link, title in link_titles.items():
                    if link in seen_set or link in batch_urls:
                        continue
                    if unseen_count >= MAX_LINKS_PER_HTML_SITE:
                        break
                    unseen_count += 1

                    if matches_keywords(title):
                        batch_urls.add(link)
                        matched.append({
                            "type": "web",
                            "source": source,
                            "title": title,
                            "fallback_text": title[:MAX_FALLBACK_CHARS],
                            "prefetched_text": None,
                            "url": link,
                        })
                    elif ENABLE_SECONDARY_FILTER and matches_secondary_keywords(title):
                        if secondary_fetches >= MAX_SECONDARY_FETCHES:
                            continue
                        secondary_fetches += 1
                        full_text, fetched_ok = fetch_article_text(
                            link, fallback_text=title[:MAX_FALLBACK_CHARS]
                        )
                        if not fetched_ok:
                            continue
                        batch_urls.add(link)
                        if matches_keywords(full_text):
                            matched.append({
                                "type": "web",
                                "source": source,
                                "title": title,
                                "fallback_text": title[:MAX_FALLBACK_CHARS],
                                "prefetched_text": full_text,
                                "url": link,
                            })
                        else:
                            skipped_urls.append(link)
                    else:
                        batch_urls.add(link)
                        skipped_urls.append(link)
                print(f"HTML {source}: {len(link_titles)} links, {unseen_count} new")
        except Exception as e:
            print(f"Error fetching HTML {source}: {type(e).__name__}")
            used_fallback = True

        if used_fallback and ENABLE_GOOGLE_NEWS_FALLBACK:
            fb_m, fb_s = fetch_google_news_rss_fallback(
                source, url, seen_set=seen_set, batch_urls=batch_urls
            )
            matched.extend(fb_m)
            skipped_urls.extend(fb_s)

    return matched, skipped_urls


def fetch_telegram_matches(hours=LOOKBACK_HOURS, seen_set=None):
    if seen_set is None:
        seen_set = set()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(hours=hours)
    matched = []
    skipped_urls = []
    batch_urls = set()

    for channel in TELEGRAM_CHANNELS:
        channel = channel.strip().lstrip("@")
        if not channel:
            continue
        url = f"https://t.me/s/{channel}"
        try:
            resp = requests.get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                print(f"TG HTTP {resp.status_code}: @{channel}")
                continue
            soup = BeautifulSoup(resp.text, "html.parser")
            messages = soup.select(".tgme_widget_message_wrap")[-20:]

            for msg in messages:
                link_el = msg.select_one("a.tgme_widget_message_date")
                if not link_el or not link_el.has_attr("href"):
                    continue
                link = link_el["href"].strip()
                if not link or link in seen_set or link in batch_urls:
                    continue

                time_el = msg.select_one("time.time")
                msg_dt = None
                if time_el and time_el.has_attr("datetime"):
                    try:
                        iso_str = time_el["datetime"].replace("Z", "+00:00")
                        msg_dt = datetime.fromisoformat(iso_str)
                        if msg_dt.tzinfo is None:
                            msg_dt = msg_dt.replace(tzinfo=timezone.utc)
                    except ValueError:
                        msg_dt = None
                if msg_dt and msg_dt < cutoff:
                    continue

                text_el = msg.select_one(".tgme_widget_message_text")
                text = text_el.get_text(" ", strip=True) if text_el else ""
                if not text:
                    continue

                batch_urls.add(link)
                if matches_keywords(text):
                    matched.append({
                        "type": "tg",
                        "source": f"Telegram @{channel}",
                        "title": "",
                        "fallback_text": text[:MAX_FALLBACK_CHARS],
                        "prefetched_text": None,
                        "url": link,
                    })
                else:
                    skipped_urls.append(link)
        except Exception as e:
            print(f"Error fetching TG @{channel}: {type(e).__name__}")

    return matched, skipped_urls


def format_news_with_gemini(client, candidate_models, source, title, article_text):
    prompt = f"""
Ներկայացրու ստորև տրված վրացական լրատվական կամ վերլուծական նյութը մաքուր, բնական հայերեն լրատվական ոճով։ Խուսափիր տառացի թարգմանությունից՝ օգտագործիր բնական դարձվածքներ և շարահյուսություն՝ միաժամանակ անփոփոխ պահելով բնագրի փաստական ճշգրտությունն ու բովանդակությունը։ Պաշտոնական կարճ լուրերի դեպքում ճշգրիտ թարգմանիր և սեղմ շարադրիր բոլոր կարևոր մասերը, իսկ ծավալուն հոդվածների ու հարցազրույցների դեպքում հստակ փոխանցիր կարևոր հատվածները։

Կանոններ.
- Առանց քո սեփական վերլուծությունների, գնահատականների, «կարևորության մակարդակի», էմոջիների, markdown նշանների (** կամ ##) և ավելորդ ներածությունների։
- Ուղիղ շարադրիր փաստերը՝ պահպանելով պաշտոնյաների անունները, պաշտոնները և առանցքային ուղիղ մեջբերումները («...»,- նշել է նա։)։
- Հանիր երկրորդական դատողությունները, կրկնություններն ու դատարկ հուզական-քարոզչական պիտակները։ Անփոփոխ պահպանիր բոլոր բովանդակային պնդումները, առանցքային թվերը, տոկոսները, ժամկետները, ենթակառուցվածքների անունները (ճանապարհներ, երկաթուղի, նավահանգիստներ, կամուրջներ, անցակետեր, խողովակաշարեր), համաձայնագրերը, պաշտոնյաներին ուղղված կոչերն ու վերջնական եզրակացությունը։
- Եթե նյութը վերատպված է այլ լրատվամիջոցից, առաջին նախադասությամբ նշիր բնօրինակ լրատվամիջոցն ու հեղինակին։
- Մի՛ ավելացրու URL հղում պատասխանի մեջ (հղումը ավտոմատ ավելացվելու է տակից)։
- Մի՛ հորինիր ոչ մի փաստ, որը չկա բնօրինակ տեքստում։

Կառուցվածքը՝ ըստ նյութի տեսակի.
- Եթե սա պաշտոնական լուր, հանդիպում կամ հայտարարություն է՝ գրիր սեղմ, հստակ պարբերություններով։
- Եթե սա հարցազրույց է, փորձագիտական զրույց կամ պաշտոնյայի ծավալուն ելույթ՝ գրիր կապակցված պարբերություններով (առանց կետերի)՝ առանձնացնելով հիմնական դիրքորոշումները, զգուշացումները, քննադատությունն ու առաջարկները։
- Եթե սա թեզիսային վերլուծական կամ հեղինակային հոդված է՝ առաջին նախադասությամբ նշիր լրատվամիջոցը, հեղինակին (եթե կա) և թեման, ապա գծիկներով (-) հստակ փոխանցիր կարևորագույն փաստարկներն ու եզրակացությունները (ամեն կետի սկզբում մի՛ կրկնիր «Հեղինակը նշում է» ձևակերպումը)։
- Եթե հոդվածն ունի խառը կառուցվածք՝ հիմնական թեզերը տուր գծիկներով (-), իսկ կարևոր մեջբերումները, ամփոփ պատճառաբանություններն ու առաջարկները՝ առանձին կարճ պարբերություններով։

Աղբյուր՝ {source}
Վերնագիր՝ {title}
Տեքստ՝
{article_text}
"""
    last_err = None
    for model_name in candidate_models:
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
            )
            if response and response.text:
                print(f"Success with model: {model_name}")
                return response.text.strip()
        except Exception as e:
            err_str = str(e)
            print(f"Model {model_name} failed: {err_str[:250]}")
            last_err = e
            if "404" in err_str or "429" in err_str or "RESOURCE_EXHAUSTED" in err_str:
                continue
            time.sleep(2)

    print(f"Զգուշացում․ չհաջողվեց մշակել նյութը։ Վերջին սխալը՝ {last_err}")
    return None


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
    seen_list, seen_set = load_seen_urls()

    rss_matches, rss_skipped, sec_used = fetch_rss_matches(
        hours=LOOKBACK_HOURS, seen_set=seen_set
    )
    html_matches, html_skipped = fetch_html_matches(
        seen_set=seen_set, secondary_fetches_used=sec_used
    )
    tg_matches, tg_skipped = fetch_telegram_matches(
        hours=LOOKBACK_HOURS, seen_set=seen_set
    )

    for skipped in rss_skipped + html_skipped + tg_skipped:
        add_seen(skipped, seen_list, seen_set)

    all_matches = []
    seen_in_run = set()
    for item in rss_matches + html_matches + tg_matches:
        if item["url"] not in seen_in_run:
            seen_in_run.add(item["url"])
            all_matches.append(item)

    if not all_matches:
        save_seen_urls(seen_list)
        print("Վրացական աղբյուրներում բանալի բառերով նոր հրապարակումներ չկան։")
        raise SystemExit(0)

    print(f"Գտնվել է բանալի բառերին համապատասխան {len(all_matches)} նոր նյութ։")
    client = genai.Client(
        api_key=GEMINI_API_KEY,
        http_options=types.HttpOptions(
            timeout=30000,
            retry_options=types.HttpRetryOptions(attempts=1),
        ),
    )

    for item in all_matches[:MAX_ARTICLES_PER_RUN]:
        full_text = item.get("prefetched_text")
        if not full_text:
            if item["type"] == "web":
                full_text, _ = fetch_article_text(
                    item["url"], fallback_text=item["fallback_text"]
                )
            else:
                full_text = item["fallback_text"]

        formatted = format_news_with_gemini(
            client,
            CANDIDATE_MODELS,
            item["source"],
            item["title"],
            full_text,
        )

        if formatted:
            final_msg = f"{formatted}\n{item['url']}"
            if send_telegram(final_msg):
                add_seen(item["url"], seen_list, seen_set)
                save_seen_urls(seen_list)
            time.sleep(1)

    save_seen_urls(seen_list)
