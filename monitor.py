import calendar
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit

import feedparser
import requests
from bs4 import BeautifulSoup
from google import genai

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"].strip()
CHAT_ID = os.environ["CHAT_ID"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()

SEEN_FILE = "seen_urls.json"
MAX_SEEN_ITEMS = 10000
LOOKBACK_HOURS = 12.0  # Առաջին փորձին երեկվա բաց թողնվածները (օր. Mehr 7041951) որսալու համար կարող ես ժամանակավոր դնել 24.0
MAX_ARTICLES_PER_RUN = 15
MAX_ARTICLE_CHARS = 25000
MAX_FALLBACK_CHARS = 12000
REQUEST_TIMEOUT = (6, 10)  # (connect timeout, read timeout)

# Երկրորդ փուլի ստուգում (եթե վերնագրում/լիդում հիմնական բառերը չկան, բայց կան SECONDARY_KEYWORDS՝
# բացում է հոդվածն ու ներսում փնտրում KEYWORDS-ը)։ Անջատելու համար դարձրու False։
ENABLE_SECONDARY_FILTER = True
MAX_SECONDARY_FETCHES = 40
MAX_SECONDARY_PER_FEED = 8

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
}

# Միայն տեքստային, գործող և անվճար սակագնով աշխատող Gemini մոդելները
CANDIDATE_MODELS = [
    "gemini-4-hydrogen",
    "gemini-3.5-flash-lite",
    "gemini-3.8-flash",
    "gemini-3.6-flash",
    "gemini-3.1-flash-lite",
]

# Պարսկական/լատինական տառերի հավաքածու՝ բառասահմանային regex-ի համար
PERSIAN_WORD_CHARS = r"اآبپتثجچحخدذرزژسشصضطظعغفقکگلمنوهیةءؤئa-z0-9"

# Բանալի բառեր (Substring համընկնում)
# Ուշադրություն․ normalize_persian-ը آ->ا, ئ->ی և \u200c->" " է դարձնում
KEYWORDS = [
    "ارمنستان",
    "پاشینیان",
    "زنگزور",
    "زنگه زور",
    "دالان ترامپ",
    "کریدور ترامپ",
    "مسیر ترامپ",
    "گذرگاه ترامپ",
    "تقاطع صلح",
    "چهارراه صلح",
    "ارمنی",
    "ایروان",
    "ارامنه",
    "جمهوری آذربایجان",
    "سیونیک",
    "قره باغ",
    "آرتساخ",
    "نوردوز",
    "آگاراک",
]

# Կարճ կամ երկիմաստ հիմնական բառեր՝ միայն ամբողջական բառով համընկնումով
KEYWORDS_WORD_BOUNDARY = [
    "تریپ",
    "tripp",
    "مغری",
    "میغری",
]

# 2-րդ փուլի ուղղորդող բառեր (Substring համընկնում)
SECONDARY_KEYWORDS = [
    "قفقاز",
    "باکو",
    "نخجوان",
    "کریدور",
    "دالان",
    "ترانزیت",
    "گذرگاه",
]

# 2-րդ փուլի բառասահմանային բառեր (որ «ارس»-ը չբռնի فارس, فارسی, ارسال, مدارس, پارس բառերը)
SECONDARY_KEYWORDS_WORD_BOUNDARY = [
    "ارس",
]

# Իրանական լրատվական, վերլուծական և տնտեսական աղբյուրների RSS հոսքերը
RSS_FEEDS = {
    # Mehr News — ընդհանուր + մասնագիտացված բաժիններ
    "Mehr (ایران در جهان)": "https://www.mehrnews.com/rss/tp/72",
    "Mehr (اوراسیا)": "https://www.mehrnews.com/rss/tp/528",
    "Mehr (آسیای غربی)": "https://www.mehrnews.com/rss/tp/522",
    "Mehr (سیاست خارجی)": "https://www.mehrnews.com/rss/tp/40",
    "Mehr (بین الملل)": "https://www.mehrnews.com/rss/tp/8",
    "Mehr": "https://www.mehrnews.com/rss",

    # IRNA — ընդհանուր + մասնագիտացված բաժիններ
    "IRNA (سیاست خارجی)": "https://www.irna.ir/rss/tp/1003421",
    "IRNA (آسیای میانه)": "https://www.irna.ir/rss/tp/1001748",
    "IRNA (آسیای غربی)": "https://www.irna.ir/rss/tp/4",
    "IRNA (جهان)": "https://www.irna.ir/rss/tp/1",
    "IRNA": "https://www.irna.ir/rss",

    # Khabar Online — ընդհանուր + մասնագիտացված բաժիններ
    "Khabar Online (آسیای میانه و قفقاز)": "https://www.khabaronline.ir/rss/tp/61",
    "Khabar Online (دیپلماسی)": "https://www.khabaronline.ir/rss/tp/62",
    "Khabar Online (بین‌الملل)": "https://www.khabaronline.ir/rss/tp/5",
    "Khabar Online": "https://www.khabaronline.ir/rss",

    # Այլ պաշտոնական և առաջատար գործակալություններ
    "ISNA": "https://www.isna.ir/rss",
    "Tasnim": "https://www.tasnimnews.ir/fa/rss/feed/0/8/0/rss",
    "Fars News": "https://farsnews.ir/rss",
    "ILNA": "https://www.ilna.ir/rss",
    "IRIB News": "https://www.iribnews.ir/fa/rss/allnews",
    "YJC": "https://www.yjc.ir/fa/rss/allnews",
    "SNN": "https://snn.ir/fa/rss/allnews",
    "Nour News": "https://nournews.ir/fa/rss",

    # Տեղեկատվական-վերլուծական հարթակներ և պարբերականներ
    "Tabnak": "https://www.tabnak.ir/fa/rss/allnews",
    "Asriran": "https://www.asriran.com/fa/rss/allnews",
    "Entekhab": "https://www.entekhab.ir/fa/rss/allnews",
    "Alef": "https://www.alef.ir/rss/latest/all.xml",
    "Mashregh News": "https://www.mashreghnews.ir/rss",
    "Etemad Online": "https://www.etemadonline.com/fa/feeds/",
    "Jamaran": "https://www.jamaran.news/fa/feeds/",
    "Hamshahri Online": "https://www.hamshahrionline.ir/rss",

    # Տնտեսական իրանական լրատվամիջոցներ
    "Donya-e-Eqtesad": "https://donya-e-eqtesad.com/fa/feeds/",
    "Eghtesadnews": "https://www.eghtesadnews.com/fa/feeds/",
    "Eghtesad Online": "https://www.eghtesadonline.com/fa/feeds/",

    # Վերլուծական կենտրոններ և կովկասյան ուղղվածության հարթակներ
    "IRAS": "https://www.iras.ir/feed/",
    "Qafqaz": "https://qafqaz.ir/fa/feed/",
    "Azariha": "https://azariha.org/feed/",
    "Iranian Diplomacy": "http://www.irdiplomacy.ir/fa/rss/allnews",
}

# Հանրային իրանական տելեգրամյան ալիքների username-ները (առանց @-ի)
TELEGRAM_CHANNELS = [
    "Tasnimnews",
    "irna_1313",
    "snntv",
    "KH_B2",
    "Khabar_Fouri",
    "iras_institute",
    "irdiplomacy_ir",
    "iribnews",
    "sepah_pasdaran",
    "sepahcybery",
    "mehrnews",
    "isna94",
    "den_ir",
    "YjcNewsChannel",
]


def normalize_persian(text):
    if not text:
        return ""
    replacements = {
        "ي": "ی",
        "ى": "ی",
        "ئ": "ی",
        "ك": "ک",
        "آ": "ا",
        "أ": "ا",
        "إ": "ا",
        "ة": "ه",
        "\u0640": "",
        "\u200c": " ",
        "\u200e": " ",
        "\u200f": " ",
    }
    for old, new in replacements.items():
        text = text.replace(old, new)
    text = re.sub(r"[\u064b-\u065f\u0670]", "", text)
    return " ".join(text.split()).lower()


def normalize_url(url):
    if not url:
        return ""
    url = url.strip()
    try:
        parts = urlsplit(url)
        clean_query = urlencode(
            [(k, v) for k, v in parse_qsl(parts.query) if not k.lower().startswith("utm_")]
        )
        path = unquote(parts.path).rstrip("/")
        return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), path, clean_query, ""))
    except Exception:
        return url.rstrip("/")


def compile_word_pattern(word):
    w = normalize_persian(word)
    return re.compile(rf"(?<![{PERSIAN_WORD_CHARS}]){re.escape(w)}(?![{PERSIAN_WORD_CHARS}])")


NORMALIZED_KEYWORDS = [normalize_persian(k) for k in KEYWORDS]
WORD_KEYWORD_PATTERNS = [compile_word_pattern(k) for k in KEYWORDS_WORD_BOUNDARY]
NORMALIZED_SECONDARY_KEYWORDS = [normalize_persian(k) for k in SECONDARY_KEYWORDS]
WORD_SECONDARY_PATTERNS = [compile_word_pattern(k) for k in SECONDARY_KEYWORDS_WORD_BOUNDARY]


def matches_keywords(text):
    norm = normalize_persian(text)
    return any(kw in norm for kw in NORMALIZED_KEYWORDS) or any(
        p.search(norm) for p in WORD_KEYWORD_PATTERNS
    )


def matches_secondary_keywords(text):
    norm = normalize_persian(text)
    return any(kw in norm for kw in NORMALIZED_SECONDARY_KEYWORDS) or any(
        p.search(norm) for p in WORD_SECONDARY_PATTERNS
    )


def clean_html(raw_html):
    if not raw_html:
        return ""
    return BeautifulSoup(raw_html, "html.parser").get_text(" ", strip=True)


def load_seen_urls():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    # Պահպանում ենք ժամանակագրական հերթականությունը՝ նորմալացված առանց կրկնությունների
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


def save_seen_urls(seen_list):
    trimmed = seen_list[-MAX_SEEN_ITEMS:]
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(trimmed, f, ensure_ascii=False, indent=2)


def fetch_article_text(url, fallback_text=""):
    fallback_trimmed = fallback_text[:MAX_FALLBACK_CHARS]
    try:
        resp = requests.get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            return fallback_trimmed
        soup = BeautifulSoup(resp.content, "html.parser")
        for tag in soup(["script", "style", "nav", "header", "footer", "aside", "form"]):
            tag.decompose()

        container = soup.find("article") or soup
        paragraphs = [
            p.get_text(" ", strip=True)
            for p in container.find_all("p")
            if len(p.get_text(" ", strip=True)) > 25
        ]
        full_text = "\n".join(paragraphs).strip()
        if len(full_text) >= 150:
            return full_text[:MAX_ARTICLE_CHARS]
        return fallback_trimmed
    except Exception as e:
        print(f"Error fetching full article {url}: {type(e).__name__}: {e}")
        return fallback_trimmed


def fetch_rss_matches(hours=LOOKBACK_HOURS, seen_set=None):
    if seen_set is None:
        seen_set = set()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(hours=hours)
    matched = []
    skipped_urls = []
    batch_urls = set()
    secondary_fetches = 0
    secondary_deferred = 0

    for source, url in RSS_FEEDS.items():
        feed_checked = 0
        feed_matched = 0
        feed_secondary = 0
        try:
            resp = requests.get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                print(f"RSS HTTP {resp.status_code}: {source}")
                continue
            feed = feedparser.parse(resp.content)
            total_entries = len(feed.entries)
            for entry in feed.entries:
                raw_link = (entry.get("link") or "").strip()
                link = normalize_url(raw_link)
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

                feed_checked += 1
                title = clean_html(entry.get("title", ""))
                summary = clean_html(entry.get("summary", "") or entry.get("description", ""))
                content_val = ""
                if entry.get("content") and isinstance(entry.get("content"), list):
                    content_val = clean_html(entry["content"][0].get("value", ""))

                combined = f"{title}\n{summary}\n{content_val}".strip()

                if matches_keywords(combined):
                    batch_urls.add(link)
                    feed_matched += 1
                    matched.append({
                        "type": "rss",
                        "source": source,
                        "title": title,
                        "fallback_text": combined[:MAX_FALLBACK_CHARS],
                        "prefetched_text": None,
                        "url": link,
                    })
                elif ENABLE_SECONDARY_FILTER and matches_secondary_keywords(combined):
                    if (
                        secondary_fetches >= MAX_SECONDARY_FETCHES
                        or feed_secondary >= MAX_SECONDARY_PER_FEED
                    ):
                        secondary_deferred += 1
                        # Հաջորդ գործարկմանը կստուգվի՝ առանց բաց թողնելու
                        continue
                    secondary_fetches += 1
                    feed_secondary += 1
                    full_text = fetch_article_text(
                        raw_link, fallback_text=combined[:MAX_FALLBACK_CHARS]
                    )
                    batch_urls.add(link)
                    if matches_keywords(full_text):
                        feed_matched += 1
                        matched.append({
                            "type": "rss",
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

            print(
                f"RSS OK {source}: entries={total_entries}, "
                f"fresh_unchecked={feed_checked}, sec={feed_secondary}, matched={feed_matched}"
            )
        except Exception as e:
            print(f"Error fetching RSS {source}: {type(e).__name__}: {e}")

    print(
        f"RSS summary: matched={len(matched)}, secondary_used={secondary_fetches}/{MAX_SECONDARY_FETCHES}, "
        f"secondary_deferred={secondary_deferred}"
    )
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
            messages = soup.select(".tgme_widget_message_wrap")

            for msg in messages:
                link_el = msg.select_one("a.tgme_widget_message_date")
                if not link_el or not link_el.has_attr("href"):
                    continue
                link = normalize_url(link_el["href"])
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
            print(f"Error fetching TG @{channel}: {type(e).__name__}: {e}")

    print(f"TG summary: matched={len(matched)}")
    return matched, skipped_urls


def format_news_with_gemini(client, candidate_models, source, title, article_text):
    prompt = f"""
Ներկայացրու ստորև տրված իրանական լրատվական կամ վերլուծական նյութը մաքուր, բնական հայերեն լրատվական ոճով։ Պաշտոնական կարճ լուրերի դեպքում ճշգրիտ թարգմանիր և սեղմ շարադրիր բոլոր կարևոր մասերը, իսկ ծավալուն հոդվածների ու հարցազրույցների դեպքում պարտադիր չէ բառացի կամ ամբողջական թարգմանություն անել․ խնդիրը նյութի կարևոր հատվածների հստակ ու ճշգրիտ փոխանցումն է։

Կանոններ.
- Առանց քո սեփական վերլուծությունների, գնահատականների, «կարևորության մակարդակի», էմոջիների, markdown նշանների (** կամ ##) և ավելորդ ներածությունների։
- Ուղիղ շարադրիր փաստերը՝ պահպանելով պաշտոնյաների անունները, պաշտոնները և առանցքային ուղիղ մեջբերումները («...»,- նշել է նա։)։
- Հանիր երկրորդական դատողությունները, կրկնություններն ու դատարկ քարոզչական-հուզական պիտակները։ Սակայն անփոփոխ պահպանիր բոլոր բովանդակային պնդումները, նախազգուշացումները, «կարմիր գծերը», առանցքային թվերը, տոկոսները, ժամկետները, ենթակառուցվածքների անունները (ճանապարհներ, կամուրջներ, կիլոմետրեր, անցակետեր), պաշտոնյաներին ուղղված կոչերն ու վերջնական եզրակացությունը։
- Եթե նյութը վերատպված է այլ լրատվամիջոցից, առաջին նախադասությամբ նշիր բնօրինակ լրատվամիջոցն ու հեղինակին։
- Մի՛ ավելացրու URL հղում պատասխանի մեջ (հղումը ավտոմատ ավելացվելու է տակից)։
- Մի՛ հորինիր ոչ մի փաստ, որը չկա բնօրինակ տեքստում։

Կառուցվածքը՝ ըստ նյութի տեսակի և տրամաբանության.
- Եթե սա պաշտոնական լուր, հանդիպում կամ հայտարարություն է՝ գրիր սեղմ, հստակ պարբերություններով՝ ներառելով բոլոր կարևոր մասերը։
- Եթե սա հարցազրույց է, փորձագիտական զրույց կամ պատգամավորի/պաշտոնյայի ծավալուն ելույթ՝ գրիր կապակցված պարբերություններով (առանց կետերի)՝ առանձնացնելով հիմնական դիրքորոշումները, զգուշացումները, քննադատությունն ու առաջարկները։
- Եթե սա թեզիսային վերլուծական կամ հեղինակային հոդված է՝ առաջին նախադասությամբ նշիր լրատվամիջոցը, հեղինակին (եթե կա) և թեման, ապա գծիկներով (-) հստակ փոխանցիր կարևորագույն փաստարկներն ու եզրակացությունները (կետերի քանակն արհեստականորեն մի՛ սահմանափակիր, և ամեն կետի սկզբում մի՛ կրկնիր «Հեղինակը նշում է» ձևակերպումը)։
- Եթե հոդվածն ունի խառը կառուցվածք՝ հիմնական թեզերը տուր գծիկներով (-), իսկ կարևոր մեջբերումները, ամփոփ պատճառաբանությունները, կոնկրետ առաջարկներն ու վերջնական կոչերը՝ առանձին կարճ պարբերություններով։

Աղբյուր՝ {source}
Վերնագիր՝ {title}
Տեքստ՝
{article_text}
"""
    last_err = None
    for model_name in candidate_models:
        for attempt in range(3):
            try:
                response = client.models.generate_content(
                    model=model_name,
                    contents=prompt,
                )
                if response and response.text:
                    print(f"Success with model: {model_name}")
                    return response.text.strip()
            except Exception as e:
                print(f"Model {model_name} (attempt {attempt + 1}/3) failed: {e}")
                last_err = e
                time.sleep(3 + attempt * 2)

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
            # Տպում ենք միայն սխալի տեսակը, որ տոկեն պարունակող URL-ը չերևա լոգում
            print(f"Telegram request failed: {type(e).__name__}")
            ok = False
    return ok


if __name__ == "__main__":
    seen_list, seen_set = load_seen_urls()

    rss_matches, rss_skipped = fetch_rss_matches(hours=LOOKBACK_HOURS, seen_set=seen_set)
    tg_matches, tg_skipped = fetch_telegram_matches(hours=LOOKBACK_HOURS, seen_set=seen_set)

    # Անհամապատասխան լուրերը նշում ենք որպես ստուգված՝ պահելով ժամանակագրական կարգը
    for skipped in rss_skipped + tg_skipped:
        add_seen(skipped, seen_list, seen_set)

    all_matches = rss_matches + tg_matches
    if not all_matches:
        save_seen_urls(seen_list)
        print("Բանալի բառերով նոր հրապարակումներ չկան։")
        raise SystemExit(0)

    print(f"Գտնվել է բանալի բառերին համապատասխան {len(all_matches)} նոր նյութ։")
    client = genai.Client(api_key=GEMINI_API_KEY)

    for item in all_matches[:MAX_ARTICLES_PER_RUN]:
        if item["type"] == "rss":
            full_text = item.get("prefetched_text") or fetch_article_text(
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
