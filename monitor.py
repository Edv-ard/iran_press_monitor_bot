import calendar
import json
import os
import re
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import parse_qsl, quote_plus, unquote, urlencode, urljoin, urlsplit, urlunsplit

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

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"].strip()
CHAT_ID = os.environ["CHAT_ID"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()

SEEN_FILE = "seen_urls.json"
MAX_SEEN_ITEMS = 50000
LOOKBACK_HOURS = 12.0  # Առաջին փորձին երեկվա բաց թողնվածները որսալու համար կարող ես ժամանակավոր դնել 24.0
MAX_ARTICLES_PER_RUN = 15
MAX_ARTICLE_CHARS = 25000
MAX_FALLBACK_CHARS = 12000
RECENT_SENT_FILE = "recent_sent.json"
RECENT_SENT_HOURS = 48.0       # Վերջին 48 ժամում ուղարկվածների հետ համեմատել
MAX_RECENT_SENT = 40           # Առավելագույն քանակը՝ տոկեններ խնայելու համար
SEND_DUPLICATE_NOTICE = False  # False = լուռ բաց թողնել, True = ուղարկել 1 տողանոց «Վերատպում․..» նշում

REQUEST_TIMEOUT = (6, 10)  # (connect timeout, read timeout)
MAX_WORKERS = 10           # Բալանսավորված զուգահեռություն՝ արագ աշխատանք առանց կայքերի WAF-ը գրգռելու

# Google News RSS պահեստային սկաներ՝ GitHub-ից timeout/403 տվող իրանական կայքերի համար
ENABLE_GOOGLE_NEWS_FALLBACK = True

# Meltwater Smart Alerts (Gmail IMAP) ինտեգրացիա
ENABLE_MELTWATER_IMAP = True
MELTWATER_IMAP_LABEL = "MW-Iran"
MELTWATER_MAX_EMAILS = 30

# Եթե թարգմանության մեջ հայտնաբերվի պարսկատառ կամ հայերեն բառին կպած լատինատառ (օր.՝ «արտadրանքի»),
# կանի 1 կարճ սրբագրական կանչ FILTER_MODELS-ով (մաքուր տեքստերի դեպքում 0 լրացուցիչ հարցում)
ENABLE_LEAK_PROOFREAD = True

# Երկրորդ փուլի ստուգում (եթե վերնագրում/լիդում հիմնական բառերը չկան, բայց կան SECONDARY_KEYWORDS՝
# բացում է հոդվածն ու ներսում փնտրում KEYWORDS-ը)։ Անջատելու համար դարձրու False։
ENABLE_SECONDARY_FILTER = True
MAX_SECONDARY_FETCHES = 40     # Ընդհանուր սահմանաչափ՝ round-robin բաշխմամբ բոլոր աղբյուրների միջև
MAX_SECONDARY_PER_OUTLET = 5   # Ամեն լրատվականից առավելագույնը քանի 2-րդ փուլի հոդված ստուգվի

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "application/rss+xml, application/atom+xml, application/xml, "
        "text/xml, text/html;q=0.9, */*;q=0.8"
    ),
    "Accept-Language": "fa-IR,fa;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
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
    "gemini-4-hydrogen": 120000,    # 120 վրկ
    "gemini-3.8-flash": 75000,      # 75 վրկ
    "gemini-3.6-flash": 65000,      # 65 վրկ
    "gemini-3.5-flash": 55000,      # 55 վրկ
    "gemini-3.5-flash-lite": 30000, # 30 վրկ
    "gemini-3.1-flash-lite": 30000, # 30 վրկ
}


def get_model_timeout_ms(model_name):
    return MODEL_TIMEOUTS_MS.get(model_name, DEFAULT_MODEL_TIMEOUT_MS)

# Պարսկական/լատինական տառերի հավաքածու՝ բառասահմանային regex-ի համար
PERSIAN_WORD_CHARS = r"اآبپتثجچحخدذرزژسشصضطظعغفقکگلمنوهیةءؤئa-z0-9"

# Անցանկալի տառային արտահոսքերի ստուգում թարգմանության մեջ
PERSIAN_LEAK_RE = re.compile(r"[\u0600-\u06FF]")
MIXED_SCRIPT_LEAK_RE = re.compile(r"[\u0531-\u0587][A-Za-z]|[A-Za-z][\u0531-\u0587]")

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

# Գործող պարսկալեզու լրատվականների օպտիմալացված RSS ցանկը։
# Չաշխատող/timeout/403 տվող կայքերը տեղափոխված են HTML_PAGES, GOOGLE_NEWS_SITES և TELEGRAM_CHANNELS բաժիններ։
RSS_FEEDS = {
    # 1. Mehr News — 3 թեմատիկ + ընդհանուր
    "Mehr (ایران در جهان)": "https://www.mehrnews.com/rss/tp/72",
    "Mehr (اوراسیا)": "https://www.mehrnews.com/rss/tp/528",
    "Mehr (بین الملل)": "https://www.mehrnews.com/rss/tp/8",
    "Mehr": "https://www.mehrnews.com/rss",

    # 2. IRNA — 3 թեմատիկ + ընդհանուր
    "IRNA (سیاست خارجی)": "https://www.irna.ir/rss/tp/1003421",
    "IRNA (آسیای میانه)": "https://www.irna.ir/rss/tp/1001748",
    "IRNA (جهان)": "https://www.irna.ir/rss/tp/1",
    "IRNA": "https://www.irna.ir/rss",

    # 3. ISNA — 3 թեմատիկ + ընդհանուր
    "ISNA (جهان)": "https://www.isna.ir/rss/tp/17",
    "ISNA (سیاست خارجی)": "https://www.isna.ir/rss/tp/161",
    "ISNA (گزارش و تحلیل)": "https://www.isna.ir/rss/tp/149",
    "ISNA": "https://www.isna.ir/rss",

    # 4. Tasnim — 3 թեմատիկ + ընդհանուր (բոլորը .ir)
    "Tasnim (ترکیه و اوراسیا)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/1414/rss",
    "Tasnim (دیپلماسی ایران)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/95/rss",
    "Tasnim (بین الملل)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/8/rss",
    "Tasnim": "https://www.tasnimnews.ir/fa/rss/feed/0/8/0/rss",

    # 5. Կովկասյան/Եվրասիական առանձին հոսք ունեցող կայքեր
    "Khabar Online (آسیای میانه و قفقاز)": "https://www.khabaronline.ir/rss/tp/61",
    "Khabar Online": "https://www.khabaronline.ir/rss",

    "Hamshahri Online (روسیه و قفقاز)": "https://www.hamshahrionline.ir/rss/tp/59",
    "Hamshahri Online": "https://www.hamshahrionline.ir/rss",

    # 6. Այլ պաշտոնական, վերլուծական և տնտեսական լրատվամիջոցներ
    "ILNA": [
        "https://www.ilna.ir/rss",
        "https://www.ilna.ir/fa/rss",
    ],
    "Nour News": [
        "https://nournews.ir/feeds/",
        "https://nournews.ir/fa/rss",
    ],
    "Tabnak": [
        "https://www.tabnak.ir/fa/rss/allnews",
        "https://tabnak.ir/fa/rss/allnews",
    ],
    "Mashregh News": "https://www.mashreghnews.ir/rss",
    "Etemad Online": [
        "https://www.etemadonline.com/fa/feeds/",
        "https://www.etemadonline.com/feeds/",
    ],
    "Jamaran": [
        "https://www.jamaran.news/fa/feeds/",
        "https://www.jamaran.news/feeds/",
    ],
    "Donya-e-Eqtesad": [
        "https://donya-e-eqtesad.com/feeds/",
        "https://donya-e-eqtesad.com/fa/feeds/",
    ],
    "Eghtesadnews": [
        "https://www.eghtesadnews.com/feeds/",
        "https://www.eghtesadnews.com/fa/feeds/",
    ],
    "Mizan": [
        "https://www.mizanonline.ir/fa/rss/allnews",
        "https://mizanonline.ir/fa/rss/allnews",
    ],
    "Alef": [
        "https://www.alef.ir/rss/latest/all.xml",
        "http://www.alef.ir/rss/latest/all.xml",
    ],
    "Asriran": [
        "https://www.asriran.com/fa/rss/allnews",
        "https://asriran.com/fa/rss/allnews",
    ],
    "SNN": [
        "https://snn.ir/fa/rss/allnews",
        "https://www.snn.ir/fa/rss/allnews",
    ],
    "Entekhab": [
        "https://www.entekhab.ir/fa/rss/allnews",
        "https://entekhab.ir/fa/rss/allnews",
    ],
    "Ettelaat": [
        "https://www.ettelaat.com/rss",
        "https://www.ettelaat.com/rss-homepage",
    ],
    "Quds Online": [
        "https://www.qudsonline.ir/rss",
        "https://www.qudsonline.ir/rss-homepage",
    ],
    "Shargh Daily": [
        "https://www.sharghdaily.com/feeds/",
        "https://sharghdaily.com/feeds/",
    ],
    "Ham-Mihan": [
        "https://hammihanonline.ir/feeds/",
        "https://www.hammihanonline.ir/feeds/",
    ],
    "7sobh": [
        "https://7sobh.com/feeds/",
        "https://www.7sobh.com/feeds/",
    ],
    "Sarpoosh": [
        "https://www.sarpoosh.com/rss/hotnews.xml",
        "https://www.sarpoosh.com/rss/politics.xml",
    ],
    "Freena": [
        "https://freena.ir/rss",
        "https://freena.ir/fa/rss",
        "https://freena.ir/feed",
        "https://freena.ir/rss.xml",
    ],

    # 7. Վերլուծական և կովկասյան ուղղվածության հարթակներ
    "Qafqaz": [
        "https://qafqaz.ir/fa/feed/",
        "https://qafqaz.ir/feed/",
    ],
    "Azariha": [
        "https://azariha.org/feed/",
        "https://www.azariha.org/feed/",
    ],

    # 8. Միջազգային պարսկալեզու և նոր իրանական գործող RSS հոսքեր
    "BBC Persian": "https://feeds.bbci.co.uk/persian/rss.xml",
    "Fararu": [
        "https://fararu.com/fa/rss/allnews",
        "https://www.fararu.com/fa/rss/allnews",
    ],
    "IMNA": [
        "https://www.imna.ir/rss",
        "https://imna.ir/rss",
    ],
    "TejaratNews": [
        "https://tejaratnews.com/feed",
        "https://www.tejaratnews.com/feed",
        "https://tejaratnews.com/rss",
    ],
    "Shana": [
        "https://www.shana.ir/rss",
        "https://shana.ir/rss",
    ],
    "ICANA": [
        "https://www.icana.ir/Fa/Rss",
        "https://www.icana.ir/fa/rss",
    ],
    "AfkarNews": [
        "https://www.afkarnews.com/fa/feeds/",
        "https://www.afkarnews.com/feeds/",
    ],
    "IQNA": [
        "https://iqna.ir/fa/rss/allnews",
        "https://www.iqna.ir/fa/rss/allnews",
    ],
    "Tahlilbazaar": [
        "https://www.tahlilbazaar.com/rss",
        "https://tahlilbazaar.com/rss",
    ],
    "IranPress": [
        "https://farsi.iranpress.com/rss",
        "https://farsi.iranpress.com/fa/rss",
    ],
    "NasrNews": [
        "https://nasrnews.ir/rss",
        "https://nasrnews.ir/fa/rss/allnews",
    ],
    "Anaj": [
        "https://anaj.ir/feed/",
        "https://anaj.ir/rss",
    ],
}

# Ուղիղ HTML սկաներ այն կայքերի համար, որոնց դոմենը հասանելի է, բայց RSS-ը փակ է կամ դատարկ։
# Եթե HTML էջը ձախողվի, ավտոմատ կանցնի Google News RSS-ին։
HTML_PAGES = [
    {
        "source": "Fars News (HTML)",
        "outlet": "Fars News",
        "domain": "farsnews.ir",
        "urls": ["https://farsnews.ir/", "https://www.farsnews.ir/"],
        "max_links": 50,
        "require_digit": True,
    },
    {
        "source": "IRAS (HTML)",
        "outlet": "IRAS",
        "domain": "iras.ir",
        "urls": ["https://www.iras.ir/", "https://iras.ir/"],
        "max_links": 40,
        "require_digit": False,
    },
    {
        "source": "Iran International (HTML)",
        "outlet": "Iran International",
        "domain": "iranintl.com",
        "urls": ["https://www.iranintl.com/", "https://www.iranintl.com/iran"],
        "max_links": 50,
        "require_digit": True,
    },
    {
        "source": "Independent Persian (HTML)",
        "outlet": "Independent Persian",
        "domain": "independentpersian.com",
        "urls": ["https://www.independentpersian.com/"],
        "max_links": 40,
        "require_digit": True,
    },
    {
        "source": "President.ir (HTML)",
        "outlet": "President.ir",
        "domain": "president.ir",
        "urls": ["https://www.president.ir/fa", "https://president.ir/"],
        "max_links": 30,
        "require_digit": True,
    },
    {
        "source": "MFA Iran (HTML)",
        "outlet": "MFA Iran",
        "domain": "mfa.ir",
        "urls": ["https://mfa.ir/", "https://www.mfa.ir/"],
        "max_links": 40,
        "require_digit": True,
    },
    {
        "source": "IPIS (HTML)",
        "outlet": "IPIS",
        "domain": "ipis.ir",
        "urls": ["https://ipis.ir/", "https://www.ipis.ir/"],
        "max_links": 30,
        "require_digit": True,
    },
    {
        "source": "SCFR (HTML)",
        "outlet": "SCFR",
        "domain": "scfr.ir",
        "urls": ["https://www.scfr.ir/fa/", "https://scfr.ir/fa/"],
        "max_links": 30,
        "require_digit": False,
    },
    {
        "source": "Rahbord-e Moaser (HTML)",
        "outlet": "Rahbord-e Moaser",
        "domain": "rahbordemoaser.ir",
        "urls": ["https://rahbordemoaser.ir/", "https://www.rahbordemoaser.ir/"],
        "max_links": 30,
        "require_digit": True,
    },
    {
        "source": "ArazNews (HTML)",
        "outlet": "ArazNews",
        "domain": "araznews.org",
        "urls": ["https://www.araznews.org/fa/", "https://araznews.org/fa/"],
        "max_links": 40,
        "require_digit": False,
    },
    {
        "source": "Gunaz TV (HTML)",
        "outlet": "Gunaz TV",
        "domain": "gunaz.tv",
        "urls": ["https://gunaz.tv/fa", "https://www.gunaz.tv/fa"],
        "max_links": 40,
        "require_digit": False,
    },
    {
        "source": "ShamsNews (HTML)",
        "outlet": "ShamsNews",
        "domain": "shamsnews.ir",
        "urls": ["https://shamsnews.ir/", "https://www.shamsnews.ir/"],
        "max_links": 40,
        "require_digit": True,
    },
    {
        "source": "Iranian Diplomacy (HTML)",
        "outlet": "Iranian Diplomacy",
        "domain": "irdiplomacy.ir",
        "urls": ["http://www.irdiplomacy.ir/", "https://www.irdiplomacy.ir/"],
        "max_links": 40,
        "require_digit": True,
    },
    {
        "source": "Al-Alam (HTML)",
        "outlet": "Al-Alam",
        "domain": "fa.alalam.ir",
        "urls": ["https://fa.alalam.ir/"],
        "max_links": 40,
        "require_digit": True,
    },
    {
        "source": "JahanNews (HTML)",
        "outlet": "JahanNews",
        "domain": "jahannews.com",
        "urls": ["https://www.jahannews.com/", "https://jahannews.com/"],
        "max_links": 40,
        "require_digit": True,
    },
    {
        "source": "ParsCulture (HTML)",
        "outlet": "ParsCulture",
        "domain": "parsculture.org",
        "urls": ["https://www.parsculture.org/world/", "https://www.parsculture.org/"],
        "max_links": 30,
        "require_digit": False,
    },
    {
        "source": "Yazeco (HTML)",
        "outlet": "Yazeco",
        "domain": "yazeco.ir",
        "urls": ["https://yazeco.ir/", "https://www.yazeco.ir/"],
        "max_links": 40,
        "require_digit": True,
    },
]

# GitHub Actions-ի IP-ից timeout/403 տվող կայքեր՝ Google News RSS-ով լրացուցիչ ապահովագրության համար
GOOGLE_NEWS_SITES = {
    "YJC": "yjc.ir",
    "IRIB News": "iribnews.ir",
    "SNN": "snn.ir",
    "Entekhab": "entekhab.ir",
    "Eghtesad Online": "eghtesadonline.com",
    "Radio Farda": "radiofarda.com",
    "Borna News": "borna.news",
    "DefaPress": "defapress.ir",
    "Shafaqna": "fa.shafaqna.com",
    "OtaghIranOnline": "otaghiranonline.ir",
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
    # Լրացուցիչ պաշտոնական ալիքներ՝ RSS-ներից բացի լրացուցիչ ապահովագրության համար
    "Farsna",
    "Nournews_ir",
    "EtemadOnline",
    "ilnair",
    "IR_Azariha",
    # Timeout/403 տվող RSS-ների փոխարինում պաշտոնական Telegram ալիքներով
    "MyAsriran",
    "entekhab_ir",
    "alef_news",
    "eghtesadonline",
    "RadioFarda",
    "defapress_ir",
    "shafaqna_farsi",
    "otaghiranonline",
]

HOST_ALIASES = {
    "tasnimnews.com": "tasnimnews.ir",
    "irib-news.ir": "iribnews.ir",
}

SKIP_LINK_SUBSTRINGS = (
    "/rss", "/feed", "/login", "/register", "/auth", "/search",
    "/archive", "/tag/", "/tags/", "/hashtag/", "/author/", "/category/",
    "/contact", "/about", "/privacy", "/ads", "/print/", "/page/",
    "/wp-", "javascript:", "mailto:", "tel:",
)

ARTICLE_BODY_SELECTORS = (
    "[itemprop='articleBody']",
    "div.story",
    "div.item-body",
    "div.item-text",
    "div.news-body",
    "div.news-text",
    "div.news_text",
    "div.article-body",
    "div.body",
    "div.post-content",
    "div.entry-content",
    "div.content-text",
)

JALALI_MONTHS_HY = [
    "ֆարվարդին", "օրդիբեհեշտ", "խորդադ", "թիր", "մորդադ", "շահրիվար",
    "մեհր", "աբան", "ազար", "դեյ", "բահման", "էսֆանդ",
]
GREGORIAN_MONTHS_HY = [
    "", "հունվարի", "փետրվարի", "մարտի", "ապրիլի", "մայիսի", "հունիսի",
    "հուլիսի", "օգոստոսի", "սեպտեմբերի", "հոկտեմբերի", "նոյեմբերի", "դեկտեմբերի",
]

_thread_local = threading.local()


def get_session():
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        retry = Retry(
            total=1,
            backoff_factor=0.6,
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
        time.sleep(0.5)
        return session.get(url, timeout=timeout, allow_redirects=True)


def get_outlet_name(source):
    return source.split(" (", 1)[0].strip()


def jalali_to_gregorian(jy, jm, jd):
    jy += 1595
    days = -355668 + (365 * jy) + ((jy // 33) * 8) + (((jy % 33) + 3) // 4) + jd
    if jm < 7:
        days += (jm - 1) * 31
    else:
        days += ((jm - 7) * 30) + 186
    gy = 400 * (days // 146097)
    days %= 146097
    if days > 36524:
        days -= 1
        gy += 100 * (days // 36524)
        days %= 36524
        if days >= 365:
            days += 1
    gy += 4 * (days // 1461)
    days %= 1461
    if days > 365:
        gy += (days - 1) // 365
        days = (days - 1) % 365
    gd = days + 1
    sal_a = [
        0, 31, 29 if ((gy % 4 == 0 and gy % 100 != 0) or (gy % 400 == 0)) else 28,
        31, 30, 31, 30, 31, 31, 30, 31, 30, 31,
    ]
    gm = 0
    while gm < 13 and gd > sal_a[gm]:
        gd -= sal_a[gm]
        gm += 1
    return date(gy, gm, gd)


def gregorian_to_jalali(gy, gm, gd):
    g_d_m = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334]
    gy2 = gy + 1 if gm > 2 else gy
    days = (
        355666 + (365 * gy) + ((gy2 + 3) // 4) - ((gy2 + 99) // 100)
        + ((gy2 + 399) // 400) + gd + g_d_m[gm - 1]
    )
    jy = -1595 + (33 * (days // 12053))
    days %= 12053
    jy += 4 * (days // 1461)
    days %= 1461
    if days > 365:
        jy += (days - 1) // 365
        days = (days - 1) % 365
    if days < 186:
        jm = 1 + (days // 31)
        jd = 1 + (days % 31)
    else:
        jm = 7 + ((days - 186) // 30)
        jd = 1 + ((days - 186) % 30)
    return jy, jm, jd


def build_jalali_reference():
    today_tehran = (datetime.now(timezone.utc) + timedelta(hours=3, minutes=30)).date()
    jy, jm, jd = gregorian_to_jalali(today_tehran.year, today_tehran.month, today_tehran.day)
    lines = [
        f"Այսօր՝ {today_tehran.year} թ. {GREGORIAN_MONTHS_HY[today_tehran.month]} {today_tehran.day} "
        f"= իրանական օրացույցով {jy} թ. {JALALI_MONTHS_HY[jm - 1]}ի {jd}։",
        f"Իրանական {jy} թ. (= {jy + 621}–{jy + 622} թթ.) ամիսների 1-ին օրերի գրիգորյանական համարժեքները՝",
    ]
    month_parts = []
    for m in range(1, 13):
        g = jalali_to_gregorian(jy, m, 1)
        month_parts.append(f"{JALALI_MONTHS_HY[m - 1]} 1 = {g.year}.{g.month:02d}.{g.day:02d}")
    lines.append("; ".join(month_parts) + "։")
    lines.append(
        f"(Նախորդ տարի՝ {jy - 1} թ. = {jy + 620}–{jy + 621} թթ., "
        f"հաջորդ տարի՝ {jy + 1} թ. = {jy + 622}–{jy + 623} թթ.)"
    )
    return "\n".join(lines)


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
        host = parts.netloc.lower()
        if host.startswith("www."):
            host = host[4:]
        host = HOST_ALIASES.get(host, host)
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
    if item["type"] in ("rss", "mw_news"):
        if item.get("prefetched_text"):
            full_text = item["prefetched_text"]
            is_full_text = item.get("is_full_text", True)
        else:
            full_text, is_full_text = fetch_article_text(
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


def has_script_leak(text):
    if not text:
        return False
    return bool(PERSIAN_LEAK_RE.search(text) or MIXED_SCRIPT_LEAK_RE.search(text))


def clean_html(raw_html):
    if not raw_html:
        return ""
    return BeautifulSoup(raw_html, "html.parser").get_text(" ", strip=True)


def parse_entry_time(entry, now_utc=None):
    for key in ("published_parsed", "updated_parsed", "created_parsed"):
        parsed_time = entry.get(key)
        if parsed_time:
            try:
                dt = datetime.fromtimestamp(calendar.timegm(parsed_time), tz=timezone.utc)
                if now_utc is None or dt <= now_utc + timedelta(hours=2):
                    return dt
            except Exception:
                pass
    for key in ("published", "updated", "created"):
        raw = entry.get(key)
        if raw and isinstance(raw, str):
            try:
                dt = parsedate_to_datetime(raw.strip())
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                dt = dt.astimezone(timezone.utc)
                if now_utc is None or dt <= now_utc + timedelta(hours=2):
                    return dt
            except Exception:
                pass
    return None


def parse_feed_bytes(content_bytes):
    feed = feedparser.parse(content_bytes)
    if feed.entries:
        return feed
    try:
        text = content_bytes.decode("utf-8", errors="ignore")
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", text)
        feed2 = feedparser.parse(cleaned)
        if feed2.entries:
            return feed2
    except Exception:
        pass
    return feed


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
    որպեսզի seen_urls.json-ից դուրս չմղվեն և օրեր անց նորից չուղարկվեն։"""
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
                    "reason": reason,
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
        if len(text) < 150:
            # Որոշ իրանական կայքերում տեքստը <p>-ի փոխարեն լինում է <div>/<br>-երի մեջ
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

    if not candidates or max(len(c) for c in candidates) < 250:
        for node in soup.find_all(["article", "main"]):
            collect_from(node)

    if not candidates or max(len(c) for c in candidates) < 250:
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
    if "news.google.com" in urlsplit(url).netloc.lower():
        return fallback_trimmed, False
    try:
        resp = smart_get(url, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            print(f"Article HTTP {resp.status_code} (fallback to RSS): {url}")
            return fallback_trimmed, False
        full_text = extract_best_article_text(resp.content)
        if len(full_text) >= 150:
            return full_text[:MAX_ARTICLE_CHARS], True
        print(f"Article body too short ({len(full_text)} chars, fallback to RSS): {url}")
        return fallback_trimmed, False
    except Exception as e:
        print(f"Error fetching full article (fallback to RSS) {url}: {type(e).__name__}: {e}")
        return fallback_trimmed, False


def scan_single_rss(source, urls, cutoff, now_utc, seen_set):
    url_list = [urls] if isinstance(urls, str) else list(urls)
    last_error = None

    for url in url_list:
        try:
            resp = smart_get(url, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                last_error = f"HTTP {resp.status_code} ({url})"
                continue

            feed = parse_feed_bytes(resp.content)
            if not feed.entries:
                last_error = f"0 entries ({url})"
                continue

            primary_matches = []
            secondary_candidates = []
            skipped_keys = []
            fresh_count = 0

            for entry in feed.entries:
                raw_link = (entry.get("link") or "").strip()
                if not raw_link:
                    continue
                raw_link = urljoin(url, raw_link)
                seen_key = normalize_url(raw_link)
                if not seen_key or seen_key in seen_set:
                    continue

                published = parse_entry_time(entry, now_utc=now_utc)
                if published and published < cutoff:
                    continue

                fresh_count += 1
                title = clean_html(entry.get("title", ""))
                summary = clean_html(entry.get("summary", "") or entry.get("description", ""))
                content_val = ""
                if entry.get("content") and isinstance(entry.get("content"), list):
                    content_val = clean_html(entry["content"][0].get("value", ""))

                combined = f"{title}\n{summary}\n{content_val}".strip()
                item_data = {
                    "type": "rss",
                    "source": source,
                    "outlet": get_outlet_name(source),
                    "title": title,
                    "fallback_text": combined[:MAX_FALLBACK_CHARS],
                    "prefetched_text": None,
                    "url": display_url(raw_link),
                    "fetch_url": raw_link,
                    "seen_key": seen_key,
                    "published_ts": published.timestamp() if published else 0.0,
                }

                if matches_keywords(combined):
                    primary_matches.append(item_data)
                elif ENABLE_SECONDARY_FILTER and matches_secondary_keywords(combined):
                    secondary_candidates.append(item_data)
                else:
                    skipped_keys.append(seen_key)

            return {
                "ok": True,
                "source": source,
                "outlet": get_outlet_name(source),
                "total": len(feed.entries),
                "fresh": fresh_count,
                "primary": primary_matches,
                "secondary": secondary_candidates,
                "skipped": skipped_keys,
                "touched": [],
                "error": None,
            }
        except Exception as e:
            last_error = f"{type(e).__name__}: {e} ({url})"

    return {
        "ok": False,
        "source": source,
        "outlet": get_outlet_name(source),
        "total": 0,
        "fresh": 0,
        "primary": [],
        "secondary": [],
        "skipped": [],
        "touched": [],
        "error": last_error or "Unknown error",
    }


def extract_html_links(html_bytes, base_url, max_links=40, require_digit=True):
    soup = BeautifulSoup(html_bytes, "html.parser")
    base_host = urlsplit(base_url).netloc.lower().removeprefix("www.")
    base_host = HOST_ALIASES.get(base_host, base_host)

    results = []
    seen_local = set()

    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href or href.startswith("#"):
            continue
        low = href.lower()
        if any(bad in low for bad in SKIP_LINK_SUBSTRINGS):
            continue

        full_url = urljoin(base_url, href)
        parts = urlsplit(full_url)
        if parts.scheme.lower() not in ("http", "https"):
            continue
        host = parts.netloc.lower().removeprefix("www.")
        host = HOST_ALIASES.get(host, host)
        if host != base_host:
            continue
        path = unquote(parts.path).strip("/")
        if not path or len(path) < 6:
            continue
        if require_digit:
            if not re.search(r"\d", path):
                continue
        else:
            # Պարսկերեն slug-ով URL-ների համար (օր.՝ iras.ir)՝ բացառում ենք կարճ բաժինների հղումները
            if len(path) < 12 and "-" not in path:
                continue

        title = " ".join(a.get_text(" ", strip=True).split())
        if len(title) < 18:
            continue

        key = normalize_url(full_url)
        if key in seen_local:
            continue
        seen_local.add(key)
        results.append((full_url, key, title))
        if len(results) >= max_links:
            break

    return results


def scan_single_html_page(page_cfg, seen_set):
    source = page_cfg["source"]
    outlet = page_cfg["outlet"]
    max_links = page_cfg.get("max_links", 40)
    require_digit = page_cfg.get("require_digit", True)
    last_error = None

    for url in page_cfg["urls"]:
        try:
            resp = smart_get(url, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                last_error = f"HTTP {resp.status_code} ({url})"
                continue

            links = extract_html_links(
                resp.content, resp.url, max_links=max_links, require_digit=require_digit
            )
            if not links:
                last_error = f"0 article links ({url})"
                continue

            primary_matches = []
            secondary_candidates = []
            skipped_keys = []
            touched_keys = []

            for raw_link, seen_key, title in links:
                if seen_key in seen_set:
                    touched_keys.append(seen_key)
                    continue
                item_data = {
                    "type": "rss",
                    "source": source,
                    "outlet": outlet,
                    "title": title,
                    "fallback_text": title,
                    "prefetched_text": None,
                    "url": display_url(raw_link),
                    "fetch_url": raw_link,
                    "seen_key": seen_key,
                    "published_ts": 0.0,
                }
                if matches_keywords(title):
                    primary_matches.append(item_data)
                elif ENABLE_SECONDARY_FILTER and matches_secondary_keywords(title):
                    secondary_candidates.append(item_data)
                else:
                    skipped_keys.append(seen_key)

            return {
                "ok": True,
                "source": source,
                "outlet": outlet,
                "domain": page_cfg.get("domain", ""),
                "total": len(links),
                "fresh": len(primary_matches) + len(secondary_candidates) + len(skipped_keys),
                "primary": primary_matches,
                "secondary": secondary_candidates,
                "skipped": skipped_keys,
                "touched": touched_keys,
                "error": None,
            }
        except Exception as e:
            last_error = f"{type(e).__name__}: {e} ({url})"

    return {
        "ok": False,
        "source": source,
        "outlet": outlet,
        "domain": page_cfg.get("domain", ""),
        "total": 0,
        "fresh": 0,
        "primary": [],
        "secondary": [],
        "skipped": [],
        "touched": [],
        "error": last_error or "Unknown error",
    }


def scan_google_news_site(outlet, domain, cutoff, now_utc, seen_set):
    source = f"{outlet} (via Google News)"
    query = quote_plus(f"site:{domain} when:1d")
    gnews_url = f"https://news.google.com/rss/search?q={query}&hl=fa&gl=IR&ceid=IR:fa"
    try:
        resp = smart_get(gnews_url, timeout=REQUEST_TIMEOUT)
        if resp.status_code != 200:
            return {
                "ok": False,
                "source": source,
                "outlet": outlet,
                "total": 0,
                "fresh": 0,
                "primary": [],
                "secondary": [],
                "skipped": [],
                "touched": [],
                "error": f"HTTP {resp.status_code}",
            }

        feed = parse_feed_bytes(resp.content)
        primary_matches = []
        skipped_keys = []
        fresh_count = 0

        for entry in feed.entries[:30]:
            raw_link = (entry.get("link") or "").strip()
            if not raw_link:
                continue
            seen_key = normalize_url(raw_link)
            if not seen_key or seen_key in seen_set:
                continue

            published = parse_entry_time(entry, now_utc=now_utc)
            if published and published < cutoff:
                continue

            fresh_count += 1
            title = clean_html(entry.get("title", ""))
            summary = clean_html(entry.get("summary", "") or entry.get("description", ""))
            combined = f"{title}\n{summary}".strip()

            if matches_keywords(combined):
                primary_matches.append({
                    "type": "rss",
                    "source": source,
                    "outlet": outlet,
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
                skipped_keys.append(seen_key)

        return {
            "ok": True,
            "source": source,
            "outlet": outlet,
            "total": len(feed.entries),
            "fresh": fresh_count,
            "primary": primary_matches,
            "secondary": [],
            "skipped": skipped_keys,
            "touched": [],
            "error": None,
        }
    except Exception as e:
        return {
            "ok": False,
            "source": source,
            "outlet": outlet,
            "total": 0,
            "fresh": 0,
            "primary": [],
            "secondary": [],
            "skipped": [],
            "touched": [],
            "error": f"{type(e).__name__}: {e}",
        }


def select_round_robin_candidates(candidates_by_outlet, max_total, max_per_outlet):
    selected = []
    deferred = 0
    outlet_names = list(candidates_by_outlet.keys())
    idx_map = {name: 0 for name in outlet_names}

    while len(selected) < max_total:
        progressed = False
        for name in outlet_names:
            if len(selected) >= max_total:
                break
            idx = idx_map[name]
            bucket = candidates_by_outlet[name]
            if idx < len(bucket) and idx < max_per_outlet:
                selected.append(bucket[idx])
                idx_map[name] = idx + 1
                progressed = True
        if not progressed:
            break

    for name in outlet_names:
        deferred += max(0, len(candidates_by_outlet[name]) - idx_map[name])

    return selected, deferred


def check_secondary_item(item):
    full_text, is_full = fetch_article_text(item["fetch_url"], fallback_text=item["fallback_text"])
    if matches_keywords(full_text):
        item["prefetched_text"] = full_text
        item["is_full_text"] = is_full
        return True, item
    return False, item


def fetch_rss_and_html_matches(hours=LOOKBACK_HOURS, seen_set=None):
    if seen_set is None:
        seen_set = set()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(hours=hours)

    rss_results = []
    html_results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        rss_futures = [
            executor.submit(scan_single_rss, source, urls, cutoff, now_utc, seen_set)
            for source, urls in RSS_FEEDS.items()
        ]
        html_futures = [
            executor.submit(scan_single_html_page, cfg, seen_set)
            for cfg in HTML_PAGES
        ]
        for future in as_completed(rss_futures):
            rss_results.append(future.result())
        for future in as_completed(html_futures):
            html_results.append(future.result())

    order_map = {name: i for i, name in enumerate(RSS_FEEDS.keys())}
    rss_results.sort(key=lambda r: order_map.get(r["source"], 999))

    for res in rss_results:
        if res["ok"]:
            print(
                f"RSS OK {res['source']}: entries={res['total']}, "
                f"fresh={res['fresh']}, pri={len(res['primary'])}, sec={len(res['secondary'])}"
            )
        else:
            print(f"RSS FAIL {res['source']}: {res['error']}")

    gnews_targets = dict(GOOGLE_NEWS_SITES) if ENABLE_GOOGLE_NEWS_FALLBACK else {}
    for res in html_results:
        if res["ok"]:
            print(
                f"HTML OK {res['source']}: links={res['total']}, "
                f"fresh={res['fresh']}, pri={len(res['primary'])}, sec={len(res['secondary'])}"
            )
        else:
            print(f"HTML FAIL {res['source']}: {res['error']}")
            if ENABLE_GOOGLE_NEWS_FALLBACK and res.get("domain"):
                gnews_targets[res["outlet"]] = res["domain"]

    gnews_results = []
    if gnews_targets:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            gnews_futures = [
                executor.submit(scan_google_news_site, outlet, domain, cutoff, now_utc, seen_set)
                for outlet, domain in gnews_targets.items()
            ]
            for future in as_completed(gnews_futures):
                gnews_results.append(future.result())

        for res in sorted(gnews_results, key=lambda r: r["outlet"]):
            if res["ok"]:
                print(
                    f"GNews OK {res['source']}: entries={res['total']}, "
                    f"fresh={res['fresh']}, pri={len(res['primary'])}"
                )
            else:
                print(f"GNews FAIL {res['source']}: {res['error']}")

    matched = []
    skipped_keys = []
    touched_keys = []
    batch_keys = set()
    secondary_by_outlet = defaultdict(list)
    seen_secondary_keys = set()

    for res in rss_results + html_results + gnews_results:
        for item in res["primary"]:
            key = item["seen_key"]
            if key not in batch_keys:
                batch_keys.add(key)
                matched.append(item)

        for item in res["secondary"]:
            key = item["seen_key"]
            if key not in batch_keys and key not in seen_secondary_keys:
                seen_secondary_keys.add(key)
                secondary_by_outlet[item["outlet"]].append(item)

        for key in res["skipped"]:
            if key not in batch_keys:
                skipped_keys.append(key)

        for key in res.get("touched", []):
            touched_keys.append(key)

    selected_secondary, deferred_secondary = select_round_robin_candidates(
        secondary_by_outlet,
        max_total=MAX_SECONDARY_FETCHES,
        max_per_outlet=MAX_SECONDARY_PER_OUTLET,
    )

    secondary_hits = 0
    if selected_secondary:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [executor.submit(check_secondary_item, item) for item in selected_secondary]
            for future in as_completed(futures):
                hit, item = future.result()
                key = item["seen_key"]
                batch_keys.add(key)
                if hit:
                    secondary_hits += 1
                    matched.append(item)
                else:
                    skipped_keys.append(key)

    matched_keys = {m["seen_key"] for m in matched}
    final_skipped = [
        k for k in dict.fromkeys(skipped_keys)
        if k not in matched_keys and (k not in seen_secondary_keys or k in batch_keys)
    ]

    outlet_names_all = (
        {get_outlet_name(name) for name in RSS_FEEDS.keys()}
        | {cfg["outlet"] for cfg in HTML_PAGES}
        | set(gnews_targets.keys())
    )
    ok_outlets = sorted(
        {r["outlet"] for r in rss_results if r["ok"]}
        | {r["outlet"] for r in html_results if r["ok"]}
        | {r["outlet"] for r in gnews_results if r["ok"]}
    )
    failed_outlets = sorted(outlet_names_all - set(ok_outlets))

    print(
        f"RSS/HTML/GNews summary: outlets_ok={len(ok_outlets)}/{len(outlet_names_all)}, "
        f"matched={len(matched)} (sec_hits={secondary_hits}), "
        f"sec_checked={len(selected_secondary)}/{MAX_SECONDARY_FETCHES}, "
        f"sec_deferred={deferred_secondary}, html_touched={len(dict.fromkeys(touched_keys))}"
    )
    if failed_outlets:
        print(f"Failed outlets: {', '.join(failed_outlets)}")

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
        messages = soup.select(".tgme_widget_message_wrap")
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
                    "outlet": f"Telegram @{channel}",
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
        return {"ok": False, "channel": channel, "matched": [], "skipped": [], "error": f"{type(e).__name__}: {e}"}


def fetch_telegram_matches(hours=LOOKBACK_HOURS, seen_set=None):
    if seen_set is None:
        seen_set = set()
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)

    results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [
            executor.submit(scan_single_telegram, ch, cutoff, seen_set)
            for ch in TELEGRAM_CHANNELS
        ]
        for future in as_completed(futures):
            results.append(future.result())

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

        # Սոցցանցերում տարբեր գրառումներ կարող են նույն էջի URL-ն ունենալ․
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
            "outlet": item.get("outlet") or "Meltwater",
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
- Պատասխանիր NEW, եթե ցուցակում եղած նախորդ նյութը նշված է որպես [կարճ լուր / սոցցանց] կամ [կարճ լուր / լիդ], իսկ ընթացիկ նյութը լրիվ հոդված է՝ էական նոր փաստերով, թվերով, մեջբերումներով կամ վերլուծությամբ։
- Պատասխանիր NEW նաև, եթե սա նոր իրադարձություն է, այլ պաշտոնյայի/փորձագետի արձագանք է կամ նոր զարգացում է։
- Եթե կրկնություն է, պատասխանիր ՄԻԱՅՆ մեկ տողով՝
DUPLICATE: <համարը> | <2-5 բառով նյութի էությունը հայերեն>
"""

    prompt = f"""
Ստուգիր ներքևում տրված իրանական լրատվական նյութը և որոշիր՝ այն բաց թողնել (SKIP), կրկնություն է (DUPLICATE), թե նոր կարևոր նյութ է (NEW)։

1. Առաջնահերթ պահպանման կանոն (ԵՐԲԵՔ մի՛ արա SKIP — այս կետը գերակայում է ստորև բերված SKIP կանոններին, ԲԱՅՑ գործում է ՄԻԱՅՆ այն դեպքում, երբ նյութն իրականում առնչվում է Հայաստանին, Հարավային Կովկասին, Ադրբեջանին կամ կովկասյան/տարանցիկ միջանցքներին).
ԵՐԲԵՔ մի՛ արա SKIP, եթե նյութը համապատասխանում է ստորև նշվածներից որևէ մեկին՝
- Հայաստանին, Հարավային Կովկասին, Ադրբեջանին կամ տարանցիկ միջանցքներին վերաբերող իրանական լրատվամիջոցի սեփական վերլուծություն/հոդված է կամ իրանցի պաշտոնյայի, դիվանագետի, քաղաքական գործչի, փորձագետի դիրքորոշում է (նույնիսկ եթե առիթը ՀՀ կամ ԱՄՆ/ՌԴ պաշտոնյայի հայտարարությունն է)։
- Վերաբերում է Հայաստան–Իրան երկկողմ հարաբերություններին, հանդիպումներին, սահմանային անցակետերին (Նորդուզ, Ագարակ, Ջուլֆա, Աստարա), Սյունիքին, Մեղրիին, էներգետիկային, «Զանգեզուրի միջանցք»/«Թրամփի ուղի»/TRIPP, «Խաղաղության խաչմերուկ», Հյուսիս–Հարավ, Պարսից ծոց – Սև ծով կամ Արաքսի միջանցքներին, կամ ՀՀ պաշտոնյան ուղիղ խոսում է Իրանի մասին / հարցազրույց է տալիս իրանական լրատվամիջոցին։
- Վերաբերում է Իրան–Ադրբեջան սահմանային, տարանցիկ կամ ռազմաքաղաքական զարգացումներին (զորավարժություններ, դիվանագիտական լարվածություն, Աղբանդ–Քալալե կամուրջ, Նախիջևան)։
- Տեքստը շատ կարճ է (միայն վերնագիր կամ կարճ լիդ՝ չբացված էջից, Google News-ից կամ Meltwater-ից), և թեման առնչվում է Հայաստանին, Հարավային Կովկասին, Ադրբեջանին կամ տարանցիկ միջանցքներին․ եթե կարճ տեքստից ակնհայտ չէ, որ սա պարզապես հայկական կամ երրորդ երկրի լուրի զուտ վերատպում է, կասկածի դեպքում նախընտրիր NEW։

2. Զտման կանոն (SKIP).
Եթե նյութը չի ընկնում 1-ին կետի պահպանվող թեմաների մեջ, պատասխանիր ՄԻԱՅՆ մեկ բառով՝ SKIP, եթե նյութը համապատասխանում է ստորև նշվածներից որևէ մեկին․
- Նյութում բոլորովին չեն հիշատակվում Հայաստանը, Հարավային Կովկասը, Ադրբեջանը կամ մեր տարածաշրջանի տարանցիկ միջանցքները (օր․՝ Իրան–Ֆրանսիա, Իրան–Եվրոպա, Մերձավոր Արևելք, միջուկային բանակցություններ, տոնական շնորհավորանքներ կամ ընդհանուր միջազգային հեռախոսազրույցներ)։
- Զուտ սպորտային է (ֆուտբոլ, ըմբշամարտ, ծանրամարտ, շախմատ, մրցաշարեր), շոու-բիզնեսի/ժամանցի/մշակութային միջոցառման մասին է՝ առանց քաղաքական նշանակության, կամ կենցաղային/քրեական պատահար է՝ առանց միջպետական կամ սահմանային նշանակության։
- Սոցցանցի (X, YouTube, Facebook) անձնական, կենցաղային, տուրիստական, գովազդային կամ շարքային օգտատիրոջ ոչ քաղաքական/ոչ փորձագիտական գրառում է (օր․՝ ճամփորդության/տոների պլաններ, աշխատանք/վիզա փնտրել, առօրյա զրույց)․ բացի քաղաքական գործիչների, պաշտոնյաների, դիվանագետների, լրագրողների, փորձագետների և պաշտոնական էջերի քաղաքական գրառումներից (նույնիսկ եթե դրանք կարճ են կամ հեգնական)։
- Հայաստանը, Երևանը, հայերին կամ Ադրբեջանը հիշատակում է միայն պատահական, ոչ էական համատեքստում (օր.՝ նահանգի ընդհանուր ճանապարհային կամ գյուղատնտեսական վիճակագրություն, որտեղ տարածաշրջանային կամ սահմանային էական լուր չկա)։
- Հայկական մամուլի կամ երրորդ երկրների մամուլի (օր.՝ Ինտերֆաքս, ՏԱՍՍ, Reuters, հայկական կամ ադրբեջանական կայքեր) լուրերի ուղիղ պարսկերեն թարգմանություն/վերատպում է, կամ բացառապես ՀՀ կամ երրորդ երկրի պաշտոնյաների (օր.՝ Փաշինյան, Միրզոյան, Պեսկով և այլն) հայտարարությունների վերաշարադրանք է՝ ԱՌԱՆՑ իրանական պաշտոնական արձագանքի, իրանցի փորձագետի մեկնաբանության, իրանական խմբագրական վերլուծության կամ Իրանի շահերի/սահմանների հետ ուղիղ կապի։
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
Սրբագրիր ստորև բերված հայերեն տեքստը՝ ուղղելով ՄԻԱՅՆ չթարգմանված պարսկերեն կամ օտար բառերը (հասարակ բառերը թարգմանիր գրական հայերենով, իսկ հատուկ անունները գրիր հայատառ), հայերեն բառերի ներսում սխալմամբ խառնված լատինատառերը և ակնհայտ տառասխալները։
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
    jalali_ref = build_jalali_reference()
    prompt = f"""
Թարգմանիր և խտացված, մոնիթորինգային-վերլուծական հայերենով ներկայացրու ստորև տրված իրանական նյութը՝ առանց տառացի թարգմանության և առանց ավելորդ ծավալի, բայց անփոփոխ պահպանելով բոլոր էական փաստերը, թվերը, դիրքորոշումներն ու քաղաքական շեշտադրումները։

Թեմատիկ առաջնահերթություն (շատ կարևոր).
- Եթե հոդվածը, հարցազրույցը կամ մամուլի ասուլիսը բազմաթեմա է (օր․՝ այց երրորդ երկիր, Իսրայել/Պաղեստին, Հորմուզի նեղուց և այլն), ԲԱՅՑ մեջը կա հատված Հայաստանի, Հարավային Կովկասի, Ադրբեջանի, Սյունիքի, «Զանգեզուրի միջանցքի», «Թրամփի ուղու» / TRIPP-ի, «Խաղաղության խաչմերուկի», Արաքսի կամ Հյուսիս–Հարավ միջանցքների, կամ սահմանային անցակետերի մասին, ապա՝
  - գլխավոր ուշադրությունն ու ծավալը հատկացրու հենց այդ թեմատիկ հատվածին․ պարտադիր հիշատակիր կոնկրետ հարցը կամ տերմինը (օր.՝ «Թրամփի ուղի», «Զանգեզուրի միջանցք», Կովկաս) և ճշգրիտ փոխանցիր բոլոր նրբերանգներն ու ուղերձները,
  - մնացած՝ մեր տարածաշրջանի հետ կապ չունեցող թեմաները մի՛ ծավալիր (բավարարվիր 1 սեղմ նախադասությամբ՝ միայն համատեքստը պարզ դարձնելու համար, կամ ընդհանրապես բաց թող երկրորդական մանրամասները)։

Ծավալը և կառուցվածքը (պահպանիր լակոնիկությունը, բայց մի՛ կորցրու կարևոր բովանդակությունը).
- Ամբողջ տեքստը պետք է տեղավորվի ՄԵԿ Telegram հաղորդագրության մեջ (առավելագույնը մինչև 3500 նիշ)․
  - սովորական լուրերը՝ մոտ 400–1200 նիշ (ըստ իմաստի՝ 1–6 պարբերություն),
  - միջին ծավալի վերլուծական հոդվածներն ու հարցազրույցները՝ ամփոփ, մոտ 1500–2200 նիշ,
  - առանձնապես ծավալուն, բազմաշերտ և կարևոր վերլուծությունները, զեկույցները, մեծ հարցազրույցներն ու ասուլիսները՝ մինչև 3000–3500 նիշ, եթե բնագիրը հարուստ է էական փաստարկներով, թվերով, ժամկետներով, կարմիր գծերով կամ տարբեր փորձագետների/պաշտոնյաների դիրքորոշումներով։
- Մի՛ կրճատիր կարևոր թվերը, անունները, իրավական/քաղաքական ձևակերպումներն ու առանցքային փաստարկները միայն փոքր ծավալ ստանալու համար, բայց նաև մի՛ «ջուր լցրու» կարճ կամ կրկնվող նյութերի վրա։
- Եթե հոդվածը կամ ասուլիսը ներառում է բազմաթիվ ոչ թեմատիկ ներքին մանրամասներ (արարողակարգային շնորհավորանքներ, նահանգի կենցաղային/ճանապարհային երկրորդական վիճակագրություն, կառավարության այլ ներքին որոշումներ), ՄԻ՛ թարգմանիր դրանք մանրամասն․ կենտրոնացիր գլխավոր քաղաքական, դիվանագիտական, տնտեսական, էներգետիկ ու տարածաշրջանային-տարանցիկ մասի վրա։
- Պաշտոնական, դիվանագիտական կամ օպերատիվ լուր․ ուղիղ սկսիր պաշտոնյայից կամ դեպքից (մի՛ գրիր «... գործակալությունը հաղորդում է», եթե աղբյուրի նշումն իմաստային կարևորություն չունի), շարադրիր տրամաբանորեն բաժանված պարբերություններով (կարճ լուրը՝ 1–3, ավելի հարուստ պաշտոնական հաղորդագրությունը՝ 2–6 պարբերություն՝ առանց մեկական նախադասության մասնատման)․ ընդհանուր մասը ներկայացրու անուղղակի խոսքով, իսկ բնագրում եղած առավել կարևոր, առանցքային կամ քաղաքականապես սուր մեջբերումները (կարմիր գծեր, նախազգուշացումներ, հիմնական շեշտադրումներ) պարտադիր փոխանցիր չակերտավոր ուղիղ խոսքով՝ «...»,- ձևաչափով (օր.՝ «...»,- նշել է նախարարը։ կամ «...»,- ընդգծել է նա։)։
- Վերլուծական հոդված, հարցազրույց, քննարկում կամ ասուլիս․ 1–2 նախադասությամբ նշիր լրատվամիջոցը (հարկ եղած դեպքում՝ բնութագրմամբ, օր.՝ ««Tasnim»-ի հաղորդմամբ՝...», ««IRNA»-ի փոխանցմամբ՝...», «Nournews...»), հեղինակին/խոսնակին և գլխավոր թեզը, ապա ձևաչափն ընտրիր ըստ նյութի խտության՝
  - Եթե նյութը միաթեմա է, փոքր/միջին ծավալի է, կարճ հարցազրույց/մեկնաբանություն է, կամ բազմաթեմա ասուլիսից առանձնացվել է միայն մեր տարածաշրջանին վերաբերող հատվածը՝ շարադրիր 2–6 կապակցված պարբերությամբ (առանց գծիկների)՝ առավել կարևոր ձևակերպումները պահելով չակերտավոր ուղիղ խոսքով։
  - Գծիկներով (-) ներկայացրու ՄԻԱՅՆ այն դեպքում, երբ բնագիրը ծավալուն, բազմաշերտ վերլուծություն, զեկույց կամ մեծ հարցազրույց/ասուլիս է՝ մի քանի տարբեր ենթաթեմաներով, թվերով ու փաստարկներով․ այդ դեպքում գրիր ըստ ժանրի համապատասխան ներածական՝ առանց շեղ գծի (օր.՝ «Հոդվածի հիմնական շեշտադրումներն են՝», «Հարցազրույցի հիմնական շեշտադրումներն են՝», «Ասուլիսի հիմնական շեշտադրումներն են՝» կամ «Նիստի հիմնական շեշտադրումներն են՝») և ներկայացրու 4–7 սեղմ գծիկով (-) (առանձնապես ծավալուն նյութերի դեպքում՝ մինչև 8–10 գծիկով)՝ ամեն կետը 1–2 խիտ նախադասությամբ, առանցքային հատվածներում պահպանելով նաև չակերտավոր ուղիղ մեջբերումներ և առանց ամեն կետում «Հեղինակը նշում է» կրկնելու։
- Եթե տրված տեքստը շատ կարճ է (միայն վերնագիր կամ լիդ), ճշգրիտ թարգմանիր եղածը՝ առանց որևէ բան հորինելու։

Լեզու, հապավումներ և տերմիններ.
- Ամբողջ տեքստը, այդ թվում՝ բոլոր երկրների, անձանց, տեղանունների և հասարակ բառերի անվանումները (օր.՝ Պաղեստին, Իսրայել, Ուզբեկստան), գրիր ԲԱՑԱՌԱՊԵՍ գրական հայերենով և հայատառ․ չօգտագործես պարսկատառ կամ օտար բառեր, և հայերեն բառերի ներսում ոչ մի լատինատառ չխառնես։ Լատինատառ թող ՄԻԱՅՆ լրատվամիջոցների անվանումները (եթե ընդունված է), միջազգային հապավումները (TRIPP, TDC, DFC, G20, IRAS և այլն) և առաջին տողի DIGEST: բառը։
- Հայտնի կառույցների և պետությունների անունները գրիր ընդունված հայերեն հապավումներով՝ ԻԻՀ (Իրանի Իսլամական Հանրապետություն), ԻՀՊԿ (Իսլամական հեղափոխության պահապանների կորպուս), ՀՀ ԱԳՄԱ նախարարություն / ՀՀ ԱԳՄԱ նախարար (Հայաստանի արտաքին գործերի և միջազգային առևտրի նախարարություն/նախարար՝ մի՛ փոխիր «ԱԳՆ»-ով և փակագծերում պարզաբանում մի՛ ավելացրու), մյուս երկրների համար՝ ԱԳՆ / ԱԳ նախարար (կամ արտգործնախարար), ՊՆ, ՆԳՆ, ԶՈւ, ԳՇ (ԶՈւ ԳՇ), ԿԲ, ԱԱԳԽ (Ազգային անվտանգության գերագույն խորհուրդ), ՀՀ, ՌԴ, ԱՄՆ, ԵՄ, ՄԱԿ, ՆԱՏՕ, ԵԱՏՄ, ՏՀԿ, ԱՄԷ, ԱՊՀ, ՀԱՊԿ, ՇՀԿ, ԱԹՍ, ՀՕՊ, ԶԼՄ, ԻԼԻՊ։
- Մի՛ հորինիր սեփական կամ անհասկանալի հապավումներ (օր․՝ «Արասի ազատ գոտի» արտահայտությունը մի՛ կրճատիր «ԱՀ»․ գրիր լրիվ՝ «Արասի ազատ գոտի»)։
- Պահպանիր ընդունված ձևերն ու չակերտները՝ «Զանգեզուրի միջանցք» (պարտադիր չակերտներով), «Թրամփի ուղի», «Խաղաղության խաչմերուկ», «Միջին միջանցք», «Մեկ գոտի, մեկ ճանապարհ»։
- Մի՛ մեղմացրու և մի՛ խեղաթյուրիր խոսնակի կամ հեղինակի քաղաքական ձևակերպումներն ու նախազգուշացումները․ փոխանցիր ճշգրիտ և չեզոք՝ վերագրելով աղբյուրին։ Դրամական միավորները (ռիալ/թուման) փոխանցիր ճշգրիտ՝ առանց մտացածին վերահաշվարկների։
- Առանց էմոջիների, markdown նշանների (** կամ ##), URL հղումների և ավելորդ ներածությունների։

Իրանական ամսաթվերի փոխակերպում (պարտադիր).
{jalali_ref}
- Եթե բնագրում հանդիպում է իրանական արևային ամսաթիվ, ամիս կամ տարի, վերևի ճշգրիտ աղյուսակով վերածիր գրիգորյանական համարժեքի և փակագծերում նշիր բնագիր իրանականը․
  - հստակ օր՝ «դեկտեմբերի 20-ին (ազարի 29-ին)» կամ «2026 թ. դեկտեմբերի 22-ին (1405 թ. դեյի 1-ին)»,
  - միայն ամիս՝ «2025 թ. ապրիլ–մայիսին (1404 թ. օրդիբեհեշտին)»,
  - միայն տարի՝ «2026–2027 թթ. (1405 թ.)»։

Պատասխանի առաջին տողը.
- Ամենաառաջին տողը պարտադիր սկսիր լատինատառ DIGEST: բառով և մեկ կարճ նախադասությամբ ամփոփիր գլխավորը (առաջնահերթ՝ Հայաստանին/Կովկասին/միջանցքներին վերաբերող մասը)՝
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
    if parsed and ENABLE_LEAK_PROOFREAD and has_script_leak(parsed["text"]):
        print(f"Script leak detected in translation, proofreading: {source}")
        parsed["text"] = proofread_script_leaks(
            client,
            FILTER_MODELS,
            parsed["text"],
            exhausted_models,
            transient_failures=transient_failures,
        )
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
            # Տպում ենք միայն սխալի տեսակը, որ տոկեն պարունակող URL-ը չերևա լոգում
            print(f"Telegram request failed: {type(e).__name__}")
            ok = False
    return ok


if __name__ == "__main__":
    started = time.time()
    seen_list, seen_set = load_seen_urls()
    recent_list = load_recent_sent()

    rss_matches, rss_skipped, html_touched = fetch_rss_and_html_matches(
        hours=LOOKBACK_HOURS, seen_set=seen_set
    )
    tg_matches, tg_skipped = fetch_telegram_matches(hours=LOOKBACK_HOURS, seen_set=seen_set)
    mw_matches = fetch_meltwater_matches(seen_set=seen_set)

    # HTML կայքերի գլխավոր էջում դեռ մնացած արդեն տեսած հղումները թարմացնում ենք ցուցակի վերջում
    if html_touched:
        seen_list = touch_seen_urls(html_touched, seen_list, seen_set)

    # Անհամապատասխան լուրերը նշում ենք որպես ստուգված՝ պահելով ժամանակագրական կարգը
    for skipped in rss_skipped + tg_skipped:
        add_seen(skipped, seen_list, seen_set)

    # Վերջնական դեդուպլիկացիա և առաջնահերթություն ըստ աղբյուրի տեսակի
    unique_matches = []
    seen_batch = set()
    for item in rss_matches + tg_matches + mw_matches:
        key = item["seen_key"]
        if key not in seen_batch:
            seen_batch.add(key)
            unique_matches.append(item)

    # 1. Նախ առաջնահերթություն ենք տալիս կայքերին (rss/html/mw_news -> GNews -> TG -> սոցցանց)
    unique_matches.sort(
        key=lambda x: (base_source_priority(x), -x.get("published_ts", 0.0))
    )

    if not unique_matches:
        save_seen_urls(seen_list)
        print(f"Բանալի բառերով նոր հրապարակումներ չկան։ (տևեց {time.time() - started:.1f} վրկ)")
        raise SystemExit(0)

    print(f"Գտնվել է բանալի բառերին համապատասխան {len(unique_matches)} նոր նյութ։")

    # 2. Ընտրված խմբաքանակի հոդվածների բուն տեքստը զուգահեռ քաշում ենք և
    #    կայքերի ներսում ամենածավալուն (մանրամասն) հոդվածները դնում ամենաառաջինը
    batch = unique_matches[:MAX_ARTICLES_PER_RUN]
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
            if item["type"] in ("rss", "mw_news") and not is_full_text and len(full_text) < 1200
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
