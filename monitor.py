import calendar
import json
import os
import re
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import parse_qsl, unquote, urlencode, urljoin, urlsplit, urlunsplit

import feedparser
import requests
import urllib3
from bs4 import BeautifulSoup
from google import genai
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"].strip()
CHAT_ID = os.environ["CHAT_ID"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()

SEEN_FILE = "seen_urls.json"
MAX_SEEN_ITEMS = 10000
LOOKBACK_HOURS = 12.0  # Առաջին փորձին երեկվա բաց թողնվածները որսալու համար կարող ես ժամանակավոր դնել 24.0
MAX_ARTICLES_PER_RUN = 15
MAX_ARTICLE_CHARS = 25000
MAX_FALLBACK_CHARS = 12000

REQUEST_TIMEOUT = (6, 10)  # (connect timeout, read timeout)
MAX_WORKERS = 10           # Զուգահեռ հարցումների քանակ՝ բոլոր աղբյուրներն արագ սկանավորելու համար

# Երկրորդ փուլի ստուգում (եթե վերնագրում/լիդում հիմնական բառերը չկան, բայց կան SECONDARY_KEYWORDS՝
# բացում է հոդվածն ու ներսում փնտրում KEYWORDS-ը)։ Անջատելու համար դարձրու False։
ENABLE_SECONDARY_FILTER = True
MAX_SECONDARY_FETCHES = 60     # Ընդհանուր սահմանաչափ՝ round-robin բաշխմամբ բոլոր աղբյուրների միջև
MAX_SECONDARY_PER_OUTLET = 6   # Ամեն լրատվականից առավելագույնը քանի 2-րդ փուլի հոդված ստուգվի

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
]

# Բոլոր 26 իրանական լրատվականների RSS հոսքերը։
# Եթե արժեքը ցուցակ է (list), առաջին հղումը ձախողվելու դեպքում ավտոմատ փորձում է հաջորդները։
RSS_FEEDS = {
    # 1. Mehr News — մասնագիտացված + ընդհանուր (mehrnews.com/rsslist)
    "Mehr (ایران در جهان)": "https://www.mehrnews.com/rss/tp/72",
    "Mehr (اوراسیا)": "https://www.mehrnews.com/rss/tp/528",
    "Mehr (آسیای غربی)": "https://www.mehrnews.com/rss/tp/522",
    "Mehr (سیاست خارجی)": "https://www.mehrnews.com/rss/tp/40",
    "Mehr (بین الملل)": "https://www.mehrnews.com/rss/tp/8",
    "Mehr": "https://www.mehrnews.com/rss",

    # 2. IRNA — մասնագիտացված + ընդհանուր (irna.ir/rss-help)
    "IRNA (سیاست خارجی)": "https://www.irna.ir/rss/tp/1003421",
    "IRNA (آسیای میانه)": "https://www.irna.ir/rss/tp/1001748",
    "IRNA (آسیای غربی)": "https://www.irna.ir/rss/tp/4",
    "IRNA (جهان)": "https://www.irna.ir/rss/tp/1",
    "IRNA": "https://www.irna.ir/rss",

    # 3. ISNA — մասնագիտացված + ընդհանուր (isna.ir/rss-help)
    "ISNA (ایران در جهان)": "https://www.isna.ir/rss/tp/521",
    "ISNA (سیاست خارجی)": "https://www.isna.ir/rss/tp/161",
    "ISNA (گزارش و تحلیل)": "https://www.isna.ir/rss/tp/149",
    "ISNA (غرب آسیا و آفریقا)": "https://www.isna.ir/rss/tp/140",
    "ISNA (آسیا و اقیانوسیه)": "https://www.isna.ir/rss/tp/522",
    "ISNA (جهان)": "https://www.isna.ir/rss/tp/17",
    "ISNA (دفاعی - امنیتی)": "https://www.isna.ir/rss/tp/407",
    "ISNA (سیاسی)": "https://www.isna.ir/rss/tp/14",
    "ISNA (انرژی)": "https://www.isna.ir/rss/tp/77",
    "ISNA": "https://www.isna.ir/rss",

    # 4. Tasnim — բոլորը .ir դոմենով (սքրինշոթով և բրաուզերով հաստատված)
    "Tasnim (ترکیه و اوراسیا)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/1414/rss",
    "Tasnim (دیپلماسی ایران)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/95/rss",
    "Tasnim (بین الملل)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/8/rss",
    "Tasnim (آسیای غربی)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/90/rss",
    "Tasnim (آسیا-اقیانوسیه)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/87/rss",
    "Tasnim (اقتصاد جهان)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/85/rss",
    "Tasnim (تولیدات دفاتر خارجی)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/1465/rss",
    "Tasnim (نظامی - دفاعی - امنیتی)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/11/rss",
    "Tasnim (گزارش و تحلیل سیاسی)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/1411/rss",
    "Tasnim (نفت و انرژی)": "https://www.tasnimnews.ir/fa/rss/feed/0/7/80/rss",
    "Tasnim (سیاسی)": "https://www.tasnimnews.ir/fa/rss/feeds/1/0/0/0",
    "Tasnim (اقتصادی)": "https://www.tasnimnews.ir/fa/rss/feeds/7/0/0/0",
    "Tasnim": "https://www.tasnimnews.ir/fa/rss/feed/0/8/0/rss",

    # 5. Khabar Online — մասնագիտացված + ընդհանուր (khabaronline.ir/rss-help)
    "Khabar Online (آسیای میانه و قفقاز)": "https://www.khabaronline.ir/rss/tp/61",
    "Khabar Online (دیپلماسی)": "https://www.khabaronline.ir/rss/tp/62",
    "Khabar Online (بین‌الملل)": "https://www.khabaronline.ir/rss/tp/5",
    "Khabar Online": "https://www.khabaronline.ir/rss",

    # 6. Fars News
    "Fars News": [
        "https://farsnews.ir/rss",
        "https://www.farsnews.ir/rss",
    ],

    # 7. ILNA
    "ILNA": [
        "https://www.ilna.ir/rss",
        "https://www.ilna.ir/fa/rss",
    ],

    # 8. IRIB News — պաշտոնական RSS էջի հիմնական դոմենը irib-news.ir է (fallback՝ iribnews.ir)
    "IRIB News (بین الملل)": [
        "https://www.irib-news.ir/fa/rss/41",
        "https://www.iribnews.ir/fa/rss/41",
    ],
    "IRIB News (سیاسی)": [
        "https://www.irib-news.ir/fa/rss/5",
        "https://www.iribnews.ir/fa/rss/5",
    ],
    "IRIB News (اقتصادی)": [
        "https://www.irib-news.ir/fa/rss/6",
        "https://www.iribnews.ir/fa/rss/6",
    ],
    "IRIB News": [
        "https://www.irib-news.ir/fa/rss/allnews",
        "https://www.iribnews.ir/fa/rss/allnews",
    ],

    # 9. YJC — մասնագիտացված + ընդհանուր (yjc.ir/fa/rss)
    "YJC (اوراسیا)": "https://yjc.ir/fa/rss/9/250",
    "YJC (سیاست خارجی)": "https://yjc.ir/fa/rss/3/29",
    "YJC (بین‌الملل)": "https://yjc.ir/fa/rss/9",
    "YJC (دفاعی امنیتی)": "https://yjc.ir/fa/rss/3/28",
    "YJC (اقتصاد بین الملل)": "https://yjc.ir/fa/rss/9/101",
    "YJC (اقتصاد و انرژی)": "https://yjc.ir/fa/rss/6/43",
    "YJC": [
        "https://yjc.ir/fa/rss/allnews",
        "https://www.yjc.ir/fa/rss/allnews",
    ],

    # 10. SNN — մասնագիտացված + ընդհանուր (snn.ir/fa/rss)
    "SNN (بین‌الملل)": "https://snn.ir/fa/rss/8",
    "SNN (سیاسی)": "https://snn.ir/fa/rss/6",
    "SNN (اقتصادی)": "https://snn.ir/fa/rss/7",
    "SNN": "https://snn.ir/fa/rss/allnews",

    # 11. Nour News — ճշտված հասցեն nournews.ir/feeds/ է (fallback՝ /fa/rss)
    "Nour News": [
        "https://nournews.ir/feeds/",
        "https://www.nournews.ir/feeds/",
        "https://nournews.ir/fa/rss",
    ],

    # 12. Tabnak
    "Tabnak": [
        "https://www.tabnak.ir/fa/rss/allnews",
        "https://tabnak.ir/fa/rss/allnews",
    ],

    # 13. Asriran — մասնագիտացված + ընդհանուր (asriran.com/fa/rss)
    "Asriran (سیاست خارجی)": "https://www.asriran.com/fa/rss/1/2",
    "Asriran (بین الملل)": "https://www.asriran.com/fa/rss/1/3",
    "Asriran (سیاسی)": "https://www.asriran.com/fa/rss/1/1",
    "Asriran (اقتصادی)": "https://www.asriran.com/fa/rss/1/4",
    "Asriran": "https://www.asriran.com/fa/rss/allnews",

    # 14. Entekhab — մասնագիտացված + ընդհանուր (entekhab.ir/fa/rss)
    "Entekhab (بین الملل)": "https://www.entekhab.ir/fa/rss/3",
    "Entekhab (سیاست)": "https://www.entekhab.ir/fa/rss/2",
    "Entekhab (اقتصاد)": "https://www.entekhab.ir/fa/rss/5",
    "Entekhab": "https://www.entekhab.ir/fa/rss/allnews",

    # 15. Alef
    "Alef": [
        "https://www.alef.ir/rss/latest/all.xml",
        "https://www.alef.ir/rss/latest.xml",
    ],

    # 16. Mashregh News — մասնագիտացված + ընդհանուր (mashreghnews.ir/rss-help)
    "Mashregh News (تحولات منطقه)": "https://www.mashreghnews.ir/rss/tp/368",
    "Mashregh News (تحولات غرب آسیا)": "https://www.mashreghnews.ir/rss/tp/41",
    "Mashregh News (جهان)": "https://www.mashreghnews.ir/rss/tp/5",
    "Mashregh News (سیاست)": "https://www.mashreghnews.ir/rss/tp/2",
    "Mashregh News (دفاع و امنیت)": "https://www.mashreghnews.ir/rss/tp/11",
    "Mashregh News (دیدگاه)": "https://www.mashreghnews.ir/rss/tp/360",
    "Mashregh News": "https://www.mashreghnews.ir/rss",

    # 17. Etemad Online
    "Etemad Online": [
        "https://www.etemadonline.com/fa/feeds/",
        "https://www.etemadonline.com/feeds/",
    ],

    # 18. Jamaran
    "Jamaran": [
        "https://www.jamaran.news/fa/feeds/",
        "https://www.jamaran.news/feeds/",
    ],

    # 19. Hamshahri Online — մասնագիտացված + ընդհանուր (hamshahrionline.ir/rss-help)
    "Hamshahri Online (روسیه و قفقاز)": "https://www.hamshahrionline.ir/rss/tp/59",
    "Hamshahri Online (سیاست خارجی)": "https://www.hamshahrionline.ir/rss/tp/241",
    "Hamshahri Online (غرب آسیا)": "https://www.hamshahrionline.ir/rss/tp/52",
    "Hamshahri Online (جهان)": "https://www.hamshahrionline.ir/rss/tp/11",
    "Hamshahri Online (دیدگاه)": "https://www.hamshahrionline.ir/rss/tp/539",
    "Hamshahri Online (دفاع-امنیت)": "https://www.hamshahrionline.ir/rss/tp/497",
    "Hamshahri Online (انرژی)": "https://www.hamshahrionline.ir/rss/tp/709",
    "Hamshahri Online": "https://www.hamshahrionline.ir/rss",

    # 20. Donya-e-Eqtesad — /feeds/ և /fa/feeds/
    "Donya-e-Eqtesad": [
        "https://donya-e-eqtesad.com/feeds/",
        "https://donya-e-eqtesad.com/fa/feeds/",
    ],

    # 21. Eghtesadnews — /feeds/ և /fa/feeds/
    "Eghtesadnews": [
        "https://www.eghtesadnews.com/feeds/",
        "https://www.eghtesadnews.com/fa/feeds/",
    ],

    # 22. Eghtesad Online — ճշտված հոսքերը /fa/updates/ հասցեով են (eghtesadonline.com/fa/rss)
    "Eghtesad Online (اقتصاد جهان)": "https://www.eghtesadonline.com/fa/updates/14",
    "Eghtesad Online (سیاسی)": "https://www.eghtesadonline.com/fa/updates/11",
    "Eghtesad Online (اخبار سیاسی)": "https://www.eghtesadonline.com/fa/updates/30",
    "Eghtesad Online (نفت و انرژی)": "https://www.eghtesadonline.com/fa/updates/27",
    "Eghtesad Online (اخبار اقتصادی)": "https://www.eghtesadonline.com/fa/updates/29",
    "Eghtesad Online": [
        "https://www.eghtesadonline.com/fa/updates/allnews",
        "https://www.eghtesadonline.com/fa/feeds/",
    ],

    # 23. IRAS
    "IRAS": [
        "https://www.iras.ir/feed/",
        "https://iras.ir/feed/",
    ],

    # 24. Qafqaz
    "Qafqaz": [
        "https://qafqaz.ir/fa/feed/",
        "https://qafqaz.ir/feed/",
    ],

    # 25. Azariha
    "Azariha": [
        "https://azariha.org/feed/",
        "https://www.azariha.org/feed/",
    ],

    # 26. Iranian Diplomacy (RSS հաճախ 404 է՝ ունի նաև ուղիղ HTML պահեստային սկաներ ներքևում)
    "Iranian Diplomacy": [
        "http://www.irdiplomacy.ir/fa/rss/allnews",
        "https://www.irdiplomacy.ir/fa/rss/allnews",
        "http://www.irdiplomacy.ir/rss",
    ],
}

# Պահեստային HTML էջեր այն կայքերի համար, որոնց RSS-ը երբեմն չի աշխատում կամ կորցնում է գլխավոր էջի լուրերը
# always=True -> սկանավորում է ամեն անգամ, always=False -> միայն եթե այդ լրատվականի RSS-ները ձախողվել են
HTML_FALLBACK_PAGES = [
    {
        "source": "Iranian Diplomacy (HTML)",
        "outlet": "Iranian Diplomacy",
        "urls": ["http://www.irdiplomacy.ir/", "https://www.irdiplomacy.ir/"],
        "always": True,
    },
    {
        "source": "Donya-e-Eqtesad (HTML)",
        "outlet": "Donya-e-Eqtesad",
        "urls": ["https://donya-e-eqtesad.com/"],
        "always": True,
    },
    {
        "source": "Tasnim (ترکیه و اوراسیا HTML)",
        "outlet": "Tasnim",
        "urls": ["https://www.tasnimnews.ir/fa/service/1414/%D8%AA%D8%B1%DA%A9%DB%8C%D9%87-%D9%88-%D8%A7%D9%88%D8%B1%D8%A7%D8%B3%DB%8C%D8%A7"],
        "always": True,
    },
    {
        "source": "Tabnak (بین الملل HTML)",
        "outlet": "Tabnak",
        "urls": ["https://tabnak.ir/fa/world", "https://www.tabnak.ir/fa/world"],
        "always": False,
    },
    {
        "source": "ILNA (سیاسی HTML)",
        "outlet": "ILNA",
        "urls": ["https://www.ilna.ir/%D8%A8%D8%AE%D8%B4-%D8%B3%DB%8C%D8%A7%D8%B3%DB%8C-3", "https://www.ilna.ir/"],
        "always": False,
    },
    {
        "source": "Nour News (HTML)",
        "outlet": "Nour News",
        "urls": ["https://nournews.ir/"],
        "always": False,
    },
    {
        "source": "Fars News (HTML)",
        "outlet": "Fars News",
        "urls": ["https://farsnews.ir/?lang=fa"],
        "always": False,
    },
    {
        "source": "IRIB News (HTML)",
        "outlet": "IRIB News",
        "urls": ["https://www.irib-news.ir/", "https://www.iribnews.ir/"],
        "always": False,
    },
    {
        "source": "YJC (HTML)",
        "outlet": "YJC",
        "urls": ["https://yjc.ir/", "https://www.yjc.ir/"],
        "always": False,
    },
    {
        "source": "SNN (HTML)",
        "outlet": "SNN",
        "urls": ["https://snn.ir/"],
        "always": False,
    },
    {
        "source": "Asriran (HTML)",
        "outlet": "Asriran",
        "urls": ["https://www.asriran.com/"],
        "always": False,
    },
    {
        "source": "Entekhab (HTML)",
        "outlet": "Entekhab",
        "urls": ["https://www.entekhab.ir/"],
        "always": False,
    },
    {
        "source": "Alef (HTML)",
        "outlet": "Alef",
        "urls": ["https://www.alef.ir/"],
        "always": False,
    },
    {
        "source": "Eghtesad Online (HTML)",
        "outlet": "Eghtesad Online",
        "urls": ["https://www.eghtesadonline.com/"],
        "always": False,
    },
    {
        "source": "IRAS (HTML)",
        "outlet": "IRAS",
        "urls": ["https://www.iras.ir/"],
        "always": False,
    },
    {
        "source": "Qafqaz (HTML)",
        "outlet": "Qafqaz",
        "urls": ["https://qafqaz.ir/fa/"],
        "always": False,
    },
    {
        "source": "Azariha (HTML)",
        "outlet": "Azariha",
        "urls": ["https://azariha.org/"],
        "always": False,
    },
]

# Հանրային իրանական տելեգրամյան ալիքների username-ները (առանց @-ի)
TELEGRAM_CHANNELS = [
    # Նախորդ ցուցակ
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
    # Լրացուցիչ հաստատված պաշտոնական ալիքներ (նաև որպես պահուստ՝ երբ կայքի RSS-ն արգելափակվում է)
    "Farsna",
    "FarsNewsInt",
    "Nournews_ir",
