import os
import json
import time
import requests
import feedparser
from bs4 import BeautifulSoup
from datetime import datetime, timedelta, timezone
from google import genai

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["CHAT_ID"]
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"]

SEEN_FILE = "seen_urls.json"

# Բացառապես իրանական ներքին լրատվական, վերլուծական և տնտեսական աղբյուրների RSS հոսքեր
RSS_FEEDS = {
    # Պաշտոնական և առաջատար գործակալություններ
    "IRNA": "https://www.irna.ir/rss",
    "ISNA": "https://www.isna.ir/rss",
    "Tasnim": "https://www.tasnimnews.com/fa/rss/feed/0/8/0/%D8%A2%D8%AE%D8%B1%DB%8C%D9%86-%D8%A7%D8%AE%D8%A8%D8%A7%D8%B1-%D8%B1%D9%88%D8%B2",
    "Fars News": "https://www.farsnews.ir/rss",
    "Mehr": "https://www.mehrnews.com/rss",
    "ILNA": "https://www.ilna.ir/rss",
    "IRIB News": "https://www.iribnews.ir/fa/rss/allnews",
    "YJC": "https://www.yjc.ir/fa/rss/allnews",
    "SNN": "https://snn.ir/fa/rss/allnews",
    "Nour News": "https://nournews.ir/fa/rss",

    # Տեղեկատվական-վերլուծական հարթակներ և պարբերականներ
    "Tabnak": "https://www.tabnak.ir/fa/rss/allnews",
    "Khabar Online": "https://www.khabaronline.ir/rss",
    "Asriran": "https://www.asriran.com/fa/rss/allnews",
    "Entekhab": "https://www.entekhab.ir/fa/rss/allnews",
    "Alef": "https://www.alef.ir/rss/latest.xml",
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
    "Azariha": "https://azariha.org/feed/",
    "Qafqaz": "https://qafqaz.ir/feed/"
}

# Ավելացրու քո հանրային իրանական տելեգրամյան ալիքների username-ները (առանց @-ի)
TELEGRAM_CHANNELS = [
    # "tasnimnews",
    # "irna_ir",
]

def load_seen_urls():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                return set(json.load(f))
        except Exception:
            return set()
    return set()

def save_seen_urls(seen_set):
    trimmed = list(seen_set)[-4000:]
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(trimmed, f, ensure_ascii=False, indent=2)

def fetch_rss_news(hours=2.0, seen_urls=None):
    if seen_urls is None:
        seen_urls = set()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(hours=hours)
    collected = []
    headers = {"User-Agent": "Mozilla/5.0"}

    for source, url in RSS_FEEDS.items():
        try:
            resp = requests.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                continue
            feed = feedparser.parse(resp.content)
            for entry in feed.entries[:25]:
                link = entry.get("link", "").strip()
                if not link or link in seen_urls:
                    continue

                published = None
                if hasattr(entry, "published_parsed") and entry.published_parsed:
                    published = datetime.fromtimestamp(time.mktime(entry.published_parsed), tz=timezone.utc)

                if not published or published >= cutoff:
                    title = entry.get("title", "").strip()
                    summary = entry.get("summary", "").strip()[:300]
                    yerevan_time = (published + timedelta(hours=4)).strftime("%H:%M") if published else "Վերջին 1-2ժ"
                    collected.append(f"[{source} | {yerevan_time} AMT] {title} — {summary} | URL: {link}")
        except Exception as e:
            print(f"Error fetching RSS {source}: {e}")

    return collected

def fetch_telegram_channels(hours=2.0, seen_urls=None):
    if seen_urls is None:
        seen_urls = set()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(hours=hours)
    collected = []
    headers = {"User-Agent": "Mozilla/5.0"}

    for channel in TELEGRAM_CHANNELS:
        channel = channel.strip().lstrip("@")
        if not channel:
            continue
        url = f"https://t.me/s/{channel}"
        try:
            resp = requests.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                continue
            soup = BeautifulSoup(resp.text, "html.parser")
            messages = soup.select(".tgme_widget_message_wrap")[-20:]

            for msg in messages:
                link_el = msg.select_one("a.tgme_widget_message_date")
                link = link_el["href"].strip() if link_el and link_el.has_attr("href") else f"https://t.me/{channel}"
                if link in seen_urls:
                    continue

                time_el = msg.select_one("time.time")
                msg_dt = None
                if time_el and time_el.has_attr("datetime"):
                    iso_str = time_el["datetime"].replace("Z", "+00:00")
                    msg_dt = datetime.fromisoformat(iso_str)

                if not msg_dt or msg_dt >= cutoff:
                    text_el = msg.select_one(".tgme_widget_message_text")
                    text = text_el.get_text(" ", strip=True)[:350] if text_el else ""
                    yerevan_time = (msg_dt + timedelta(hours=4)).strftime("%H:%M") if msg_dt else "Վերջին 1-2ժ"
                    if text:
                        collected.append(f"[TG - @{channel} | {yerevan_time} AMT] {text} | URL: {link}")
        except Exception as e:
            print(f"Error fetching TG @{channel}: {e}")

    return collected

def analyze_with_gemini(news_text):
    if not news_text.strip():
        return None

    client = genai.Client(api_key=GEMINI_API_KEY)
    now_amt = datetime.now(timezone.utc) + timedelta(hours=4)
    start_amt = (now_amt - timedelta(hours=1)).strftime("%H:%M")
    end_amt = now_amt.strftime("%H:%M")
    date_str = now_amt.strftime("%Y-%m-%d")

    prompt = f"""
[ԴԵՐ ԵՎ ԽՆԴԻՐ]
Դուք ավագ տեղեկատվական վերլուծաբան և իրանագետ եք, որն իրականացնում է բացառապես իրանական պարսկալեզու մամուլի, վերլուծական հարթակների և պաշտոնական աղբյուրների ժամային օպերատիվ մոնիթորինգ։ Ստորև ներկայացված են իրանական ներքին հարթակներից հավաքագրված վերջին 1–2 ժամվա թարմ հրապարակումները ({date_str}, {start_amt}–{end_amt} Երևանի ժամանակով)։

Ձեր խնդիրն է այս հոսքից զտել և ամփոփել ԲԱՑԱՌԱՊԵՍ երկու առանցքային ուղղության կարևոր նյութեր՝

ՄԱԿԱՐԴԱԿ 1․ ԱՌԱՋՆԱՅԻՆ ՈՒՂՂՈՒԹՅՈՒՆ (ՀՀ ՇԱՀԵՐԻՆ ԱՌՆՉՎՈՂ ՀՐԱՊԱՐԱԿՈՒՄՆԵՐ)
1. Դիվանագիտություն և ներքաղաքական զարգացումներ․ Բարձրաստիճան հանդիպումներ, հեռախոսազրույցներ, ԱԳՆ հայտարարություններ, պաշտոնյաների գրառումներ, ինչպես նաև իրանական մամուլի անդրադարձները ՀՀ ներքաղաքական գործընթացներին, խորհրդարանական զարգացումներին և ընտրություններին («انتخاب*», «مجلس»)։
2. Անվտանգություն, աշխարհաքաղաքականություն և տեղեկատվական ազդակներ․ Հայտարարություններ ՀՀ տարածքային ամբողջականության, Սյունիքի, Հայաստանում ԱՄՆ-ի ներգրավվածության («آمریکا*»), ռազմական սպառնալիքների («جنگ*»), հակահայկական կամ հակաիրանական մեղադրական նարատիվների («علیه», «خیانت») և Իրան–Ադրբեջան հարաբերությունների մասին՝ ՀՀ շահերի համատեքստում։
3. Տրանսպորտային ուղիներ և ենթակառուցվածքներ․ «Հյուսիս–Հարավ» միջանցք, Պարսից ծոց–Սև ծով երթուղի, Ագարակ–Քաջարան ճանապարհաշինություն, Նորդուզի անցակետ, ինչպես նաև իրանական արձագանքները «Թրամփի միջանցք/երթուղի» («دالان ترامپ» / «کریدور ترامپ» / «تریپ») կամ «Զանգեզուրի միջանցք» ձևակերպումներին։
4. Տնտեսություն և էներգետիկա․ «Գազ՝ էլեկտրաէներգիայի դիմաց» ծրագիր, էլեկտրահաղորդման 3-րդ գիծ, երկկողմ առևտրաշրջանառություն, ԵԱՏՄ–Իրան համագործակցություն։
5. Խորհրդարանական, փորձագիտական և սոցմեդիա խոսույթ․ Իրանի Մեջլիսի պատգամավորների, ազդեցիկ իրանցի վերլուծաբանների և կիսապաշտոնական ալիքների ուշագրավ մեկնաբանություններն ու տեղեկատվական արտահոսքերը ՀՀ-ի վերաբերյալ։

ՄԱԿԱՐԴԱԿ 2․ ՇԱՏ ԲԱՐՁՐ ԿԱՐԵՎՈՐՈՒԹՅԱՆ ԸՆԴՀԱՆՈՒՐ ՆՅՈՒԹԵՐ (ԽԻՍՏ ԸՆՏՐՈՂԱԿԱՆՈՒԹՅԱՄԲ)
Այս բաժնում ներառել ԲԱՑԱՌԱՊԵՍ բեկումնային, ռազմավարական և համազգային/տարածաշրջանային մասշտաբի հրապարակումները (առանց առօրյա մանր լուրերի)․
1. Բարձրագույն ղեկավարության որոշումներ․ Իրանի Գերագույն առաջնորդի, Նախագահի, Ազգային անվտանգության բարձրագույն խորհրդի կամ Մեջլիսի հրատապ հայտարարություններն ու ռազմավարական հրամանագրերը։
2. Ռազմական և տարածաշրջանային անվտանգություն․ ԻՀՊԿ-ի (سپاه) կամ բանակի խոշոր հայտարարություններ, ռազմական գործողություններ, զորավարժություններ, սպառազինության փորձարկումներ, Իրան–ԱՄՆ, Իրան–Իսրայել կամ Պարսից ծոցի ուղղությամբ սրացումներ ու բանակցություններ։
3. Միջուկային ծրագիր և պատժամիջոցներ․ ՄԱԳԱՏԷ-ի, միջուկային գործարքի կամ նոր պատժամիջոցների վերաբերյալ առանցքային զարգացումներ։
4. Ներքաղաքական և տնտեսական սուր զարգացումներ․ Բարձրաստիճան պաշտոնանկություններ/նշանակումներ, ներքին անվտանգային միջադեպեր, բողոքի խոշոր ալիքներ, իրանական ռիալի կտրուկ տատանումներ կամ էներգետիկ/ենթակառուցվածքային լուրջ ճգնաժամեր։

[ՃՇԳՐՏՈՒԹՅԱՆ ԵՎ ՀՂՈՒՄՆԵՐԻ ԿԱՆՈՆՆԵՐ]
- Եթե երկու բաժիններում էլ էական նոր հրապարակումներ չկան, պատասխանեք ԲԱՑԱՌԱՊԵՍ մեկ բառով՝ NO_NEWS (որպեսզի դատարկ հաղորդագրություն չուղարկվի)։ Եթե միայն մեկ բաժնում կա նորություն, մյուս բաժնում գրեք՝ «Տվյալ ժամանակահատվածում էական նոր հրապարակումներ չեն արձանագրվել»։
- Առանց սկզբնաղբյուրի ոչ մի տեղեկություն չհրապարակել․ յուրաքանչյուր նյութի տակ պարտադիր տեղադրել տրված ցանկից վերցված ուղիղ, գործող հղումը (URL)։ Երբեք չկառուցել և չհորինել հղումներ։
- Հստակ տարանջատել պաշտոնական դիրքորոշումը (ԱԳՆ, կառավարություն) լրատվամիջոցի խմբագրական կարծիքից կամ փորձագիտական վերլուծությունից։

[ՕՊԵՐԱՏԻՎ ՏԵՂԵԿԱԳՐԻ ՁԵՎԱՉԱՓ]
Պատասխանը ներկայացրեք հայերենով՝ պարզ, սեղմ և հստակ վերլուծական ոճով (առանց ավելորդ markdown բարդ նշանների, որպեսզի Telegram-ում մաքուր ընթերցվի)՝ հետևյալ կառուցվածքով.

Օպերատիվ մոնիթորինգ | {date_str}, {start_amt}–{end_amt} Երևանի ժամանակով

1. Առաջնային ուղղություն․ ՀՀ շահերին առնչվող հրապարակումներ
- [Կարևորության մակարդակ՝ Ծայրահեղ բարձր / Բարձր / Միջին] Վերնագիրը հայերեն
  - Աղբյուր, հարթակ և ժամ՝ [Լրատվամիջոցի / հաշվի անվանումը, հրապարակման ժամը Երևանի ժամանակով]
  - Էությունը և նշանակությունը ՀՀ-ի համար՝ [2–4 նախադասությամբ հստակ ամփոփում՝ ինչ է տեղի ունեցել և ինչ ազդեցություն կամ ազդակ է պարունակում Հայաստանի շահերի տեսանկյունից]
  - Սկզբնաղբյուր՝ [Ուղիղ URL հղում]

2. Շատ բարձր կարևորության ընդհանուր նյութեր (Իրան և տարածաշրջան)
- [Կարևորության մակարդակ՝ Ծայրահեղ բարձր / Շատ բարձր] Վերնագիրը հայերեն
  - Աղբյուր, հարթակ և ժամ՝ [Լրատվամիջոցի / հաշվի անվանումը, հրապարակման ժամը Երևանի ժամանակով]
  - Էությունը և ռազմավարական նշանակությունը՝ [2–3 նախադասությամբ հստակ ամփոփում՝ ինչ բեկումնային իրադարձություն է տեղի ունեցել և ինչպես կարող է ազդել տարածաշրջանային ընդհանուր իրադրության վրա]
  - Սկզբնաղբյուր՝ [Ուղիղ URL հղում]

Ամփոփ դիտարկում (ըստ անհրաժեշտության)՝
- [1–2 կետով հակիրճ ընդհանրացում, եթե տվյալ ժամանակահատվածում մամուլում նկատվում է հստակ քարոզչական, փորձագիտական կամ դիվանագիտական շեշտադրում]

ՀԱՎԱՔԱԳՐՎԱԾ ԼՈՒՐԵՐԻ ՑԱՆԿ․
{news_text}
"""
    candidate_models = [
        "gemini-4-hydrogen",
        "gemini-3.5-flash-lite",
        "gemini-3.6-flash",
        "gemini-3.8-flash",
        "gemini-4-neon",
    ]
    try:
        for m in client.models.list():
            name = getattr(m, "name", "").replace("models/", "")
            if "gemini" in name and name not in candidate_models:
                candidate_models.append(name)
    except Exception:
        pass

    last_err = None
    for model_name in candidate_models:
        for attempt in range(3):
            try:
                response = client.models.generate_content(
                    model=model_name,
                    contents=prompt,
                )
                print(f"Success with model: {model_name}")
                return response.text.strip()
            except Exception as e:
                print(f"Model {model_name} (attempt {attempt + 1}/3) failed: {e}")
                last_err = e
                time.sleep(3 + attempt * 2)

    print(f"Զգուշացում․ Gemini API-ն ժամանակավոր հասանելի չէ։ Վերջին սխալը՝ {last_err}")
    return None

def send_telegram(text):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    for i in range(0, len(text), 4000):
        chunk = text[i:i+4000]
        requests.post(url, json={
            "chat_id": CHAT_ID,
            "text": chunk,
            "disable_web_page_preview": True
        })

if __name__ == "__main__":
    seen_urls = load_seen_urls()
    rss_items = fetch_rss_news(hours=2.0, seen_urls=seen_urls)
    tg_items = fetch_telegram_channels(hours=2.0, seen_urls=seen_urls)
    all_items = rss_items + tg_items

    if not all_items:
        print("Նոր չտեսնված լուրեր չկան։")
        raise SystemExit(0)

    # Նշում ենք ստուգված բոլոր հղումները որպես տեսնված, որ նույն ոչ կարևոր լուրերը ամեն ժամ չվերլուծվեն
    for line in all_items:
        if " | URL: " in line:
            u = line.split(" | URL: ", 1)[1].strip()
            if u:
                seen_urls.add(u)
    save_seen_urls(seen_urls)

    raw_news = "\n".join(all_items)
    report = analyze_with_gemini(raw_news)

    if report and report != "NO_NEWS":
        send_telegram(report)
