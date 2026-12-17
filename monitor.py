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

# Բանալի բառեր (Substring համընկնումը ծածկում է նաև ارمنستان* տարբերակները)
KEYWORDS = [
    "ارمنستان",
    "پاشینیان",
    "زنگزور",
    "دالان ترامپ",
    "کریدور ترامپ",
    "ارمنی",
    "ایروان",
    "ارامنه",
    "جمهوری آذربایجان",
]

# 2-րդ փուլի ուղղորդող բառեր (եթե վերնագրում/լիդում հիմնական բառերը չկան, բայց կան սրանք՝
# ծրագիրը բացում է հոդվածի ամբողջական տեքստը և ներսում փնտրում KEYWORDS ցանկի բառերը)
SECONDARY_KEYWORDS = [
    "قفقاز",
    "باکو",
    "نخجوان",
    "کریدور",
    "دالان",
    "ترانزیت",
    "گذرگاه",
    "ارس",
]

# Իրանական լրատվական, վերլուծական և տնտեսական աղբյուրների RSS հոսքերը
RSS_FEEDS = {
    # Պաշտոնական և առաջատար գործակալություններ
    "IRNA": "https://www.irna.ir/rss",
    "ISNA": "https://www.isna.ir/rss",
    "Tasnim": "https://www.tasnimnews.ir/fa/rss/feed/0/8/0/rss",
    "Fars News": "https://farsnews.ir/rss",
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
    "Khabar_Fouri"
    "iras_institute",
    "irdiplomacy_ir",
    "iribnews",
    "sepah_pasdaran",
    "sepahcybery",
    "mehrnews",
    "isna94",
    "den_ir",
]


def normalize_persian(text):
    if not text:
        return ""
    replacements = {
        "ي": "ی",
        "ى": "ی",
        "ك": "ک",
        "أ": "ا",
        "إ": "ا",
        "\u200c": " ",
    }
    for old, new in replacements.items():
        text = text.replace(old, new)
    return " ".join(text.split()).lower()


NORMALIZED_KEYWORDS = [normalize_persian(k) for k in KEYWORDS]


def matches_keywords(text):
    norm = normalize_persian(text)
    return any(kw in norm for kw in NORMALIZED_KEYWORDS)


def clean_html(raw_html):
    if not raw_html:
        return ""
    return BeautifulSoup(raw_html, "html.parser").get_text(" ", strip=True)


def load_seen_urls():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                return set(json.load(f))
        except Exception:
            return set()
    return set()


def save_seen_urls(seen_set):
    trimmed = list(seen_set)[-5000:]
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(trimmed, f, ensure_ascii=False, indent=2)


def fetch_article_text(url, fallback_text=""):
    headers = {"User-Agent": "Mozilla/5.0"}
    try:
        resp = requests.get(url, headers=headers, timeout=12)
        if resp.status_code != 200:
            return fallback_text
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
            return full_text[:7000]
        return fallback_text
    except Exception as e:
        print(f"Error fetching full article {url}: {e}")
        return fallback_text


def fetch_rss_matches(hours=2.0, seen_urls=None):
    if seen_urls is None:
        seen_urls = set()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(hours=hours)
    matched = []
    skipped_urls = set()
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

                if published and published < cutoff:
                    continue

                title = clean_html(entry.get("title", ""))
                summary = clean_html(entry.get("summary", "") or entry.get("description", ""))
                content_val = ""
                if entry.get("content") and isinstance(entry.get("content"), list):
                    content_val = clean_html(entry["content"][0].get("value", ""))

                combined = f"{title}\n{summary}\n{content_val}".strip()

                if matches_keywords(combined):
                    matched.append({
                        "type": "rss",
                        "source": source,
                        "title": title,
                        "fallback_text": combined[:2000],
                        "url": link,
                    })
                else:
                    skipped_urls.add(link)
        except Exception as e:
            print(f"Error fetching RSS {source}: {e}")

    return matched, skipped_urls


def fetch_telegram_matches(hours=2.0, seen_urls=None):
    if seen_urls is None:
        seen_urls = set()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(hours=hours)
    matched = []
    skipped_urls = set()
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

                if msg_dt and msg_dt < cutoff:
                    continue

                text_el = msg.select_one(".tgme_widget_message_text")
                text = text_el.get_text(" ", strip=True) if text_el else ""
                if not text:
                    continue

                if matches_keywords(text):
                    matched.append({
                        "type": "tg",
                        "source": f"Telegram @{channel}",
                        "title": "",
                        "fallback_text": text[:5000],
                        "url": link,
                    })
                else:
                    skipped_urls.add(link)
        except Exception as e:
            print(f"Error fetching TG @{channel}: {e}")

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


def get_candidate_models(client):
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
    return candidate_models


def send_telegram(text):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    ok = True
    while text:
        if len(text) <= 4000:
            chunk, text = text, ""
        else:
            split_at = text.rfind("\n", 0, 4000)
            if split_at == -1:
                split_at = 4000
            chunk, text = text[:split_at], text[split_at:].lstrip("\n")

        resp = requests.post(url, json={
            "chat_id": CHAT_ID,
            "text": chunk,
            "disable_web_page_preview": True
        })
        if resp.status_code != 200:
            print(f"Telegram send error: {resp.status_code} {resp.text}")
            ok = False
    return ok


if __name__ == "__main__":
    seen_urls = load_seen_urls()

    rss_matches, rss_skipped = fetch_rss_matches(hours=2.0, seen_urls=seen_urls)
    tg_matches, tg_skipped = fetch_telegram_matches(hours=2.0, seen_urls=seen_urls)

    # Անհամապատասխան լուրերը միանգամից նշում ենք որպես ստուգված
    seen_urls.update(rss_skipped)
    seen_urls.update(tg_skipped)

    all_matches = rss_matches + tg_matches
    if not all_matches:
        save_seen_urls(seen_urls)
        print("Բանալի բառերով նոր հրապարակումներ չկան։")
        raise SystemExit(0)

    print(f"Գտնվել է բանալի բառերին համապատասխան {len(all_matches)} նոր նյութ։")
    client = genai.Client(api_key=GEMINI_API_KEY)
    candidate_models = get_candidate_models(client)

    for item in all_matches[:10]:
        if item["type"] == "rss":
            full_text = fetch_article_text(item["url"], fallback_text=item["fallback_text"])
        else:
            full_text = item["fallback_text"]

        formatted = format_news_with_gemini(
            client,
            candidate_models,
            item["source"],
            item["title"],
            full_text,
        )

        if formatted:
            final_msg = f"{formatted}\n{item['url']}"
            if send_telegram(final_msg):
                seen_urls.add(item["url"])
                save_seen_urls(seen_urls)
            time.sleep(1)

    save_seen_urls(seen_urls)
