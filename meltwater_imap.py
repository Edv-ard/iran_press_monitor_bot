import base64
import email
import imaplib
import json
import os
import re
from email.header import decode_header
from urllib.parse import parse_qs, unquote, urlparse

from bs4 import BeautifulSoup

IMAP_HOST = "imap.gmail.com"
IMAP_PORT = 993

PLATFORM_LABELS = {
    "news": "MW News",
    "twitter": "MW X",
    "x": "MW X",
    "facebook": "MW Facebook",
    "youtube": "MW YouTube",
}


def _decode_mime_header(value: str) -> str:
    if not value:
        return ""
    parts = []
    for chunk, charset in decode_header(value):
        if isinstance(chunk, bytes):
            parts.append(chunk.decode(charset or "utf-8", errors="ignore"))
        else:
            parts.append(chunk)
    return "".join(parts).strip()


def _extract_html_body(msg: email.message.Message) -> str:
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            disp = str(part.get("Content-Disposition", ""))
            if ctype == "text/html" and "attachment" not in disp.lower():
                payload = part.get_payload(decode=True)
                if payload:
                    charset = part.get_content_charset() or "utf-8"
                    return payload.decode(charset, errors="ignore")
        return ""
    payload = msg.get_payload(decode=True)
    if not payload:
        return ""
    charset = msg.get_content_charset() or "utf-8"
    return payload.decode(charset, errors="ignore")


def _parse_segment_pixel(html_text: str) -> dict:
    match = re.search(
        r"api\.segment\.io/v1/pixel/track\?data=([A-Za-z0-9+/=_-]+)", html_text
    )
    if not match:
        return {}
    raw = match.group(1)
    raw += "=" * (-len(raw) % 4)
    try:
        data = json.loads(base64.b64decode(raw).decode("utf-8", errors="ignore"))
        return data.get("properties", {}) if isinstance(data, dict) else {}
    except Exception:
        return {}


def _extract_fallback_url(soup: BeautifulSoup) -> str:
    candidates = []
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if "t.notifications.meltwater.com" not in href:
            continue
        u_vals = parse_qs(urlparse(href).query).get("u", [])
        if not u_vals:
            continue
        url = unquote(unquote(u_vals[0])).strip()
        if not url.startswith("http"):
            continue
        if any(skip in url for skip in ("app.meltwater.com", "translate.google.com")):
            continue
        candidates.append(url)
    if not candidates:
        return ""
    # Ամենաերկար URL-ը սովորաբար հենց հոդվածի կամ գրառման ուղիղ հղումն է (ոչ թե կայքի գլխավոր էջը)
    return max(candidates, key=len)


def parse_meltwater_email(raw_bytes: bytes) -> dict | None:
    msg = email.message_from_bytes(raw_bytes)
    subject = _decode_mime_header(msg.get("Subject", ""))
    html_text = _extract_html_body(msg)
    if not html_text:
        return None

    props = _parse_segment_pixel(html_text)
    soup = BeautifulSoup(html_text, "html.parser")

    url = (props.get("documentUrl") or "").strip() or _extract_fallback_url(soup)
    if not url:
        return None

    # Աղբյուրի կամ հեղինակի անունը
    author = ""
    for span in soup.find_all("span"):
        style = span.get("style", "")
        if "width:468px" in style or ("font-size:12px" in style and span.find("b")):
            author = " ".join(span.get_text(" ", strip=True).split())
            if author:
                break

    # Ապահովության զտիչ՝ պատահական մեկնաբանությունների դեպքում
    author_low = author.lower()
    if author_low in ("comment", "visitor post") or author_low.startswith("comment "):
        return None

    # Հոդվածի վերնագիրը (լրատվական նամակներում)
    title = ""
    for td in soup.find_all("td"):
        style = td.get("style", "")
        if "padding-bottom:6px" in style and "font-size:18px" in style:
            a_tag = td.find("a")
            title = " ".join((a_tag or td).get_text(" ", strip=True).split())
            if title:
                break

    # Հատվածը կամ սոցցանցի ամբողջ գրառումը
    snippet = ""
    nofollow_a = soup.find("a", attrs={"rel": "nofollow"})
    if nofollow_a:
        snippet = " ".join(nofollow_a.get_text(" ", strip=True).split())
    else:
        for td in soup.find_all("td"):
            style = td.get("style", "")
            if "font-size:18px" in style and "#757575" in style:
                snippet = " ".join(td.get_text(" ", strip=True).split())
                if snippet:
                    break

    if not title and snippet:
        title = snippet[:140] + ("..." if len(snippet) > 140 else "")
    if not title and subject:
        title = subject.split(":", 1)[-1].strip()

    alert_source = (props.get("alertSource") or "").lower()
    origin_type = (props.get("socialOriginType") or alert_source or "news").lower()
    platform_tag = PLATFORM_LABELS.get(origin_type, f"MW {origin_type.title()}")

    domain = urlparse(url).netloc.replace("www.", "")
    display_author = author or domain
    source_name = f"{display_author} [{platform_tag}]"

    # Որոնման անունը (օր․ MW-Iran-X, MW-Georgia-News)
    search_name = ""
    m_search = re.search(r"(MW-[A-Za-z0-9_-]+)", subject)
    if m_search:
        search_name = m_search.group(1)

    return {
        "source": source_name,
        "outlet": display_author,
        "title": title,
        "summary": snippet,
        "url": url,
        "alert_source": alert_source or ("news" if origin_type == "news" else "social"),
        "origin_type": origin_type,
        "search_name": search_name,
        "doc_id": props.get("documentId", ""),
    }


def fetch_meltwater_items(
    label: str,
    seen_urls: set | None = None,
    max_emails: int = 30,
    mark_seen: bool = True,
) -> list[dict]:
    gmail_user = os.environ.get("MW_GMAIL_USER", "").strip()
    gmail_pass = os.environ.get("MW_GMAIL_APP_PASSWORD", "").strip()

    if not gmail_user or not gmail_pass:
        print(f"MW IMAP ({label}): skipped (MW_GMAIL_USER / MW_GMAIL_APP_PASSWORD not set)")
        return []

    seen_urls = seen_urls if seen_urls is not None else set()
    items: list[dict] = []
    mail = None

    try:
        mail = imaplib.IMAP4_SSL(IMAP_HOST, IMAP_PORT)
        mail.login(gmail_user, gmail_pass)

        status, _ = mail.select(f'"{label}"')
        if status != "OK":
            print(f"MW IMAP ({label}): label not found")
            return []

        status, data = mail.search(None, "UNSEEN")
        if status != "OK" or not data or not data[0]:
            print(f"MW IMAP ({label}): unseen=0, parsed=0")
            return []

        msg_ids = data[0].split()
        # Եթե շատ նամակ է կուտակվել, վերցնում է վերջին max_emails-ը
        if len(msg_ids) > max_emails:
            msg_ids = msg_ids[-max_emails:]

        batch_urls = set()
        for num in msg_ids:
            try:
                # BODY.PEEK[]-ը նամակը չի նշում որպես կարդացված, քանի դեռ մշակումը չի հաջողվել
                res, msg_data = mail.fetch(num, "(BODY.PEEK[])")
                if res != "OK" or not msg_data or not isinstance(msg_data[0], tuple):
                    continue

                raw_email = msg_data[0][1]
                parsed = parse_meltwater_email(raw_email)

                if mark_seen:
                    mail.store(num, "+FLAGS", "\\Seen")

                if not parsed:
                    continue

                norm_url = parsed["url"].rstrip("/")
                if norm_url in seen_urls or parsed["url"] in seen_urls or norm_url in batch_urls:
                    continue

                batch_urls.add(norm_url)
                items.append(parsed)
            except Exception as e:
                print(f"MW IMAP ({label}) message parse error: {e}")

        print(f"MW IMAP ({label}): unseen={len(msg_ids)}, parsed={len(items)}")
        return items

    except Exception as e:
        print(f"MW IMAP ({label}) connection error: {e}")
        return []
    finally:
        if mail is not None:
            try:
                mail.logout()
            except Exception:
                pass
