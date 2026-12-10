#!/usr/bin/env python3
"""
RPDC Terminal - Motor de ingesta v0.7
Fuentes Externas + Fuentes Estatales RPDC -> IA (Gemini / Groq)
-> Tabla `events` (SUCESOS únicos sin duplicados, con event_code y sentiment regularizado)
-> Tabla `news_wire` (NOTICIARIOS externos en `EXTERNAL` y propaganda estatal en `DPRK_STATE`, vinculados por `event_id`)
+ Sincronización de `market_indicators` y `tracked_entities` (OpenSanctions RPDC).
"""
from __future__ import annotations

import csv
import difflib
import hashlib
import html
import io
import json
import logging
import math
import os
import re
import sys
import time
from datetime import datetime, timezone
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import feedparser
import requests

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("ingest")

# Fuentes externas / OSINT (canal EXTERNAL -> participan en SUCESOS + NOTICIARIOS)
EXTERNAL_FEEDS = [
    {"name": "Yonhap NK", "url": "https://en.yna.co.kr/RSS/nk.xml", "filter": False, "channel": "EXTERNAL"},
    {"name": "Yonhap", "url": "https://en.yna.co.kr/RSS/news.xml", "filter": True, "channel": "EXTERNAL"},
    {"name": "Daily NK", "url": "https://www.dailynk.com/english/feed/", "filter": False, "channel": "EXTERNAL"},
    {"name": "38 North", "url": "https://www.38north.org/feed/", "filter": False, "channel": "EXTERNAL"},
    {"name": "RFA Korea", "url": "https://www.rfa.org/english/news/korea/rss.xml", "filter": False, "channel": "EXTERNAL"},
    {"name": "VOA Korean", "url": "https://www.voakorea.com/api/zq$omekvi", "filter": False, "channel": "EXTERNAL"},
    {"name": "Korea Herald", "url": "https://www.koreaherald.com/common/rss_xml.php?ct=102", "filter": True, "channel": "EXTERNAL"},
    {"name": "Korea Times", "url": "https://www.koreatimes.co.kr/www/rss/nation.xml", "filter": True, "channel": "EXTERNAL"},
]

# Fuentes oficiales / propaganda RPDC (canal DPRK_STATE -> apartado aislado de análisis de discurso)
DPRK_STATE_FEEDS = [
    {"name": "KCNA Watch", "url": "https://kcnawatch.org/feed/", "filter": False, "channel": "DPRK_STATE"},
    {"name": "Rodong Sinmun (Mirror)", "url": "https://rodong.rep.kp/en/index.php?rss=1", "filter": False, "channel": "DPRK_STATE"},
    {"name": "KCNA (Mirror)", "url": "https://kcna.kp/en/rss.xml", "filter": False, "channel": "DPRK_STATE"},
]

GDELT_QUERIES = [
    ("GDELT NK-China", '("North Korea" OR DPRK OR Pyongyang) (China OR Beijing OR Chinese)'),
    ("GDELT NK", '("North Korea" OR DPRK OR Pyongyang) (missile OR launch OR sanctions OR Kim)'),
]
GDELT_TIMESPAN = os.getenv("GDELT_TIMESPAN", "3h")
GDELT_GAP_SECONDS = int(os.getenv("GDELT_GAP_SECONDS", "20"))

KEYWORDS = re.compile(
    r"north korea|dprk|pyongyang|kim jong|korean peninsula|kcna|rodong|북한|조선",
    re.IGNORECASE,
)

MAX_NEW_PER_RUN = int(os.getenv("MAX_NEW_PER_RUN", "50"))
AI_BATCH_SIZE = 8
AI_ORDER = [p.strip() for p in os.getenv("AI_ORDER", "gemini,groq").split(",") if p.strip()]
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-120b")
DRY_RUN = os.getenv("DRY_RUN") == "1"
HTTP_TIMEOUT = 20
BROWSER_UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept": "application/rss+xml, application/xml, text/xml, application/json, */*",
}

CATEGORIES = {
    "MILITARY", "DIPLOMACY", "ECONOMY", "TRADE", "SANCTIONS",
    "POLITICS_INTERNAL", "HUMAN_RIGHTS", "OTHER",
}
BILATERAL = {"CN", "RU", "US", "KR", "JP", "UN", "NONE"}
ALERT_MAP = {0: 0, 1: 1, 2: 2, 3: 3}

SYSTEM_PROMPT = """Eres analista OSINT especializado en Corea del Norte (RPDC).
Recibes una lista JSON de artículos (id, source, channel, title, snippet).
- Si channel == "DPRK_STATE", es material oficial / propaganda del Estado norcoreano (KCNA, Rodong Sinmun, etc.). Analízalo con objetividad fría para su archivo de propaganda: relevant=true (salvo spam ajeno), traduce/sintetiza sin repetir hipérboles propagandísticas como hechos probados, y mantén sentiment_score cercano a 0.0 salvo retórica explícitamente amenazante o de cooperación.
- Si channel == "EXTERNAL", evalúa si trata de la RPDC o su entorno estratégico.

RÚBRICA ESTRICTA Y REGULARIZADA DE sentiment_score (-0.85 a +0.85):
- +0.40 a +0.75: acuerdo formal verificable, apertura fronteriza/comercial real o distensión diplomática concreta.
- +0.10 a +0.35: contacto diplomático constructivo, visita oficial rutinaria o gesto menor de cooperación.
- -0.15 a +0.15: cobertura rutinaria, declaraciones verbales estándar, análisis o movimientos habituales sin escalada directa.
- -0.45 a -0.20: lanzamiento de misil de corto alcance/proyectil rutinario, maniobra militar con tensión moderada, nueva sanción puntual o retórica hostil estándar.
- -0.85 a -0.50: prueba nuclear, lanzamiento ICBM/SLBM de alto impacto, incidente armado con víctimas o ruptura grave de seguridad.
Evita extremos absolutos (-1.0 o +1.0) salvo eventos históricos excepcionales.

Devuelve SOLO un objeto JSON con la forma {"items":[...]}, un elemento por artículo, con:
- id: el mismo id recibido
- relevant: true si aplica; false si es ruido
- event_key: clave corta de suceso real en inglés (ej. "dprk-short-range-missile-launch-dec2026" o "us-rok-ncg-meeting-7th") para agrupar noticias que cubren el MISMO hecho real. Si es propaganda estatal genérica sin hecho externo concreto, usa "dprk-state-propaganda".
- event_title_es: título canónico breve y objetivo del suceso (máx. 130 chars)
- title_es: título traducido al español (máx. 160 caracteres)
- summary_es: resumen factual en español, 1-2 frases, sin opinión
- category: una de MILITARY, DIPLOMACY, ECONOMY, TRADE, SANCTIONS, POLITICS_INTERNAL, HUMAN_RIGHTS, OTHER
- bilateral_tag: CN, RU, US, KR, JP, UN o NONE
- sentiment_score: número decimal regularizado entre -0.85 y +0.85
- alert_level: entero 0 a 3
- place: lugar físico donde OCURRE el evento en sí (en inglés, ej. "Pyongyang", "Sohae", "Dandong", "Sea of Japan"). NUNCA pongas "Seoul" ni "Washington" solo porque anuncien un lanzamiento norcoreano.
- lat, lon: coordenadas decimales aproximadas de place, o null si place es null."""

_TRACKING = {"fbclid", "gclid", "ref", "ref_src", "cmpid", "mc_cid", "mc_eid"}

_STOPWORDS = {
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "has",
    "have", "in", "into", "is", "it", "its", "of", "on", "or", "over", "says",
    "said", "that", "the", "their", "to", "up", "via", "with", "after", "amid",
    "north", "korea", "korean", "dprk", "pyongyang",
    "de", "del", "la", "las", "el", "los", "en", "y", "por", "para", "con",
    "un", "una", "se", "al", "lo", "su", "sus", "corea", "norte", "rpdc",
}


def normalize_url(url: str) -> str:
    p = urlsplit(url.strip())
    q = [
        (k, v)
        for k, v in parse_qsl(p.query, keep_blank_values=True)
        if not k.lower().startswith("utm_") and k.lower() not in _TRACKING
    ]
    path = p.path.rstrip("/") or "/"
    return urlunsplit((p.scheme.lower(), p.netloc.lower(), path, urlencode(q), ""))


def url_hash(url: str) -> str:
    return hashlib.sha256(normalize_url(url).encode()).hexdigest()[:32]


def clean_title_tokens(title: str) -> list[str]:
    t = re.sub(r"\[[^\]]*\]|\([^\)]*\)", " ", (title or "").lower())
    t = re.sub(r"^(yonhap|daily nk|kcna|rodong|reuters|ap|afp|urgent|lead|update)\s*[:\-–—]\s*", "", t)
    t = re.sub(r"[^a-z0-9áéíóúüñ\s]", " ", t)
    return [w for w in t.split() if len(w) > 2 and w not in _STOPWORDS]


def slugify_event_key(raw_key: str, fallback_title: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", (raw_key or "").strip().lower()).strip("-")
    if len(base) >= 6:
        return base[:70]
    toks = sorted(set(clean_title_tokens(fallback_title)))[:5]
    return ("-".join(toks) or "dprk-event")[:70]


def regularize_sentiment(val: float) -> float:
    """Comprime extremos de forma suave y acota a [-0.85, +0.85] para evitar picos artificiales."""
    clipped = max(-1.0, min(1.0, float(val)))
    # Compresión suave: 0.72 * tanh(1.15 * x)
    smooth = 0.72 * math.tanh(1.15 * clipped)
    return round(max(-0.85, min(0.85, smooth)), 2)


def clean_text(raw: str, limit: int = 600) -> str:
    text = re.sub(r"<[^>]+>", " ", raw or "")
    text = html.unescape(re.sub(r"\s+", " ", text)).strip()
    return text[:limit]


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_article(
    source: str,
    url: str,
    title: str,
    snippet: str,
    published_iso: str | None,
    lang: str | None,
    channel: str = "EXTERNAL",
):
    url = normalize_url(url)
    clean_t = clean_text(title, 300)
    return {
        "source": source,
        "url": url,
        "url_hash": url_hash(url),
        "title": clean_t,
        "snippet": clean_text(snippet),
        "published_at": published_iso or utcnow_iso(),
        "lang": lang,
        "feed_channel": channel,
    }


def dedupe_in_memory(articles: list[dict]) -> list[dict]:
    by_url = list({a["url_hash"]: a for a in articles}.values())
    by_url.sort(key=lambda a: a["published_at"], reverse=True)
    kept: list[dict] = []
    kept_norms: list[str] = []
    for art in by_url:
        norm = " ".join(clean_title_tokens(art["title"]))
        if norm and any(difflib.SequenceMatcher(None, norm, prev).ratio() >= 0.88 for prev in kept_norms):
            continue
        kept.append(art)
        if norm:
            kept_norms.append(norm)
    return kept


def fetch_rss(feed: dict) -> list[dict]:
    r = requests.get(feed["url"], headers=BROWSER_UA, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    parsed = feedparser.parse(r.content)
    out = []
    channel = feed.get("channel", "EXTERNAL")
    for e in parsed.entries:
        link, title = e.get("link"), e.get("title")
        if not link or not title:
            continue
        snippet = e.get("summary", "") or e.get("description", "") or ""
        if feed.get("filter") and not KEYWORDS.search(f"{title} {snippet}"):
            continue
        ts = e.get("published_parsed") or e.get("updated_parsed")
        pub = datetime(*ts[:6], tzinfo=timezone.utc).isoformat() if ts else None
        out.append(make_article(feed["name"], link, title, snippet, pub, None, channel=channel))
    return out


def fetch_gdelt(name: str, query: str) -> list[dict]:
    params = {
        "query": query,
        "mode": "ArtList",
        "format": "json",
        "maxrecords": 40,
        "sort": "DateDesc",
        "timespan": GDELT_TIMESPAN,
    }
    r = None
    for wait in (0, 20, 40):
        if wait:
            log.info("GDELT 429 en %s, espero %ds y reintento", name, wait)
            time.sleep(wait)
        r = requests.get("https://api.gdeltproject.org/api/v2/doc/doc", params=params, headers=BROWSER_UA, timeout=HTTP_TIMEOUT)
        if r.status_code != 429:
            break
    if r is not None and r.status_code == 429:
        raise RuntimeError("GDELT_RATE_LIMITED_429")
    r.raise_for_status()
    data = r.json()
    out = []
    for a in data.get("articles", []):
        if not a.get("url") or not a.get("title"):
            continue
        try:
            pub = datetime.strptime(a["seendate"], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).isoformat()
        except (KeyError, ValueError):
            pub = None
        out.append(
            make_article(
                f"{name} · {a.get('domain', '?')}",
                a["url"],
                a["title"],
                "",
                pub,
                a.get("language"),
                channel="EXTERNAL",
            )
        )
    return out


def collect_articles() -> tuple[list[dict], dict]:
    articles: list[dict] = []
    sources: dict[str, dict] = {}

    def record(name: str, fn, *args, optional: bool = False) -> None:
        try:
            got = fn(*args)
            log.info("%-22s %3d items", name, len(got))
            articles.extend(got)
            sources[name] = {"ok": True, "items": len(got), "optional": optional}
        except Exception as exc:
            err_msg = str(exc)[:200]
            if optional and "GDELT_RATE_LIMITED_429" in err_msg:
                log.info("%s omitido por límite 429 de GDELT (fuente secundaria)", name)
                sources[name] = {"ok": True, "items": 0, "optional": True, "rate_limited": True}
            else:
                log.warning("%s falló: %s", name, exc)
                sources[name] = {"ok": False, "items": 0, "optional": optional, "error": err_msg}

    for feed in EXTERNAL_FEEDS:
        record(feed["name"], fetch_rss, feed, optional=False)

    for feed in DPRK_STATE_FEEDS:
        record(feed["name"], fetch_rss, feed, optional=True)

    gdelt_queries = [] if os.getenv("ENABLE_GDELT", "1") == "0" else GDELT_QUERIES
    for i, (name, query) in enumerate(gdelt_queries):
        time.sleep(GDELT_GAP_SECONDS if i else 4)
        record(name, fetch_gdelt, name, query, optional=True)

    return articles, sources


def get_supabase():
    from supabase import create_client

    url, key = os.getenv("SUPABASE_URL"), os.getenv("SUPABASE_SERVICE_KEY")
    if not url or not key:
        sys.exit("Faltan SUPABASE_URL / SUPABASE_SERVICE_KEY")
    return create_client(url, key)


def filter_existing(sb, articles: list[dict]) -> list[dict]:
    seen: set[str] = set()
    hashes = [a["url_hash"] for a in articles]
    for i in range(0, len(hashes), 50):
        chunk = hashes[i : i + 50]
        res = sb.table("news_wire").select("url_hash").in_("url_hash", chunk).execute()
        seen.update(row["url_hash"] for row in res.data)
    return [a for a in articles if a["url_hash"] not in seen]


def is_false_reporting_capital(title: str, place: str) -> bool:
    p = place.strip().lower()
    t = title.lower()
    if p in {"seoul", "seúl", "washington", "tokyo", "tokio"}:
        if any(k in t for k in ("dispara", "misil", "proyectil", "prueba nuclear", "launches", "missile", "projectile")):
            return True
    return False


def sync_events_and_link_rows(sb, rows: list[dict]) -> int:
    """Agrupa noticias externas en SUCESOS únicos (`events`) y asigna `event_id` a cada fila de `news_wire`."""
    external_rows = [r for r in rows if r.get("feed_channel") == "EXTERNAL" and r.get("is_relevant")]
    if not external_rows:
        return 0

    # Cargar sucesos recientes de las últimas 72h para reutilizar el mismo event_code ante noticias repetidas
    existing_events: list[dict] = []
    if not DRY_RUN and sb is not None:
        ev_res = sb.table("events").select("*").order("last_updated_at", desc=True).limit(120).execute()
        existing_events = ev_res.data or []

    by_code = {e.get("event_code"): e for e in existing_events if e.get("event_code")}
    created_count = 0

    for r in external_rows:
        meta = r.get("ai_meta") or {}
        ev_code = slugify_event_key(meta.get("event_key") or "", r.get("title") or "")
        ev_title = clean_text(meta.get("event_title_es") or r.get("title") or "", 140)
        place = meta.get("place")
        lat = meta.get("lat")
        lon = meta.get("lon")
        clean_place = clean_text(str(place), 120) if place else None
        if clean_place and is_false_reporting_capital(r.get("title") or "", clean_place):
            clean_place, lat, lon = None, None, None

        # Buscar coincidencia por event_code o similitud fuerte de título reciente
        matched = by_code.get(ev_code)
        if not matched:
            cand_norm = " ".join(clean_title_tokens(ev_title))
            for prev in existing_events:
                prev_norm = " ".join(clean_title_tokens(prev.get("title") or ""))
                if cand_norm and prev_norm and difflib.SequenceMatcher(None, cand_norm, prev_norm).ratio() >= 0.72:
                    matched = prev
                    break

        if matched:
            new_cnt = int(matched.get("source_count") or 1) + 1
            # Promedio ponderado suavizado para que el sentiment del suceso no oscile bruscamente
            old_s = float(matched.get("sentiment_score") or 0.0)
            new_s = regularize_sentiment((old_s * (new_cnt - 1) + float(r.get("sentiment_score") or 0.0)) / new_cnt)
            new_alert = max(int(matched.get("alert_level") or 0), int(r.get("alert_level") or 0))
            upd_payload = {
                "source_count": new_cnt,
                "sentiment_score": new_s,
                "alert_level": new_alert,
                "last_updated_at": r.get("published_at") or utcnow_iso(),
            }
            if matched.get("lat") is None and lat is not None and lon is not None and clean_place:
                upd_payload.update({"place": clean_place, "lat": float(lat), "lon": float(lon)})

            if not DRY_RUN and sb is not None and matched.get("id") is not None:
                sb.table("events").update(upd_payload).eq("id", matched["id"]).execute()
                r["event_id"] = matched["id"]
            matched.update(upd_payload)
        else:
            ins_payload = {
                "event_code": ev_code,
                "title": ev_title,
                "summary": r.get("summary"),
                "category": r.get("category") or "OTHER",
                "bilateral_tag": r.get("bilateral_tag") or "NONE",
                "sentiment_score": regularize_sentiment(float(r.get("sentiment_score") or 0.0)),
                "alert_level": int(r.get("alert_level") or 0),
                "place": clean_place,
                "lat": float(lat) if (clean_place and lat is not None) else None,
                "lon": float(lon) if (clean_place and lon is not None) else None,
                "source_count": 1,
                "first_seen_at": r.get("published_at") or utcnow_iso(),
                "last_updated_at": r.get("published_at") or utcnow_iso(),
            }
            if not DRY_RUN and sb is not None:
                ins_res = sb.table("events").upsert(ins_payload, on_conflict="event_code").execute()
                if ins_res.data:
                    ev_row = ins_res.data[0]
                    r["event_id"] = ev_row.get("id")
                    existing_events.insert(0, ev_row)
                    by_code[ev_row.get("event_code")] = ev_row
                    created_count += 1

    return created_count


def insert_rows(sb, rows: list[dict]) -> None:
    for i in range(0, len(rows), 50):
        sb.table("news_wire").upsert(rows[i : i + 50], on_conflict="url_hash", ignore_duplicates=True).execute()


def build_geo_payloads(sb, rows: list[dict]) -> list[dict]:
    """Genera eventos geográficos deduplicados a partir de SUCESOS únicos con coordenadas."""
    seen_event_ids: set = set()
    candidates: list[tuple[dict, str, float, float]] = []
    for r in rows:
        if r.get("feed_channel") != "EXTERNAL" or not r.get("is_relevant"):
            continue
        ev_id = r.get("event_id")
        if ev_id is not None and ev_id in seen_event_ids:
            continue
        meta = r.get("ai_meta") or {}
        place = meta.get("place")
        lat = meta.get("lat")
        lon = meta.get("lon")
        if place and lat is not None and lon is not None:
            clean_p = clean_text(str(place), 120)
            if is_false_reporting_capital(r["title"], clean_p):
                continue
            try:
                f_lat, f_lon = float(lat), float(lon)
            except (TypeError, ValueError):
                continue
            if -90.0 <= f_lat <= 90.0 and -180.0 <= f_lon <= 180.0:
                if ev_id is not None:
                    seen_event_ids.add(ev_id)
                candidates.append((r, clean_p, f_lat, f_lon))

    if not candidates:
        return []

    id_by_hash: dict[str, int] = {}
    if not DRY_RUN and sb is not None:
        hashes = list({c[0]["url_hash"] for c in candidates})
        for i in range(0, len(hashes), 50):
            chunk = hashes[i : i + 50]
            res = sb.table("news_wire").select("id, url_hash").in_("url_hash", chunk).execute()
            for row in res.data or []:
                if row.get("url_hash") and row.get("id") is not None:
                    id_by_hash[row["url_hash"]] = row["id"]

    payloads: list[dict] = []
    for art, place, f_lat, f_lon in candidates:
        news_id = id_by_hash.get(art["url_hash"])
        if not DRY_RUN and news_id is None:
            continue
        payloads.append({
            "news_id": news_id,
            "title": art["title"],
            "location_name": place,
            "lat": f_lat,
            "lon": f_lon,
            "event_type": art.get("category") or "OTHER",
            "alert_level": int(art.get("alert_level") or 0),
            "event_date": art["published_at"],
        })
    return payloads


def sync_geo_events(sb, rows: list[dict]) -> int:
    payloads = build_geo_payloads(sb, rows)
    if not payloads:
        return 0
    for i in range(0, len(payloads), 50):
        sb.table("geo_events").insert(payloads[i : i + 50]).execute()
    return len(payloads)


def sync_market_indicators(sb, rows: list[dict]) -> int:
    if DRY_RUN or sb is None:
        return 0
    now_iso = utcnow_iso()
    records: list[dict] = []

    try:
        r = requests.get(
            "https://api.frankfurter.dev/v1/latest",
            params={"base": "USD", "symbols": "KRW,CNY,JPY"},
            headers=BROWSER_UA,
            timeout=15,
        )
        r.raise_for_status()
        rates = (r.json() or {}).get("rates") or {}
        for sym, lbl, unit in [
            ("USD_KRW", "Won surcoreano por USD", "KRW"),
            ("USD_CNY", "Yuan chino por USD (frontera)", "CNY"),
            ("USD_JPY", "Yen japonés por USD", "JPY"),
        ]:
            code = sym.split("_")[1]
            if code in rates:
                records.append({
                    "symbol": sym,
                    "label": lbl,
                    "value": round(float(rates[code]), 2),
                    "unit": unit,
                    "source_name": "Frankfurter ECB",
                    "recorded_at": now_iso,
                })
    except Exception as exc:
        log.warning("No se pudo actualizar FX de referencia: %s", exc)

    kpw_pattern = re.compile(r"(\d[\d,]{2,6})\s*(?:won|kpw)", re.IGNORECASE)
    for art in rows:
        if art.get("feed_channel") != "EXTERNAL":
            continue
        txt = f"{art.get('title', '')} {art.get('summary', '')}"
        m = kpw_pattern.search(txt)
        if m:
            try:
                val = float(m.group(1).replace(",", ""))
                if 100.0 <= val <= 500000.0:
                    records.append({
                        "symbol": "KPW_MENTION",
                        "label": clean_text(art.get("title", ""), 80),
                        "value": val,
                        "unit": "KPW",
                        "source_name": art.get("source", "Wire"),
                        "recorded_at": art.get("published_at") or now_iso,
                    })
                    break
            except ValueError:
                pass

    if not records:
        return 0

    for i in range(0, len(records), 50):
        sb.table("market_indicators").upsert(
            records[i : i + 50],
            on_conflict="symbol,source_name,recorded_at",
            ignore_duplicates=True,
        ).execute()
    return len(records)


OPENSANCTIONS_URLS = [
    "https://data.opensanctions.org/datasets/latest/un_sc_sanctions/targets.simple.csv",
    "https://data.opensanctions.org/datasets/latest/us_ofac_sdn/targets.simple.csv",
    "https://data.opensanctions.org/datasets/latest/sanctions/targets.simple.csv",
]


def _load_opensanctions_kp(limit_rows: int = 300) -> list[dict]:
    for url in OPENSANCTIONS_URLS:
        try:
            r = requests.get(url, headers=BROWSER_UA, timeout=HTTP_TIMEOUT)
            if not r.ok:
                continue
            r.encoding = "utf-8"
            reader = csv.DictReader(io.StringIO(r.text))
            entities: list[dict] = []
            for row in reader:
                countries = {c.strip().lower() for c in (row.get("countries") or "").split(";") if c.strip()}
                datasets = (row.get("datasets") or "").lower()
                name = clean_text(row.get("name") or "", 140)
                ent_id = (row.get("id") or "").strip()
                if not name or not ent_id:
                    continue
                if "kp" in countries or "dprk" in datasets or "north_korea" in datasets:
                    schema = (row.get("schema") or "Entity").upper()
                    etype = (
                        "ORG" if "COMPANY" in schema or "ORG" in schema
                        else ("PER" if "PERSON" in schema else ("VESSEL" if "VESSEL" in schema else "ENTITY"))
                    )
                    entities.append({
                        "entity_key": ent_id[:80],
                        "name": name,
                        "entity_type": etype,
                        "program": clean_text(row.get("datasets") or "OPENSANCTIONS", 80),
                        "topics": clean_text(row.get("topics") or "", 120),
                        "updated_at": utcnow_iso(),
                    })
                if len(entities) >= limit_rows:
                    break
            if entities:
                return entities
        except Exception as exc:
            log.warning("Fuente OpenSanctions %s no disponible: %s", url, exc)

    fallback_names = [
        ("kp-komid", "Korea Mining Development Trading Corporation", "ORG", "UN/OFAC"),
        ("kp-ftb", "Foreign Trade Bank of the DPRK", "ORG", "UN/OFAC"),
        ("kp-rgb", "Reconnaissance General Bureau", "ORG", "US/EU"),
        ("kp-tanchon", "Tanchon Commercial Bank", "ORG", "UN/OFAC"),
        ("kp-nac", "National Aerospace Development Administration", "ORG", "UN/OFAC"),
    ]
    now_iso = utcnow_iso()
    return [
        {
            "entity_key": k,
            "name": n,
            "entity_type": t,
            "program": p,
            "topics": "sanction",
            "updated_at": now_iso,
        }
        for k, n, t, p in fallback_names
    ]


def sync_tracked_entities(sb, recent_rows: list[dict]) -> int:
    if DRY_RUN or sb is None:
        return 0

    existing_res = sb.table("tracked_entities").select("id, entity_key, name, hit_count, last_hit_at").limit(400).execute()
    existing_map = {row["entity_key"]: row for row in (existing_res.data or [])}

    if len(existing_map) < 20:
        fresh = _load_opensanctions_kp(limit_rows=300)
        to_insert = []
        for item in fresh:
            if item["entity_key"] not in existing_map:
                item["hit_count"] = 0
                to_insert.append(item)
        for i in range(0, len(to_insert), 50):
            sb.table("tracked_entities").upsert(to_insert[i : i + 50], on_conflict="entity_key", ignore_duplicates=True).execute()
        if to_insert:
            existing_res = sb.table("tracked_entities").select("id, entity_key, name, hit_count, last_hit_at").limit(400).execute()
            existing_map = {row["entity_key"]: row for row in (existing_res.data or [])}

    matched_updates = 0
    for art in recent_rows:
        if art.get("feed_channel") != "EXTERNAL":
            continue
        haystack = f"{art.get('title', '')} {art.get('summary', '')}".lower()
        if not haystack.strip():
            continue
        for key, ent in existing_map.items():
            ent_name = (ent.get("name") or "").lower().strip()
            if len(ent_name) >= 6 and ent_name in haystack:
                new_hits = int(ent.get("hit_count") or 0) + 1
                sb.table("tracked_entities").update({
                    "hit_count": new_hits,
                    "last_hit_at": art.get("published_at") or utcnow_iso(),
                    "last_hit_title": clean_text(art.get("title") or "", 160),
                    "last_hit_url": art.get("url"),
                    "updated_at": utcnow_iso(),
                }).eq("id", ent["id"]).execute()
                ent["hit_count"] = new_hits
                matched_updates += 1

    return len(existing_map) + matched_updates


def _post_with_retry(url: str, **kw) -> requests.Response:
    for attempt in range(2):
        r = requests.post(url, timeout=60, **kw)
        if r.status_code == 429 and attempt == 0:
            time.sleep(15)
            continue
        if not r.ok:
            raise RuntimeError(f"HTTP {r.status_code}: {r.text[:300]}")
        return r
    raise RuntimeError("unreachable")


def call_gemini(payload: str) -> str:
    key = os.getenv("GEMINI_API_KEY")
    if not key:
        raise RuntimeError("sin GEMINI_API_KEY")
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    body = {
        "systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
        "contents": [{"role": "user", "parts": [{"text": payload}]}],
        "generationConfig": {"responseMimeType": "application/json"},
    }
    r = _post_with_retry(url, headers={"x-goog-api-key": key}, json=body)
    return r.json()["candidates"][0]["content"]["parts"][0]["text"]


def call_groq(payload: str) -> str:
    key = os.getenv("GROQ_API_KEY")
    if not key:
        raise RuntimeError("sin GROQ_API_KEY")
    body = {
        "model": GROQ_MODEL,
        "response_format": {"type": "json_object"},
        "max_completion_tokens": 4096,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": payload},
        ],
    }
    if "gpt-oss" in GROQ_MODEL:
        body["reasoning_effort"] = "low"
    r = _post_with_retry(
        "https://api.groq.com/openai/v1/chat/completions",
        headers={"Authorization": f"Bearer {key}"},
        json=body,
    )
    return r.json()["choices"][0]["message"]["content"]


PROVIDERS = {"gemini": call_gemini, "groq": call_groq}


def _num(v, lo, hi, default=0.0):
    try:
        return max(lo, min(hi, float(v)))
    except (TypeError, ValueError):
        return default


def validate_item(it: dict) -> dict:
    cat = str(it.get("category", "OTHER")).upper()
    bil = str(it.get("bilateral_tag", "NONE")).upper()
    alert = int(round(_num(it.get("alert_level"), 0, 3, 0)))
    lat, lon = it.get("lat"), it.get("lon")
    lat = _num(lat, -90, 90, None) if lat is not None else None
    lon = _num(lon, -180, 180, None) if lon is not None else None
    raw_sent = _num(it.get("sentiment_score"), -1.0, 1.0, 0.0)
    return {
        "relevant": bool(it.get("relevant", True)),
        "event_key": str(it.get("event_key") or ""),
        "event_title_es": clean_text(str(it.get("event_title_es") or ""), 140),
        "title_es": clean_text(str(it.get("title_es") or ""), 200),
        "summary_es": clean_text(str(it.get("summary_es") or ""), 500),
        "category": cat if cat in CATEGORIES else "OTHER",
        "bilateral_tag": bil if bil in BILATERAL else "NONE",
        "sentiment_score": regularize_sentiment(raw_sent),
        "alert_level": ALERT_MAP[alert],
        "place": it.get("place"),
        "lat": lat,
        "lon": lon,
    }


def classify_batch(batch: list[dict]) -> tuple[dict[str, dict], str]:
    payload = json.dumps(
        [
            {
                "id": a["url_hash"],
                "source": a["source"],
                "channel": a.get("feed_channel", "EXTERNAL"),
                "title": a["title"],
                "snippet": a["snippet"],
            }
            for a in batch
        ],
        ensure_ascii=False,
    )
    last_err = None
    for name in AI_ORDER:
        try:
            raw = PROVIDERS[name](payload)
            data = json.loads(re.sub(r"^```(?:json)?|```$", "", raw.strip(), flags=re.M).strip())
            items = data["items"] if isinstance(data, dict) else data
            result = {str(it["id"]): validate_item(it) for it in items if "id" in it}
            if result:
                return result, name
            raise ValueError("respuesta vacía")
        except Exception as exc:
            last_err = exc
            log.warning("IA %s falló (%s); pruebo siguiente proveedor", name, exc)
    raise RuntimeError(f"Todos los proveedores de IA fallaron: {last_err}")


def build_row(article: dict, ai: dict, provider: str) -> dict:
    final_title = ai["title_es"] or article["title"]
    channel = article.get("feed_channel", "EXTERNAL")
    ev_key = "dprk-state-propaganda" if channel == "DPRK_STATE" else slugify_event_key(ai.get("event_key") or "", final_title)
    return {
        "source": article["source"],
        "url": article["url"],
        "url_hash": article["url_hash"],
        "title": final_title,
        "summary": ai["summary_es"] or article["snippet"],
        "published_at": article["published_at"],
        "lang": article["lang"],
        "feed_channel": channel,
        "event_id": None,
        "category": ai["category"],
        "bilateral_tag": ai["bilateral_tag"],
        "sentiment_score": ai["sentiment_score"],
        "alert_level": ai["alert_level"],
        "is_relevant": ai["relevant"],
        "ai_meta": {
            "provider": provider,
            "title_original": article["title"],
            "place": ai["place"],
            "lat": ai["lat"],
            "lon": ai["lon"],
            "event_key": ev_key,
            "event_title_es": ai.get("event_title_es") or final_title,
        },
    }


def log_run(sb, run: dict) -> None:
    if DRY_RUN or sb is None:
        return
    try:
        sb.table("ingest_runs").insert(run).execute()
    except Exception as exc:
        log.warning("No pude registrar la ejecución en ingest_runs: %s", exc)


def run_pipeline(sb, run: dict) -> None:
    articles, sources = collect_articles()
    run["sources"] = sources
    primary_sources = [n for n, st in sources.items() if not st.get("optional")]
    failed_primary = [n for n in primary_sources if not sources[n]["ok"]]
    failed_any = [n for n, st in sources.items() if not st["ok"]]

    if primary_sources and len(failed_primary) == len(primary_sources):
        run["status"], run["error"] = "error", "Ninguna fuente principal respondió"
        log.error(run["error"])
        return
    if failed_any:
        run["status"] = "partial"

    unique = dedupe_in_memory(articles)
    run["seen"] = len(unique)
    log.info("Recolectados %d, únicos tras filtro %d", len(articles), len(unique))

    new = unique if DRY_RUN else filter_existing(sb, unique)
    new.sort(key=lambda a: a["published_at"], reverse=True)
    run["new_found"] = len(new)
    if len(new) > MAX_NEW_PER_RUN:
        log.info("Limito a %d de %d nuevos (el resto entra en la siguiente ejecución)", MAX_NEW_PER_RUN, len(new))
        new = new[:MAX_NEW_PER_RUN]

    rows: list[dict] = []
    if new:
        failed_batches = 0
        for i in range(0, len(new), AI_BATCH_SIZE):
            batch = new[i : i + AI_BATCH_SIZE]
            try:
                results, provider = classify_batch(batch)
            except Exception as exc:
                failed_batches += 1
                log.error("Lote sin clasificar, se reintentará en la próxima ejecución: %s", exc)
                continue
            for art in batch:
                ai = results.get(art["url_hash"])
                if ai:
                    rows.append(build_row(art, ai, provider))
            time.sleep(2)

        relevant = sum(r["is_relevant"] for r in rows)
        log.info("Clasificados %d (%d relevantes)", len(rows), relevant)
        run["classified"] = len(rows)
        ai_counts: dict[str, int] = {}
        for r in rows:
            prov = r["ai_meta"]["provider"]
            ai_counts[prov] = ai_counts.get(prov, 0) + 1
        run["ai"] = ai_counts

        if DRY_RUN:
            sync_events_and_link_rows(None, rows)
            for r in rows:
                print(json.dumps(r, ensure_ascii=False, indent=2))
        elif rows:
            try:
                ev_n = sync_events_and_link_rows(sb, rows)
                if ev_n:
                    log.info("Creados %d sucesos nuevos en events", ev_n)
            except Exception as exc:
                log.warning("No se pudo sincronizar events: %s", exc)

            insert_rows(sb, rows)
            run["inserted"] = len(rows)
            log.info("Insertados %d en news_wire", len(rows))

            try:
                geo_n = sync_geo_events(sb, rows)
                if geo_n:
                    log.info("Registrados %d eventos en geo_events", geo_n)
            except Exception as exc:
                log.warning("No se pudo sincronizar geo_events: %s", exc)

        if failed_batches:
            run["status"] = "partial"
        if failed_batches and not rows:
            run["status"], run["error"] = "error", "La IA no pudo clasificar ningún lote"
    else:
        log.info("Nada nuevo en news_wire")

    try:
        mkt_n = sync_market_indicators(sb, rows)
        if mkt_n:
            log.info("Sincronizados %d registros en market_indicators", mkt_n)
    except Exception as exc:
        log.warning("No se pudo sincronizar market_indicators: %s", exc)

    try:
        recent_for_match = rows
        if not recent_for_match and not DRY_RUN and sb is not None:
            recent_res = sb.table("news_wire").select("title, summary, published_at, url, feed_channel").order("published_at", desc=True).limit(80).execute()
            recent_for_match = recent_res.data or []
        ent_n = sync_tracked_entities(sb, recent_for_match)
        if ent_n:
            log.info("Sincronizadas/cruzadas %d entradas en tracked_entities", ent_n)
    except Exception as exc:
        log.warning("No se pudo sincronizar tracked_entities: %s", exc)


def main() -> None:
    sb = None if DRY_RUN else get_supabase()
    run = {
        "started_at": utcnow_iso(),
        "status": "ok",
        "seen": 0,
        "new_found": 0,
        "classified": 0,
        "inserted": 0,
        "sources": {},
        "ai": {},
        "error": None,
    }
    try:
        run_pipeline(sb, run)
    except Exception as exc:
        log.exception("Fallo inesperado")
        run["status"], run["error"] = "error", str(exc)[:500]
    run["finished_at"] = utcnow_iso()
    log_run(sb, run)
    if run["status"] == "error":
        sys.exit(1)


if __name__ == "__main__":
    main()
