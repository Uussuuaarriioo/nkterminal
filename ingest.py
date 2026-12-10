#!/usr/bin/env python3
"""
RPDC Terminal - Motor de ingesta v0.8
RSS + GDELT -> IA (Gemini / Groq) -> Consolidación de Sucesos (`events`)
-> Supabase `news_wire` (con `event_id`) + `geo_events`
+ Sincronización de `market_indicators` (Frankfurter FX + menciones KPW/won en noticias)
+ Sincronización de `tracked_entities` (OpenSanctions RPDC) y cruce con noticias.
"""
from __future__ import annotations

import csv
import difflib
import hashlib
import html
import io
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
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

FEEDS = [
    # Fuentes externas especializadas y prensa general internacional (Google News RSS + agencias)
    {"name": "Yonhap NK", "url": "https://en.yna.co.kr/RSS/nk.xml", "filter": False, "channel": "EXTERNAL"},
    {"name": "Yonhap", "url": "https://en.yna.co.kr/RSS/news.xml", "filter": True, "channel": "EXTERNAL"},
    {"name": "Daily NK", "url": "https://www.dailynk.com/english/feed/", "filter": False, "channel": "EXTERNAL"},
    {"name": "NK News", "url": "https://www.nknews.org/feed/", "filter": False, "channel": "EXTERNAL"},
    {"name": "38 North", "url": "https://www.38north.org/feed/", "filter": False, "channel": "EXTERNAL"},
    {"name": "VOA Korean", "url": "https://www.voakorea.com/api/", "filter": False, "channel": "EXTERNAL"},
    {
        "name": "GNews EN",
        "url": "https://news.google.com/rss/search?q=(%22North+Korea%22+OR+DPRK+OR+Pyongyang)+when:1d&hl=en-US&gl=US&ceid=US:en",
        "filter": False,
        "channel": "EXTERNAL",
    },
    {
        "name": "GNews ES",
        "url": "https://news.google.com/rss/search?q=(%22Corea+del+Norte%22+OR+RPDC+OR+Pionyang)+when:1d&hl=es&gl=ES&ceid=ES:es",
        "filter": False,
        "channel": "EXTERNAL",
    },
    # Fuentes nacionales / estatales RPDC (KCNA / Rodong Sinmun / agregadores oficiales)
    {"name": "KCNA Watch", "url": "https://kcnawatch.org/feed/", "filter": False, "channel": "DPRK_STATE"},
    {"name": "KCNA RSS", "url": "https://kcna.kp/en/rss.xml", "filter": False, "channel": "DPRK_STATE"},
    {"name": "Rodong Sinmun", "url": "https://rodong.rep.kp/en/rss.xml", "filter": False, "channel": "DPRK_STATE"},
]

GDELT_QUERIES = [
    ("GDELT NK-General", '("North Korea" OR DPRK OR Pyongyang) (missile OR nuclear OR navy OR warship OR sanctions OR China OR Russia OR Kim)'),
]
GDELT_TIMESPAN = os.getenv("GDELT_TIMESPAN", "3h")
GDELT_GAP_SECONDS = int(os.getenv("GDELT_GAP_SECONDS", "20"))

KEYWORDS = re.compile(
    r"north korea|dprk|pyongyang|kim jong|korean peninsula|kcna|북한|조선",
    re.IGNORECASE,
)

DPRK_OFFICIAL_RE = re.compile(
    r"\b(?:kcna|rodong sinmun|korean central news agency|minju choson|choson sinbo|dprk state media|north korean state media)\b",
    re.IGNORECASE,
)

MAX_NEW_PER_RUN = int(os.getenv("MAX_NEW_PER_RUN", "60"))
AI_BATCH_SIZE = 8
AI_ORDER = [p.strip() for p in os.getenv("AI_ORDER", "gemini,groq").split(",") if p.strip()]
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-120b")
DRY_RUN = os.getenv("DRY_RUN") == "1"
HTTP_TIMEOUT = 25
BROWSER_UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept": "application/rss+xml, application/xml, text/xml, text/csv, application/json, */*",
}

CATEGORIES = {
    "MILITARY", "DIPLOMACY", "ECONOMY", "TRADE", "SANCTIONS",
    "POLITICS_INTERNAL", "HUMAN_RIGHTS", "OTHER",
}
BILATERAL = {"CN", "RU", "US", "KR", "JP", "UN", "NONE"}
ALERT_MAP = {0: 0, 1: 1, 2: 2, 3: 3}

SYSTEM_PROMPT = """Eres analista OSINT especializado en Corea del Norte (RPDC).
Recibes un objeto JSON con:
- "active_events": lista de sucesos ya abiertos en las últimas 72h (id, event_code, title, summary, category, bilateral_tag, place).
- "items": lista de artículos nuevos (id, source, title, snippet), en cualquier idioma.

Tu misión es clasificar cada artículo y decidir si pertenece a un suceso activo ya existente o si abre un suceso nuevo.
REGLAS DE AGRUPACIÓN DE SUCESOS:
1. Si varios artículos hablan del MISMO hecho concreto (por ejemplo, el mismo lanzamiento de misiles/proyectiles hacia el mar del Este o la misma visita/reunión), asígnales el MISMO `match_event_id` (si ya existe en `active_events`) o el MISMO `event_group_key` (slug corto en inglés, ej. "dprk-east-sea-missile-launch") si se crea un suceso nuevo dentro de este mismo lote.
2. Si un artículo aporta INFORMACIÓN NUEVA sobre ese mismo suceso (alcance, trayectoria, hora, número de proyectiles, reacción confirmada del mismo hecho), pon `adds_new_info: true` y redacta en `event_summary_es` un resumen general consolidado del suceso que integre el dato nuevo sin repetir titulares. Si no aporta info nueva (mera repetición), pon `adds_new_info: false`.
3. Si el artículo es una CONTESTACIÓN, REACCIÓN o RESPUESTA de otro actor o ángulo distinto (por ejemplo, una reacción oficial de China con `bilateral_tag: "CN"` o una reunión diplomática posterior), NO lo fusiones en el suceso del lanzamiento: asígnale un `event_group_key` o `match_event_id` distinto para que quede como suceso separado.

Devuelve SOLO un objeto JSON con la forma {"items":[...]}, un elemento por artículo en "items", con:
- id: el mismo id recibido
- relevant: true si trata realmente de la RPDC o de sus relaciones exteriores/economía/seguridad; false si es ruido
- title_es: título traducido al español (máx. 160 caracteres)
- summary_es: resumen factual breve del artículo en español, 1-2 frases, sin opinión
- category: una de MILITARY, DIPLOMACY, ECONOMY, TRADE, SANCTIONS, POLITICS_INTERNAL, HUMAN_RIGHTS, OTHER
- bilateral_tag: país/actor externo principal de la noticia: CN, RU, US, KR, JP, UN o NONE
- sentiment_score: número de -1.0 a 1.0 (-1 = hostil/escalada, 0 = neutro, 1 = cooperación/distensión)
- alert_level: entero 0 a 3 (0 = informativo, 1 = a vigilar, 2 = relevante, 3 = crítico: lanzamiento de misil, prueba nuclear, incidente armado)
- place: lugar físico donde OCURRE el evento en sí (en inglés, ej. "Pyongyang", "Sohae", "Dandong", "Sea of Japan").
  REGLA ESTRICTA: NUNCA pongas "Seoul" ni "Washington" solo porque el ejército surcoreano o el Pentágono anuncien un lanzamiento de misil norcoreano. Si el misil sale de Corea del Norte y no se especifica base, usa "Pyongyang" o null. Pon null si es una declaración diplomática genérica sin sede física clara.
- lat, lon: coordenadas decimales aproximadas de ese lugar, o null si place es null o no estás seguro
- match_event_id: entero con el `id` de `active_events` si pertenece a ese suceso existente, o null
- event_group_key: slug corto en minúsculas (ej. "dprk-missile-east-sea") para agrupar artículos del mismo suceso nuevo en este lote, o null
- event_title_es: título general del suceso (máx. 120 caracteres)
- event_summary_es: resumen general consolidado del suceso (2-3 frases)
- adds_new_info: booleano (true si aporta información nueva al suceso, false si solo repite lo ya conocido)
No inventes datos que no estén en el título o el snippet."""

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
    t = re.sub(r"^(yonhap|daily nk|kcna|reuters|ap|afp|urgent|lead|update)\s*[:\-–—]\s*", "", t)
    t = re.sub(r"[^a-z0-9áéíóúüñ\s]", " ", t)
    return [w for w in t.split() if len(w) > 2 and w not in _STOPWORDS]


def cluster_key(title: str) -> str:
    top_tokens = sorted(set(clean_title_tokens(title)))[:6]
    if not top_tokens:
        return hashlib.sha256((title or "").strip().lower().encode()).hexdigest()[:16]
    return hashlib.sha256(" ".join(top_tokens).encode()).hexdigest()[:16]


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
        "channel": channel,
    }


def dedupe_in_memory(articles: list[dict]) -> list[dict]:
    by_url = list({a["url_hash"]: a for a in articles}.values())
    by_url.sort(key=lambda a: a["published_at"], reverse=True)
    kept: list[dict] = []
    kept_norms: list[str] = []
    for art in by_url:
        norm = " ".join(clean_title_tokens(art["title"]))
        if norm and any(difflib.SequenceMatcher(None, norm, prev).ratio() >= 0.86 for prev in kept_norms):
            continue
        kept.append(art)
        if norm:
            kept_norms.append(norm)
    return kept


def fetch_rss(feed: dict) -> list[dict]:
    headers = {
        **BROWSER_UA,
        "Accept-Language": "en-US,en;q=0.9,es;q=0.8",
        "Cache-Control": "no-cache",
    }
    r = requests.get(feed["url"], headers=headers, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    parsed = feedparser.parse(r.content)
    channel = feed.get("channel", "EXTERNAL")
    out = []
    for e in parsed.entries:
        link, title = e.get("link"), e.get("title")
        if not link or not title:
            continue
        snippet = e.get("summary", "") or ""
        if feed.get("filter") and not KEYWORDS.search(f"{title} {snippet}"):
            continue
        source_name = feed["name"]
        if source_name.startswith("GNews ") and " - " in title:
            parts = title.rsplit(" - ", 1)
            if len(parts[1].strip()) <= 45:
                title, source_name = parts[0].strip(), f"{source_name} · {parts[1].strip()}"
        ts = e.get("published_parsed") or e.get("updated_parsed")
        pub = datetime(*ts[:6], tzinfo=timezone.utc).isoformat() if ts else None
        out.append(make_article(source_name, link, title, snippet, pub, None, channel=channel))
    return out


def fetch_gdelt(name: str, query: str) -> list[dict]:
    params = {
        "query": query,
        "mode": "ArtList",
        "format": "json",
        "maxrecords": 45,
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
        out.append(make_article(f"{name} · {a.get('domain', '?')}", a["url"], a["title"], "", pub, a.get("language")))
    return out


def collect_articles() -> tuple[list[dict], dict]:
    articles: list[dict] = []
    sources: dict[str, dict] = {}

    def record(name: str, fn, *args, optional: bool = False) -> None:
        try:
            got = fn(*args)
            log.info("%-18s %3d items", name, len(got))
            articles.extend(got)
            sources[name] = {"ok": True, "items": len(got), "optional": optional}
        except Exception as exc:
            err_msg = str(exc)[:200]
            if optional and any(code in err_msg for code in ("GDELT_RATE_LIMITED_429", "403 Client Error", "503 Server Error", "SSLError")):
                log.info("%s omitido por bloqueo/TLS remoto (%s)", name, err_msg.split(":")[0])
                sources[name] = {"ok": True, "items": 0, "optional": True, "skipped": err_msg[:80]}
            else:
                log.warning("%s falló: %s", name, exc)
                sources[name] = {"ok": False, "items": 0, "optional": optional, "error": err_msg}

    for feed in FEEDS:
        is_opt = feed.get("channel") == "DPRK_STATE" or feed["name"] not in {"Yonhap NK", "Yonhap", "Daily NK"}
        record(feed["name"], fetch_rss, feed, optional=is_opt)

    gdelt_queries = [] if os.getenv("ENABLE_GDELT", "1") == "0" else GDELT_QUERIES
    for i, (name, query) in enumerate(gdelt_queries):
        time.sleep(GDELT_GAP_SECONDS if i else 5)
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


def insert_rows(sb, rows: list[dict]) -> None:
    for i in range(0, len(rows), 50):
        sb.table("news_wire").upsert(rows[i : i + 50], on_conflict="url_hash", ignore_duplicates=True).execute()


def fetch_active_events(sb) -> list[dict]:
    if DRY_RUN or sb is None:
        return []
    try:
        cutoff = (datetime.now(timezone.utc) - timedelta(hours=72)).isoformat()
        res = (
            sb.table("events")
            .select("id, event_code, title, summary, category, bilateral_tag, place, alert_level, sentiment_score, source_count, last_updated_at")
            .gte("last_updated_at", cutoff)
            .order("last_updated_at", desc=True)
            .limit(40)
            .execute()
        )
        return res.data or []
    except Exception as exc:
        log.warning("No se pudieron leer sucesos activos de `events`: %s", exc)
        return []


def is_false_reporting_capital(title: str, place: str) -> bool:
    p = place.strip().lower()
    t = title.lower()
    if p in {"seoul", "seúl", "washington", "tokyo", "tokio"}:
        if any(k in t for k in ("dispara", "misil", "proyectil", "prueba nuclear", "launches", "missile", "projectile")):
            return True
    return False


def build_geo_payloads(sb, rows: list[dict]) -> list[dict]:
    candidates: list[tuple[dict, str, float, float]] = []
    for r in rows:
        if not r.get("is_relevant"):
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
                    etype = "ORG" if "COMPANY" in schema or "ORG" in schema else ("PER" if "PERSON" in schema else ("VESSEL" if "VESSEL" in schema else "ENTITY"))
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

    match_id = it.get("match_event_id")
    try:
        match_id = int(match_id) if match_id is not None else None
    except (TypeError, ValueError):
        match_id = None

    raw_grp = str(it.get("event_group_key") or "").strip().lower()
    grp_key = re.sub(r"[^a-z0-9\-]+", "-", raw_grp).strip("-")[:60] or None

    return {
        "relevant": bool(it.get("relevant", True)),
        "title_es": clean_text(str(it.get("title_es") or ""), 200),
        "summary_es": clean_text(str(it.get("summary_es") or ""), 500),
        "category": cat if cat in CATEGORIES else "OTHER",
        "bilateral_tag": bil if bil in BILATERAL else "NONE",
        "sentiment_score": round(_num(it.get("sentiment_score"), -1, 1, 0.0), 2),
        "alert_level": ALERT_MAP[alert],
        "place": it.get("place"),
        "lat": lat,
        "lon": lon,
        "match_event_id": match_id,
        "event_group_key": grp_key,
        "event_title_es": clean_text(str(it.get("event_title_es") or it.get("title_es") or ""), 140),
        "event_summary_es": clean_text(str(it.get("event_summary_es") or it.get("summary_es") or ""), 700),
        "adds_new_info": bool(it.get("adds_new_info", True)),
    }


def classify_batch(batch: list[dict], active_events: list[dict]) -> tuple[dict[str, dict], str]:
    compact_events = [
        {
            "id": ev.get("id"),
            "event_code": ev.get("event_code"),
            "title": ev.get("title"),
            "summary": (ev.get("summary") or "")[:240],
            "category": ev.get("category"),
            "bilateral_tag": ev.get("bilateral_tag"),
            "place": ev.get("place"),
        }
        for ev in active_events[:25]
    ]
    payload = json.dumps(
        {
            "active_events": compact_events,
            "items": [
                {"id": a["url_hash"], "source": a["source"], "title": a["title"], "snippet": a["snippet"]}
                for a in batch
            ],
        },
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


def build_row(article: dict, ai: dict, provider: str, event_id: int | None = None) -> dict:
    final_title = ai["title_es"] or article["title"]
    grp_key = ai.get("event_group_key") or cluster_key(final_title)
    return {
        "source": article["source"],
        "url": article["url"],
        "url_hash": article["url_hash"],
        "title": final_title,
        "summary": ai["summary_es"] or article["snippet"],
        "published_at": article["published_at"],
        "lang": article["lang"],
        "category": ai["category"],
        "bilateral_tag": ai["bilateral_tag"],
        "sentiment_score": ai["sentiment_score"],
        "alert_level": ai["alert_level"],
        "is_relevant": ai["relevant"],
        "event_id": event_id,
        "feed_channel": (
            "DPRK_STATE"
            if (
                article.get("channel") == "DPRK_STATE"
                or any(k in article["source"].lower() for k in ("kcna", "rodong"))
                or bool(DPRK_OFFICIAL_RE.search(f"{article['title']} {article.get('snippet', '')} {final_title}"))
            )
            else "EXTERNAL"
        ),
        "ai_meta": {
            "provider": provider,
            "title_original": article["title"],
            "place": ai["place"],
            "lat": ai["lat"],
            "lon": ai["lon"],
            "cluster_key": cluster_key(final_title),
            "event_key": grp_key,
            "event_title_es": ai.get("event_title_es") or final_title,
            "adds_new_info": ai.get("adds_new_info", True),
        },
    }


def reconcile_and_link_events(sb, paired_items: list[tuple[dict, dict]], active_events: list[dict]) -> list[dict]:
    """
    Agrupa artículos relevantes en sucesos existentes o nuevos:
    - Si coincide con un suceso activo o del mismo lote, enlaza `event_id` y actualiza `summary` si `adds_new_info` es True.
    - Si es una contestación de otro actor o hecho distinto, crea su propio suceso en `events`.
    """
    rows: list[dict] = []
    if DRY_RUN or sb is None:
        for art, ai in paired_items:
            rows.append(build_row(art, ai, ai.get("_provider", "dry"), event_id=ai.get("match_event_id")))
        return rows

    events_by_id: dict[int, dict] = {}
    events_by_code: dict[str, dict] = {}
    for ev in active_events:
        if ev.get("id") is not None:
            eid = int(ev["id"])
            events_by_id[eid] = ev
            if ev.get("event_code"):
                events_by_code[str(ev["event_code"])] = ev

    batch_created_by_key: dict[str, int] = {}

    def _create_event(art: dict, ai: dict) -> int | None:
        base_title = ai.get("event_title_es") or ai.get("title_es") or art["title"]
        base_summary = ai.get("event_summary_es") or ai.get("summary_es") or art.get("snippet") or ""
        grp = ai.get("event_group_key") or cluster_key(base_title)
        short_hash = hashlib.sha256(f"{grp}:{art['url_hash']}".encode()).hexdigest()[:4].upper()
        ev_code = f"EVT-{short_hash}"

        payload = {
            "event_code": ev_code,
            "title": clean_text(base_title, 160),
            "summary": clean_text(base_summary, 800),
            "category": ai["category"],
            "bilateral_tag": ai["bilateral_tag"],
            "sentiment_score": ai["sentiment_score"],
            "alert_level": int(ai["alert_level"]),
            "place": clean_text(str(ai["place"]), 120) if ai.get("place") else None,
            "lat": ai.get("lat"),
            "lon": ai.get("lon"),
            "first_seen_at": art["published_at"],
            "last_updated_at": art["published_at"],
            "source_count": 1,
        }
        try:
            res = sb.table("events").insert(payload).execute()
            created = (res.data or [None])[0]
            if created and created.get("id") is not None:
                eid = int(created["id"])
                events_by_id[eid] = created
                return eid
        except Exception as exc:
            log.warning("No se pudo crear suceso en `events`: %s", exc)
        return None

    def _update_existing_event(eid: int, art: dict, ai: dict) -> None:
        ev = events_by_id.get(eid)
        if not ev:
            return
        cur_count = int(ev.get("source_count") or 1) + 1
        cur_alert = max(int(ev.get("alert_level") or 0), int(ai["alert_level"]))
        prev_sent = float(ev.get("sentiment_score") or 0.0)
        new_sent = round(((prev_sent * (cur_count - 1)) + float(ai["sentiment_score"])) / cur_count, 2)
        new_sent = max(-0.85, min(0.85, new_sent))

        update_data: dict = {
            "source_count": cur_count,
            "alert_level": cur_alert,
            "sentiment_score": new_sent,
            "last_updated_at": art["published_at"],
        }

        if ai.get("adds_new_info") and ai.get("event_summary_es"):
            candidate_sum = clean_text(ai["event_summary_es"], 850)
            old_sum = (ev.get("summary") or "").strip()
            if candidate_sum and candidate_sum.lower() not in old_sum.lower():
                update_data["summary"] = candidate_sum if len(candidate_sum) >= len(old_sum) else clean_text(f"{old_sum} {candidate_sum}", 850)

        try:
            res = sb.table("events").update(update_data).eq("id", eid).execute()
            if res.data:
                events_by_id[eid] = res.data[0]
            else:
                ev.update(update_data)
        except Exception as exc:
            log.warning("No se pudo actualizar suceso #%s: %s", eid, exc)

    for art, ai in paired_items:
        provider = ai.get("_provider", "ai")
        if not ai.get("relevant", True):
            rows.append(build_row(art, ai, provider, event_id=None))
            continue

        target_eid: int | None = None
        match_id = ai.get("match_event_id")
        grp_key = ai.get("event_group_key")

        if match_id and int(match_id) in events_by_id:
            target_eid = int(match_id)
            _update_existing_event(target_eid, art, ai)
        elif grp_key and grp_key in batch_created_by_key:
            target_eid = batch_created_by_key[grp_key]
            _update_existing_event(target_eid, art, ai)
        else:
            target_eid = _create_event(art, ai)
            if target_eid and grp_key:
                batch_created_by_key[grp_key] = target_eid

        rows.append(build_row(art, ai, provider, event_id=target_eid))

    return rows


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

    active_events = fetch_active_events(sb)
    rows: list[dict] = []
    if new:
        failed_batches = 0
        for i in range(0, len(new), AI_BATCH_SIZE):
            batch = new[i : i + AI_BATCH_SIZE]
            try:
                results, provider = classify_batch(batch, active_events)
            except Exception as exc:
                failed_batches += 1
                log.error("Lote sin clasificar, se reintentará en la próxima ejecución: %s", exc)
                continue
            paired: list[tuple[dict, dict]] = []
            for art in batch:
                ai = results.get(art["url_hash"])
                if ai:
                    ai_copy = dict(ai)
                    ai_copy["_provider"] = provider
                    paired.append((art, ai_copy))
            batch_rows = reconcile_and_link_events(sb, paired, active_events)
            rows.extend(batch_rows)
            if not DRY_RUN and sb is not None and batch_rows:
                insert_rows(sb, batch_rows)
                active_events = fetch_active_events(sb)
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
            for r in rows:
                print(json.dumps(r, ensure_ascii=False, indent=2))
        elif rows:
            insert_rows(sb, rows)
            run["inserted"] = len(rows)
            log.info("Insertados/sincronizados %d en news_wire", len(rows))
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

    if not DRY_RUN and sb is not None:
        try:
            recent_ext = (
                sb.table("news_wire")
                .select("id, title, summary, ai_meta")
                .eq("feed_channel", "EXTERNAL")
                .order("published_at", desc=True)
                .limit(200)
                .execute()
            )
            promote_ids = []
            for item in recent_ext.data or []:
                meta = item.get("ai_meta") or {}
                blob = f"{item.get('title', '')} {item.get('summary', '')} {meta.get('title_original', '')}"
                if DPRK_OFFICIAL_RE.search(blob):
                    promote_ids.append(item["id"])
            for i in range(0, len(promote_ids), 50):
                sb.table("news_wire").update({"feed_channel": "DPRK_STATE"}).in_("id", promote_ids[i : i + 50]).execute()
            if promote_ids:
                log.info("Enrutados %d despachos KCNA/Rodong existentes a DPRK_STATE", len(promote_ids))
        except Exception as exc:
            log.warning("No se pudo reclasificar despachos oficiales existentes: %s", exc)

    try:
        recent_for_match = rows
        if not recent_for_match and not DRY_RUN and sb is not None:
            recent_res = sb.table("news_wire").select("title, summary, published_at, url").order("published_at", desc=True).limit(60).execute()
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
