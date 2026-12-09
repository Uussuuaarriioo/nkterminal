#!/usr/bin/env python3
"""
RPDC Terminal - Motor de ingesta v0.2
RSS + GDELT  ->  IA (Gemini / Groq con fallback)  ->  Supabase `news_wire` + `geo_events`

Uso local:
    cp .env.example .env   # rellena las claves
    DRY_RUN=1 python ingest.py     # no escribe en la BD, solo imprime
    python ingest.py               # ejecución real
"""
from __future__ import annotations

import hashlib
import html
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timezone
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import feedparser
import requests

try:  # .env solo para uso local; en GitHub Actions vienen de los secrets
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("ingest")

# --------------------------------------------------------------------------
# CONFIGURACIÓN
# --------------------------------------------------------------------------
# filter=True -> feed generalista: solo pasan items con palabras clave de RPDC.
# OJO: verifica que estas URLs siguen vivas antes de fiarte (los medios las cambian).
FEEDS = [
    {"name": "Yonhap NK", "url": "https://en.yna.co.kr/RSS/nk.xml", "filter": False},
    {"name": "Yonhap", "url": "https://en.yna.co.kr/RSS/news.xml", "filter": True},
    {"name": "Daily NK", "url": "https://www.dailynk.com/english/feed/", "filter": False},
    # 38 North devuelve 403 (bloquea bots). Descomenta si algún día lo permiten:
    # {"name": "38 North", "url": "https://www.38north.org/feed/", "filter": False},
    # {"name": "KCNA Watch", "url": "<añade aquí el feed que verifiques>", "filter": False},
]

# GDELT DOC 2.0. Límite oficial: ~1 petición cada 5 s.
GDELT_QUERIES = [
    ("GDELT NK-China", '("North Korea" OR DPRK OR Pyongyang) (China OR Beijing OR Chinese)'),
    ("GDELT NK", '("North Korea" OR DPRK OR Pyongyang) (missile OR launch OR sanctions OR Kim)'),
]
GDELT_TIMESPAN = os.getenv("GDELT_TIMESPAN", "3h")  # solapa con ejecuciones anteriores; el dedupe evita repetidos

KEYWORDS = re.compile(
    r"north korea|dprk|pyongyang|kim jong|korean peninsula|kcna|북한|조선",
    re.IGNORECASE,
)

MAX_NEW_PER_RUN = int(os.getenv("MAX_NEW_PER_RUN", "40"))  # protege la cuota gratuita de IA
AI_BATCH_SIZE = 8
AI_ORDER = [p.strip() for p in os.getenv("AI_ORDER", "gemini,groq").split(",") if p.strip()]
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-120b")
DRY_RUN = os.getenv("DRY_RUN") == "1"
HTTP_TIMEOUT = 20
UA = {"User-Agent": "rpdc-terminal/0.2 (+osint research; contact via repo)"}
BROWSER_UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept": "application/rss+xml, application/xml, text/xml, */*",
}

CATEGORIES = {
    "MILITARY", "DIPLOMACY", "ECONOMY", "TRADE", "SANCTIONS",
    "POLITICS_INTERNAL", "HUMAN_RIGHTS", "OTHER",
}
BILATERAL = {"CN", "RU", "US", "KR", "JP", "UN", "NONE"}
# alert_level como entero 0-3. Si tu columna es texto/enum, cambia ALERT_MAP.
ALERT_MAP = {0: 0, 1: 1, 2: 2, 3: 3}

SYSTEM_PROMPT = """Eres analista OSINT especializado en Corea del Norte (RPDC).
Recibes una lista JSON de artículos (id, source, title, snippet), en cualquier idioma.
Devuelve SOLO un objeto JSON con la forma {"items":[...]}, un elemento por artículo, con:
- id: el mismo id recibido
- relevant: true si trata realmente de la RPDC o de sus relaciones exteriores/economía/seguridad; false si es ruido
- title_es: título traducido al español (máx. 160 caracteres)
- summary_es: resumen factual en español, 1-2 frases, sin opinión
- category: una de MILITARY, DIPLOMACY, ECONOMY, TRADE, SANCTIONS, POLITICS_INTERNAL, HUMAN_RIGHTS, OTHER
- bilateral_tag: país/actor externo principal de la noticia: CN, RU, US, KR, JP, UN o NONE
- sentiment_score: número de -1.0 a 1.0 (-1 = hostil/escalada, 0 = neutro, 1 = cooperación/distensión)
- alert_level: entero 0 a 3 (0 = informativo, 1 = a vigilar, 2 = relevante, 3 = crítico: lanzamiento de misil, prueba nuclear, incidente armado)
- place: lugar donde OCURRE el hecho (no donde se informa ni la sede del medio), en inglés, ej. "Pyongyang"; null si no hay lugar concreto o es un resumen/boletín
- lat, lon: coordenadas decimales aproximadas de ese lugar, o null si place es null o no estás seguro
No inventes datos que no estén en el título o el snippet."""


# --------------------------------------------------------------------------
# UTILIDADES
# --------------------------------------------------------------------------
_TRACKING = {"fbclid", "gclid", "ref", "ref_src", "cmpid", "mc_cid", "mc_eid"}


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


def clean_text(raw: str, limit: int = 600) -> str:
    text = re.sub(r"<[^>]+>", " ", raw or "")
    text = html.unescape(re.sub(r"\s+", " ", text)).strip()
    return text[:limit]


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_article(source: str, url: str, title: str, snippet: str, published_iso: str | None, lang: str | None):
    url = normalize_url(url)
    return {
        "source": source,
        "url": url,
        "url_hash": url_hash(url),
        "title": clean_text(title, 300),
        "snippet": clean_text(snippet),
        "published_at": published_iso or utcnow_iso(),
        "lang": lang,
    }


# --------------------------------------------------------------------------
# FUENTES
# --------------------------------------------------------------------------
def fetch_rss(feed: dict) -> list[dict]:
    r = requests.get(feed["url"], headers=BROWSER_UA, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    parsed = feedparser.parse(r.content)
    out = []
    for e in parsed.entries:
        link, title = e.get("link"), e.get("title")
        if not link or not title:
            continue
        snippet = e.get("summary", "") or ""
        if feed["filter"] and not KEYWORDS.search(f"{title} {snippet}"):
            continue
        ts = e.get("published_parsed") or e.get("updated_parsed")
        pub = datetime(*ts[:6], tzinfo=timezone.utc).isoformat() if ts else None
        out.append(make_article(feed["name"], link, title, snippet, pub, None))
    return out


def fetch_gdelt(name: str, query: str) -> list[dict]:
    params = {
        "query": query,
        "mode": "ArtList",
        "format": "json",
        "maxrecords": 75,
        "sort": "DateDesc",
        "timespan": GDELT_TIMESPAN,
    }
    r = None
    for wait in (0, 15, 30):  # GDELT limita fuerte: reintenta esperando
        if wait:
            log.info("GDELT 429, espero %ds y reintento", wait)
            time.sleep(wait)
        r = requests.get("https://api.gdeltproject.org/api/v2/doc/doc", params=params, headers=BROWSER_UA, timeout=HTTP_TIMEOUT)
        if r.status_code != 429:
            break
    r.raise_for_status()
    try:
        data = r.json()
    except ValueError:  # GDELT devuelve texto plano cuando la query es inválida o hay límite
        raise RuntimeError(f"GDELT respuesta no JSON: {r.text[:200]!r}")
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
    """Devuelve (articulos, estado_por_fuente). Una fuente caída no tumba el resto."""
    articles: list[dict] = []
    sources: dict[str, dict] = {}

    def record(name: str, fn, *args) -> None:
        try:
            got = fn(*args)
            log.info("%-18s %3d items", name, len(got))
            articles.extend(got)
            sources[name] = {"ok": True, "items": len(got)}
        except Exception as exc:
            log.warning("%s falló: %s", name, exc)
            sources[name] = {"ok": False, "items": 0, "error": str(exc)[:200]}

    for feed in FEEDS:
        record(feed["name"], fetch_rss, feed)
    gdelt_queries = [] if os.getenv("ENABLE_GDELT", "1") == "0" else GDELT_QUERIES
    for i, (name, query) in enumerate(gdelt_queries):
        if i:
            time.sleep(8)  # respeta el límite de GDELT
        record(name, fetch_gdelt, name, query)
    return articles, sources


# --------------------------------------------------------------------------
# SUPABASE
# --------------------------------------------------------------------------
def get_supabase():
    from supabase import create_client

    url, key = os.getenv("SUPABASE_URL"), os.getenv("SUPABASE_SERVICE_KEY")
    if not url or not key:
        sys.exit("Faltan SUPABASE_URL / SUPABASE_SERVICE_KEY")
    return create_client(url, key)


def filter_existing(sb, articles: list[dict]) -> list[dict]:
    """Quita los ya guardados ANTES de gastar cuota de IA."""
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


def build_geo_payloads(sb, rows: list[dict]) -> list[dict]:
    """Construye los registros válidos para `geo_events` a partir de filas con coordenadas."""
    candidates: list[tuple[dict, str, float, float]] = []
    for r in rows:
        if not r.get("is_relevant"):
            continue
        meta = r.get("ai_meta") or {}
        place = meta.get("place")
        lat = meta.get("lat")
        lon = meta.get("lon")
        if place and lat is not None and lon is not None:
            try:
                f_lat, f_lon = float(lat), float(lon)
            except (TypeError, ValueError):
                continue
            if -90.0 <= f_lat <= 90.0 and -180.0 <= f_lon <= 180.0:
                candidates.append((r, clean_text(str(place), 120), f_lat, f_lon))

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
    """Inserta en `geo_events` los artículos insertados que tengan coordenadas válidas."""
    payloads = build_geo_payloads(sb, rows)
    if not payloads:
        return 0
    for i in range(0, len(payloads), 50):
        sb.table("geo_events").insert(payloads[i : i + 50]).execute()
    return len(payloads)


# --------------------------------------------------------------------------
# IA: Gemini -> Groq (fallback)
# --------------------------------------------------------------------------
def _post_with_retry(url: str, **kw) -> requests.Response:
    for attempt in range(2):
        r = requests.post(url, timeout=60, **kw)
        if r.status_code == 429 and attempt == 0:
            time.sleep(15)
            continue
        if not r.ok:  # incluye el mensaje real del proveedor para poder diagnosticar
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
        body["reasoning_effort"] = "low"  # más rápido y barato para clasificar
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
    """Nunca confíes en la salida del LLM: fuerza valores válidos."""
    cat = str(it.get("category", "OTHER")).upper()
    bil = str(it.get("bilateral_tag", "NONE")).upper()
    alert = int(round(_num(it.get("alert_level"), 0, 3, 0)))
    lat, lon = it.get("lat"), it.get("lon")
    lat = _num(lat, -90, 90, None) if lat is not None else None
    lon = _num(lon, -180, 180, None) if lon is not None else None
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
    }


def classify_batch(batch: list[dict]) -> tuple[dict[str, dict], str]:
    payload = json.dumps(
        [{"id": a["url_hash"], "source": a["source"], "title": a["title"], "snippet": a["snippet"]} for a in batch],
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


# --------------------------------------------------------------------------
# PIPELINE
# --------------------------------------------------------------------------
def build_row(article: dict, ai: dict, provider: str) -> dict:
    return {
        "source": article["source"],
        "url": article["url"],
        "url_hash": article["url_hash"],
        "title": ai["title_es"] or article["title"],
        "summary": ai["summary_es"] or article["snippet"],
        "published_at": article["published_at"],
        "lang": article["lang"],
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
        },
    }


def log_run(sb, run: dict) -> None:
    """Latido: guarda una fila por ejecución en ingest_runs. Nunca rompe la ejecución."""
    if DRY_RUN or sb is None:
        return
    try:
        sb.table("ingest_runs").insert(run).execute()
    except Exception as exc:
        log.warning("No pude registrar la ejecución en ingest_runs: %s", exc)


def run_pipeline(sb, run: dict) -> None:
    articles, sources = collect_articles()
    run["sources"] = sources
    failed_sources = [n for n, st in sources.items() if not st["ok"]]
    if sources and len(failed_sources) == len(sources):
        run["status"], run["error"] = "error", "Ninguna fuente respondió"
        log.error(run["error"])
        return
    if failed_sources:
        run["status"] = "partial"

    unique = list({a["url_hash"]: a for a in articles}.values())  # dedupe dentro de la ejecución
    run["seen"] = len(unique)
    log.info("Recolectados %d, únicos %d", len(articles), len(unique))

    new = unique if DRY_RUN else filter_existing(sb, unique)
    new.sort(key=lambda a: a["published_at"], reverse=True)
    run["new_found"] = len(new)
    if len(new) > MAX_NEW_PER_RUN:
        log.info("Limito a %d de %d nuevos (el resto entra en la siguiente ejecución)", MAX_NEW_PER_RUN, len(new))
        new = new[:MAX_NEW_PER_RUN]
    if not new:
        log.info("Nada nuevo")
        return

    rows: list[dict] = []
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
            if ai:  # si la IA omitió un item, no se guarda y se reintenta luego
                rows.append(build_row(art, ai, provider))
        time.sleep(2)  # cortesía con el rate limit gratuito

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
        geo_preview = build_geo_payloads(sb, rows)
        if geo_preview:
            print("--- GEO_EVENTS PREVIEW ---")
            for g in geo_preview:
                print(json.dumps(g, ensure_ascii=False, indent=2))
    elif rows:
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
        sys.exit(1)  # que GitHub Actions marque el run en rojo


if __name__ == "__main__":
    main()