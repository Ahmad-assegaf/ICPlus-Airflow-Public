"""Modul pembantu bersama untuk pipeline berita AI -> Neon DB (public.alfin_berita_ai).

Berisi parser HTML pure Python stdlib, koneksi Neon DB (Variable -> env fallback),
pembersih teks/tanggal, rule-based NLP enrichment, dan batch UPSERT PostgreSQL.
"""

from __future__ import annotations

import os
import re
import time
from datetime import date, datetime
from html.parser import HTMLParser
from zoneinfo import ZoneInfo

JAKARTA = ZoneInfo("Asia/Jakarta")
TARGET_BULAN_MUNDUR = 5

KAMUS_TOPIK = {
    "Technology": [
        "ai", "artificial intelligence", "kecerdasan buatan", "machine learning",
        "algoritma", "model bahasa", "llm", "neural network", "deep learning",
    ],
    "Infrastructure": [
        "data center", "pusat data", "cloud", "server", "gpu", "nvidia",
        "komputasi", "jaringan", "infrastruktur", "compute", "chips", "semiconductor",
    ],
    "Energy": [
        "air", "listrik", "pln", "energi", "karbon", "pembangkit", "jatiluhur",
        "ramah lingkungan", "emisi", "energy", "power", "nuclear", "grid", "emission",
    ],
    "Investment": [
        "investasi", "triliun", "miliar", "dana", "saham", "startup", "akuisisi",
        "proyek", "investor", "ekonomi", "investment", "funding", "billion",
        "million", "acquisition", "valuation",
    ],
    "Generative AI & LLM": [
        "llm", "large language model", "genai", "generative ai", "chatgpt",
        "gemini", "claude", "llama", "hugging face", "mistral", "prompt",
    ],
    "AI Hardware & Chips": [
        "gpu", "nvidia", "amd", "tpu", "chip", "semiconductor",
        "tensor", "silicon", "perangkat keras ai",
    ],
    "Data Center & Cloud": [
        "data center", "pusat data", "aws", "azure", "google cloud",
        "cloud computing", "komputasi awan", "server", "hosting",
    ],
    "AI Regulation & Ethics": [
        "regulasi", "undang-undang", "etika", "bias ai", "hak cipta",
        "legalitas", "kebijakan", "keamanan data", "privasi", "reputasi",
    ],
    "Cyber Security in AI": [
        "ransomware", "hacker", "peretas", "malware", "phishing",
        "kebocoran data", "serangan siber", "cyber threat",
    ],
}

KAMUS_LISENSI = {
    "Open Source": [
        "open source", "llama", "hugging face", "mistral", "sumber terbuka",
        "gratis", "komunitas", "open-source", "open weights",
    ],
    "Komersil": [
        "chatgpt", "openai", "gemini", "claude", "berbayar", "langganan",
        "lisensi", "microsoft", "aws", "google cloud", "anthropic", "enterprise",
    ],
}

UPSERT_NEWS_SQL = """
    INSERT INTO public.alfin_berita_ai (
        judul,
        tanggal,
        link,
        gambar,
        isi_berita,
        sumber,
        kategori_bisnis,
        ringkasan_ai,
        teknologi_dibahas,
        kategori_lisensi,
        skor_relevansi_it,
        waktu_scrape
    ) VALUES (
        %(judul)s,
        %(tanggal)s,
        %(link)s,
        %(gambar)s,
        %(isi_berita)s,
        %(sumber)s,
        %(kategori_bisnis)s,
        %(ringkasan_ai)s,
        CAST(%(teknologi_dibahas)s AS text[]),
        %(kategori_lisensi)s,
        %(skor_relevansi_it)s,
        %(waktu_scrape)s
    )
    ON CONFLICT (link) DO UPDATE SET
        judul = EXCLUDED.judul,
        tanggal = EXCLUDED.tanggal,
        gambar = EXCLUDED.gambar,
        isi_berita = EXCLUDED.isi_berita,
        sumber = EXCLUDED.sumber,
        kategori_bisnis = EXCLUDED.kategori_bisnis,
        ringkasan_ai = EXCLUDED.ringkasan_ai,
        teknologi_dibahas = EXCLUDED.teknologi_dibahas,
        kategori_lisensi = EXCLUDED.kategori_lisensi,
        skor_relevansi_it = EXCLUDED.skor_relevansi_it,
        waktu_scrape = EXCLUDED.waktu_scrape
"""


# ---------------------------------------------------------------------------
# Mini HTML DOM Parser (Pure Python Stdlib)
# ---------------------------------------------------------------------------
class _MiniNode:
    __slots__ = ("tag", "attrs", "contents")

    def __init__(self, tag: str, attrs: dict[str, str]) -> None:
        self.tag = tag
        self.attrs = attrs
        self.contents: list = []

    def get(self, key: str, default=None):
        return self.attrs.get(key, default)

    @property
    def text(self) -> str:
        out: list[str] = []

        def _walk(node: _MiniNode) -> None:
            for child in node.contents:
                if isinstance(child, str):
                    out.append(child)
                elif child.tag not in ("script", "style"):
                    _walk(child)

        _walk(self)
        return "".join(out)

    def _matches(self, name=None, attrs=None, class_=None, href=None, string=None) -> bool:
        if name is not None:
            if isinstance(name, (list, tuple, set)):
                if self.tag not in name:
                    return False
            elif self.tag != name:
                return False
        if href is True and "href" not in self.attrs:
            return False
        if class_ is not None:
            cls_val = self.attrs.get("class", "")
            cls_tokens = cls_val.split()
            if isinstance(class_, re.Pattern):
                if not any(class_.search(t) for t in cls_tokens) and not class_.search(cls_val):
                    return False
            elif isinstance(class_, str):
                if class_ not in cls_tokens:
                    return False
        if attrs:
            for k, v in attrs.items():
                actual = self.attrs.get(k)
                if actual is None:
                    return False
                if isinstance(v, re.Pattern):
                    if not v.search(actual):
                        return False
                elif actual != v:
                    return False
        if string is not None:
            t = self.text
            if isinstance(string, re.Pattern):
                if not string.search(t):
                    return False
            elif string not in t:
                return False
        return True

    def find_all(self, name=None, attrs=None, class_=None, href=None, string=None) -> list[_MiniNode]:
        results: list[_MiniNode] = []

        def _walk(node: _MiniNode) -> None:
            for child in node.contents:
                if isinstance(child, _MiniNode):
                    if child._matches(name=name, attrs=attrs, class_=class_, href=href, string=string):
                        results.append(child)
                    _walk(child)

        _walk(self)
        return results

    def find(self, name=None, attrs=None, class_=None, href=None, string=None) -> _MiniNode | None:
        def _walk(node: _MiniNode) -> _MiniNode | None:
            for child in node.contents:
                if isinstance(child, _MiniNode):
                    if child._matches(name=name, attrs=attrs, class_=class_, href=href, string=string):
                        return child
                    found = _walk(child)
                    if found is not None:
                        return found
            return None

        return _walk(self)


class _MiniDOMParser(HTMLParser):
    VOID_TAGS = {
        "area", "base", "br", "col", "embed", "hr", "img",
        "input", "link", "meta", "param", "source", "track", "wbr",
    }

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root = _MiniNode("[document]", {})
        self.stack: list[_MiniNode] = [self.root]

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        attr_map = {k.lower(): (v if v is not None else "") for k, v in attrs}
        node = _MiniNode(tag, attr_map)
        self.stack[-1].contents.append(node)
        if tag not in self.VOID_TAGS:
            self.stack.append(node)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        attr_map = {k.lower(): (v if v is not None else "") for k, v in attrs}
        self.stack[-1].contents.append(_MiniNode(tag, attr_map))

    def handle_data(self, data: str) -> None:
        self.stack[-1].contents.append(data)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in self.VOID_TAGS:
            return
        for i in range(len(self.stack) - 1, 0, -1):
            if self.stack[i].tag == tag:
                del self.stack[i:]
                break


def parse_html(html_text: str) -> _MiniNode:
    parser = _MiniDOMParser()
    parser.feed(html_text)
    parser.close()
    return parser.root


# ---------------------------------------------------------------------------
# Helper Koneksi Neon DB (Airflow Variable -> Env .env Server Fallback)
# ---------------------------------------------------------------------------
def _normalize_pg_url(val: str) -> str:
    val = val.strip()
    if val.startswith("postgres://"):
        return "postgresql+psycopg2://" + val[len("postgres://"):]
    if val.startswith("postgresql://"):
        return "postgresql+psycopg2://" + val[len("postgresql://"):]
    return val


def resolve_db_url():
    from sqlalchemy.engine import URL

    try:
        from airflow.sdk import Variable

        for var_name in ("SECTOR_GROWTH_DB_URL", "NEWS_PIPELINE_DB_URL"):
            try:
                val = Variable.get(var_name, default=None)
                if val:
                    return _normalize_pg_url(val)
            except Exception:
                pass
    except Exception:
        pass

    for env_name in ("SECTOR_GROWTH_DB_URL", "NEWS_PIPELINE_DB_URL", "DATABASE_URL"):
        val = os.getenv(env_name)
        if val:
            return _normalize_pg_url(val)

    db_host = os.getenv("POSTGRES_HOST")
    db_name = os.getenv("POSTGRES_DB")
    db_user = os.getenv("POSTGRES_USER")
    db_pass = os.getenv("POSTGRES_PASSWORD")
    if all([db_host, db_name, db_user, db_pass]):
        return URL.create(
            drivername="postgresql+psycopg2",
            username=db_user,
            password=db_pass,
            host=db_host,
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=db_name,
            query={"sslmode": os.getenv("POSTGRES_SSLMODE", "require")},
        )

    raise ValueError(
        "Koneksi Neon DB belum diatur! Set env/Variable 'SECTOR_GROWTH_DB_URL' "
        "(atau 'NEWS_PIPELINE_DB_URL' / 'DATABASE_URL' / 'POSTGRES_*')."
    )


def get_engine_with_retry(max_retries: int = 5):
    from sqlalchemy import create_engine, text

    engine = create_engine(
        resolve_db_url(),
        connect_args={"connect_timeout": 20},
        pool_pre_ping=True,
    )
    for attempt in range(1, max_retries + 1):
        try:
            print(f"Mencoba koneksi ke Neon DB ({attempt}/{max_retries})...")
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            print("Koneksi Neon berhasil!")
            return engine
        except Exception as exc:
            print(f"Koneksi gagal: {exc}")
            if attempt == max_retries:
                engine.dispose()
                raise
            wait_sec = 10 * attempt
            print(f"Mencoba kembali dalam {wait_sec} detik...")
            time.sleep(wait_sec)


def get_existing_links(sumber: str) -> set[str]:
    from sqlalchemy import text

    engine = get_engine_with_retry()
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT link
                    FROM public.alfin_berita_ai
                    WHERE sumber = :sumber
                      AND link IS NOT NULL
                    """
                ),
                {"sumber": sumber},
            ).fetchall()
        links = {row[0] for row in rows}
        print(f"Ditemukan {len(links)} artikel {sumber} lama di Neon DB.")
        return links
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# Helper Teks, Tanggal, NLP Enrichment & UPSERT
# ---------------------------------------------------------------------------
def bersihkan_teks_id(teks: str) -> str:
    teks = re.sub(r"(?i)baca juga:?.*?(?=\n|$)", "", teks)
    teks = re.sub(r"(?i)scroll to (?:resume|continue with) content", "", teks)
    teks = re.sub(r"(?i)simak video:?.*?(?=\n|$)", "", teks)
    teks = re.sub(r"(?i)adverst?isement", "", teks)
    return re.sub(r"\s+", " ", teks).strip()


def bersihkan_teks_en(teks: str) -> str:
    teks = re.sub(r"(?i)read more", "", teks)
    teks = re.sub(r"(?i)subscribe", "", teks)
    teks = re.sub(r"(?i)share this", "", teks)
    return re.sub(r"\s+", " ", teks).strip()


def standarisasi_tanggal_id(tgl_str: str | None) -> tuple[datetime, str]:
    kamus_bulan = {
        "jan": 1, "januari": 1, "feb": 2, "februari": 2,
        "mar": 3, "maret": 3, "apr": 4, "april": 4, "mei": 5,
        "jun": 6, "juni": 6, "jul": 7, "juli": 7,
        "agu": 8, "agustus": 8, "sep": 9, "september": 9,
        "okt": 10, "oktober": 10, "nov": 11, "november": 11,
        "des": 12, "desember": 12,
    }
    sekarang = datetime.now()
    if not tgl_str:
        return sekarang, sekarang.strftime("%Y-%m-%d")

    tgl_str = tgl_str.lower().strip()
    pola_meta = re.search(r"(\d{4})[/-](\d{1,2})[/-](\d{1,2})", tgl_str)
    if pola_meta:
        try:
            dt = datetime(int(pola_meta.group(1)), int(pola_meta.group(2)), int(pola_meta.group(3)))
            return dt, dt.strftime("%Y-%m-%d")
        except ValueError:
            pass

    pola_teks = re.search(r"(\d{1,2})\s+([a-z]+)\s+(\d{4})", tgl_str)
    if pola_teks:
        hari, kata_bulan, tahun = int(pola_teks.group(1)), pola_teks.group(2), int(pola_teks.group(3))
        angka_bulan = kamus_bulan.get(kata_bulan) or kamus_bulan.get(kata_bulan[:3], 1)
        try:
            dt = datetime(tahun, angka_bulan, hari)
            return dt, dt.strftime("%Y-%m-%d")
        except ValueError:
            pass

    return sekarang, sekarang.strftime("%Y-%m-%d")


def standarisasi_tanggal_en(tgl_str: str | None) -> tuple[datetime, str]:
    kamus_bulan = {
        "jan": 1, "january": 1, "feb": 2, "february": 2,
        "mar": 3, "march": 3, "apr": 4, "april": 4, "may": 5,
        "jun": 6, "june": 6, "jul": 7, "july": 7,
        "aug": 8, "august": 8, "sep": 9, "september": 9,
        "oct": 10, "october": 10, "nov": 11, "november": 11,
        "dec": 12, "december": 12,
    }
    sekarang = datetime.now()
    if not tgl_str:
        return sekarang, sekarang.strftime("%Y-%m-%d")

    tgl_str = str(tgl_str).lower().strip()
    pola_teks = re.search(
        r"([a-z]+)\s+(\d{1,2}),?\s+(\d{4})|(\d{1,2})\s+([a-z]+)\s+(\d{4})",
        tgl_str,
    )
    if pola_teks:
        if pola_teks.group(1):
            kata_bulan, hari, tahun = pola_teks.group(1), int(pola_teks.group(2)), int(pola_teks.group(3))
        else:
            hari, kata_bulan, tahun = int(pola_teks.group(4)), pola_teks.group(5), int(pola_teks.group(6))
        angka_bulan = kamus_bulan.get(kata_bulan) or kamus_bulan.get(kata_bulan[:3], 1)
        try:
            dt = datetime(tahun, angka_bulan, hari)
            return dt, dt.strftime("%Y-%m-%d")
        except ValueError:
            pass

    pola_iso = re.search(r"(\d{4})-(\d{2})-(\d{2})", tgl_str)
    if pola_iso:
        try:
            dt = datetime(int(pola_iso.group(1)), int(pola_iso.group(2)), int(pola_iso.group(3)))
            return dt, dt.strftime("%Y-%m-%d")
        except ValueError:
            pass

    return sekarang, sekarang.strftime("%Y-%m-%d")


def _parse_iso_date(val: str | None) -> date | None:
    if not val:
        return None
    m = re.search(r"(\d{4})-(\d{1,2})-(\d{1,2})", str(val))
    if not m:
        return None
    try:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def _proses_rule_based_nlp(isi_teks: str) -> dict:
    if not isi_teks:
        return {"topik_dibahas": [], "kategori_lisensi": "Tidak Diketahui", "skor_relevansi_it": 0}

    teks_lower = str(isi_teks).lower()
    topik_ditemukan = [
        topik for topik, kata_kunci in KAMUS_TOPIK.items()
        if any(k in teks_lower for k in kata_kunci)
    ]

    skor_open = sum(teks_lower.count(k) for k in KAMUS_LISENSI["Open Source"])
    skor_komersil = sum(teks_lower.count(k) for k in KAMUS_LISENSI["Komersil"])

    if skor_open > skor_komersil:
        lisensi = "Open Source"
    elif skor_komersil > skor_open:
        lisensi = "Komersil"
    elif skor_open > 0:
        lisensi = "Campuran"
    else:
        lisensi = "Tidak Diketahui"

    skor = sum(teks_lower.count(k) for k in KAMUS_TOPIK["Infrastructure"]) * 10
    skor += sum(teks_lower.count(k) for k in KAMUS_TOPIK["Technology"]) * 5
    skor = min(skor, 100)

    return {
        "topik_dibahas": topik_ditemukan,
        "kategori_lisensi": lisensi,
        "skor_relevansi_it": skor,
    }


def enrich_news_rows(raw_rows: list[dict], source_label: str) -> list[dict]:
    if not raw_rows:
        print(f"[{source_label}] Tidak ada artikel baru untuk enrichment.")
        return []

    seen: set[str] = set()
    berita_lolos: list[dict] = []

    for berita in raw_rows:
        link = (berita.get("link") or "").strip()
        if not link or link in seen:
            continue
        seen.add(link)

        isi_teks = berita.get("isi_berita", "") or ""
        ringkasan = (
            isi_teks[:250].rsplit(" ", 1)[0] + "..."
            if len(isi_teks) > 250
            else isi_teks
        )
        hasil = _proses_rule_based_nlp(isi_teks)

        if hasil["skor_relevansi_it"] >= 15:
            item = dict(berita)
            item["ringkasan_ai"] = ringkasan
            item["teknologi_dibahas"] = hasil["topik_dibahas"]
            item["kategori_lisensi"] = hasil["kategori_lisensi"]
            item["skor_relevansi_it"] = hasil["skor_relevansi_it"]
            berita_lolos.append(item)

    print(
        f"[{source_label}] Rule-Based NLP selesai: {len(berita_lolos)}/{len(raw_rows)} "
        "artikel lolos filter (skor_relevansi_it >= 15)."
    )
    return berita_lolos


def upsert_news_rows(enriched_rows: list[dict], source_label: str) -> int:
    from psycopg2.extras import execute_batch

    if not enriched_rows:
        print(f"[{source_label}] Tidak ada artikel lolos filter untuk di-UPSERT ke Neon DB.")
        return 0

    now = datetime.now()
    records: list[dict] = []
    seen_links: set[str] = set()

    for baris in enriched_rows:
        link = (baris.get("link") or "").strip()
        if not link or link in seen_links:
            continue
        seen_links.add(link)

        teknologi = baris.get("teknologi_dibahas") or []
        if isinstance(teknologi, str):
            teknologi = [x.strip() for x in teknologi.split(",") if x.strip()]
        elif not isinstance(teknologi, list):
            teknologi = []

        records.append(
            {
                "judul": baris.get("judul", ""),
                "tanggal": _parse_iso_date(baris.get("tanggal")),
                "link": link,
                "gambar": baris.get("gambar", ""),
                "isi_berita": baris.get("isi_berita", ""),
                "sumber": baris.get("sumber", ""),
                "kategori_bisnis": baris.get("kategori_bisnis", ""),
                "ringkasan_ai": baris.get("ringkasan_ai", ""),
                "teknologi_dibahas": [str(item) for item in teknologi],
                "kategori_lisensi": baris.get("kategori_lisensi", ""),
                "skor_relevansi_it": int(baris.get("skor_relevansi_it", 0)),
                "waktu_scrape": now,
            }
        )

    engine = get_engine_with_retry()
    raw_conn = engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            execute_batch(cur, UPSERT_NEWS_SQL, records, page_size=200)
        raw_conn.commit()
        print(f"[{source_label}] UPSERT selesai: {len(records)} berita diproses ke public.alfin_berita_ai.")
        return len(records)
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()
        engine.dispose()