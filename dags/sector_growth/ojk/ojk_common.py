"""Modul pembantu bersama untuk pipeline OJK (Pengumuman & Rancangan Regulasi) -> Neon DB.

100% in-memory, pure Python stdlib (tanpa beautifulsoup4, pandas, python-dotenv),
mendukung pagination ASP.NET __doPostBack dan early stop berbasis link di Neon DB.
"""

from __future__ import annotations

import os
import re
import time
from datetime import date, datetime
from html.parser import HTMLParser
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

JAKARTA = ZoneInfo("Asia/Jakarta")

BASE_URL = "https://www.ojk.go.id"
URL_PENGUMUMAN = f"{BASE_URL}/id/berita-dan-kegiatan/pengumuman/Default.aspx"
URL_REGULASI = f"{BASE_URL}/id/regulasi/otoritas-jasa-keuangan/rancangan-regulasi/Default.aspx"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8,en;q=0.7",
}

INDO_MONTHS = {
    "januari": 1, "februari": 2, "maret": 3, "april": 4,
    "mei": 5, "juni": 6, "juli": 7, "agustus": 8,
    "september": 9, "oktober": 10, "november": 11, "desember": 12,
    "january": 1, "february": 2, "march": 3, "may": 5,
    "june": 6, "july": 7, "august": 8, "october": 10, "december": 12,
    "jan": 1, "feb": 2, "mar": 3, "apr": 4,
    "jun": 6, "jul": 7, "agu": 8, "agt": 8, "ags": 8, "aug": 8,
    "sep": 9, "sept": 9, "okt": 10, "oct": 10, "nov": 11, "des": 12, "dec": 12,
}

MONTH_NAME_PATTERN = "|".join(sorted(INDO_MONTHS.keys(), key=len, reverse=True))

UPSERT_PENGUMUMAN_SQL = """
    INSERT INTO public.ojk_pengumuman (
        tanggal_rilis,
        judul,
        link_halaman,
        isi_teks,
        link_lampiran,
        created_at
    ) VALUES (
        %(tanggal_rilis)s,
        %(judul)s,
        %(link_halaman)s,
        %(isi_teks)s,
        %(link_lampiran)s,
        %(created_at)s
    )
    ON CONFLICT (link_halaman)
    DO UPDATE SET
        tanggal_rilis = COALESCE(EXCLUDED.tanggal_rilis, public.ojk_pengumuman.tanggal_rilis),
        judul = EXCLUDED.judul,
        isi_teks = COALESCE(NULLIF(EXCLUDED.isi_teks, ''), public.ojk_pengumuman.isi_teks),
        link_lampiran = COALESCE(NULLIF(EXCLUDED.link_lampiran, ''), public.ojk_pengumuman.link_lampiran),
        created_at = EXCLUDED.created_at
"""

UPSERT_REGULASI_SQL = """
    INSERT INTO public.ojk_rancangan_regulasi (
        satker,
        tanggal_rilis,
        judul,
        link_halaman,
        isi_teks,
        link_lampiran,
        created_at
    ) VALUES (
        %(satker)s,
        %(tanggal_rilis)s,
        %(judul)s,
        %(link_halaman)s,
        %(isi_teks)s,
        %(link_lampiran)s,
        %(created_at)s
    )
    ON CONFLICT (link_halaman)
    DO UPDATE SET
        satker = COALESCE(NULLIF(EXCLUDED.satker, ''), public.ojk_rancangan_regulasi.satker),
        tanggal_rilis = COALESCE(EXCLUDED.tanggal_rilis, public.ojk_rancangan_regulasi.tanggal_rilis),
        judul = EXCLUDED.judul,
        isi_teks = COALESCE(NULLIF(EXCLUDED.isi_teks, ''), public.ojk_rancangan_regulasi.isi_teks),
        link_lampiran = COALESCE(NULLIF(EXCLUDED.link_lampiran, ''), public.ojk_rancangan_regulasi.link_lampiran),
        created_at = EXCLUDED.created_at
"""


# ---------------------------------------------------------------------------
# Helper Parsing Teks, Tanggal, & HTML (Pure Python Stdlib)
# ---------------------------------------------------------------------------
def clean_text(teks: str | None) -> str:
    if not teks:
        return ""
    cleaned = (
        str(teks)
        .replace("\u200b", "")
        .replace("â€‹", "")
        .replace("â€", "")
        .replace("Â", "")
    )
    return re.sub(r"\s+", " ", cleaned).strip()


def clean_str(val) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def parse_date_flexible(s: str | None) -> date | None:
    s = clean_str(s)
    if not s:
        return None

    # Format: "26 November 2026" atau "26 Nov 2026"
    m = re.search(rf"\b(\d{{1,2}})\s+({MONTH_NAME_PATTERN})\.?\s+(\d{{4}})\b", s, flags=re.IGNORECASE)
    if m:
        month_num = INDO_MONTHS.get(m.group(2).lower())
        if month_num:
            try:
                return date(int(m.group(3)), month_num, int(m.group(1)))
            except ValueError:
                pass

    # Format US/SharePoint: "November 26, 2026" atau "Nov 26 2026"
    m_mdy = re.search(rf"\b({MONTH_NAME_PATTERN})\.?\s+(\d{{1,2}}),?\s+(\d{{4}})\b", s, flags=re.IGNORECASE)
    if m_mdy:
        month_num = INDO_MONTHS.get(m_mdy.group(1).lower())
        if month_num:
            try:
                return date(int(m_mdy.group(3)), month_num, int(m_mdy.group(2)))
            except ValueError:
                pass

    # Format ISO yang terselip di teks / meta tag: "2026-12-18" atau "2026-12-18T00:00:00Z"
    m_iso = re.search(r"\b(\d{4})-(\d{1,2})-(\d{1,2})\b", s)
    if m_iso:
        try:
            return date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)))
        except ValueError:
            pass

    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%d/%m/%Y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue

    # Format angka dd/mm/yyyy atau dd-mm-yyyy yang terselip dalam kalimat
    m_num = re.search(r"\b(\d{1,2})[/-](\d{1,2})[/-](\d{4})\b", s)
    if m_num:
        p1, p2, yr = int(m_num.group(1)), int(m_num.group(2)), int(m_num.group(3))
        if p1 > 12:
            day_v, mon_v = p1, p2
        elif p2 > 12:
            mon_v, day_v = p1, p2
        else:
            day_v, mon_v = p1, p2
        try:
            return date(yr, mon_v, day_v)
        except ValueError:
            pass

    return None


def parse_regulasi_satker_date(val: str | None) -> tuple[str | None, date | None]:
    s = clean_str(val)
    if not s:
        return None, None

    match_slash = re.search(r"(\d{1,2}/\d{1,2}/\d{4})$", s)
    if match_slash:
        date_str = match_slash.group(1)
        satker = s[: match_slash.start()].strip() or None
        try:
            return satker, datetime.strptime(date_str, "%m/%d/%Y").date()
        except ValueError:
            try:
                return satker, datetime.strptime(date_str, "%d/%m/%Y").date()
            except ValueError:
                return satker, None

    match_text = re.search(
        rf"(\d{{1,2}}\s+(?:{MONTH_NAME_PATTERN})\.?\s+\d{{4}})$", s, flags=re.IGNORECASE
    )
    if match_text:
        satker = s[: match_text.start()].strip() or None
        return satker, parse_date_flexible(match_text.group(1))

    return None, parse_date_flexible(s)


def _find_date_in_text(teks: str) -> str:
    if not teks:
        return ""
    patterns = [
        rf"\b(\d{{1,2}}\s+(?:{MONTH_NAME_PATTERN})\.?\s+\d{{4}})\b",
        rf"\b((?:{MONTH_NAME_PATTERN})\.?\s+\d{{1,2}},?\s+\d{{4}})\b",
        r"\b(\d{4}-\d{1,2}-\d{1,2})\b",
        r"\b(\d{1,2}[/-]\d{1,2}[/-]\d{4})\b",
    ]
    for pat in patterns:
        match = re.search(pat, teks, re.IGNORECASE)
        if match and parse_date_flexible(match.group(1)) is not None:
            return match.group(1)
    return ""


class _OjkListParser(HTMLParser):
    """Ekstrak link halaman, tombol __doPostBack, dan field form ASP.NET."""

    def __init__(self) -> None:
        super().__init__()
        self.links: list[tuple[str, str]] = []
        self._in_a = False
        self._a_href = ""
        self._a_text: list[str] = []

        self.forms: list[dict] = []
        self._cur_form: dict | None = None
        self._cur_select_name: str | None = None
        self._cur_select_options: list[tuple[str, bool]] = []
        self._in_option = False
        self._opt_val: str | None = None
        self._opt_selected = False
        self._opt_text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        attr_map = {k.lower(): (v if v is not None else "") for k, v in attrs}

        if tag == "a" and "href" in attr_map:
            self._in_a = True
            self._a_href = attr_map["href"]
            self._a_text = []
        elif tag == "form":
            self._cur_form = {
                "id": attr_map.get("id", ""),
                "action": attr_map.get("action") or None,
                "payload": {},
            }
            self.forms.append(self._cur_form)
        elif tag == "input" and self._cur_form is not None:
            name = attr_map.get("name")
            if name:
                inp_type = (attr_map.get("type") or "text").lower()
                if inp_type not in ("submit", "button", "image", "reset", "file"):
                    if inp_type in ("checkbox", "radio"):
                        if any(k.lower() == "checked" for k, _ in attrs):
                            self._cur_form["payload"][name] = attr_map.get("value", "")
                    else:
                        self._cur_form["payload"][name] = attr_map.get("value", "")
        elif tag == "select" and self._cur_form is not None:
            name = attr_map.get("name")
            if name:
                self._cur_select_name = name
                self._cur_select_options = []
        elif tag == "option" and self._cur_select_name is not None:
            self._in_option = True
            self._opt_val = attr_map.get("value") if "value" in attr_map else None
            self._opt_selected = any(k.lower() == "selected" for k, _ in attrs)
            self._opt_text = []

    def handle_data(self, data: str) -> None:
        if self._in_a:
            self._a_text.append(data)
        if self._in_option:
            self._opt_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag == "a" and self._in_a:
            self.links.append((self._a_href, "".join(self._a_text).strip()))
            self._in_a = False
        elif tag == "option" and self._in_option:
            val = self._opt_val if self._opt_val is not None else "".join(self._opt_text).strip()
            self._cur_select_options.append((val, self._opt_selected))
            self._in_option = False
        elif tag == "select" and self._cur_select_name is not None:
            if self._cur_form is not None:
                selected = [v for v, is_sel in self._cur_select_options if is_sel]
                if selected:
                    self._cur_form["payload"][self._cur_select_name] = selected[0]
                elif self._cur_select_options:
                    self._cur_form["payload"][self._cur_select_name] = self._cur_select_options[0][0]
                else:
                    self._cur_form["payload"][self._cur_select_name] = ""
            self._cur_select_name = None
            self._cur_select_options = []
        elif tag == "form":
            self._cur_form = None


class _OjkDetailParser(HTMLParser):
    """Ekstrak tanggal rilis, link lampiran, dan paragraf isi dari halaman detail OJK."""

    VOID_TAGS = {
        "area", "base", "br", "col", "embed", "hr", "img",
        "input", "link", "meta", "param", "source", "track", "wbr",
    }

    META_DATE_KEYS = {
        "article:published_time",
        "og:updated_time",
        "publishdate",
        "pubdate",
        "date",
        "dcterms.date",
        "dc.date",
    }

    def __init__(self) -> None:
        super().__init__()
        self.date_candidates: list[str] = []
        self.meta_dates: list[str] = []
        self._date_depth = 0
        self._cur_date_buf: list[str] = []

        self._depth = 0
        self._main_start_depth: int | None = None
        self._found_main = False

        self.main_text_parts: list[str] = []
        self.all_text_parts: list[str] = []
        self.main_attachments: list[str] = []
        self.all_attachments: list[str] = []
        self.main_paragraphs: list[str] = []
        self.all_paragraphs: list[str] = []
        self.main_rich_blocks: list[str] = []
        self.all_rich_blocks: list[str] = []

        self._in_p = False
        self._p_in_main = False
        self._p_buf: list[str] = []
        self._rich_depth = 0
        self._rich_in_main = False
        self._rich_buf: list[str] = []
        self._skip_a_text = False
        self._in_script_style = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        attr_map = {k.lower(): (v if v is not None else "") for k, v in attrs}
        is_void = tag in self.VOID_TAGS
        if not is_void:
            self._depth += 1

        if tag in ("script", "style"):
            self._in_script_style += 1
            return

        if tag == "meta":
            meta_key = (attr_map.get("property") or attr_map.get("name") or "").strip().lower()
            meta_val = clean_text(attr_map.get("content"))
            if meta_key in self.META_DATE_KEYS and meta_val:
                self.meta_dates.append(meta_val)
            return

        if tag == "div" and not self._found_main:
            classes = attr_map.get("class", "").split()
            if "content" in classes or attr_map.get("id") == "ctl00_PlaceHolderMain":
                self._found_main = True
                self._main_start_depth = self._depth

        in_main = self._main_start_depth is not None and self._depth >= self._main_start_depth

        if tag == "div" and self._rich_depth == 0 and not is_void:
            classes = attr_map.get("class", "").split()
            elem_id = attr_map.get("id", "").lower()
            if "ms-rtestate-field" in classes or "richhtmlfield" in elem_id:
                self._rich_depth = self._depth
                self._rich_in_main = in_main
                self._rich_buf = []

        if self._rich_depth > 0 and tag in ("br", "p", "div", "li"):
            self._rich_buf.append(" ")

        if self._date_depth == 0:
            cls = attr_map.get("class", "")
            elem_id = attr_map.get("id", "")
            if tag == "time" or re.search(r"date|tanggal|waktu", f"{cls} {elem_id}", re.I):
                dt_attr = clean_text(attr_map.get("datetime"))
                if dt_attr:
                    self.date_candidates.append(dt_attr)
                if not is_void:
                    self._date_depth = self._depth
                    self._cur_date_buf = []

        if tag == "a" and "href" in attr_map:
            href = attr_map["href"]
            if href.lower().endswith((".pdf", ".doc", ".docx", ".xls", ".xlsx", ".zip")):
                if href.startswith("/"):
                    href = BASE_URL + href
                if href not in self.all_attachments:
                    self.all_attachments.append(href)
                if in_main and href not in self.main_attachments:
                    self.main_attachments.append(href)
                if not is_void:
                    self._skip_a_text = True

        if tag == "p" and not is_void:
            self._in_p = True
            self._p_in_main = in_main
            self._p_buf = []

    def handle_data(self, data: str) -> None:
        if self._in_script_style > 0:
            return
        in_main = self._main_start_depth is not None and self._depth >= self._main_start_depth
        self.all_text_parts.append(data)
        if in_main:
            self.main_text_parts.append(data)
        if self._date_depth > 0:
            self._cur_date_buf.append(data)
        if self._in_p and not self._skip_a_text:
            self._p_buf.append(data)
        if self._rich_depth > 0 and not self._skip_a_text:
            self._rich_buf.append(data)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in self.VOID_TAGS:
            return
        if tag in ("script", "style") and self._in_script_style > 0:
            self._in_script_style -= 1

        if tag == "a" and self._skip_a_text:
            self._skip_a_text = False

        if tag == "p" and self._in_p:
            txt = "".join(self._p_buf).strip()
            if txt:
                self.all_paragraphs.append(txt)
                if self._p_in_main:
                    self.main_paragraphs.append(txt)
            self._in_p = False

        if self._rich_depth > 0 and tag in ("p", "div", "li"):
            self._rich_buf.append(" ")

        if self._rich_depth > 0 and self._depth == self._rich_depth:
            txt = clean_text("".join(self._rich_buf))
            if txt:
                self.all_rich_blocks.append(txt)
                if self._rich_in_main:
                    self.main_rich_blocks.append(txt)
            self._rich_depth = 0
            self._rich_buf = []

        if self._date_depth > 0 and self._depth == self._date_depth:
            cand = clean_text("".join(self._cur_date_buf))
            if cand:
                self.date_candidates.append(cand)
            self._date_depth = 0

        if self._main_start_depth is not None and self._depth == self._main_start_depth:
            self._main_start_depth = None

        self._depth = max(0, self._depth - 1)

    def close(self) -> None:
        super().close()
        if self._rich_depth > 0 and self._rich_buf:
            txt = clean_text("".join(self._rich_buf))
            if txt:
                self.all_rich_blocks.append(txt)
                if self._rich_in_main:
                    self.main_rich_blocks.append(txt)
            self._rich_depth = 0
            self._rich_buf = []


# ---------------------------------------------------------------------------
# Helper Database (Neon DB via Airflow Variable / Env .env Server)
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

        val = Variable.get("SECTOR_GROWTH_DB_URL", default=None)
        if val:
            return _normalize_pg_url(val)
    except Exception:
        pass

    for env_name in ("SECTOR_GROWTH_DB_URL", "DATABASE_URL"):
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
        "(atau 'DATABASE_URL' / 'POSTGRES_*')."
    )


def get_neon_engine(max_retries: int = 5):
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


def get_existing_links(engine, table_name: str) -> set[str]:
    from sqlalchemy import text

    with engine.connect() as conn:
        rows = conn.execute(text(f"SELECT link_halaman FROM public.{table_name}")).fetchall()
    return {row[0] for row in rows if row[0]}


def upsert_batch(engine, sql: str, records: list[dict], chunk_size: int = 500) -> int:
    from psycopg2.extras import execute_batch

    if not records:
        return 0
    raw_conn = engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            execute_batch(cur, sql, records, page_size=chunk_size)
        raw_conn.commit()
        return len(records)
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()


# ---------------------------------------------------------------------------
# Logika Scraping OJK In-Memory
# ---------------------------------------------------------------------------
def _extract_detail(
    url_detail: str,
    session,
    kategori: str = "Pengumuman",
) -> tuple[str, str, str] | None:
    try:
        resp = session.get(url_detail, headers=HEADERS, timeout=20)
        resp.raise_for_status()
        resp.encoding = "utf-8"

        parser = _OjkDetailParser()
        parser.feed(resp.text)
        parser.close()

        main_text = " ".join(parser.main_text_parts if parser._found_main else parser.all_text_parts)
        all_text = " ".join(parser.all_text_parts)

        tanggal_rilis = ""
        if kategori == "Rancangan Regulasi":
            for cand in parser.date_candidates:
                if parse_regulasi_satker_date(cand)[1] is not None:
                    tanggal_rilis = cand
                    break
            if not tanggal_rilis and parser.date_candidates:
                tanggal_rilis = parser.date_candidates[0]
            if not tanggal_rilis or parse_regulasi_satker_date(tanggal_rilis)[1] is None:
                found_txt = _find_date_in_text(main_text) or _find_date_in_text(all_text)
                if found_txt:
                    tanggal_rilis = found_txt
        else:
            for cand in parser.date_candidates:
                if parse_date_flexible(cand) is not None:
                    tanggal_rilis = cand
                    break
            if not tanggal_rilis:
                for cand in parser.meta_dates:
                    if parse_date_flexible(cand) is not None:
                        tanggal_rilis = cand
                        break
            if not tanggal_rilis:
                tanggal_rilis = _find_date_in_text(main_text) or _find_date_in_text(all_text)

        attachments = parser.main_attachments if parser._found_main else parser.all_attachments
        paragraphs = parser.main_paragraphs if parser._found_main else parser.all_paragraphs

        teks_sampah = (
            "Lembaga negara independen yang mempunyai fungsi",
            "Gedung Sumitro Djojohadikusumo",
            "Page Content",
        )
        teks_valid = [
            p for p in paragraphs if len(p) > 30 and not any(s in p for s in teks_sampah)
        ]
        if not teks_valid:
            rich_blocks = (
                parser.main_rich_blocks
                if (parser._found_main and parser.main_rich_blocks)
                else parser.all_rich_blocks
            )
            teks_valid = [
                b for b in rich_blocks if len(b) > 30 and not any(s in b for s in teks_sampah)
            ]
        return tanggal_rilis, clean_text(" ".join(teks_valid)), ", ".join(attachments)
    except Exception as exc:
        print(f"[WARN] Gagal mengambil detail {url_detail}: {exc}")
        return None


def scrape_ojk_category(
    url: str,
    kategori: str,
    existing_links: set[str],
    max_pages: int,
    delay_seconds: float = 1.5,
) -> list[dict]:
    import requests

    url_filter = (
        "/pengumuman/Pages/" if kategori == "Pengumuman" else "/rancangan-regulasi/Pages/"
    )
    session = requests.Session()
    session.headers.update(HEADERS)

    print(f"[*] Memindai {kategori} OJK (maks {max_pages} halaman)...")
    targets_baru: list[dict] = []
    seen_in_run: set[str] = set()
    last_parser: _OjkListParser | None = None
    current_url = url

    for page_num in range(1, max_pages + 1):
        try:
            if page_num == 1:
                resp = session.get(url, timeout=20)
            else:
                if last_parser is None:
                    break
                postback = None
                target_str = str(page_num)
                for href, link_txt in last_parser.links:
                    if link_txt == target_str and "__doPostBack" in href:
                        m = re.search(r"__doPostBack\(\s*'([^']*)'\s*,\s*'([^']*)'\s*\)", href)
                        if m:
                            postback = (m.group(1), m.group(2))
                            break
                if not postback:
                    print(f"    [Page {page_num}] Tombol halaman {page_num} tidak ditemukan. Berhenti.")
                    break

                form = next((f for f in last_parser.forms if f["id"] == "aspnetForm"), None)
                if form is None and last_parser.forms:
                    form = last_parser.forms[0]
                if form is None:
                    print(f"    [Page {page_num}] Form ASP.NET tidak ditemukan. Berhenti.")
                    break

                payload = dict(form["payload"])
                payload["__EVENTTARGET"] = postback[0]
                payload["__EVENTARGUMENT"] = postback[1]
                post_url = urljoin(current_url, form["action"]) if form["action"] else current_url
                resp = session.post(
                    post_url,
                    data=payload,
                    headers={"Referer": current_url},
                    timeout=20,
                )

            resp.raise_for_status()
            resp.encoding = "utf-8"
            current_url = resp.url
            last_parser = _OjkListParser()
            last_parser.feed(resp.text)
        except Exception as exc:
            print(f"    [ERROR] Gagal membuka {kategori} halaman {page_num}: {exc}")
            if page_num == 1:
                raise
            break

        page_items: list[dict] = []
        seen_page: set[str] = set()
        for href, raw_txt in last_parser.links:
            judul = clean_text(raw_txt)
            if len(judul) > 25 and url_filter in href:
                full_link = BASE_URL + href if href.startswith("/") else href
                if full_link not in seen_page:
                    seen_page.add(full_link)
                    page_items.append({"kategori": kategori, "judul": judul, "link": full_link})

        fresh_items = [item for item in page_items if item["link"] not in seen_in_run]
        if page_num > 1 and not fresh_items:
            print(f"    [WARN] Halaman {page_num} mengembalikan link duplikat. Berhenti.")
            break

        for item in fresh_items:
            seen_in_run.add(item["link"])

        new_on_page = [item for item in fresh_items if item["link"] not in existing_links]
        print(
            f"    [Page {page_num}] {len(fresh_items)} link ditemukan "
            f"({len(new_on_page)} baru, {len(fresh_items) - len(new_on_page)} sudah ada di DB)."
        )
        targets_baru.extend(new_on_page)

        if existing_links and not new_on_page:
            print(f"    [STOP] Semua link halaman {page_num} sudah ada di DB. Early stop aktif.")
            break

        if page_num < max_pages:
            time.sleep(delay_seconds)

    print(f"[*] Mengambil detail untuk {len(targets_baru)} dokumen baru ({kategori})...")
    hasil_final: list[dict] = []
    for idx, item in enumerate(targets_baru, start=1):
        print(f"    ({idx}/{len(targets_baru)}) {item['judul'][:60]}...")
        detail = _extract_detail(item["link"], session=session, kategori=kategori)
        if detail is None:
            continue
        tanggal_rilis, isi_teks, link_dokumen = detail
        hasil_final.append(
            {
                "tanggal_rilis": tanggal_rilis,
                "judul": item["judul"],
                "link": item["link"],
                "isi_teks": isi_teks,
                "link_dokumen_lampiran": link_dokumen,
            }
        )
        time.sleep(delay_seconds)

    return hasil_final


def backfill_null_dates_pengumuman(
    engine,
    delay_seconds: float = 1.5,
    limit: int = 20,
) -> list[dict]:
    """Ambil ulang detail untuk baris ojk_pengumuman yang tanggal_rilis-nya masih NULL."""
    import requests
    from sqlalchemy import text

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT link_halaman, judul FROM public.ojk_pengumuman "
                "WHERE tanggal_rilis IS NULL ORDER BY id DESC LIMIT :lim"
            ),
            {"lim": limit},
        ).fetchall()

    if not rows:
        return []

    print(f"[*] Backfill {len(rows)} baris ojk_pengumuman dengan tanggal_rilis NULL...")
    session = requests.Session()
    session.headers.update(HEADERS)
    hasil: list[dict] = []

    for idx, (link, judul) in enumerate(rows, start=1):
        print(f"    [Backfill {idx}/{len(rows)}] {str(judul or '')[:60]}...")
        detail = _extract_detail(link, session=session, kategori="Pengumuman")
        if detail is None:
            continue
        tanggal_rilis, isi_teks, link_dokumen = detail
        if parse_date_flexible(tanggal_rilis) is not None:
            hasil.append(
                {
                    "tanggal_rilis": tanggal_rilis,
                    "judul": judul or "",
                    "link": link,
                    "isi_teks": isi_teks,
                    "link_dokumen_lampiran": link_dokumen,
                }
            )
        else:
            print(f"    [WARN] Tanggal tetap tidak ditemukan di {link}")
        time.sleep(delay_seconds)

    return hasil