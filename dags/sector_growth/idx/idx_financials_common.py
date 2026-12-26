"""Modul pembantu untuk pipeline IDX Financials (Laporan Keuangan XBRL) -> Neon DB.

100% in-memory, tanpa pandas, openpyxl, dan python-dotenv.
Membaca file .xlsx IDX langsung memakai zipfile + xml.etree.ElementTree bawaan Python.
Mendukung template XBRL korporasi umum (1xxxxxx), pertambangan/energi (1xxxxxxm),
serta properti/real estat/konstruksi (2xxxxxx), serta skip tracking per kuartal
berbasis Airflow Variable agar kuota limit mingguan tidak habis mengulang emiten
yang memang dilewati (mis. perbankan/asuransi/pembiayaan).
Menggunakan curl_cffi jika tersedia di Airflow, dengan fallback ke requests.Session.
"""

from __future__ import annotations

import io
import json
import posixpath
import random
import re
import time
import xml.etree.ElementTree as ET
import zipfile
from datetime import date, datetime, timedelta, timezone
from typing import Callable
from urllib.parse import quote, unquote

from sector_growth.idx.idx_common import (
    JAKARTA,
    clean_str,
    get_neon_engine,
    parse_idx_date,
    to_float,
    upsert_batch,
)

IDX_REFERER_URL = (
    "https://www.idx.co.id/en/listed-companies/financial-statements-and-annual-report/"
)
IDX_API_URL = "https://www.idx.co.id/primary/ListedCompany/GetFinancialReport"

PERIODE_TO_KUARTAL = {
    "TW1": "Q1",
    "TW2": "Q2",
    "TW3": "Q3",
    "audit": "FY",
}

MULTIPLIER = {
    "Satuan Penuh / Full Amount": 1,
    "Ribuan / In Thousand": 1_000,
    "Jutaan / In Million": 1_000_000,
    "Miliaran / In Billion": 1_000_000_000,
}

METRIC_KEYS = [
    "Kas_CurrentYear",
    "Kas_PriorYear",
    "TotalAset_CurrentYear",
    "TotalAset_PriorYear",
    "TotalLiabilitas_CurrentYear",
    "TotalLiabilitas_PriorYear",
    "TotalEkuitas_CurrentYear",
    "TotalEkuitas_PriorYear",
]

# Fokus korporasi non-keuangan:
# - 1xxxxxx : Korporasi Umum (General)
# - 1xxxxxxm: Pertambangan & Energi (Mining)
# - 2xxxxxx : Properti, Real Estat & Konstruksi
# Sektor perbankan/asuransi/pembiayaan sengaja tidak dimasukkan karena struktur DER-nya berbeda.
GENERAL_INFO_SHEETS = ["1000000", "1000000m"]

BALANCE_SHEET_SHEETS = [
    "1210000",
    "1220000",
    "1210000m",
    "1220000m",
    "2210000",
    "2220000",
]

# Prioritaskan sheet Laba Rugi standar (13xxxxx), lalu tambang (13xxxxxm) & properti (23xxxxx)
PROFIT_LOSS_SHEETS = [
    "1321000",
    "1311000",
    "1322000",
    "1312000",
    "1321000m",
    "1311000m",
    "1322000m",
    "1312000m",
    "2321000",
    "2311000",
    "2322000",
    "2312000",
]

REVENUE_LABELS = [
    "Penjualan dan pendapatan usaha",
    "Pendapatan usaha",
    "Penjualan neto",
    "Penjualan bersih",
    "Pendapatan",
]

PROFIT_LABELS = [
    "Jumlah laba (rugi)",
    "Jumlah laba (rugi) dari operasi yang dilanjutkan",
    "Laba (rugi) periode berjalan",
    "Laba (rugi) tahun berjalan",
]

SKIP_VAR_PREFIX = "SECTOR_GROWTH_IDX_SKIPPED"

FALLBACK_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

API_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9,id;q=0.8",
    "Origin": "https://www.idx.co.id",
    "Referer": IDX_REFERER_URL,
}

EXCEL_HEADERS = {
    "Accept": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet, application/octet-stream, */*",
    "Accept-Language": "en-US,en;q=0.9,id;q=0.8",
    "Referer": IDX_REFERER_URL,
}

UPSERT_FINANCIALS_SQL = """
    INSERT INTO public.idx_financial_statements (
        kode_emiten,
        nama_perusahaan,
        sektor,
        subsektor,
        industri,
        subindustri,
        tanggal_laporan,
        tahun,
        kuartal,
        mata_uang,
        cash_current,
        cash_prior,
        total_asset_current,
        total_asset_prior,
        total_liabilitas_current,
        total_liabilitas_prior,
        total_ekuitas_current,
        total_ekuitas_prior,
        revenue_current,
        revenue_prior,
        profit_current,
        profit_prior,
        link_sumber,
        created_at
    ) VALUES (
        %(kode_emiten)s,
        %(nama_perusahaan)s,
        %(sektor)s,
        %(subsektor)s,
        %(industri)s,
        %(subindustri)s,
        %(tanggal_laporan)s,
        %(tahun)s,
        %(kuartal)s,
        %(mata_uang)s,
        %(cash_current)s,
        %(cash_prior)s,
        %(total_asset_current)s,
        %(total_asset_prior)s,
        %(total_liabilitas_current)s,
        %(total_liabilitas_prior)s,
        %(total_ekuitas_current)s,
        %(total_ekuitas_prior)s,
        %(revenue_current)s,
        %(revenue_prior)s,
        %(profit_current)s,
        %(profit_prior)s,
        %(link_sumber)s,
        %(created_at)s
    )
    ON CONFLICT (kode_emiten, tahun, kuartal)
    DO UPDATE SET
        nama_perusahaan = EXCLUDED.nama_perusahaan,
        sektor = EXCLUDED.sektor,
        subsektor = EXCLUDED.subsektor,
        industri = EXCLUDED.industri,
        subindustri = EXCLUDED.subindustri,
        tanggal_laporan = EXCLUDED.tanggal_laporan,
        mata_uang = EXCLUDED.mata_uang,
        cash_current = EXCLUDED.cash_current,
        cash_prior = EXCLUDED.cash_prior,
        total_asset_current = EXCLUDED.total_asset_current,
        total_asset_prior = EXCLUDED.total_asset_prior,
        total_liabilitas_current = EXCLUDED.total_liabilitas_current,
        total_liabilitas_prior = EXCLUDED.total_liabilitas_prior,
        total_ekuitas_current = EXCLUDED.total_ekuitas_current,
        total_ekuitas_prior = EXCLUDED.total_ekuitas_prior,
        revenue_current = COALESCE(EXCLUDED.revenue_current, public.idx_financial_statements.revenue_current),
        revenue_prior = COALESCE(EXCLUDED.revenue_prior, public.idx_financial_statements.revenue_prior),
        profit_current = COALESCE(EXCLUDED.profit_current, public.idx_financial_statements.profit_current),
        profit_prior = COALESCE(EXCLUDED.profit_prior, public.idx_financial_statements.profit_prior),
        link_sumber = EXCLUDED.link_sumber,
        created_at = EXCLUDED.created_at
"""


# ---------------------------------------------------------------------------
# Helper Skip Tracking (Airflow Variable per Kuartal)
# ---------------------------------------------------------------------------
def skip_variable_key(tahun: int, kuartal: str) -> str:
    """Nama Airflow Variable penyimpan daftar kode_emiten yang di-skip untuk satu kuartal."""
    clean_q = re.sub(r"[^A-Za-z0-9]+", "_", str(kuartal).strip().upper()).strip("_")
    return f"{SKIP_VAR_PREFIX}_{int(tahun)}_{clean_q}"


def _get_airflow_variable(key: str) -> str | None:
    try:
        from airflow.sdk import Variable

        return Variable.get(key, default=None)
    except ImportError:
        pass
    except Exception as exc:
        print(f"[WARN] Gagal membaca Airflow Variable '{key}' via airflow.sdk: {exc}")
        return None

    try:
        from airflow.models import Variable

        return Variable.get(key, default_var=None)
    except Exception as exc:
        print(f"[WARN] Gagal membaca Airflow Variable '{key}': {exc}")
        return None


def _set_airflow_variable(key: str, value: str) -> bool:
    try:
        from airflow.sdk import Variable

        Variable.set(key, value)
        return True
    except ImportError:
        pass
    except Exception as exc:
        print(f"[WARN] Gagal menyimpan Airflow Variable '{key}' via airflow.sdk: {exc}")
        return False

    try:
        from airflow.models import Variable

        Variable.set(key, value)
        return True
    except Exception as exc:
        print(f"[WARN] Gagal menyimpan Airflow Variable '{key}': {exc}")
        return False


def load_skipped_emiten(tahun: int, kuartal: str) -> set[str]:
    """Muat daftar emiten yang di-skip (template non-korporasi/metrik tidak lengkap) untuk kuartal ini."""
    key = skip_variable_key(tahun, kuartal)
    raw = _get_airflow_variable(key)
    if not raw:
        return set()
    try:
        parsed = json.loads(raw) if isinstance(raw, str) else raw
        if isinstance(parsed, list):
            return {c for c in (clean_str(x) for x in parsed) if c}
    except Exception as exc:
        print(f"[WARN] Isi Airflow Variable '{key}' tidak valid JSON, diabaikan: {exc}")
    return set()


def save_skipped_emiten(tahun: int, kuartal: str, skipped: set[str]) -> bool:
    """Simpan daftar emiten yang di-skip untuk kuartal ini ke Airflow Variable."""
    key = skip_variable_key(tahun, kuartal)
    cleaned = sorted({c for c in (clean_str(x) for x in skipped) if c})
    payload = json.dumps(cleaned)
    ok = _set_airflow_variable(key, payload)
    if ok:
        print(f"    -> Skip-list tersimpan ke Variable '{key}' ({len(cleaned)} emiten).")
    return ok


# ---------------------------------------------------------------------------
# Helper Periode, Tanggal Excel, & Session HTTP
# ---------------------------------------------------------------------------
def detect_default_period(now: datetime | None = None) -> tuple[int, str]:
    """Tentukan (tahun, periode IDX) yang paling mutakhir berdasarkan bulan berjalan."""
    dt = now or datetime.now(JAKARTA)
    m = dt.month
    if m in (1, 2):
        return dt.year - 1, "TW3"
    if m in (3, 4):
        return dt.year - 1, "audit"
    if m in (5, 6, 7):
        return dt.year, "TW1"
    if m in (8, 9, 10):
        return dt.year, "TW2"
    return dt.year, "TW3"


def parse_excel_date(val) -> date | None:
    parsed = parse_idx_date(val)
    if parsed is not None:
        return parsed
    num = to_float(val)
    if num is not None and 20000 <= num <= 80000:
        return date(1899, 12, 30) + timedelta(days=int(num))
    return None


def _build_clean_idx_url(file_path: str) -> str:
    clean_path = re.sub(r"/+", "/", unquote(file_path).replace("\\", "/"))
    if not clean_path.startswith("/"):
        clean_path = "/" + clean_path
    return f"https://www.idx.co.id{quote(clean_path, safe='/:-_.~()')}"


def _create_warm_session():
    """Buat session curl_cffi (+ warmup) jika tersedia, fallback ke requests.Session."""
    try:
        from curl_cffi import requests as cffi_requests

        for profile in ("chrome", "chrome131", "chrome124"):
            try:
                sess = cffi_requests.Session(impersonate=profile)
                sess.get(
                    IDX_REFERER_URL,
                    headers={
                        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                        "Accept-Language": "en-US,en;q=0.9,id;q=0.8",
                    },
                    timeout=30,
                )
                return sess, True
            except Exception:
                continue
        return cffi_requests.Session(impersonate="chrome124"), True
    except ImportError:
        import requests

        print("[INFO] curl_cffi tidak terinstal di Airflow, fallback ke requests.Session + warmup.")
        sess = requests.Session()
        try:
            sess.get(
                IDX_REFERER_URL,
                headers={
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Language": "en-US,en;q=0.9,id;q=0.8",
                    "User-Agent": FALLBACK_UA,
                },
                timeout=30,
            )
        except Exception:
            pass
        return sess, False


def _headers_for(base_headers: dict[str, str], using_cffi: bool) -> dict[str, str]:
    if using_cffi:
        return base_headers
    return {**base_headers, "User-Agent": FALLBACK_UA}


# ---------------------------------------------------------------------------
# Pure Python .xlsx Reader (Hanya Sheet yang Dibutuhkan)
# ---------------------------------------------------------------------------
def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _col_ref_to_idx(ref: str) -> int | None:
    m = re.match(r"([A-Za-z]+)", ref or "")
    if not m:
        return None
    idx = 0
    for ch in m.group(1).upper():
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx - 1


def _read_idx_xlsx_sheets(content: bytes) -> tuple[list[str], dict[str, list[dict[int, str]]]]:
    """Baca hanya sheet Profil (1000000/1000000m), Neraca (12xxxxx/22xxxxx), dan Laba Rugi (13xxxxx/23xxxxx)."""
    with zipfile.ZipFile(io.BytesIO(content)) as zf:
        name_map = {n.lower(): n for n in zf.namelist()}

        wb_path = name_map.get("xl/workbook.xml")
        rels_path = name_map.get("xl/_rels/workbook.xml.rels")
        if not (wb_path and rels_path):
            return [], {}

        rel_targets: dict[str, str] = {}
        rels_root = ET.fromstring(zf.read(rels_path))
        for rel in rels_root:
            if _local_name(rel.tag) != "Relationship":
                continue
            r_id = rel.attrib.get("Id")
            target = rel.attrib.get("Target")
            if r_id and target:
                norm = posixpath.normpath(
                    target.lstrip("/")
                    if target.startswith("/")
                    else posixpath.join("xl", target)
                )
                rel_targets[r_id] = norm

        wb_root = ET.fromstring(zf.read(wb_path))
        sheet_names: list[str] = []
        sheet_paths: dict[str, str] = {}
        for el in wb_root.iter():
            if _local_name(el.tag) != "sheet":
                continue
            name = el.attrib.get("name")
            if not name:
                continue
            sheet_names.append(name)
            r_id = None
            for k, v in el.attrib.items():
                if _local_name(k) == "id":
                    r_id = v
                    break
            if r_id and r_id in rel_targets:
                actual = name_map.get(rel_targets[r_id].lower())
                if actual:
                    sheet_paths[name] = actual

        has_general = any(s in sheet_paths for s in GENERAL_INFO_SHEETS)
        has_balance = any(s in sheet_paths for s in BALANCE_SHEET_SHEETS)
        if not (has_general and has_balance):
            return sheet_names, {}

        shared_strings: list[str] = []
        ss_path = name_map.get("xl/sharedstrings.xml")
        if ss_path:
            ss_root = ET.fromstring(zf.read(ss_path))
            for si in ss_root:
                if _local_name(si.tag) != "si":
                    continue
                parts = [
                    el.text or ""
                    for el in si.iter()
                    if _local_name(el.tag) == "t"
                ]
                shared_strings.append("".join(parts))

        needed_set = set(GENERAL_INFO_SHEETS) | set(BALANCE_SHEET_SHEETS) | set(PROFIT_LOSS_SHEETS)
        needed_sheets = [
            s for s in sheet_names
            if s in needed_set or s.startswith(("13", "23"))
        ]

        parsed_sheets: dict[str, list[dict[int, str]]] = {}
        for s_name in needed_sheets:
            xml_path = sheet_paths.get(s_name)
            if not xml_path:
                continue
            ws_root = ET.fromstring(zf.read(xml_path))
            rows_list: list[dict[int, str]] = []

            for row_el in ws_root.iter():
                if _local_name(row_el.tag) != "row":
                    continue
                row_cells: dict[int, str] = {}
                next_col_idx = 0
                for c_el in row_el:
                    if _local_name(c_el.tag) != "c":
                        continue
                    col_idx = _col_ref_to_idx(c_el.attrib.get("r", ""))
                    if col_idx is None:
                        col_idx = next_col_idx
                    next_col_idx = col_idx + 1

                    # Hanya kolom 0..3 yang diperlukan untuk ekstraksi laporan keuangan IDX
                    if col_idx > 3:
                        continue

                    cell_type = c_el.attrib.get("t", "")
                    if cell_type == "e":
                        continue

                    val_str: str | None = None
                    if cell_type == "s":
                        v_el = next((ch for ch in c_el if _local_name(ch.tag) == "v"), None)
                        if v_el is not None and v_el.text and v_el.text.strip().isdigit():
                            s_idx = int(v_el.text.strip())
                            if 0 <= s_idx < len(shared_strings):
                                val_str = shared_strings[s_idx]
                    elif cell_type == "inlineStr":
                        parts = [
                            el.text or ""
                            for el in c_el.iter()
                            if _local_name(el.tag) == "t"
                        ]
                        val_str = "".join(parts)
                    else:
                        v_el = next((ch for ch in c_el if _local_name(ch.tag) == "v"), None)
                        if v_el is not None:
                            val_str = v_el.text

                    if val_str is not None:
                        row_cells[col_idx] = val_str

                if row_cells:
                    rows_list.append(row_cells)

            parsed_sheets[s_name] = rows_list

        return sheet_names, parsed_sheets


def _extract_row_pair(rows: list[dict[int, str]], labels: list[str]) -> tuple[float | None, float | None]:
    for lbl in labels:
        for row in rows:
            if clean_str(row.get(0)) == lbl:
                cur = to_float(row.get(1))
                pri = to_float(row.get(2))
                if cur is not None or pri is not None:
                    return cur, pri
    return None, None


def _extract_balance_sheet(
    parsed_sheets: dict[str, list[dict[int, str]]],
) -> dict[str, float] | None:
    """Ekstrak 8 metrik Neraca dari sheet 12xxxxx (Umum/Tambang) atau 22xxxxx (Properti/Konstruksi)."""
    candidate_sheets = [s for s in BALANCE_SHEET_SHEETS if s in parsed_sheets]
    for sheet in candidate_sheets:
        rows_neraca = parsed_sheets[sheet]
        kas_cur, kas_pri = _extract_row_pair(rows_neraca, ["Kas dan setara kas"])
        aset_cur, aset_pri = _extract_row_pair(rows_neraca, ["Jumlah aset", "Total aset"])
        liab_cur, liab_pri = _extract_row_pair(rows_neraca, ["Jumlah liabilitas", "Total liabilitas"])
        ekui_cur, ekui_pri = _extract_row_pair(rows_neraca, ["Jumlah ekuitas", "Total ekuitas"])

        raw_metrics = {
            "Kas_CurrentYear": kas_cur,
            "Kas_PriorYear": kas_pri,
            "TotalAset_CurrentYear": aset_cur,
            "TotalAset_PriorYear": aset_pri,
            "TotalLiabilitas_CurrentYear": liab_cur,
            "TotalLiabilitas_PriorYear": liab_pri,
            "TotalEkuitas_CurrentYear": ekui_cur,
            "TotalEkuitas_PriorYear": ekui_pri,
        }
        if all(raw_metrics[k] is not None for k in METRIC_KEYS):
            return raw_metrics
    return None


def _extract_profit_loss(
    sheet_names: list[str],
    parsed_sheets: dict[str, list[dict[int, str]]],
) -> tuple[float | None, float | None, float | None, float | None]:
    """Ekstrak Revenue & Profit (current & prior) dari sheet Laba Rugi (13xxxxx, 13xxxxxm, 23xxxxx)."""
    candidate_sheets = [s for s in PROFIT_LOSS_SHEETS if s in parsed_sheets]
    for s in sheet_names:
        if s.startswith(("13", "23")) and s in parsed_sheets and s not in candidate_sheets:
            candidate_sheets.append(s)

    for sheet in candidate_sheets:
        rows = parsed_sheets[sheet]
        rev_cur, rev_pri = _extract_row_pair(rows, REVENUE_LABELS)
        prof_cur, prof_pri = _extract_row_pair(rows, PROFIT_LABELS)
        if any(v is not None for v in (rev_cur, rev_pri, prof_cur, prof_pri)):
            return rev_cur, rev_pri, prof_cur, prof_pri

    return None, None, None, None


def parse_and_normalize_excel(
    content: bytes,
    kode: str,
    tahun: int,
    kuartal: str,
    url_excel: str,
) -> dict | None:
    """Ekstrak profil, Neraca & Laba Rugi (Umum/Tambang/Properti) lalu normalisasi satuan."""
    if len(content) < 4 or b"PK" not in content[:4]:
        return None

    sheet_names, parsed_sheets = _read_idx_xlsx_sheets(content)
    umum_sheet = next((s for s in GENERAL_INFO_SHEETS if s in parsed_sheets), None)
    if umum_sheet is None:
        return None

    raw_metrics = _extract_balance_sheet(parsed_sheets)
    if raw_metrics is None:
        return None

    rows_umum = parsed_sheets[umum_sheet]

    def get_umum(label: str) -> str | None:
        for row in rows_umum:
            if clean_str(row.get(0)) == label:
                return clean_str(row.get(1))
        return None

    pembulatan = None
    for row in rows_umum:
        col0 = str(row.get(0) or "")
        if re.search(r"pembulatan|rounding", col0, re.IGNORECASE):
            pembulatan = clean_str(row.get(1))
            break
    pengali = MULTIPLIER.get(pembulatan or "", 1)

    normalized_metrics = {k: v * pengali for k, v in raw_metrics.items()}
    rev_cur, rev_pri, prof_cur, prof_pri = _extract_profit_loss(sheet_names, parsed_sheets)
    pl_metrics = {
        "Revenue_CurrentYear": rev_cur * pengali if rev_cur is not None else None,
        "Revenue_PriorYear": rev_pri * pengali if rev_pri is not None else None,
        "Profit_CurrentYear": prof_cur * pengali if prof_cur is not None else None,
        "Profit_PriorYear": prof_pri * pengali if prof_pri is not None else None,
    }

    return {
        "KodeEmiten": kode,
        "Nama_Entitas": get_umum("Nama entitas"),
        "Sektor": get_umum("Sektor"),
        "Subsektor": get_umum("Subsektor"),
        "Industri": get_umum("Industri"),
        "Subindustri": get_umum("Subindustri"),
        "Tanggal_Laporan": get_umum("Tanggal akhir periode berjalan"),
        "Tahun": tahun,
        "Periode": kuartal,
        "Mata_Uang": get_umum("Mata uang pelaporan"),
        **normalized_metrics,
        **pl_metrics,
        "Link_Sumber": url_excel,
    }


# ---------------------------------------------------------------------------
# Query Neon DB & Pipeline Scraping In-Memory
# ---------------------------------------------------------------------------
def get_existing_emiten(engine, tahun: int, kuartal: str) -> set[str]:
    """Lewati emiten yang sudah punya Revenue/Profit atau baru diproses <= 30 hari terakhir."""
    from sqlalchemy import text

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT kode_emiten FROM public.idx_financial_statements "
                "WHERE tahun = :tahun AND kuartal = :kuartal "
                "  AND ( "
                "    revenue_current IS NOT NULL "
                "    OR profit_current IS NOT NULL "
                "    OR created_at >= (NOW() AT TIME ZONE 'UTC') - INTERVAL '30 days' "
                "  )"
            ),
            {"tahun": tahun, "kuartal": kuartal},
        ).fetchall()
    return {r[0] for r in rows if r[0]}


def get_links_from_db(
    engine,
    tahun: int,
    kuartal: str,
    force_refresh: bool = False,
) -> list[dict]:
    from sqlalchemy import text

    where_null = "" if force_refresh else " AND revenue_current IS NULL AND profit_current IS NULL"
    sql = (
        "SELECT kode_emiten, tahun, kuartal, link_sumber "
        "FROM public.idx_financial_statements "
        "WHERE tahun = :tahun AND kuartal = :kuartal "
        "  AND link_sumber IS NOT NULL AND TRIM(link_sumber) <> '' "
        f"{where_null} "
        "ORDER BY kode_emiten"
    )
    with engine.connect() as conn:
        rows = conn.execute(text(sql), {"tahun": tahun, "kuartal": kuartal}).fetchall()
    return [
        {
            "KodeEmiten": r[0],
            "Tahun": int(r[1]),
            "Periode": r[2],
            "Excel_Link": r[3],
        }
        for r in rows
    ]


def fetch_financial_report_links(
    year: int,
    periode: str,
    session=None,
    using_cffi: bool = True,
) -> list[dict]:
    kuartal = PERIODE_TO_KUARTAL.get(periode, periode)
    params = {
        "periode": periode,
        "year": str(year),
        "indexFrom": 1,
        "pageSize": 2000,
        "reportType": "rdf",
        "kodeEmiten": "",
    }

    if session is None:
        session, using_cffi = _create_warm_session()

    print(f"[*] Mengambil daftar tautan Excel IDX ({year} - {periode}/{kuartal})...")
    resp = None
    for attempt in range(1, 4):
        resp = session.get(
            IDX_API_URL,
            params=params,
            headers=_headers_for(API_HEADERS, using_cffi),
            timeout=30,
        )
        if resp.status_code == 200:
            break
        print(f"    [WARN] API IDX HTTP {resp.status_code}, retry {attempt}/3...")
        time.sleep(random.uniform(5.0, 9.0))
        if attempt < 3:
            session, using_cffi = _create_warm_session()

    resp.raise_for_status()
    data = resp.json()
    results = data.get("Results", data.get("data", []))

    excel_links: list[dict] = []
    seen_emiten: set[str] = set()
    for item in results:
        kode = (item.get("KodeEmiten") or "").strip()
        if not kode or kode in seen_emiten:
            continue
        for att in item.get("Attachments", []):
            file_path = att.get("File_Path", "")
            if file_path.lower().endswith(".xlsx"):
                seen_emiten.add(kode)
                excel_links.append(
                    {
                        "KodeEmiten": kode,
                        "Tahun": int(year),
                        "Periode": kuartal,
                        "Excel_Link": _build_clean_idx_url(file_path),
                    }
                )
                break

    print(f"[*] Ditemukan {len(excel_links)} tautan Excel emiten unik.")
    return excel_links


def scrape_idx_financials(
    year: int,
    periode: str,
    existing_emiten: set[str] | None = None,
    skipped_emiten: set[str] | None = None,
    limit: int | None = 150,
    batch_size: int = 25,
    on_batch: Callable[[list[dict]], None] | None = None,
    on_skip_batch: Callable[[list[str]], None] | None = None,
    prebuilt_links: list[dict] | None = None,
) -> list[dict]:
    """Menarik dan mem-parsing laporan keuangan IDX secara in-memory.

    Emiten yang gagal diunduh (mis. 403/timeout) TIDAK dimasukkan ke on_skip_batch
    agar tetap dicoba ulang pada run berikutnya. Hanya emiten yang file .xlsx-nya
    berhasil diunduh namun template/metriknya tidak termasuk cakupan korporasi
    non-keuangan yang dilaporkan melalui on_skip_batch.
    """
    existing_emiten = existing_emiten or set()
    skipped_emiten = skipped_emiten or set()
    session, using_cffi = _create_warm_session()

    all_records: list[dict] = []
    batch_buffer: list[dict] = []
    skip_buffer: list[str] = []

    try:
        if prebuilt_links is not None:
            all_links = prebuilt_links
            print(f"[*] Menggunakan {len(all_links)} tautan Excel dari DB (skip API list).")
        else:
            all_links = fetch_financial_report_links(
                year=year,
                periode=periode,
                session=session,
                using_cffi=using_cffi,
            )

        excluded = existing_emiten | skipped_emiten
        pending = [row for row in all_links if row["KodeEmiten"] not in excluded]
        already_in_db = sum(1 for row in all_links if row["KodeEmiten"] in existing_emiten)
        already_skipped = sum(
            1
            for row in all_links
            if row["KodeEmiten"] not in existing_emiten and row["KodeEmiten"] in skipped_emiten
        )
        print(
            f"[*] Target pending: {len(pending)} emiten "
            f"({already_in_db} sudah ada di DB, {already_skipped} di skip-list kuartal ini)."
        )
        if limit is not None and limit > 0:
            pending = pending[:limit]
            print(f"[*] Batas per run aktif: memproses maksimal {len(pending)} emiten.")

        for idx, row in enumerate(pending, start=1):
            kode = row["KodeEmiten"]
            url_excel = row["Excel_Link"]
            print(f"[{idx}/{len(pending)}] Memproses {kode}...")

            content = None
            for attempt in range(1, 4):
                try:
                    time.sleep(random.uniform(3.5, 6.5))
                    resp = session.get(
                        url_excel,
                        headers=_headers_for(EXCEL_HEADERS, using_cffi),
                        timeout=45,
                    )
                    if resp.status_code == 200 and len(resp.content) >= 4 and b"PK" in resp.content[:4]:
                        content = resp.content
                        break
                    if resp.status_code == 403:
                        print(f"    [WARN] {kode} 403 Cloudflare, refresh session & retry {attempt}/3...")
                        time.sleep(random.uniform(8.0, 12.0))
                        session, using_cffi = _create_warm_session()
                    else:
                        print(f"    [WARN] {kode} HTTP {resp.status_code}, retry {attempt}/3...")
                except Exception as exc:
                    print(f"    [WARN] {kode} gagal koneksi: {exc}")

            if not content:
                print(f"    [RETRY NEXT RUN] {kode} gagal diunduh (tidak masuk skip-list).")
                continue

            try:
                parsed = parse_and_normalize_excel(
                    content=content,
                    kode=kode,
                    tahun=row["Tahun"],
                    kuartal=row["Periode"],
                    url_excel=url_excel,
                )
                if parsed is None:
                    print(f"    [SKIP] {kode} template non-korporasi atau metrik Neraca tidak lengkap.")
                    skip_buffer.append(kode)
                    if on_skip_batch and len(skip_buffer) >= batch_size:
                        on_skip_batch(list(skip_buffer))
                        skip_buffer.clear()
                    continue

                all_records.append(parsed)
                batch_buffer.append(parsed)
                pl_status = "Rev/Prof OK" if parsed["Revenue_CurrentYear"] is not None else "Rev/Prof NULL"
                print(f"    [OK] {kode} ({parsed['Mata_Uang']}) bersih & ternormalisasi [{pl_status}].")

                if on_batch and len(batch_buffer) >= batch_size:
                    on_batch(batch_buffer)
                    batch_buffer = []
            except Exception as exc:
                print(f"    [ERROR] {kode} gagal parsing Excel: {exc}")

        if on_batch and batch_buffer:
            on_batch(batch_buffer)
            batch_buffer = []

        return all_records
    finally:
        if on_skip_batch and skip_buffer:
            try:
                on_skip_batch(list(skip_buffer))
            except Exception as exc:
                print(f"[WARN] Gagal flush sisa skip_buffer: {exc}")
            skip_buffer.clear()
        try:
            session.close()
        except Exception:
            pass


def transform_financial_rows(rows: list[dict], created_at: datetime) -> list[dict]:
    seen: set[tuple[str, int, str]] = set()
    records: list[dict] = []

    for r in rows:
        kode = clean_str(r.get("KodeEmiten"))
        kuartal = clean_str(r.get("Periode"))
        if not (kode and kuartal):
            continue
        tahun = int(r["Tahun"])
        key = (kode, tahun, kuartal)
        if key in seen:
            continue
        seen.add(key)

        records.append(
            {
                "kode_emiten": kode,
                "nama_perusahaan": clean_str(r.get("Nama_Entitas")) or kode,
                "sektor": clean_str(r.get("Sektor")),
                "subsektor": clean_str(r.get("Subsektor")),
                "industri": clean_str(r.get("Industri")),
                "subindustri": clean_str(r.get("Subindustri")),
                "tanggal_laporan": parse_excel_date(r.get("Tanggal_Laporan")),
                "tahun": tahun,
                "kuartal": kuartal,
                "mata_uang": clean_str(r.get("Mata_Uang")) or "IDR",
                "cash_current": to_float(r.get("Kas_CurrentYear")),
                "cash_prior": to_float(r.get("Kas_PriorYear")),
                "total_asset_current": to_float(r.get("TotalAset_CurrentYear")),
                "total_asset_prior": to_float(r.get("TotalAset_PriorYear")),
                "total_liabilitas_current": to_float(r.get("TotalLiabilitas_CurrentYear")),
                "total_liabilitas_prior": to_float(r.get("TotalLiabilitas_PriorYear")),
                "total_ekuitas_current": to_float(r.get("TotalEkuitas_CurrentYear")),
                "total_ekuitas_prior": to_float(r.get("TotalEkuitas_PriorYear")),
                "revenue_current": to_float(r.get("Revenue_CurrentYear")),
                "revenue_prior": to_float(r.get("Revenue_PriorYear")),
                "profit_current": to_float(r.get("Profit_CurrentYear")),
                "profit_prior": to_float(r.get("Profit_PriorYear")),
                "link_sumber": clean_str(r.get("Link_Sumber")),
                "created_at": created_at,
            }
        )

    return records


def ingest_financial_batch(engine, rows: list[dict]) -> int:
    if not rows:
        return 0
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    records = transform_financial_rows(rows, created_at=now)
    processed = upsert_batch(engine, UPSERT_FINANCIALS_SQL, records)
    print(f"    -> Batch UPSERT selesai: {processed} baris diproses.")
    return processed
