"""Modul pembantu untuk pipeline BI SEKI Kredit (Tabel I.4) -> Neon DB.

100% in-memory, tanpa pandas dan python-dotenv.
Mendukung parsing .xlsx dengan pure Python stdlib (zipfile + ElementTree),
serta fallback ke xlrd jika file Excel di dalam ZIP BI berformat .xls lama.
"""

from __future__ import annotations

import io
import math
import os
import posixpath
import re
import time
import xml.etree.ElementTree as ET
import zipfile
from datetime import datetime
from zoneinfo import ZoneInfo

JAKARTA = ZoneInfo("Asia/Jakarta")

BULAN_INDO = {
    1: "JANUARI",
    2: "FEBRUARI",
    3: "MARET",
    4: "APRIL",
    5: "MEI",
    6: "JUNI",
    7: "JULI",
    8: "AGUSTUS",
    9: "SEPTEMBER",
    10: "OKTOBER",
    11: "NOVEMBER",
    12: "DESEMBER",
}

BULAN_VALID = {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}

BULAN_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4,
    "may": 5, "mei": 5, "jun": 6, "jul": 7,
    "aug": 8, "agu": 8, "sep": 9, "oct": 10,
    "okt": 10, "nov": 11, "dec": 12, "des": 12,
}

TARGET_SHEETS = ["I.4_1", "I.4_2", "I.4_3"]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    )
}

UPSERT_SEKI_SQL = """
    INSERT INTO public.seki_kredit_sektor (
        sheet_asal,
        tahun,
        bulan,
        kelompok_bank,
        kategori_pinjaman,
        sektor_kbli,
        nilai_kredit_miliar_rp,
        created_at
    ) VALUES (
        %(sheet_asal)s,
        %(tahun)s,
        %(bulan)s,
        %(kelompok_bank)s,
        %(kategori_pinjaman)s,
        %(sektor_kbli)s,
        %(nilai_kredit_miliar_rp)s,
        %(created_at)s
    )
    ON CONFLICT (tahun, bulan, kelompok_bank, kategori_pinjaman, sektor_kbli)
    DO UPDATE SET
        sheet_asal = EXCLUDED.sheet_asal,
        nilai_kredit_miliar_rp = EXCLUDED.nilai_kredit_miliar_rp,
        created_at = EXCLUDED.created_at
"""


# ---------------------------------------------------------------------------
# Helper Cleaning & Database (Neon DB via Airflow Variable / Env Server)
# ---------------------------------------------------------------------------
def clean_str(val) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def to_float(val) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else f

    s = str(val).strip()
    if not s or s == "-":
        return None
    try:
        f = float(s.replace(",", ""))
        return None if (math.isnan(f) or math.isinf(f)) else f
    except ValueError:
        return None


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
# Download & Parsing Excel SEKI BI In-Memory
# ---------------------------------------------------------------------------
def _klasifikasi_baris(val: str) -> str:
    teks = val.strip()
    if teks.startswith(("1.", "2.", "3.", "4.", "5.", "6.")):
        return "BANK"
    if teks.startswith("Pinjaman"):
        return "KATEGORI"
    return "SEKTOR"


def download_latest_seki_excel(lookback_months: int = 4) -> tuple[bytes, str, str, int]:
    """Unduh file Excel TABEL1_4 dari ZIP SEKI BI terbaru secara in-memory."""
    import requests

    current_date = datetime.now(JAKARTA)

    for i in range(lookback_months):
        target_bulan = current_date.month - i
        target_tahun = current_date.year
        while target_bulan <= 0:
            target_bulan += 12
            target_tahun -= 1

        nama_bulan = BULAN_INDO[target_bulan]
        url_bi = (
            "https://www.bi.go.id/id/statistik/ekonomi-keuangan/seki/Documents/"
            f"SEKI_{nama_bulan}_{target_tahun}.zip"
        )
        print(f"[*] Mengecek: SEKI {nama_bulan} {target_tahun}...")

        try:
            resp = requests.get(url_bi, headers=HEADERS, timeout=60)
        except Exception as exc:
            print(f"[-] Gagal koneksi ke {url_bi}: {exc}. Mundur...")
            continue

        if resp.status_code == 200:
            try:
                with zipfile.ZipFile(io.BytesIO(resp.content)) as zip_ref:
                    for nama_file in zip_ref.namelist():
                        if "TABEL1_4" in nama_file.upper() and nama_file.lower().endswith(
                            (".xls", ".xlsx")
                        ):
                            print(f"[*] Ketemu file Excel: {nama_file}")
                            return (
                                zip_ref.read(nama_file),
                                nama_file,
                                nama_bulan.capitalize(),
                                target_tahun,
                            )
            except zipfile.BadZipFile:
                print("[-] Belum rilis (respons 200 tetapi bukan ZIP). Mundur...")
        else:
            print(f"[-] Belum rilis (Status {resp.status_code}). Mundur...")

    raise RuntimeError(f"File SEKI BI tidak ditemukan dalam {lookback_months} bulan terakhir.")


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


def _read_xlsx_sheets(xls_bytes: bytes) -> dict[str, dict[int, dict[int, str | None]]]:
    """Baca sheet target dari file .xlsx menggunakan pure Python stdlib."""
    target_set = set(TARGET_SHEETS)
    sheets_data: dict[str, dict[int, dict[int, str | None]]] = {}

    with zipfile.ZipFile(io.BytesIO(xls_bytes)) as zf:
        name_map = {n.lower(): n for n in zf.namelist()}

        # 1. Baca sharedStrings.xml jika ada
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

        # 2. Petakan rId -> path file worksheet dari workbook.xml.rels
        rels_path = name_map.get("xl/_rels/workbook.xml.rels")
        wb_path = name_map.get("xl/workbook.xml")
        if not (rels_path and wb_path):
            raise RuntimeError("Struktur XML file .xlsx SEKI tidak valid.")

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

        # 3. Ambil daftar sheet dari workbook.xml
        wb_root = ET.fromstring(zf.read(wb_path))
        sheet_paths: dict[str, str] = {}
        for el in wb_root.iter():
            if _local_name(el.tag) != "sheet":
                continue
            name = el.attrib.get("name")
            if name not in target_set:
                continue
            r_id = None
            for k, v in el.attrib.items():
                if _local_name(k) == "id":
                    r_id = v
                    break
            if r_id and r_id in rel_targets:
                actual_path = name_map.get(rel_targets[r_id].lower())
                if actual_path:
                    sheet_paths[name] = actual_path

        # 4. Parse baris mulai Excel row 5 (skiprows=4)
        for sheet_name in TARGET_SHEETS:
            xml_path = sheet_paths.get(sheet_name)
            if not xml_path:
                continue
            ws_root = ET.fromstring(zf.read(xml_path))
            rows_by_num: dict[int, dict[int, str | None]] = {}
            cur_row_num = 0

            for row_el in ws_root.iter():
                if _local_name(row_el.tag) != "row":
                    continue
                r_attr = row_el.attrib.get("r")
                cur_row_num = int(r_attr) if (r_attr and r_attr.isdigit()) else cur_row_num + 1
                if cur_row_num < 5:
                    continue

                row_cells: dict[int, str | None] = {}
                next_col_idx = 0
                for c_el in row_el:
                    if _local_name(c_el.tag) != "c":
                        continue
                    col_idx = _col_ref_to_idx(c_el.attrib.get("r", ""))
                    if col_idx is None:
                        col_idx = next_col_idx
                    next_col_idx = col_idx + 1

                    cell_type = c_el.attrib.get("t", "")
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
                    rows_by_num[cur_row_num] = row_cells

            sheets_data[sheet_name] = rows_by_num

    return sheets_data


def _read_xls_sheets(xls_bytes: bytes) -> dict[str, dict[int, dict[int, str | None]]]:
    """Fallback membaca file .xls biner lama (memerlukan xlrd di environment)."""
    try:
        import xlrd
    except ImportError as exc:
        raise RuntimeError(
            "File SEKI BI di dalam ZIP berformat .xls lama, sedangkan paket 'xlrd' "
            "belum terinstal di Airflow. Tambahkan 'xlrd' ke _PIP_ADDITIONAL_REQUIREMENTS."
        ) from exc

    wb = xlrd.open_workbook(file_contents=xls_bytes)
    sheets_data: dict[str, dict[int, dict[int, str | None]]] = {}

    for sheet_name in TARGET_SHEETS:
        if sheet_name not in wb.sheet_names():
            continue
        sh = wb.sheet_by_name(sheet_name)
        rows_by_num: dict[int, dict[int, str | None]] = {}
        for r_idx in range(4, sh.nrows):
            row_cells: dict[int, str | None] = {}
            for c_idx in range(sh.ncols):
                cell = sh.cell(r_idx, c_idx)
                if cell.ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK):
                    continue
                val = cell.value
                if val is not None and str(val).strip() != "":
                    row_cells[c_idx] = str(val)
            if row_cells:
                rows_by_num[r_idx + 1] = row_cells
        sheets_data[sheet_name] = rows_by_num

    return sheets_data


def parse_seki_excel(
    xls_bytes: bytes,
    filename: str,
    tahun_rilis: int,
    created_at: datetime,
) -> list[dict]:
    """Cleansing (forward-fill), unpivot sheet I.4_1 s.d. I.4_3, dan deduplikasi."""
    print(f"[*] Memulai parsing & unpivot Excel SEKI BI ({filename})...")
    is_xlsx = filename.lower().endswith(".xlsx") or zipfile.is_zipfile(io.BytesIO(xls_bytes))
    if is_xlsx:
        sheets_data = _read_xlsx_sheets(xls_bytes)
    else:
        sheets_data = _read_xls_sheets(xls_bytes)

    deduped: dict[tuple[int, int, str, str, str], dict] = {}

    for sheet_name in TARGET_SHEETS:
        rows_by_num = sheets_data.get(sheet_name)
        if not rows_by_num:
            continue

        header_row = rows_by_num.get(5)
        if not header_row:
            continue

        max_col = max(header_row.keys())
        seen_headers: dict[str, int] = {}
        col_names: dict[int, str] = {}
        for col_idx in range(max_col + 1):
            base = clean_str(header_row.get(col_idx))
            if not base:
                col_names[col_idx] = f"Unnamed: {col_idx}"
                continue
            cnt = seen_headers.get(base, 0)
            seen_headers[base] = cnt + 1
            col_names[col_idx] = base if cnt == 0 else f"{base}.{cnt}"

        if col_names.get(2) != "Unnamed: 2":
            continue

        month_cols = [
            (col_idx, name)
            for col_idx, name in col_names.items()
            if name.split(".")[0] in BULAN_VALID
        ]

        cur_bank: str | None = None
        cur_kategori: str | None = None

        for row_num in sorted(r for r in rows_by_num if r >= 6):
            row_cells = rows_by_num[row_num]
            desc = clean_str(row_cells.get(2))
            if not desc:
                continue

            tipe = _klasifikasi_baris(desc)
            if tipe == "BANK":
                cur_bank = desc
                continue
            if tipe == "KATEGORI":
                cur_kategori = desc
                continue

            if not (cur_bank and cur_kategori):
                continue

            for col_idx, col_name in month_cols:
                nilai = to_float(row_cells.get(col_idx))
                if nilai is None:
                    continue

                bulan_str = col_name.split(".")[0]
                bulan_num = BULAN_MAP.get(bulan_str.lower()[:3])
                if bulan_num is None:
                    continue

                tahun = int(tahun_rilis) if ".1" in col_name else int(tahun_rilis - 1)
                key = (tahun, bulan_num, cur_bank, cur_kategori, desc)
                if key in deduped:
                    continue

                deduped[key] = {
                    "sheet_asal": sheet_name,
                    "tahun": tahun,
                    "bulan": bulan_num,
                    "kelompok_bank": cur_bank,
                    "kategori_pinjaman": cur_kategori,
                    "sektor_kbli": desc,
                    "nilai_kredit_miliar_rp": nilai,
                    "created_at": created_at,
                }

    records = list(deduped.values())
    print(f"[*] Parsing SEKI BI selesai: {len(records)} baris bersih siap di-UPSERT.")
    return records