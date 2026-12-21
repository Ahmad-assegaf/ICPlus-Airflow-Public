"""Modul pembantu bersama untuk pipeline IDX -> Neon DB.

100% in-memory, tanpa pandas dan python-dotenv.
Menggunakan curl_cffi jika tersedia di environment Airflow, dengan fallback
otomatis ke requests.Session + session warmup ke halaman IDX.
"""

from __future__ import annotations

import math
import os
import random
import re
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

JAKARTA = ZoneInfo("Asia/Jakarta")

IDX_WARMUP_URL = "https://www.idx.co.id/en/listed-companies/corporate-actions/"
IDX_CORP_ACTION_URL = "https://www.idx.co.id/primary/ListingActivity/GetIssuedHistory"

WARMUP_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,id;q=0.8",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
}

API_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9,id;q=0.8",
    "Connection": "keep-alive",
    "Origin": "https://www.idx.co.id",
    "Referer": IDX_WARMUP_URL,
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-origin",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
}

UPSERT_CORP_ACTIONS_SQL = """
    INSERT INTO public.idx_corporate_actions (
        kode_emiten,
        tanggal_pencatatan,
        jenis_tindakan,
        jumlah_saham,
        jumlah_saham_setelah_tindakan,
        created_at
    ) VALUES (
        %(kode_emiten)s,
        %(tanggal_pencatatan)s,
        %(jenis_tindakan)s,
        %(jumlah_saham)s,
        %(jumlah_saham_setelah_tindakan)s,
        %(created_at)s
    )
    ON CONFLICT (kode_emiten, tanggal_pencatatan, jenis_tindakan)
    DO UPDATE SET
        jumlah_saham = EXCLUDED.jumlah_saham,
        jumlah_saham_setelah_tindakan = EXCLUDED.jumlah_saham_setelah_tindakan,
        created_at = EXCLUDED.created_at
"""


# ---------------------------------------------------------------------------
# Helper Cleaning & Parsing (Pure Python Stdlib)
# ---------------------------------------------------------------------------
def clean_str(val) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def parse_idx_date(val) -> date | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val

    s = clean_str(val)
    if not s:
        return None

    m_iso = re.search(r"(\d{4})-(\d{1,2})-(\d{1,2})", s)
    if m_iso:
        try:
            return date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)))
        except ValueError:
            pass

    for fmt in ("%Y%m%d", "%d/%m/%Y", "%m/%d/%Y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s[:10], fmt).date()
        except ValueError:
            continue
    return None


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


# ---------------------------------------------------------------------------
# Helper Database (Neon DB via Airflow Variable / Env Server)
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
# Scraping & Transformasi IDX Corporate Actions In-Memory
# ---------------------------------------------------------------------------
def _build_idx_session():
    """Buat HTTP session: prioritaskan curl_cffi, fallback ke requests.Session."""
    try:
        from curl_cffi import requests as cffi_requests

        try:
            session = cffi_requests.Session(impersonate="chrome124")
        except Exception:
            session = cffi_requests.Session(impersonate="chrome")
        print("[*] Menggunakan curl_cffi session untuk API IDX.")
        return session, True
    except ImportError:
        import requests

        print("[INFO] curl_cffi tidak terinstal di Airflow, fallback ke requests.Session + warmup.")
        return requests.Session(), False


def scrape_idx_corp_actions(days_back: int = 90, max_retries: int = 3) -> list[dict]:
    """Menarik data Corporate Actions dari API IDX secara in-memory."""
    today = datetime.now(JAKARTA)
    start_date = today - timedelta(days=days_back)

    params = {
        "caType": "",
        "dateFrom": start_date.strftime("%Y%m%d"),
        "dateTo": today.strftime("%Y%m%d"),
        "start": 0,
        "length": 9999,
        "language": "en-us",
    }

    print(
        f"[*] Menarik IDX Corporate Actions ({start_date.strftime('%Y-%m-%d')} "
        f"s.d. {today.strftime('%Y-%m-%d')})..."
    )

    for attempt in range(1, max_retries + 1):
        session, using_cffi = _build_idx_session()
        try:
            # Session warmup agar cookie/token dasar IDX terbentuk sebelum hit API
            try:
                warm = session.get(IDX_WARMUP_URL, headers=WARMUP_HEADERS, timeout=20)
                print(f"    [Warmup] HTTP {warm.status_code} ({'curl_cffi' if using_cffi else 'requests'})")
                time.sleep(random.uniform(1.0, 2.5))
            except Exception as warm_exc:
                print(f"    [Warmup WARN] Lewati warmup: {warm_exc}")

            resp = session.get(
                IDX_CORP_ACTION_URL,
                params=params,
                headers=API_HEADERS,
                timeout=30,
            )
            if resp.status_code == 200:
                payload = resp.json()
                rows = payload.get("data", [])
                print(f"[*] Berhasil menarik {len(rows)} baris Corporate Actions dari API IDX.")
                return rows

            print(
                f"    [WARN] HTTP {resp.status_code} (percobaan {attempt}/{max_retries}): "
                f"{resp.text[:120]}"
            )
        except Exception as exc:
            print(f"    [WARN] Gagal koneksi (percobaan {attempt}/{max_retries}): {exc}")
        finally:
            try:
                session.close()
            except Exception:
                pass

        if attempt < max_retries:
            time.sleep(random.uniform(5.0, 10.0))

    raise RuntimeError(f"Gagal menarik IDX Corporate Actions setelah {max_retries} percobaan.")


def transform_corp_action_rows(rows: list[dict], created_at: datetime) -> list[dict]:
    """Validasi dan deduplikasi baris Corporate Actions sebelum UPSERT batch."""
    deduped: dict[tuple[str, date, str], dict] = {}
    for r in rows:
        kode = clean_str(r.get("KodeEmiten"))
        tgl = parse_idx_date(r.get("TanggalPencatatan"))
        jenis = clean_str(r.get("JenisTindakan"))
        if not (kode and tgl and jenis):
            continue

        key = (kode, tgl, jenis)
        if key in deduped:
            continue

        deduped[key] = {
            "kode_emiten": kode,
            "tanggal_pencatatan": tgl,
            "jenis_tindakan": jenis,
            "jumlah_saham": to_float(r.get("JumlahSaham")),
            "jumlah_saham_setelah_tindakan": to_float(r.get("JumlahSahamSetelahTindakan")),
            "created_at": created_at,
        }

    return list(deduped.values())