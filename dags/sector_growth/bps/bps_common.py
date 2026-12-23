"""Helper pipeline BPS Ekspor-Impor (bulanan nasional & HS 2 digit); dipakai bps_dag.

Alur 100% in-memory (tanpa pandas, tanpa CSV):
    BPS WebAPI dataexim (tahun berjalan; mundur ke tahun sebelumnya bila belum rilis)
    -> agregasi bulanan & HS2 per bulan
    -> UPSERT ke Neon (public.arza_bps_exim_monthly dan public.arza_bps_exim_hs2).

Tabel HS2 menyimpan SEMUA bulan pada tahun tersebut (bukan hanya bulan terbaru),
agar grafik tren per komoditas di dashboard tampil dari Januari.

Hasilnya sama dengan pipeline lokal:
    scraping/bps_exim (CSV) + pipelines/.../ingest_bps_exim.py
"""

from __future__ import annotations

import json
import os
import re
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

JAKARTA = ZoneInfo("Asia/Jakarta")

BASE_URL = "https://webapi.bps.go.id/v1/api/dataexim"
HEADERS = {"User-Agent": "Mozilla/5.0"}
# Jeda antar panggilan API. BPS membatasi jumlah request per menit (HTTP 429 Too Many Requests).
REQUEST_DELAY_SECONDS = 3
HS_CODES = [f"{i:02d}" for i in range(1, 100)]
SOURCES = {1: "EKSPOR", 2: "IMPOR"}
MONTH_NAMES = {
    1: "Januari", 2: "Februari", 3: "Maret", 4: "April", 5: "Mei", 6: "Juni",
    7: "Juli", 8: "Agustus", 9: "September", 10: "Oktober", 11: "November", 12: "Desember",
}
# Nama file asal tetap diisi agar kolom source_file konsisten dengan hasil ingest lokal.
MONTHLY_SOURCE_FILE = "bps_ekspor_impor_bulanan.csv"
HS2_SOURCE_FILE = "bps_ekspor_impor_hs2_bulanan.csv"

MONTHLY_SQL = """
INSERT INTO public.arza_bps_exim_monthly (
    tahun, bulan, nilai_ekspor_usd, berat_ekspor_kg,
    nilai_impor_usd, berat_impor_kg, source_file, raw_data, created_at
) VALUES (
    %(tahun)s, %(bulan)s, %(nilai_ekspor_usd)s, %(berat_ekspor_kg)s,
    %(nilai_impor_usd)s, %(berat_impor_kg)s, %(source_file)s, %(raw_data)s, %(created_at)s
)
ON CONFLICT (tahun, bulan) DO UPDATE SET
    nilai_ekspor_usd = EXCLUDED.nilai_ekspor_usd,
    berat_ekspor_kg = EXCLUDED.berat_ekspor_kg,
    nilai_impor_usd = EXCLUDED.nilai_impor_usd,
    berat_impor_kg = EXCLUDED.berat_impor_kg,
    source_file = EXCLUDED.source_file,
    raw_data = EXCLUDED.raw_data
"""

HS2_SQL = """
INSERT INTO public.arza_bps_exim_hs2 (
    tahun, bulan, kode_hs, deskripsi_hs, nilai_ekspor_usd,
    berat_ekspor_kg, nilai_impor_usd, berat_impor_kg,
    source_file, raw_data, created_at
) VALUES (
    %(tahun)s, %(bulan)s, %(kode_hs)s, %(deskripsi_hs)s, %(nilai_ekspor_usd)s,
    %(berat_ekspor_kg)s, %(nilai_impor_usd)s, %(berat_impor_kg)s,
    %(source_file)s, %(raw_data)s, %(created_at)s
)
ON CONFLICT (tahun, bulan, kode_hs) DO UPDATE SET
    deskripsi_hs = EXCLUDED.deskripsi_hs,
    nilai_ekspor_usd = EXCLUDED.nilai_ekspor_usd,
    berat_ekspor_kg = EXCLUDED.berat_ekspor_kg,
    nilai_impor_usd = EXCLUDED.nilai_impor_usd,
    berat_impor_kg = EXCLUDED.berat_impor_kg,
    source_file = EXCLUDED.source_file,
    raw_data = EXCLUDED.raw_data
"""


# ---------------------------------------------------------------------------
# Konfigurasi (API key & koneksi DB dari Airflow Variable / env)
# ---------------------------------------------------------------------------
def _setting(name: str) -> str:
    value = None
    try:
        from airflow.sdk import Variable

        value = Variable.get(name, default=None)
    except Exception:
        value = None
    return (value or os.getenv(name) or "").strip()


def resolve_api_key() -> str:
    value = _setting("BPS_API_KEY")
    if not value:
        raise RuntimeError("API key BPS belum diatur! Set Airflow Variable atau env 'BPS_API_KEY'.")
    return value


def resolve_db_url() -> str:
    value = _setting("SECTOR_GROWTH_DB_URL")
    if not value:
        raise RuntimeError("Koneksi DB belum diatur! Set Airflow Variable atau env 'SECTOR_GROWTH_DB_URL'.")
    for prefix in ("postgres://", "postgresql://"):
        if value.startswith(prefix):
            return "postgresql+psycopg2://" + value[len(prefix):]
    return value


def get_neon_engine(max_retries: int = 5):
    from sqlalchemy import create_engine, text

    engine = create_engine(resolve_db_url(), connect_args={"connect_timeout": 20}, pool_pre_ping=True)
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
            time.sleep(10 * attempt)


# ---------------------------------------------------------------------------
# Ambil data dari BPS WebAPI
# ---------------------------------------------------------------------------
def _retry_wait(response, attempt: int) -> float:
    """Lama tunggu sebelum mencoba lagi; ikuti header Retry-After bila BPS mengirimkannya."""
    retry_after = response.headers.get("Retry-After") if response is not None else None
    if retry_after and str(retry_after).strip().isdigit():
        return min(float(retry_after), 300.0)
    if response is not None and response.status_code == 429:
        return 60.0 * attempt          # 60, 120, 180, ... detik
    return 5.0 * attempt               # error jaringan / 5xx biasa


def fetch_exim(sess, api_key: str, source: int, hs_code: str, year: int, max_attempts: int = 6) -> list[dict]:
    url = f"{BASE_URL}/sumber/{source}/kodehs/{hs_code}/jenishs/1/tahun/{year}/periode/1/key/{api_key}/"
    for attempt in range(1, max_attempts + 1):
        response = None
        try:
            response = sess.get(url, timeout=60)
            response.raise_for_status()
            result = response.json()
            if result.get("status") != "OK":
                raise RuntimeError(f"API BPS error: {result}")
            if result.get("data-availability") != "available":
                return []
            return result.get("data", [])
        except Exception as error:
            # Pesan error requests memuat URL lengkap; sembunyikan API key dari log.
            message = str(error).replace(api_key, "***")
            if attempt == max_attempts:
                raise RuntimeError(f"Gagal mengambil tahun {year}, HS {hs_code}, sumber {source}: {message}") from None
            wait = _retry_wait(response, attempt)
            print(f"  Percobaan {attempt}/{max_attempts} gagal ({message[:80]}); tunggu {wait:.0f} detik...")
            time.sleep(wait)
    return []


def normalize_records(records: list[dict], source: int, hs_code: str, year: int) -> list[dict]:
    normalized = []
    for row in records:
        match = re.search(r"\[(\d{1,2})\]", str(row.get("bulan", "")))
        if not match or not 1 <= int(match.group(1)) <= 12:
            continue
        normalized.append({
            "year": year,
            "month": int(match.group(1)),
            "hs_code": hs_code,
            "hs_description": row.get("kodehs", ""),
            "value": float(row.get("value") or 0),
            "netweight": float(row.get("netweight") or 0),
            "source": source,
        })
    return normalized


def collect_year(sess, api_key: str, year: int) -> list[dict]:
    records = []
    total = len(HS_CODES) * len(SOURCES)
    counter = 0
    for hs_code in HS_CODES:
        for source, source_name in SOURCES.items():
            counter += 1
            print(f"[{counter}/{total}] {source_name} HS {hs_code} - {year}")
            records.extend(normalize_records(fetch_exim(sess, api_key, source, hs_code, year), source, hs_code, year))
            time.sleep(REQUEST_DELAY_SECONDS)  # jeda agar tidak kena batas request API BPS
    return records


# ---------------------------------------------------------------------------
# Agregasi (pengganti groupby + merge pandas)
# ---------------------------------------------------------------------------
class _Sum:
    """Penjumlahan Kahan, sama seperti groupby().sum() pandas, agar angkanya identik."""

    __slots__ = ("total", "comp")

    def __init__(self):
        self.total = 0.0
        self.comp = 0.0

    def add(self, value: float):
        y = value - self.comp
        t = self.total + y
        self.comp = t - self.total - y
        self.total = t


def _aggregate(records: list[dict], key_fn) -> dict:
    """{key: {source: (value_sum, netweight_sum)}} dengan urutan kemunculan dipertahankan."""
    sums: dict = {}
    for rec in records:
        by_source = sums.setdefault(key_fn(rec), {})
        value_sum, weight_sum = by_source.setdefault(rec["source"], (_Sum(), _Sum()))
        value_sum.add(rec["value"])
        weight_sum.add(rec["netweight"])
    return {
        key: {src: (v.total, w.total) for src, (v, w) in by_source.items()}
        for key, by_source in sums.items()
    }


def _values(by_source: dict) -> dict:
    export = by_source.get(1, (0.0, 0.0))
    import_ = by_source.get(2, (0.0, 0.0))
    return {
        "Nilai Ekspor (USD)": float(export[0]),
        "Berat Ekspor (Kg)": float(export[1]),
        "Nilai Impor (USD)": float(import_[0]),
        "Berat Impor (Kg)": float(import_[1]),
    }


def _parse_hs(value: str) -> tuple[str, str | None]:
    match = re.match(r"^\s*\[?(\d{2})\]?\s*[-–:]?\s*(.*?)\s*$", value)
    if not match:
        raise ValueError(f"Format kode HS tidak dikenali: {value!r}")
    return match.group(1), (match.group(2).strip() or None)


def _db_row(year: int, month: int, values: dict) -> dict:
    return {
        "tahun": int(year),
        "bulan": int(month),
        "nilai_ekspor_usd": values["Nilai Ekspor (USD)"],
        "berat_ekspor_kg": values["Berat Ekspor (Kg)"],
        "nilai_impor_usd": values["Nilai Impor (USD)"],
        "berat_impor_kg": values["Berat Impor (Kg)"],
    }


def _raw_data(row: dict) -> dict:
    """raw_data = satu baris "CSV" seperti yang dulu disimpan oleh ingest lokal."""
    raw = {"Tahun": row["tahun"], "Bulan": MONTH_NAMES[row["bulan"]]}
    if "hs_label" in row:
        raw["Kode HS dan Deskripsi"] = row["hs_label"]
    raw.update({
        "Nilai Ekspor (USD)": row["nilai_ekspor_usd"],
        "Berat Ekspor (Kg)": row["berat_ekspor_kg"],
        "Nilai Impor (USD)": row["nilai_impor_usd"],
        "Berat Impor (Kg)": row["berat_impor_kg"],
    })
    return raw


def build_monthly_rows(records: list[dict]) -> list[dict]:
    """Total ekspor-impor nasional per bulan (setara bps_ekspor_impor_bulanan.csv)."""
    grouped = _aggregate(records, lambda r: (r["year"], r["month"]))
    return [_db_row(year, month, _values(by_source)) for (year, month), by_source in sorted(grouped.items())]


def build_hs2_rows(records: list[dict]) -> list[dict]:
    """Ekspor-impor per HS 2 digit untuk SETIAP bulan yang tersedia."""
    grouped = _aggregate(
        records,
        lambda r: (r["year"], r["month"], r["hs_code"], r["hs_description"] or f"[{r['hs_code']}]"),
    )
    by_key: dict = {}
    for (year, month, _, description), by_source in sorted(
        grouped.items(), key=lambda item: (item[0][0], item[0][1], item[0][3])
    ):
        kode, deskripsi = _parse_hs(description)
        by_key[(year, month, kode)] = {
            **_db_row(year, month, _values(by_source)),
            "kode_hs": kode,
            "deskripsi_hs": deskripsi,
            "hs_label": description,
        }
    return list(by_key.values())


# ---------------------------------------------------------------------------
# Task 1: ambil + agregasi (hasil kecil, aman untuk XCom)
# ---------------------------------------------------------------------------
def fetch_bps_exim(max_years_back: int = 2) -> dict:
    """Ambil data tahun berjalan; bila belum tersedia (awal tahun), mundur ke tahun sebelumnya."""
    import requests

    api_key = resolve_api_key()
    sess = requests.Session()
    sess.headers.update(HEADERS)

    current_year = datetime.now(JAKARTA).year
    records: list[dict] = []
    for year in range(current_year, current_year - max_years_back - 1, -1):
        print(f"Mencoba mengambil data tahun {year}...")
        records = collect_year(sess, api_key, year)
        if records:
            print(f"Data tahun {year} berhasil ditemukan. Total record API: {len(records)}")
            break
        print(f"Data tahun {year} belum tersedia.")
    if not records:
        raise ValueError(f"Data BPS tidak ditemukan dalam {max_years_back + 1} tahun terakhir.")

    monthly = build_monthly_rows(records)
    hs2 = build_hs2_rows(records)
    first, last = monthly[0], monthly[-1]
    print(
        f"Periode: {MONTH_NAMES[first['bulan']]} {first['tahun']} - {MONTH_NAMES[last['bulan']]} {last['tahun']} "
        f"({len(monthly)} bulan; HS2 {len(hs2)} baris)"
    )
    return {"monthly": monthly, "hs2": hs2}


# ---------------------------------------------------------------------------
# Task 2: UPSERT ke Neon (satu transaksi)
# ---------------------------------------------------------------------------
def load_bps_exim(data: dict) -> dict:
    from psycopg2.extras import Json, execute_batch

    def dumps(obj):
        return json.dumps(obj, ensure_ascii=False, default=str)

    now = datetime.now(timezone.utc)
    monthly = [
        {**row, "source_file": MONTHLY_SOURCE_FILE, "raw_data": Json(_raw_data(row), dumps=dumps), "created_at": now}
        for row in data.get("monthly", [])
    ]
    hs2 = [
        {**row, "source_file": HS2_SOURCE_FILE, "raw_data": Json(_raw_data(row), dumps=dumps), "created_at": now}
        for row in data.get("hs2", [])
    ]
    if not monthly and not hs2:
        raise ValueError("Tidak ada data BPS untuk dimuat.")

    engine = get_neon_engine()
    raw = engine.raw_connection()
    try:
        with raw.cursor() as cur:
            if monthly:
                execute_batch(cur, MONTHLY_SQL, monthly, page_size=100)
            if hs2:
                execute_batch(cur, HS2_SQL, hs2, page_size=100)
        raw.commit()
    except Exception:
        raw.rollback()
        raise
    finally:
        raw.close()
        engine.dispose()

    print(f"Total BPS: monthly={len(monthly)}; HS2={len(hs2)} UPSERT.")
    return {"monthly": len(monthly), "hs2": len(hs2)}