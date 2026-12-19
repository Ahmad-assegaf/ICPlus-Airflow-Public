"""DAG Airflow 3.1.1: Scraper BI SEKI Kredit (Tabel I.4) -> Neon DB (public.seki_kredit_sektor)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, task

from sector_growth.bi.bi_seki_common import (
    JAKARTA,
    UPSERT_SEKI_SQL,
    download_latest_seki_excel,
    get_neon_engine,
    parse_seki_excel,
    upsert_batch,
)

with DAG(
    dag_id="sector_growth_bi_seki_kredit",
    description="Unduh ZIP SEKI BI terbaru, parse Tabel I.4 in-memory, lalu UPSERT ke public.seki_kredit_sektor.",
    start_date=datetime(2026, 1, 1, tzinfo=JAKARTA),
    schedule="45 23 25 * *",  # Setiap tanggal 25 jam 23:45 WIB (bulanan)
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "alfin",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["sector_growth", "bi", "seki", "kredit", "bronze"],
):

    @task
    def sync_bi_seki_kredit() -> int:
        xls_bytes, filename, bulan_rilis, tahun_rilis = download_latest_seki_excel(
            lookback_months=4
        )
        print(f"[*] Memproses rilis SEKI {bulan_rilis} {tahun_rilis}...")

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        records = parse_seki_excel(
            xls_bytes=xls_bytes,
            filename=filename,
            tahun_rilis=tahun_rilis,
            created_at=now,
        )
        if not records:
            print("SEKI BI: Tidak ada baris valid untuk di-UPSERT.")
            return 0

        engine = get_neon_engine()
        try:
            processed = upsert_batch(engine, UPSERT_SEKI_SQL, records)
            print(f"SEKI BI selesai: {processed} baris di-UPSERT ke seki_kredit_sektor.")
            return processed
        finally:
            engine.dispose()

    sync_bi_seki_kredit()