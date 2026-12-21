"""DAG Airflow 3.1.1 untuk pipeline BPS Ekspor-Impor (bulanan nasional & HS 2 digit)."""

from datetime import datetime, timedelta
from airflow.sdk import DAG, task

from sector_growth.bps.bps_common import JAKARTA, fetch_bps_exim, load_bps_exim

with DAG(
    dag_id="bps",
    description="Ambil data ekspor-impor BPS WebAPI lalu UPSERT ke arza_bps_exim_monthly dan arza_bps_exim_hs2.",
    start_date=datetime(2026, 12, 21, tzinfo=JAKARTA),
    # Tanggal 20 tiap bulan 03:00 WIB; BPS merilis data ekspor-impor sekitar pertengahan bulan.
    schedule="0 3 20 * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "arza", "retries": 1, "retry_delay": timedelta(minutes=15)},
    tags=["sector_growth", "talent_trade", "bps"],
):
    @task(execution_timeout=timedelta(minutes=60))
    def fetch_bps_exim_data() -> dict:
        data = fetch_bps_exim()
        print(f"[BPS] Bulanan: {len(data['monthly'])} baris; HS2: {len(data['hs2'])} baris")
        return data

    @task(execution_timeout=timedelta(minutes=15))
    def load_bps_exim_data(data: dict) -> dict:
        counts = load_bps_exim(data)
        print(f"[BPS] Pipeline selesai: {counts}")
        return counts

    load_bps_exim_data(fetch_bps_exim_data())