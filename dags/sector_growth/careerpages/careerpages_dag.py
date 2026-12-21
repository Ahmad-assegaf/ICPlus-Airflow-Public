"""DAG Airflow 3.1.1 untuk pipeline Career Pages (Alkindo, BCA)."""

from datetime import datetime, timedelta
from airflow.sdk import DAG, task

from sector_growth.careerpages.careerpages_common import (
    JAKARTA, load_career_pages, scrape_alkindo, scrape_bca,
)

with DAG(
    dag_id="careerpages",
    description="Scraping lowongan OPEN di career page Alkindo dan BCA lalu ganti isi public.arza_career_pages.",
    start_date=datetime(2026, 12, 21, tzinfo=JAKARTA),
    # Senin 02:00 WIB, setelah DAG jobportal (01:00).
    schedule="0 2 * * 1",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "arza", "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["sector_growth", "talent_trade", "careerpages"],
):
    @task(execution_timeout=timedelta(minutes=30))
    def scrape_alkindo_jobs() -> list[dict]:
        rows = scrape_alkindo()
        print(f"[Alkindo] Total lowongan aktif hasil scraping: {len(rows)}")
        return rows

    @task(execution_timeout=timedelta(minutes=30))
    def scrape_bca_jobs() -> list[dict]:
        rows = scrape_bca()
        print(f"[BCA] Total lowongan hasil scraping: {len(rows)}")
        return rows

    @task(execution_timeout=timedelta(minutes=15))
    def load_career_page_jobs(alkindo: list[dict], bca: list[dict]) -> int:
        # Hanya jalan bila KEDUA scraper berhasil, jadi isi tabel lama
        # tidak terhapus kalau salah satu situs sedang bermasalah.
        counts = load_career_pages(alkindo, bca)
        total = sum(counts.values())
        print(f"[Career Pages] Pipeline selesai. Total lowongan OPEN dimuat: {total}")
        return total

    load_career_page_jobs(scrape_alkindo_jobs(), scrape_bca_jobs())