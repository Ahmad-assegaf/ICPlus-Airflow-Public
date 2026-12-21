"""DAG Airflow 3.1.1 untuk pipeline Job Portals (Jobnesia, Magenta, BersamaBUMN)."""

from datetime import datetime, timedelta
from airflow.sdk import DAG, task

from sector_growth.jobportal.jobportal_common import (
    JAKARTA, load_job_portals, scrape_bersamabumn, scrape_jobnesia, scrape_magenta,
)

with DAG(
    dag_id="jobportal",
    description="Scraping Jobnesia, Magenta, dan BersamaBUMN lalu full refresh ke public.arza_job_portals.",
    start_date=datetime(2026, 12, 21, tzinfo=JAKARTA),
    # Senin 01:00 WIB, setelah DAG berita Data Center (Minggu malam) selesai.
    schedule="0 1 * * 1",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "arza", "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["sector_growth", "talent_trade", "jobportal"],
):
    @task(execution_timeout=timedelta(minutes=90))
    def scrape_jobnesia_jobs() -> list[dict]:
        rows = scrape_jobnesia()
        print(f"[Jobnesia] Total lowongan hasil scraping: {len(rows)}")
        return rows

    @task(execution_timeout=timedelta(minutes=60))
    def scrape_magenta_jobs() -> list[dict]:
        rows = scrape_magenta()
        print(f"[Magenta] Total lowongan OPEN hasil scraping: {len(rows)}")
        return rows

    @task(execution_timeout=timedelta(minutes=60))
    def scrape_bersamabumn_jobs() -> list[dict]:
        rows = scrape_bersamabumn()
        print(f"[BersamaBUMN] Total lowongan hasil scraping: {len(rows)}")
        return rows

    @task(execution_timeout=timedelta(minutes=20))
    def load_job_portal_jobs(jobnesia: list[dict], magenta: list[dict], bersamabumn: list[dict]) -> int:
        # Hanya jalan bila KETIGA scraper berhasil, jadi data lama di Neon
        # tidak terhapus kalau salah satu situs sedang bermasalah.
        counts = load_job_portals(jobnesia, magenta, bersamabumn)
        total = sum(counts.values())
        print(f"[Job Portals] Pipeline selesai. Total lowongan dimuat: {total}")
        return total

    load_job_portal_jobs(scrape_jobnesia_jobs(), scrape_magenta_jobs(), scrape_bersamabumn_jobs())