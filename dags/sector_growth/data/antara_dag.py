"""DAG Airflow 3.1.1 untuk pipeline berita Data Center & Cloud — Antara."""

from datetime import datetime, timedelta
from airflow.sdk import DAG, task

from sector_growth.data.data_common import (
    JAKARTA, enrich, load_rows, scrape_antara, update_status,
)

# Harus sama persis dengan nilai kolom `source` di public.arza_data_center_news.
SOURCE = "ANTARA"

with DAG(
    dag_id="data_center_antara",
    description="Scraping, enrichment, klasifikasi subtopik, dan UPSERT berita Antara ke Neon DB.",
    start_date=datetime(2026, 9, 21, tzinfo=JAKARTA),
    schedule="0 23 * * 0",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "arza", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["sector_growth", "data_center_cloud", "news", "antara"],
):
    @task
    def scrape_antara_articles() -> list[dict]:
        rows = scrape_antara()
        print(f"[Antara] Total artikel hasil scraping: {len(rows)}")
        return rows

    @task
    def enrich_antara_articles(rows: list[dict]) -> list[dict]:
        enriched_rows = enrich(rows, SOURCE)
        print(f"[Antara] Artikel setelah enrichment: {len(enriched_rows)}")
        return enriched_rows

    @task
    def load_antara_articles(rows: list[dict]) -> int:
        total = load_rows(rows)
        print(f"[Antara] Artikel diproses ke Neon DB: {total}")
        return total

    @task
    def update_antara_pipeline_status(total_loaded: int) -> int:
        # Hanya baris milik sumber ini yang di-update pipeline_last_updated-nya.
        update_status(SOURCE)
        print(f"[Antara] Pipeline selesai. Total diproses: {total_loaded}")
        return total_loaded

    scraped = scrape_antara_articles()
    enriched = enrich_antara_articles(scraped)
    loaded = load_antara_articles(enriched)
    update_antara_pipeline_status(loaded)