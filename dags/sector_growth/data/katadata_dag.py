"""DAG Airflow 3.1.1 untuk pipeline berita Data Center & Cloud — Katadata."""

from datetime import datetime, timedelta
from airflow.sdk import DAG, task

from sector_growth.data.data_common import (
    JAKARTA, enrich, load_rows, scrape_katadata, update_status,
)

# Harus sama persis dengan nilai kolom `source` di public.arza_data_center_news.
SOURCE = "Katadata"

with DAG(
    dag_id="data_center_katadata",
    description="Scraping, enrichment, klasifikasi subtopik, dan UPSERT berita Katadata ke Neon DB.",
    start_date=datetime(2026, 9, 21, tzinfo=JAKARTA),
    schedule="20 23 * * 0",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "arza", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["sector_growth", "data_center_cloud", "news", "katadata"],
):
    @task
    def scrape_katadata_articles() -> list[dict]:
        rows = scrape_katadata()
        print(f"[Katadata] Total artikel hasil scraping: {len(rows)}")
        return rows

    @task
    def enrich_katadata_articles(rows: list[dict]) -> list[dict]:
        enriched_rows = enrich(rows, SOURCE)
        print(f"[Katadata] Artikel setelah enrichment: {len(enriched_rows)}")
        return enriched_rows

    @task
    def load_katadata_articles(rows: list[dict]) -> int:
        total = load_rows(rows)
        print(f"[Katadata] Artikel diproses ke Neon DB: {total}")
        return total

    @task
    def update_katadata_pipeline_status(total_loaded: int) -> int:
        # Hanya baris milik sumber ini yang di-update pipeline_last_updated-nya.
        update_status(SOURCE)
        print(f"[Katadata] Pipeline selesai. Total diproses: {total_loaded}")
        return total_loaded

    scraped = scrape_katadata_articles()
    enriched = enrich_katadata_articles(scraped)
    loaded = load_katadata_articles(enriched)
    update_katadata_pipeline_status(loaded)