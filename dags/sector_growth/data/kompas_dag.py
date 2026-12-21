"""DAG Airflow 3.1.1 untuk pipeline berita Data Center & Cloud — Kompas."""

from datetime import datetime, timedelta
from airflow.sdk import DAG, task

from sector_growth.data.data_common import (
    JAKARTA, enrich, load_rows, scrape_kompas, update_status,
)

# Harus sama persis dengan nilai kolom `source` di public.arza_data_center_news.
SOURCE = "KOMPAS"

with DAG(
    dag_id="data_center_kompas",
    description="Scraping, enrichment, klasifikasi subtopik, dan UPSERT berita Kompas ke Neon DB.",
    start_date=datetime(2026, 9, 21, tzinfo=JAKARTA),
    schedule="40 23 * * 0",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "arza", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["sector_growth", "data_center_cloud", "news", "kompas"],
):
    @task
    def scrape_kompas_articles() -> list[dict]:
        rows = scrape_kompas()
        print(f"[Kompas] Total artikel hasil scraping: {len(rows)}")
        return rows

    @task
    def enrich_kompas_articles(rows: list[dict]) -> list[dict]:
        enriched_rows = enrich(rows, SOURCE)
        print(f"[Kompas] Artikel setelah enrichment: {len(enriched_rows)}")
        return enriched_rows

    @task
    def load_kompas_articles(rows: list[dict]) -> int:
        total = load_rows(rows)
        print(f"[Kompas] Artikel diproses ke Neon DB: {total}")
        return total

    @task
    def update_kompas_pipeline_status(total_loaded: int) -> int:
        # Hanya baris milik sumber ini yang di-update pipeline_last_updated-nya.
        update_status(SOURCE)
        print(f"[Kompas] Pipeline selesai. Total diproses: {total_loaded}")
        return total_loaded

    scraped = scrape_kompas_articles()
    enriched = enrich_kompas_articles(scraped)
    loaded = load_kompas_articles(enriched)
    update_kompas_pipeline_status(loaded)