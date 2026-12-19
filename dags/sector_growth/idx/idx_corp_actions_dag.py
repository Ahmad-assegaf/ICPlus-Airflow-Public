"""DAG Airflow 3.1.1: Scraper IDX Corporate Actions -> Neon DB (public.idx_corporate_actions)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, task

from sector_growth.idx.idx_common import (
    JAKARTA,
    UPSERT_CORP_ACTIONS_SQL,
    get_neon_engine,
    scrape_idx_corp_actions,
    transform_corp_action_rows,
    upsert_batch,
)

with DAG(
    dag_id="sector_growth_idx_corp_actions",
    description="Scrape in-memory IDX Corporate Actions lalu UPSERT ke public.idx_corporate_actions.",
    start_date=datetime(2026, 1, 1, tzinfo=JAKARTA),
    schedule="30 23 * * 0",  # Setiap Minggu jam 23:30 WIB
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "alfin",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["sector_growth", "idx", "corporate_actions", "bronze"],
):

    @task
    def sync_idx_corp_actions() -> int:
        rows = scrape_idx_corp_actions(days_back=90, max_retries=3)
        if not rows:
            print("IDX Corporate Actions: Tidak ada data untuk di-UPSERT.")
            return 0

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        records = transform_corp_action_rows(rows, created_at=now)
        if not records:
            print("IDX Corporate Actions: Tidak ada baris valid setelah cleaning.")
            return 0

        engine = get_neon_engine()
        try:
            processed = upsert_batch(engine, UPSERT_CORP_ACTIONS_SQL, records)
            print(f"IDX Corporate Actions selesai: {processed} baris di-UPSERT.")
            return processed
        finally:
            engine.dispose()

    sync_idx_corp_actions()