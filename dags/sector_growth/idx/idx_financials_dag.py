"""DAG Airflow 3.1.1: Scraper IDX Financials (XBRL Excel) -> Neon DB (public.idx_financial_statements)."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, task

from sector_growth.idx.idx_common import JAKARTA, get_neon_engine
from sector_growth.idx.idx_financials_common import (
    PERIODE_TO_KUARTAL,
    detect_default_period,
    get_existing_emiten,
    get_links_from_db,
    ingest_financial_batch,
    scrape_idx_financials,
)

with DAG(
    dag_id="sector_growth_idx_financials",
    description="Scrape in-memory Laporan Keuangan XBRL (.xlsx) IDX lalu UPSERT ke public.idx_financial_statements.",
    start_date=datetime(2026, 1, 1, tzinfo=JAKARTA),
    schedule="0 1 * * 0",  # Setiap Minggu jam 01:00 WIB (jam paling sepi, tidak bentrok batch malam)
    catchup=False,
    max_active_runs=1,
    params={
        "year": 0,             # 0 = deteksi otomatis sesuai bulan berjalan
        "periode": "AUTO",     # AUTO | TW1 | TW2 | TW3 | audit
        "limit": 150,          # Maks emiten per run agar aman bagi worker (0 = tanpa batas)
        "force_refresh": False,
        "backfill_db": False,
    },
    default_args={
        "owner": "alfin",
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=45),
    },
    tags=["sector_growth", "idx", "financials", "bronze"],
):

    @task
    def sync_idx_financials() -> int:
        try:
            from airflow.sdk import get_current_context
        except ImportError:
            from airflow.operators.python import get_current_context

        ctx = get_current_context()
        run_params = dict(ctx.get("params") or {})
        dag_run = ctx.get("dag_run")
        if dag_run and getattr(dag_run, "conf", None):
            run_params.update(dag_run.conf)

        auto_year, auto_periode = detect_default_period()
        year = int(run_params.get("year") or 0) or auto_year
        periode_raw = str(run_params.get("periode") or "AUTO").strip()
        periode = auto_periode if periode_raw.upper() == "AUTO" else periode_raw
        limit_val = int(run_params.get("limit") if run_params.get("limit") is not None else 150)
        limit = limit_val if limit_val > 0 else None
        force_refresh = bool(run_params.get("force_refresh", False))
        backfill_db = bool(run_params.get("backfill_db", False))

        kuartal = PERIODE_TO_KUARTAL.get(periode, periode)
        print(
            f"[*] Konfigurasi IDX Financials: tahun={year}, periode={periode} ({kuartal}), "
            f"limit={limit}, force_refresh={force_refresh}, backfill_db={backfill_db}"
        )

        engine = get_neon_engine()
        total_upserted = 0
        try:
            existing = set() if force_refresh else get_existing_emiten(engine, year, kuartal)
            print(f"Emiten sudah lengkap/baru diproses di Neon DB ({year} {kuartal}): {len(existing)}")

            prebuilt_links = (
                get_links_from_db(engine, year, kuartal, force_refresh=force_refresh)
                if backfill_db
                else None
            )

            def _flush_batch(batch: list[dict]) -> None:
                nonlocal total_upserted
                total_upserted += ingest_financial_batch(engine, batch)

            try:
                scrape_idx_financials(
                    year=year,
                    periode=periode,
                    existing_emiten=existing,
                    limit=limit,
                    batch_size=25,
                    on_batch=_flush_batch,
                    prebuilt_links=prebuilt_links,
                )
            except Exception as exc:
                if not backfill_db and "403" in str(exc):
                    fallback_links = get_links_from_db(
                        engine, year, kuartal, force_refresh=force_refresh
                    )
                    if fallback_links:
                        print(
                            f"[WARN] API IDX kena 403 -> fallback ke {len(fallback_links)} "
                            "link_sumber di Neon DB."
                        )
                        scrape_idx_financials(
                            year=year,
                            periode=periode,
                            existing_emiten=existing,
                            limit=limit,
                            batch_size=25,
                            on_batch=_flush_batch,
                            prebuilt_links=fallback_links,
                        )
                    else:
                        raise
                else:
                    raise

            print(f"IDX Financials selesai: total {total_upserted} baris di-UPSERT.")
            return total_upserted
        finally:
            engine.dispose()

    sync_idx_financials()