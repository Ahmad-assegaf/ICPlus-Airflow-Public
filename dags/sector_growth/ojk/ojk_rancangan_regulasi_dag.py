"""DAG Airflow 3.1.1: Scraper OJK Rancangan Regulasi -> Neon DB (public.ojk_rancangan_regulasi)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, task

from sector_growth.ojk.ojk_common import (
    JAKARTA,
    UPSERT_REGULASI_SQL,
    URL_REGULASI,
    clean_str,
    get_existing_links,
    get_neon_engine,
    parse_regulasi_satker_date,
    scrape_ojk_category,
    upsert_batch,
)

with DAG(
    dag_id="sector_growth_ojk_rancangan_regulasi",
    description="Scrape in-memory OJK Rancangan Regulasi lalu UPSERT ke public.ojk_rancangan_regulasi.",
    start_date=datetime(2026, 1, 1, tzinfo=JAKARTA),
    schedule="15 23 * * 0",  # Setiap Minggu jam 23:15 WIB
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "alfin",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["sector_growth", "ojk", "regulasi", "bronze"],
):

    @task
    def sync_ojk_rancangan_regulasi() -> int:
        engine = get_neon_engine()
        try:
            existing = get_existing_links(engine, "ojk_rancangan_regulasi")
            print(f"Existing ojk_rancangan_regulasi di Neon DB: {len(existing)} link")
            rows = scrape_ojk_category(
                URL_REGULASI, "Rancangan Regulasi", existing_links=existing, max_pages=3
            )
            if not rows:
                print("OJK Rancangan Regulasi: Tidak ada dokumen baru.")
                return 0

            now = datetime.now(timezone.utc).replace(tzinfo=None)
            records = []
            for r in rows:
                link = clean_str(r.get("link"))
                if not link:
                    continue
                satker, tgl = parse_regulasi_satker_date(r.get("tanggal_rilis"))
                records.append(
                    {
                        "satker": satker,
                        "tanggal_rilis": tgl,
                        "judul": clean_str(r.get("judul")) or "",
                        "link_halaman": link,
                        "isi_teks": clean_str(r.get("isi_teks")),
                        "link_lampiran": clean_str(r.get("link_dokumen_lampiran")),
                        "created_at": now,
                    }
                )
            processed = upsert_batch(engine, UPSERT_REGULASI_SQL, records)
            print(f"OJK Rancangan Regulasi selesai: {processed} baris di-UPSERT.")
            return processed
        finally:
            engine.dispose()

    sync_ojk_rancangan_regulasi()