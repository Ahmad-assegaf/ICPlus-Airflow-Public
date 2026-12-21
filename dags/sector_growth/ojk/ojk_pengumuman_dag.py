"""DAG Airflow 3.1.1: Scraper OJK Pengumuman -> Neon DB (public.ojk_pengumuman)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, task

from sector_growth.ojk.ojk_common import (
    JAKARTA,
    UPSERT_PENGUMUMAN_SQL,
    URL_PENGUMUMAN,
    backfill_null_dates_pengumuman,
    clean_str,
    get_existing_links,
    get_neon_engine,
    parse_date_flexible,
    scrape_ojk_category,
    upsert_batch,
)

with DAG(
    dag_id="sector_growth_ojk_pengumuman",
    description="Scrape in-memory OJK Pengumuman lalu UPSERT ke public.ojk_pengumuman.",
    start_date=datetime(2026, 1, 1, tzinfo=JAKARTA),
    schedule="0 23 * * 0",  # Setiap Minggu jam 23:00 WIB
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "alfin",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["sector_growth", "ojk", "pengumuman", "bronze"],
):

    @task
    def sync_ojk_pengumuman() -> int:
        engine = get_neon_engine()
        try:
            existing = get_existing_links(engine, "ojk_pengumuman")
            print(f"Existing ojk_pengumuman di Neon DB: {len(existing)} link")
            new_rows = scrape_ojk_category(
                URL_PENGUMUMAN, "Pengumuman", existing_links=existing, max_pages=5
            )
            backfill_rows = backfill_null_dates_pengumuman(engine, limit=20)

            seen_links: set[str] = set()
            merged_rows: list[dict] = []
            for r in new_rows + backfill_rows:
                link = clean_str(r.get("link"))
                if link and link not in seen_links:
                    seen_links.add(link)
                    merged_rows.append(r)

            if not merged_rows:
                print("OJK Pengumuman: Tidak ada dokumen baru maupun backfill.")
                return 0

            now = datetime.now(timezone.utc).replace(tzinfo=None)
            records = [
                {
                    "tanggal_rilis": parse_date_flexible(r.get("tanggal_rilis")),
                    "judul": clean_str(r.get("judul")) or "",
                    "link_halaman": clean_str(r.get("link")),
                    "isi_teks": clean_str(r.get("isi_teks")),
                    "link_lampiran": clean_str(r.get("link_dokumen_lampiran")),
                    "created_at": now,
                }
                for r in merged_rows
                if clean_str(r.get("link"))
            ]
            processed = upsert_batch(engine, UPSERT_PENGUMUMAN_SQL, records)
            print(f"OJK Pengumuman selesai: {processed} baris di-UPSERT.")
            return processed
        finally:
            engine.dispose()

    sync_ojk_pengumuman()