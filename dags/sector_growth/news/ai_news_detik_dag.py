"""DAG Airflow 3.1.1: Scraper Berita AI — Detik Inet -> Neon DB."""

from __future__ import annotations

import re
import time
from datetime import datetime, timedelta

from airflow.sdk import DAG, task

from sector_growth.news.news_common import (
    JAKARTA,
    TARGET_BULAN_MUNDUR,
    bersihkan_teks_id,
    enrich_news_rows,
    get_existing_links,
    parse_html,
    standarisasi_tanggal_id,
    upsert_news_rows,
)

with DAG(
    dag_id="ai_news_detik",
    description="ETL berita AI dari Detik Inet ke public.alfin_berita_ai.",
    start_date=datetime(2026, 1, 1, tzinfo=JAKARTA),
    schedule="20 22 * * 0",  # Minggu 22:20 WIB
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "alfin",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["sector_growth", "ai_news", "detik"],
):

    @task
    def scrape_detik_inet() -> list[dict]:
        import requests

        batas_kadaluarsa = datetime.now() - timedelta(days=TARGET_BULAN_MUNDUR * 30)
        existing_links = get_existing_links("Detik Inet")
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko)"
            )
        }

        semua_berita: list[dict] = []
        seen_links: set[str] = set()
        halaman = 1
        halaman_maksimal = 100
        pencarian_selesai = False

        while halaman <= halaman_maksimal and not pencarian_selesai:
            url = f"https://www.detik.com/tag/artificial-intelligence/?sortby=time&page={halaman}"
            print(f"[Detik] Memeriksa halaman {halaman}...")
            res = requests.get(url, headers=headers, timeout=15)
            res.raise_for_status()
            dom = parse_html(res.text)

            list_artikel = dom.find_all("article")
            if not list_artikel:
                break

            kadaluarsa_cnt = 0
            sudah_ada_cnt = 0

            for artikel in list_artikel:
                a_tag = artikel.find("a", href=True)
                judul_el = artikel.find("h2") or artikel.find("h3")
                if not (a_tag and judul_el):
                    continue

                link = a_tag.get("href")
                judul = judul_el.text.strip()

                if link in existing_links:
                    sudah_ada_cnt += 1
                    if sudah_ada_cnt >= 3:
                        print(f"[Detik] Artikel lama ditemukan di halaman {halaman}. Stop.")
                        pencarian_selesai = True
                        break
                    continue

                el_tgl = artikel.find(class_=re.compile("date"))
                if el_tgl:
                    obj_waktu, _ = standarisasi_tanggal_id(el_tgl.text.strip())
                    if obj_waktu < batas_kadaluarsa:
                        kadaluarsa_cnt += 1
                        if kadaluarsa_cnt >= 5:
                            pencarian_selesai = True
                            break
                        continue

                if link not in seen_links:
                    seen_links.add(link)
                    semua_berita.append({"judul": judul, "link": link})

            halaman += 1
            time.sleep(1)

        print(f"[Detik] Ditemukan {len(semua_berita)} kandidat baru. Mulai deep scrape...")
        berita_final: list[dict] = []

        for idx, berita in enumerate(semua_berita, 1):
            print(f"[Detik {idx}/{len(semua_berita)}] {berita['judul'][:45]}...")
            isi = "Gagal mengekstrak isi teks."
            tgl_mentah = ""
            gambar = "https://via.placeholder.com/600x400?text=No+Image"

            try:
                r = requests.get(berita["link"], headers=headers, timeout=15)
                d = parse_html(r.text)

                div_isi = d.find("div", class_="detail__body-text")
                if div_isi:
                    paras = [p.text.strip() for p in div_isi.find_all("p") if p.text.strip()]
                    if paras:
                        isi = bersihkan_teks_id(" ".join(paras))

                el_date = d.find("div", class_="detail__date")
                if el_date:
                    tgl_mentah = el_date.text.strip()
                else:
                    meta_date = d.find("meta", attrs={"name": "publishdate"})
                    if meta_date:
                        tgl_mentah = meta_date.get("content", "")

                meta_img = d.find("meta", attrs={"property": "og:image"})
                if meta_img and meta_img.get("content"):
                    gambar = meta_img.get("content")
            except Exception as exc:
                print(f"[Detik WARN] Gagal detail {berita['link']}: {exc}")

            obj_waktu, tgl_seragam = standarisasi_tanggal_id(tgl_mentah)
            if obj_waktu < batas_kadaluarsa:
                continue

            berita_final.append(
                {
                    "judul": berita["judul"],
                    "tanggal": tgl_seragam,
                    "link": berita["link"],
                    "gambar": gambar,
                    "isi_berita": isi,
                    "sumber": "Detik Inet",
                    "kategori_bisnis": "AI & Data Infrastruktur",
                }
            )
            time.sleep(1)

        print(f"[Detik] Selesai: {len(berita_final)} artikel baru.")
        return berita_final

    @task
    def enrich_detik_news(raw_rows: list[dict]) -> list[dict]:
        return enrich_news_rows(raw_rows, "Detik Inet")

    @task
    def load_detik_to_postgres(enriched_rows: list[dict]) -> int:
        return upsert_news_rows(enriched_rows, "Detik Inet")

    load_detik_to_postgres(enrich_detik_news(scrape_detik_inet()))