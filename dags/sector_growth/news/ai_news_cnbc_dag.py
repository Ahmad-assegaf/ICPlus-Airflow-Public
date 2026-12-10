"""DAG Airflow 3.1.1: Scraper Berita AI — CNBC Indonesia Tech -> Neon DB."""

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
    dag_id="ai_news_cnbc",
    description="ETL berita AI dari CNBC Indonesia Tech ke public.alfin_berita_ai.",
    start_date=datetime(2026, 1, 1, tzinfo=JAKARTA),
    schedule="0 22 * * 0",  # Minggu 22:00 WIB
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "alfin",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["sector_growth", "ai_news", "cnbc"],
):

    @task
    def scrape_cnbc_tech() -> list[dict]:
        import requests

        batas_kadaluarsa = datetime.now() - timedelta(days=TARGET_BULAN_MUNDUR * 30)
        existing_links = get_existing_links("CNBC Tech")
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.0.0 Safari/537.36"
            )
        }

        semua_berita: list[dict] = []
        seen_links: set[str] = set()
        halaman = 1
        halaman_maksimal = 100
        pencarian_selesai = False

        while halaman <= halaman_maksimal and not pencarian_selesai:
            url = (
                "https://www.cnbcindonesia.com/tag/artificial-intelligence"
                if halaman == 1
                else f"https://www.cnbcindonesia.com/tag/artificial-intelligence/{halaman}"
            )
            print(f"[CNBC] Memeriksa halaman {halaman}...")
            res = requests.get(url, headers=headers, timeout=15)
            res.raise_for_status()
            dom = parse_html(res.text)

            list_artikel = dom.find_all("article")
            if not list_artikel:
                list_artikel = [li for li in dom.find_all("li") if li.find("h2")]
            if not list_artikel:
                break

            kadaluarsa_cnt = 0
            sudah_ada_cnt = 0

            for artikel in list_artikel:
                el_judul = artikel.find("h2")
                el_link = artikel.find("a")
                el_tgl = artikel.find(class_=re.compile(r"(date|label)"))
                if not (el_judul and el_link):
                    continue

                link = el_link.get("href")
                if not link:
                    continue
                judul = el_judul.text.strip()
                tgl_mentah = el_tgl.text.strip() if el_tgl else ""

                if link in existing_links:
                    sudah_ada_cnt += 1
                    if sudah_ada_cnt >= 3:
                        print(f"[CNBC] Artikel lama ditemukan di halaman {halaman}. Stop.")
                        pencarian_selesai = True
                        break
                    continue

                obj_waktu, tgl_seragam = standarisasi_tanggal_id(tgl_mentah)
                if obj_waktu < batas_kadaluarsa:
                    kadaluarsa_cnt += 1
                    if kadaluarsa_cnt >= 5:
                        pencarian_selesai = True
                        break
                    continue

                if link not in seen_links:
                    seen_links.add(link)
                    semua_berita.append({"judul": judul, "link": link, "tanggal_seragam": tgl_seragam})

            halaman += 1
            time.sleep(1)

        print(f"[CNBC] Ditemukan {len(semua_berita)} kandidat baru. Mulai deep scrape...")
        berita_final: list[dict] = []

        for idx, berita in enumerate(semua_berita, 1):
            print(f"[CNBC {idx}/{len(semua_berita)}] {berita['judul'][:45]}...")
            isi = "Gagal mengekstrak isi teks."
            gambar = "https://via.placeholder.com/600x400?text=Tidak+Ada+Gambar"
            tgl_akurat = None

            try:
                r = requests.get(berita["link"], headers=headers, timeout=15)
                r.raise_for_status()
                d = parse_html(r.text)

                div_isi = (
                    d.find("div", class_="detail_text")
                    or d.find("div", class_="detail_wrap")
                    or d.find("article")
                )
                if div_isi:
                    paras = [p.text.strip() for p in div_isi.find_all("p") if p.text.strip()]
                    if paras:
                        isi = bersihkan_teks_id(" ".join(paras))

                meta_img = d.find("meta", attrs={"property": "og:image"})
                if meta_img and meta_img.get("content"):
                    img_url = meta_img.get("content")
                    if img_url.startswith("http") and len(img_url) > 10:
                        gambar = img_url

                meta_date = (
                    d.find("meta", attrs={"name": "publishdate"})
                    or d.find("meta", attrs={"property": "article:published_time"})
                )
                if meta_date and meta_date.get("content"):
                    _, tgl_akurat = standarisasi_tanggal_id(meta_date.get("content"))
                else:
                    el_date = d.find(class_="date")
                    if el_date:
                        _, tgl_akurat = standarisasi_tanggal_id(el_date.text.strip())
            except Exception as exc:
                print(f"[CNBC WARN] Gagal detail {berita['link']}: {exc}")

            berita_final.append(
                {
                    "judul": berita["judul"],
                    "tanggal": tgl_akurat or berita["tanggal_seragam"],
                    "link": berita["link"],
                    "gambar": gambar,
                    "isi_berita": isi,
                    "sumber": "CNBC Tech",
                    "kategori_bisnis": "AI & Data Infrastruktur",
                }
            )
            time.sleep(1)

        print(f"[CNBC] Selesai: {len(berita_final)} artikel baru.")
        return berita_final

    @task
    def enrich_cnbc_news(raw_rows: list[dict]) -> list[dict]:
        return enrich_news_rows(raw_rows, "CNBC Tech")

    @task
    def load_cnbc_to_postgres(enriched_rows: list[dict]) -> int:
        return upsert_news_rows(enriched_rows, "CNBC Tech")

    load_cnbc_to_postgres(enrich_cnbc_news(scrape_cnbc_tech()))