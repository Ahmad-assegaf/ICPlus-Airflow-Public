"""DAG Airflow 3.1.1: Scraper Berita AI — The Rundown AI -> Neon DB."""

from __future__ import annotations

import random
import re
import time
from datetime import datetime, timedelta

from airflow.sdk import DAG, task

from sector_growth.news.news_common import (
    JAKARTA,
    TARGET_BULAN_MUNDUR,
    bersihkan_teks_en,
    enrich_news_rows,
    get_existing_links,
    parse_html,
    standarisasi_tanggal_en,
    upsert_news_rows,
)

with DAG(
    dag_id="ai_news_therundown",
    description="ETL berita AI dari The Rundown AI ke public.alfin_berita_ai.",
    start_date=datetime(2026, 1, 1, tzinfo=JAKARTA),
    schedule="40 22 * * 0",  # Minggu 22:40 WIB
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "alfin",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["sector_growth", "ai_news", "therundown"],
):

    @task
    def scrape_therundown_ai() -> list[dict]:
        import requests

        batas_kadaluarsa = datetime.now() - timedelta(days=TARGET_BULAN_MUNDUR * 30)
        existing_links = get_existing_links("The Rundown AI")
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
            ),
            "Accept-Language": "en-US,en;q=0.9",
        }

        semua_berita: list[dict] = []
        seen_links: set[str] = set()
        halaman = 1
        halaman_maksimal = 50
        pencarian_selesai = False

        while halaman <= halaman_maksimal and not pencarian_selesai:
            url = (
                "https://www.therundown.ai/articles-category/ai"
                if halaman == 1
                else f"https://www.therundown.ai/articles-category/ai?page={halaman}"
            )
            print(f"[Rundown] Memeriksa halaman {halaman}...")
            try:
                res = requests.get(url, headers=headers, timeout=15)
                if res.status_code != 200:
                    print(f"[Rundown WARN] Status {res.status_code} di halaman {halaman}. Stop.")
                    break

                dom = parse_html(res.text)
                kartu_artikel = dom.find_all("a", href=True)
                if not kartu_artikel:
                    break

                ada_valid = False
                sudah_ada_cnt = 0

                for kartu in kartu_artikel:
                    judul_el = kartu.find(["h2", "h3"])
                    if not judul_el:
                        continue
                    judul = judul_el.text.strip()
                    link = kartu.get("href", "")
                    if not link.startswith("http"):
                        link = f"https://www.therundown.ai{link}"

                    if len(judul) > 15 and "/articles/" in link:
                        ada_valid = True
                        if link in existing_links:
                            sudah_ada_cnt += 1
                        elif link not in seen_links:
                            seen_links.add(link)
                            semua_berita.append({"judul": judul, "link": link})

                if sudah_ada_cnt >= 3:
                    print(f"[Rundown] Artikel lama ditemukan di halaman {halaman}. Stop.")
                    pencarian_selesai = True
                    break
                if not ada_valid:
                    print(f"[Rundown] Tidak ada artikel valid di halaman {halaman}. Stop.")
                    break

                halaman += 1
                time.sleep(random.uniform(3, 7))
            except Exception as exc:
                print(f"[Rundown WARN] Error halaman {halaman}: {exc}")
                break

        print(f"[Rundown] Ditemukan {len(semua_berita)} kandidat baru. Mulai deep scrape...")
        berita_final: list[dict] = []

        for idx, berita in enumerate(semua_berita, 1):
            print(f"[Rundown {idx}/{len(semua_berita)}] {berita['judul'][:45]}...")
            isi = "Gagal mengekstrak isi teks."
            gambar = "https://via.placeholder.com/600x400?text=The+Rundown+AI"
            tgl_akurat = None

            try:
                r = requests.get(berita["link"], headers=headers, timeout=15)
                d = parse_html(r.text)

                div_isi = d.find("article") or d.find("div", class_=re.compile(r"(content|prose|body)"))
                if div_isi:
                    paras = [p.text.strip() for p in div_isi.find_all(["p", "li"]) if p.text.strip()]
                    if paras:
                        isi = bersihkan_teks_en(" ".join(paras))

                meta_img = d.find("meta", attrs={"property": "og:image"})
                if meta_img and meta_img.get("content"):
                    gambar = meta_img.get("content")

                meta_date = (
                    d.find("meta", attrs={"property": "article:published_time"})
                    or d.find("meta", attrs={"name": "publishdate"})
                )
                if meta_date and meta_date.get("content"):
                    _, tgl_akurat = standarisasi_tanggal_en(meta_date.get("content"))
                else:
                    tgl_el = d.find("time") or d.find("span", string=re.compile(r"202\d"))
                    if tgl_el:
                        _, tgl_akurat = standarisasi_tanggal_en(tgl_el.text)
            except Exception as exc:
                print(f"[Rundown WARN] Gagal detail {berita['link']}: {exc}")

            tgl_final = tgl_akurat or datetime.now().strftime("%Y-%m-%d")
            obj_waktu, _ = standarisasi_tanggal_en(tgl_final)
            if obj_waktu < batas_kadaluarsa:
                break

            berita_final.append(
                {
                    "judul": berita["judul"],
                    "tanggal": tgl_final,
                    "link": berita["link"],
                    "gambar": gambar,
                    "isi_berita": isi,
                    "sumber": "The Rundown AI",
                    "kategori_bisnis": "AI & Data Infrastruktur",
                }
            )
            time.sleep(random.uniform(2, 5))

        print(f"[Rundown] Selesai: {len(berita_final)} artikel baru.")
        return berita_final

    @task
    def enrich_rundown_news(raw_rows: list[dict]) -> list[dict]:
        return enrich_news_rows(raw_rows, "The Rundown AI")

    @task
    def load_rundown_to_postgres(enriched_rows: list[dict]) -> int:
        return upsert_news_rows(enriched_rows, "The Rundown AI")

    load_rundown_to_postgres(enrich_rundown_news(scrape_therundown_ai()))