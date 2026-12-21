"""Modul pembantu pipeline Career Pages (Alkindo, BCA) -> Neon DB.

100% in-memory (tanpa pandas dan tanpa file CSV). Scraping memakai requests + BeautifulSoup.
Hanya lowongan yang masih dibuka (OPEN) yang disimpan. Setiap run mengganti seluruh isi
public.arza_career_pages dalam satu transaksi.

Aturan job_category, koneksi Neon, dan parser tanggal diambil dari jobportal_common
supaya label kategori pekerjaan sama persis dengan Job Portals.
"""

from __future__ import annotations

import re
import time
from datetime import date, datetime, timezone
from urllib.parse import urljoin

from sector_growth.jobportal.jobportal_common import (
    JAKARTA,
    JOB_CATEGORY_UNCLASSIFIED,
    clean_text,
    get_neon_engine,
    match_job_category,
)

ALKINDO_URL = "https://career.alkindo.co.id/index.php?lang=id"
ALKINDO_COMPANY = "PT Alkindo Naratama Tbk"
ALKINDO_SOURCE = "Alkindo Career"

BCA_BASE_URL = "https://karir.bca.co.id"
BCA_LIST_URL = f"{BCA_BASE_URL}/candidate/id/career"
BCA_COMPANY = "PT Bank Central Asia Tbk"
BCA_SOURCE = "BCA Career"
BCA_DELAY = 1.5
BCA_SECTIONS = ["Tentang Pekerjaan", "Persyaratan", "Tahapan Seleksi", "Lokasi Tes", "Lokasi Penempatan", "Informasi Tambahan"]

ALKINDO_SKILLS = [
    "python", "sql", "excel", "microsoft excel", "power bi", "tableau", "machine learning",
    "data analysis", "data analytics", "statistics", "bpmn", "uml", "system design", "erp",
    "server", "virtualisasi", "jaringan", "networking", "database", "postgresql", "mysql",
    "communication", "leadership", "troubleshooting", "maintenance", "microsoft office",
    "pivot table", "vlookup", "negosiasi", "administrasi",
]
BCA_SKILLS = [
    "communication", "analytical thinking", "problem solving", "leadership", "teamwork",
    "interpersonal", "english", "microsoft excel", "microsoft office", "python", "sql",
    "data analysis", "programming", "critical thinking",
]

MONTH_NUMBERS = {
    "januari": 1, "jan": 1, "january": 1, "februari": 2, "feb": 2, "february": 2,
    "maret": 3, "mar": 3, "march": 3, "april": 4, "apr": 4, "mei": 5, "may": 5,
    "juni": 6, "jun": 6, "june": 6, "juli": 7, "jul": 7, "july": 7,
    "agustus": 8, "agu": 8, "agt": 8, "aug": 8, "august": 8, "september": 9, "sep": 9, "sept": 9,
    "oktober": 10, "okt": 10, "oct": 10, "october": 10, "november": 11, "nov": 11, "nop": 11,
    "desember": 12, "des": 12, "dec": 12, "december": 12,
}
BCA_DATE_PATTERN = (
    r"\d{1,2}\s+(?:Januari|Februari|Maret|April|Mei|Juni|Juli|Agustus|"
    r"September|Oktober|November|Desember)\s+\d{4}"
    r"|\d{1,2}[-/]\d{1,2}[-/]\d{4}"
)

PLACEHOLDERS = {"", "nan", "none", "null", "n/a", "na", "-", "tidak dicantumkan", "lowongan perusahaan tidak menampilkan"}

DB_COLUMNS = (
    "job_title", "company", "sector", "location", "date_posted", "deadline", "employment_type",
    "education", "experience", "category", "description", "job_url", "source", "status",
    "scraped_at", "job_category",
)

INSERT_CAREER_PAGES_SQL = f"""
    INSERT INTO public.arza_career_pages ({", ".join(DB_COLUMNS)})
    VALUES ({", ".join(f"%({c})s" for c in DB_COLUMNS)})
"""


# ---------------------------------------------------------------------------
# Helper Teks, Tanggal, & Klasifikasi
# ---------------------------------------------------------------------------
def node_text(value) -> str:
    """Teks dari elemen BeautifulSoup / string, tanpa baris baru dan spasi berlebih."""
    if not value:
        return ""
    if hasattr(value, "get_text"):
        value = value.get_text(" ", strip=True)
    return re.sub(r"\s+", " ", str(value)).strip()


def to_iso_date(value) -> str:
    """'31 Desember 2026' / '11 Nov 2026' / '31-12-2026' -> '2026-12-31' (tidak dikenali -> apa adanya)."""
    value = clean_text(value)
    if not value:
        return ""
    match = re.fullmatch(r"(\d{1,2})\s+([A-Za-z]+)\.?\s+(\d{4})", value)
    if match:
        month = MONTH_NUMBERS.get(match.group(2).lower())
        if month:
            try:
                return date(int(match.group(3)), month, int(match.group(1))).isoformat()
            except ValueError:
                return value
    for fmt in ("%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt).date().isoformat()
        except ValueError:
            continue
    return value


def classify_job_category(job_title: str, description: str = "") -> str:
    """Judul dulu, lalu 300 karakter awal deskripsi (aturan sama dengan Job Portals)."""
    return (
        match_job_category(job_title)
        or match_job_category(clean_text(description)[:300])
        or JOB_CATEGORY_UNCLASSIFIED
    )


def find_skills(text: str, keywords: list[str], whole_word: bool, title_case: bool) -> str:
    found = []
    for skill in keywords:
        pattern = rf"(?<!\w){re.escape(skill)}(?!\w)" if whole_word else re.escape(skill)
        if re.search(pattern, text, re.IGNORECASE):
            found.append(skill.title() if title_case else skill)
    return ", ".join(found)


def _session(headers: dict):
    import requests

    sess = requests.Session()
    sess.headers.update(headers)
    return sess


def _get_soup(sess, url: str):
    from bs4 import BeautifulSoup

    resp = sess.get(url, timeout=30)
    resp.raise_for_status()
    return BeautifulSoup(resp.text, "html.parser")


def _now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------------------
# Scraper Alkindo (career.alkindo.co.id) - lowongan berstatus "Aktif"
# ---------------------------------------------------------------------------
def _alkindo_section(modal, heading_keyword: str) -> str:
    for section in modal.select(".job-section"):
        heading = section.find(["h4", "h5", "h6"])
        if not heading or heading_keyword.lower() not in node_text(heading).lower():
            continue
        paragraph = section.find("p")
        if paragraph:
            return node_text(paragraph)
        items = section.find_all("li")
        if items:
            return node_text(" ".join(item.get_text(" ", strip=True) for item in items))
    return ""


def _alkindo_experience(text: str) -> str:
    for pattern in (
        r"(?:minimal|minimum|min\.?)\s*(\d+)\s*tahun",
        r"pengalaman kerja\s*(?:minimal)?\s*(\d+)\s*tahun",
        r"pengalaman.*?(\d+)\s*tahun",
    ):
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if match:
            return f"{match.group(1)} tahun"
    return "Fresh Graduate" if re.search(r"fresh graduate", text, re.IGNORECASE) else ""


def scrape_alkindo() -> list[dict]:
    soup = _get_soup(_session({"User-Agent": "Mozilla/5.0"}), ALKINDO_URL)
    cards = soup.select(".job-card-minimal")

    jobs, seen = [], set()
    for card in cards:
        status_el, title_el = card.select_one(".job-status"), card.select_one(".job-title")
        if not status_el or not title_el or node_text(status_el).lower() != "aktif":
            continue
        button = card.select_one("[data-bs-target]")
        modal_id = button.get("data-bs-target", "").lstrip("#") if button else ""
        modal = soup.find(id=modal_id) if modal_id else None
        modal_status = modal.select_one(".job-status") if modal else None
        if not modal_status or node_text(modal_status).lower() != "aktif":
            continue
        title_detail = modal.select_one(".modal-job-title")
        title = node_text(title_detail) if title_detail else node_text(title_el)
        if (title.lower(), modal_id) in seen:
            continue
        seen.add((title.lower(), modal_id))
        jobs.append((title, modal_id, modal))

    rows = []
    for title, modal_id, modal in jobs:
        meta = node_text(modal.select_one(".job-meta"))
        period = re.search(r"(\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4})\s*[–-]\s*(\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4})", meta)
        description = _alkindo_section(modal, "Deskripsi Pekerjaan")
        requirements = _alkindo_section(modal, "Persyaratan")
        rows.append({
            "job_title": title,
            "company": ALKINDO_COMPANY,
            "sector": "Industri Pengolahan",
            "job_category": classify_job_category(title, description),
            "date_posted": to_iso_date(period.group(1)) if period else "",
            "deadline": to_iso_date(period.group(2)) if period else "",
            "education": node_text(modal.select_one(".modal-education-tag strong")),
            "experience": _alkindo_experience(requirements),
            "skills": find_skills(f"{description} {requirements}".lower(), ALKINDO_SKILLS, True, False),
            "description": description,
            "job_url": f"{ALKINDO_URL}#{modal_id}",
            "source": ALKINDO_SOURCE,
            "status": "OPEN",
            "scraped_at": _now_str(),
        })

    print(f"[Alkindo] {len(cards)} kartu, {len(rows)} lowongan aktif.")
    return rows


# ---------------------------------------------------------------------------
# Scraper BCA (karir.bca.co.id) - status ditentukan dari batas pendaftaran
# ---------------------------------------------------------------------------
def _bca_lines(soup) -> list[str]:
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    return [clean_text(line) for line in soup.get_text("\n").splitlines() if clean_text(line)]


def _bca_section(lines: list[str], name: str) -> str:
    stops = [s.lower() for s in BCA_SECTIONS]
    for i, line in enumerate(lines):
        if line.lower().strip() == name.lower():
            result = []
            for item in lines[i + 1:]:
                if item.lower().strip() in stops:
                    break
                result.append(item)
            return " | ".join(result)
    return ""


def _bca_header(lines: list[str], title: str) -> tuple[str, str, str]:
    """(kategori situs, jenis pekerjaan, deadline mentah) dari baris setelah judul."""
    idx = next((i for i, line in enumerate(lines) if line.lower() == title.lower()), None)
    if idx is None:
        return "", "", ""
    stops = [s.lower() for s in BCA_SECTIONS]
    meta = []
    for line in lines[idx + 1:]:
        if line.lower().strip() in stops:
            break
        if line not in ["•", "-", "|", "Share", "Daftar"]:
            meta.append(line)

    category = employment_type = deadline = ""
    for line in meta:
        norm = line.strip().lower()
        if norm in ("fresh graduate", "experienced"):
            category = line.strip()
        elif norm in ("program trainee", "permanent", "contract", "internship", "full time", "part time"):
            employment_type = line.strip()
    for line in meta:
        dates = re.findall(BCA_DATE_PATTERN, line, re.IGNORECASE)
        if len(dates) >= 2:
            deadline = dates[1]
            break
    return category, employment_type, deadline


def _bca_detail(sess, url: str) -> dict:
    soup = _get_soup(sess, url)
    title = ""
    for tag in ("h1", "h2"):
        element = soup.find(tag)
        if element:
            title = clean_text(element.get_text(" ", strip=True))
            break
    lines = _bca_lines(soup)
    description = _bca_section(lines, "Tentang Pekerjaan")
    requirements = _bca_section(lines, "Persyaratan")
    category, employment_type, deadline_raw = _bca_header(lines, title)
    deadline = to_iso_date(deadline_raw)
    try:
        open_ = datetime.strptime(deadline, "%Y-%m-%d").date() >= datetime.now(JAKARTA).date()
        status = "OPEN" if open_ else "CLOSED"
    except ValueError:
        status = "UNKNOWN"
    return {
        "job_title": title,
        "company": BCA_COMPANY,
        "sector": "Perbankan & Jasa Keuangan",
        "job_category": classify_job_category(title, description),
        "location": _bca_section(lines, "Lokasi Penempatan"),
        "deadline": deadline,
        "employment_type": employment_type,
        "category": category,
        "description": description,
        "skills": find_skills(description + " " + requirements, BCA_SKILLS, False, True),
        "job_url": url,
        "source": BCA_SOURCE,
        "status": status,
        "scraped_at": _now_str(),
    }


def scrape_bca() -> list[dict]:
    sess = _session({"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml", "Referer": BCA_LIST_URL})
    soup = _get_soup(sess, BCA_LIST_URL)
    links = []
    for anchor in soup.find_all("a", href=True):
        url = urljoin(BCA_BASE_URL, anchor["href"]).split("#")[0]
        if "/candidate/id/career/" in url and url.rstrip("/") != BCA_LIST_URL.rstrip("/") and url not in links:
            links.append(url)

    rows, closed, failed = [], 0, 0
    for url in links:
        try:
            row = _bca_detail(sess, url)
            if row["status"] == "CLOSED":
                closed += 1
            else:
                rows.append(row)
        except Exception as exc:
            failed += 1
            print(f"    [WARN] BCA gagal detail {url}: {exc}")
        time.sleep(BCA_DELAY)

    print(f"[BCA] {len(links)} link, {len(rows)} disimpan, {closed} CLOSED dilewati, {failed} gagal.")
    return rows


# ---------------------------------------------------------------------------
# Transform & Load ke public.arza_career_pages
# ---------------------------------------------------------------------------
def _value(row: dict, key: str) -> str | None:
    value = clean_text(row.get(key))
    return None if value.lower() in PLACEHOLDERS else value


def _to_date(value: str | None) -> date | None:
    if not value:
        return None
    iso = to_iso_date(value)
    try:
        return date.fromisoformat(iso[:10])
    except ValueError:
        print(f"    [WARN] Tanggal tidak dikenali, diisi NULL: {value!r}")
        return None


def transform_career_rows(rows: list[dict]) -> list[dict]:
    """Hanya lowongan OPEN; duplikat (sumber, URL, judul, perusahaan, lokasi, kategori) dibuang."""
    records: dict[tuple, dict] = {}
    for row in rows:
        record = {col: _value(row, col) for col in DB_COLUMNS}
        record["status"] = (record["status"] or "UNKNOWN").upper()
        if record["status"] != "OPEN" or not record["job_title"] or not record["job_url"]:
            continue
        record["date_posted"] = _to_date(record["date_posted"])
        record["deadline"] = _to_date(record["deadline"])
        scraped = record["scraped_at"]
        record["scraped_at"] = (
            datetime.strptime(scraped, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc) if scraped else None
        )
        key = tuple(
            (record.get(f) or "").strip().rstrip("/").lower()
            for f in ("source", "job_url", "job_title", "company", "location", "category")
        )
        records[key] = record
    return list(records.values())


def load_career_pages(alkindo_rows: list[dict], bca_rows: list[dict]) -> dict:
    """Ganti seluruh isi public.arza_career_pages dalam SATU transaksi; gagal -> data lama utuh."""
    from psycopg2.extras import execute_batch

    records = transform_career_rows(alkindo_rows + bca_rows)
    if not records:
        raise ValueError(
            "Alkindo dan BCA sama-sama 0 lowongan OPEN. Load dibatalkan agar tabel tidak dikosongkan; "
            "cek situsnya secara manual."
        )

    engine = get_neon_engine()
    raw_conn = engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            cur.execute("DELETE FROM public.arza_career_pages")
            print(f"[*] Baris lama yang dihapus: {cur.rowcount}")
            execute_batch(cur, INSERT_CAREER_PAGES_SQL, records, page_size=200)
        raw_conn.commit()
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()
        engine.dispose()

    counts: dict[str, int] = {}
    for record in records:
        counts[record["source"]] = counts.get(record["source"], 0) + 1
    print(f"[Career Pages] Load berhasil: {counts} (total {len(records)}).")
    return counts