"""Modul pembantu pipeline Job Portals (Jobnesia, Magenta, BersamaBUMN) -> Neon DB.

100% in-memory (tanpa pandas dan tanpa file CSV). Scraping memakai requests + BeautifulSoup.
Setiap sumber menghasilkan list[dict] yang dikirim antar-task lewat XCom, lalu dimuat
ke public.arza_job_portals dengan full refresh per sumber (DELETE + INSERT, satu transaksi).

Kolom penting:
- sector       = sektor industri perusahaan (mis. "Perbankan & Jasa Keuangan")
- job_category = kategori pekerjaan (mis. "Information Technology")
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from datetime import date, datetime
from urllib.parse import parse_qs, urlencode, urljoin, urlparse, urlunparse
from zoneinfo import ZoneInfo

JAKARTA = ZoneInfo("Asia/Jakarta")

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

JOBNESIA_BASE_URL = "https://jobnesia.id"
JOBNESIA_SEARCH_URL = f"{JOBNESIA_BASE_URL}/jobs/"
JOBNESIA_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; AcademicResearch/1.0)"}
JOBNESIA_MAX_PAGES = 30
JOBNESIA_MAX_DETAILS = 1000
JOBNESIA_DELAY = 2

MAGENTA_BASE_URL = "https://magentaku.id"
MAGENTA_LIST_URL = f"{MAGENTA_BASE_URL}/lowongan"

BERSAMABUMN_BASE_URL = "https://www.bersamabumn.com"
BERSAMABUMN_START_URL = f"{BERSAMABUMN_BASE_URL}/lowongan/"
BERSAMABUMN_MAX_PAGES = 30
BERSAMABUMN_DELAY = 1.5

INDUSTRY_UNCLASSIFIED = "Tidak Terklasifikasi"
JOB_CATEGORY_UNCLASSIFIED = "Other / Unclassified"

SOURCES = ("Jobnesia", "Magenta", "BersamaBUMN")

# Nilai yang dianggap kosong saat disimpan ke Neon (sama dengan ingest lokal).
PLACEHOLDERS = {
    "", "nan", "none", "null", "tidak dicantumkan", "tidak tersedia",
    "tanggal posting tidak dicantumkan", "lowongan perusahaan tidak menampilkan",
    "perusahaan tidak menampilkan gaji", "lowongan perusahaan tidak menampilkan gaji",
    "gaji tidak dicantumkan", "deskripsi lowongan tidak tersedia", "deskripsi tidak tersedia",
}

# Label yang tetap disimpan apa adanya bila kolomnya kosong (sama dengan scraper lokal);
# silver layer mengubahnya menjadi NULL.
MISSING_LABELS = {
    "job_title": "Judul lowongan tidak dicantumkan",
    "company": "Perusahaan tidak dicantumkan",
    "location": "Lokasi tidak dicantumkan",
}

MONTHS = {
    "januari": 1, "january": 1, "februari": 2, "february": 2, "maret": 3, "march": 3,
    "april": 4, "mei": 5, "may": 5, "juni": 6, "june": 6, "juli": 7, "july": 7,
    "agustus": 8, "august": 8, "september": 9, "oktober": 10, "october": 10,
    "november": 11, "desember": 12, "december": 12,
}

DB_COLUMNS = (
    "source", "record_hash", "job_title", "company", "sector", "job_category", "location",
    "salary", "employment_type", "education_level", "experience", "skills",
    "job_description", "published_date", "closing_date", "job_url",
    "work_mode", "posting_date", "test_location", "majors", "documents",
    "duration", "announcement_date", "qualifications",
)

INSERT_JOB_PORTALS_SQL = f"""
    INSERT INTO public.arza_job_portals (
        {", ".join(DB_COLUMNS)}, scraped_at, created_at, updated_at
    ) VALUES (
        {", ".join(f"%({c})s" for c in DB_COLUMNS)}, NOW(), NOW(), NOW()
    )
"""


# ---------------------------------------------------------------------------
# Klasifikasi Kategori Pekerjaan (job_category) - dipakai ketiga sumber
# ---------------------------------------------------------------------------
JOB_CATEGORY_RULES = [
    (
        "Human Resources",
        [
            r"human resources?", r"hrd?", r"hrbp", r"recruit\w*",
            r"rekrutmen", r"talent acquisition", r"personalia",
            r"sdm", r"people development", r"corporate culture",
            r"budaya perusahaan",
        ],
    ),
    (
        "Information Technology",
        [
            # "IT" hanya dihitung jika ditulis huruf besar, agar kata
            # bahasa Inggris "it" di deskripsi tidak terbaca sebagai IT.
            r"(?-i:IT)", r"it support", r"information technology",
            r"teknologi informasi", r"data (?:analyst|engineer|scientist)",
            r"business intelligence", r"software", r"programmer",
            r"developer", r"web", r"full ?stack", r"front ?end",
            r"back ?end", r"devops", r"system analyst", r"network",
            r"jaringan", r"cyber security", r"database", r"ui ?/? ?ux",
            r"informatika", r"sistem informasi",
        ],
    ),
    (
        "Financial Services",
        [
            r"accounting", r"accountant", r"akuntan\w*", r"finance",
            r"keuangan", r"pajak", r"perpajakan", r"tax", r"auditor",
            r"audit", r"treasury", r"investasi", r"bookkeeper",
            r"kasir", r"cashier",
        ],
    ),
    (
        "Sales & Marketing",
        [
            r"sales", r"marketing", r"pemasaran", r"telesales",
            r"telemarketing", r"business development",
            r"account executive", r"relationship (?:officer|manager)",
            r"so[cs]ial media", r"content creator", r"brand",
            r"canvasser", r"spg", r"spb",
        ],
    ),
    (
        "Education",
        [
            r"guru", r"teacher", r"dosen", r"lecturer", r"tutor",
            r"pengajar", r"kepala sekolah",
        ],
    ),
    (
        "Hospitality & Tourism",
        [
            r"hotel", r"resort", r"spa", r"beauty", r"waiter",
            r"waitress", r"housekeeping", r"chef", r"cook", r"barista",
            r"pramusaji", r"front office", r"receptionist", r"f&b",
        ],
    ),
    (
        "Healthcare",
        [
            r"dokter", r"doctor", r"perawat", r"keperawatan", r"nurse",
            r"ners", r"bidan", r"kebidanan", r"apoteker", r"farmasi",
            r"pharmacist", r"medis", r"medical", r"mcu", r"terapis",
            r"therapist",
        ],
    ),
    (
        "Design & Creative",
        [
            r"designer", r"desain\w*", r"illustrator", r"video editor",
            r"photographer", r"fotografer", r"multimedia", r"editor",
        ],
    ),
    (
        "Legal",
        [
            r"legal", r"lawyer", r"hukum", r"compliance", r"paralegal",
            r"notaris",
        ],
    ),
    (
        "Engineering",
        [
            r"engineer\w*", r"teknisi", r"technician", r"maintenance",
            r"mekanik", r"electrical", r"mechanical", r"drafter",
            r"quality (?:control|assurance)", r"qc", r"qa",
            r"teknik \w+", r"perkapalan",
        ],
    ),
    (
        "Logistics & Supply Chain",
        [
            r"logisti\w*", r"warehouse", r"gudang", r"supply chain",
            r"procurement", r"purchasing", r"pengadaan", r"inventory",
            r"driver", r"sopir", r"kurir", r"courier", r"ekspedisi",
        ],
    ),
    (
        "Administration",
        [
            r"admin\w*", r"administrasi", r"data entry", r"secretary",
            r"sekretaris", r"sekretariat", r"office assistant",
            r"document control", r"business support", r"perkantoran",
        ],
    ),
    (
        "Operations",
        [
            r"operator", r"operasional", r"operasi", r"operation\w*",
            r"produksi", r"production", r"supervisor",
            r"project (?:officer|coordinator|manager)", r"staff toko",
            r"crew", r"k3l?", r"hse", r"keselamatan",
        ],
    ),
    (
        "Management & Strategy",
        [
            r"perencanaan perusahaan", r"corporate planning",
            r"kinerja perusahaan", r"manajemen risiko", r"risk management",
            r"strategi\w*", r"strategic planning", r"management trainee",
            r"management development", r"management support",
            r"project management",
        ],
    ),
]


COMPILED_JOB_CATEGORY_RULES = [
    (category, re.compile(r"\b(?:" + "|".join(keywords) + r")\b", re.IGNORECASE))
    for category, keywords in JOB_CATEGORY_RULES
]


# ---------------------------------------------------------------------------
# Klasifikasi Sektor Industri Perusahaan (sector) - dipakai ketiga sumber
# ---------------------------------------------------------------------------
INDUSTRY_RULES = [
    ("Jasa SDM & Outsourcing", [
        r"outsourc\w*", r"alih daya", r"manpower", r"staffing",
        r"penyedia tenaga kerja", r"penyalur tenaga kerja", r"recruitment agency",
    ]),
    ("Perbankan & Jasa Keuangan", [
        r"bank", r"perbankan", r"bca", r"bni", r"bri", r"btn", r"finance",
        r"financial", r"multi ?finance", r"pembiayaan", r"leasing", r"kredit",
        r"credit", r"paylater", r"asuransi", r"insurance", r"sekuritas",
        r"securities", r"investama", r"pegadaian", r"gadai", r"koperasi",
        r"permodalan", r"danareksa", r"fintech", r"jasa keuangan",
    ]),
    ("Pendidikan", [
        r"edukasi", r"education\w*", r"pendidikan", r"sekolah", r"school",
        r"sma\w*", r"smk", r"politeknik", r"universitas", r"university",
        r"kampus", r"akademi", r"academy", r"bimbel", r"bimbingan belajar",
        r"kursus", r"tutoring", r"les privat", r"institut\w*", r"ruangguru",
    ]),
    ("Kesehatan & Farmasi", [
        r"medika", r"medical", r"klinik", r"clinic", r"hospital",
        r"rumah sakit", r"farma\w*", r"pharma\w*", r"apotek\w*", r"dental",
        r"kesehatan", r"healthcare", r"laboratorium klinik", r"optik",
    ]),
    ("Akomodasi & Makanan-Minuman", [
        r"hotel", r"resort", r"suites", r"villa", r"cafe", r"kafe",
        r"coffee", r"kopi", r"resto\w*", r"eatery", r"kitchen", r"bakery",
        r"catering", r"f&b", r"food and beverage", r"kuliner", r"waterpark",
    ]),
    ("Transportasi & Logistik", [
        r"cargo", r"logisti\w*", r"express", r"ekspedisi", r"transport\w*",
        r"shipping", r"maritim", r"pelabuhan", r"pelindo", r"petikemas",
        r"ferry", r"airlines?", r"kurir", r"courier", r"freight", r"forwarding",
    ]),
    ("Konstruksi & Properti", [
        r"konstruksi", r"kontruksi", r"construction", r"kontraktor",
        r"properti", r"property", r"realty", r"real estate", r"estate",
        r"arsitek\w*", r"interior", r"perumahan",
    ]),
    ("Industri Pengolahan", [
        r"industri", r"industry", r"industries", r"manufaktur\w*",
        r"manufactur\w*", r"pabrik", r"factory", r"plastik", r"textile",
        r"tekstil", r"garment", r"percetakan", r"printing", r"kemasan",
        r"packaging", r"baja", r"steel", r"chemical", r"kimia", r"furnitur\w*",
        r"parfum", r"kosmetik", r"cosmetics?",
    ]),
    ("Perdagangan & Ritel", [
        r"trading", r"perdagangan", r"store", r"shop", r"toko", r"retail",
        r"ritel", r"distribut\w*", r"supermarket", r"minimarket", r"mart",
        r"e-?commerce", r"online shop", r"penjualan", r"fashion", r"boutique", r"butik",
        r"gorden", r"elektronik", r"gadget", r"notebook", r"grosir",
    ]),
    ("Teknologi Informasi & Telekomunikasi", [
        r"telecom\w*", r"telkom\w*", r"telekomunikasi", r"teknologi",
        r"technolog\w*", r"tech", r"digital", r"software", r"internet",
        r"start-?up", r"cctv", r"it solutions?", r"sistem informasi", r"saas",
    ]),
    ("Otomotif", [
        r"toyota", r"honda", r"yamaha", r"suzuki", r"daihatsu", r"mitsubishi",
        r"otomotif", r"automotive", r"dealer", r"bengkel", r"showroom",
    ]),
    ("Media, Periklanan & Kreatif", [
        r"advertising", r"periklanan", r"media", r"film", r"studio",
        r"creative", r"kreatif", r"digital agency", r"event organi[sz]er",
        r"entertainment", r"production house", r"photo\w*",
    ]),
    ("Energi & Pertambangan", [
        r"energi", r"energy", r"pertamina", r"mining", r"tambang",
        r"pertambangan", r"batubara", r"coal", r"oil", r"gas", r"listrik",
        r"pembangkit", r"petro\w*", r"migas",
    ]),
    ("Pertanian & Pangan", [
        r"agri\w*", r"agro\w*", r"perkebunan", r"plantation", r"pangan",
        r"sawit", r"perikanan", r"peternakan", r"buah",
    ]),
    ("Jasa Hukum & Profesional", [
        r"law firm", r"lawyer", r"notaris", r"konsultan", r"consult\w*",
        r"akuntan publik", r"kantor hukum",
    ]),
    ("Jasa Lainnya", [
        r"laundry", r"cleaning service", r"salon", r"spa", r"barbershop",
    ]),
]

COMPILED_INDUSTRY_RULES = [
    (industry, re.compile(r"\b(?:" + "|".join(keywords) + r")\b", re.IGNORECASE))
    for industry, keywords in INDUSTRY_RULES
]

# Khusus BersamaBUMN: nama BUMN & anak usahanya, dicek sebelum INDUSTRY_RULES.
BUMN_INDUSTRY_RULES = [
    ("Perbankan & Jasa Keuangan", [
        r"mandiri", r"bank rakyat", r"bank negara", r"tabungan negara",
        r"bank syariah indonesia", r"bsi", r"taspen", r"asabri", r"jasa raharja",
        r"askrindo", r"jamkrindo", r"jasindo", r"bpjs\w*", r"pnm",
        r"permodalan nasional madani", r"sarana multi\w*", r"bahana",
        r"indonesia financial group", r"ifg", r"reasuransi", r"bri\w*",
    ]),
    ("Energi & Pertambangan", [
        r"pln", r"perusahaan listrik negara", r"pgn", r"perusahaan gas negara",
        r"antam", r"aneka tambang", r"timah", r"bukit asam", r"inalum",
        r"mind id", r"freeport", r"elnusa", r"patra niaga", r"pertagas",
        r"indonesia power", r"nusantara power", r"geothermal",
    ]),
    ("Konstruksi & Properti", [
        r"wijaya karya", r"wika\w*", r"waskita\w*", r"hutama karya",
        r"adhi karya", r"adhi persada", r"pembangunan perumahan", r"pp presisi",
        r"brantas abipraya", r"nindya karya", r"amarta karya", r"perumnas",
        r"jasa marga", r"semen indonesia", r"semen padang", r"semen tonasa",
        r"semen gresik", r"sbi",
    ]),
    ("Transportasi & Logistik", [
        r"kereta api", r"kai\w*", r"garuda", r"citilink", r"pelni",
        r"asdp", r"angkasa pura", r"injourney", r"airnav", r"damri",
        r"pos indonesia", r"pos logistik", r"djakarta lloyd", r"pelayaran",
        r"trans kontinental", r"shipping", r"mrt", r"lrt",
    ]),
    ("Teknologi Informasi & Telekomunikasi", [
        r"telkom\w*", r"telekomunikasi", r"mitratel", r"infomedia",
        r"sigma cipta", r"lintasarta", r"len industri", r"inti",
    ]),
    ("Industri Pengolahan", [
        r"pupuk\w*", r"petrokimia", r"krakatau\w*", r"pindad", r"dirgantara",
        r"pal indonesia", r"dahana", r"barata", r"boma bisma", r"peruri",
        r"percetakan uang", r"industri kereta api", r"inka", r"biofarma",
        r"bio farma",
    ]),
    ("Kesehatan & Farmasi", [
        r"kimia farma", r"indofarma", r"phapros", r"pertamedika",
        r"rumah sakit bumn", r"ihc",
    ]),
    ("Pertanian & Pangan", [
        r"perkebunan nusantara", r"ptpn", r"perhutani", r"id food",
        r"rajawali nusantara", r"bulog", r"sang hyang seri", r"berdikari",
        r"garam", r"perikanan indonesia", r"sinergi gula", r"sugar co",
    ]),
    ("Perdagangan & Ritel", [
        r"perusahaan perdagangan indonesia", r"ppi", r"sarinah",
    ]),
    ("Akomodasi & Makanan-Minuman", [
        r"hotel indonesia natour", r"inna", r"aviasi pariwisata",
    ]),
    ("Media, Periklanan & Kreatif", [
        r"balai pustaka", r"produksi film negara", r"pfn",
    ]),
]

COMPILED_BUMN_INDUSTRY_RULES = [
    (industry, re.compile(r"\b(?:" + "|".join(keywords) + r")\b", re.IGNORECASE))
    for industry, keywords in BUMN_INDUSTRY_RULES
]

UNKNOWN_COMPANIES = {
    "", "confidential", "pengiklan anonim", "perusahaan tidak dicantumkan",
    "tidak dicantumkan",
}

# Kalimat profil perusahaan di deskripsi, mis. "PT X adalah perusahaan yang bergerak di bidang ...".
COMPANY_PROFILE_PATTERN = re.compile(
    r"(?:bergerak (?:di|dalam) bidang"
    r"|(?:adalah|merupakan) (?:sebuah |salah satu )?perusahaan"
    r"|is an? (?:leading |growing |fast[- ]growing )?(?:[\w-]+ ){0,3}company"
    r")([^.;|]{3,100})",
    re.IGNORECASE,
)

# BersamaBUMN juga sering memakai "adalah anak usaha ... yang menyediakan ...".
BUMN_PROFILE_PATTERN = re.compile(
    r"(?:bergerak (?:di|dalam) bidang"
    r"|(?:adalah|merupakan) (?:sebuah |salah satu )?perusahaan"
    r"|(?:adalah|merupakan) (?:sebuah |salah satu )?anak (?:usaha|perusahaan)"
    r"|yang menyediakan"
    r"|is an? (?:leading |growing |fast[- ]growing )?(?:[\w-]+ ){0,3}company"
    r")([^.;|]{3,100})",
    re.IGNORECASE,
)

# Kalimat pembuka iklan BersamaBUMN ("Rekrutmen PT X ... bulan November 2026"),
# bukan tanda lowongan HR, jadi dibuang sebelum deskripsi dicek.
RECRUITMENT_INTRO_PATTERN = re.compile(r"Rekrutmen .{0,200}?bulan \w+ \d{4}", re.IGNORECASE)


def clean_text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, list):
        value = ", ".join(str(item) for item in value)
    return re.sub(r"\s+", " ", str(value)).strip()


def match_job_category(text, drop_uninformative: bool = False) -> str | None:
    """Huruf besar/kecil dipertahankan agar aturan "IT" tidak cocok dengan kata Inggris "it"."""
    text = clean_text(text).replace("_", " ")
    if drop_uninformative:
        text = re.sub(r"(?i)semua jurusan|tidak dicantumkan", " ", text)
    if not text.strip():
        return None
    for category, pattern in COMPILED_JOB_CATEGORY_RULES:
        if pattern.search(text):
            return category
    return None


def _match_rules(text, compiled_rules) -> str | None:
    text = re.sub(r"[_\s]+", " ", str(text or "")).strip()
    if not text:
        return None
    for industry, pattern in compiled_rules:
        if pattern.search(text):
            return industry
    return None


def classify_industry(company, description: str = "", bumn: bool = False) -> str:
    """Sektor industri: nama perusahaan dulu, lalu kalimat profil di deskripsi."""
    name = re.sub(r"\s+", " ", str(company or "")).strip()
    if name.lower() in UNKNOWN_COMPANIES:
        return INDUSTRY_UNCLASSIFIED

    rule_sets = [COMPILED_BUMN_INDUSTRY_RULES, COMPILED_INDUSTRY_RULES] if bumn else [COMPILED_INDUSTRY_RULES]
    for rules in rule_sets:
        found = _match_rules(name, rules)
        if found:
            return found

    pattern = BUMN_PROFILE_PATTERN if bumn else COMPANY_PROFILE_PATTERN
    for match in pattern.finditer(str(description or "")):
        for rules in rule_sets:
            found = _match_rules(match.group(0), rules)
            if found:
                return found
    return INDUSTRY_UNCLASSIFIED


# ---------------------------------------------------------------------------
# Helper HTTP, Tanggal, & JSON-LD
# ---------------------------------------------------------------------------
def _session(headers: dict):
    import requests

    sess = requests.Session()
    sess.headers.update(headers)
    return sess


def _soup(html: str):
    from bs4 import BeautifulSoup

    return BeautifulSoup(html, "html.parser")


def get_soup(sess, url: str, params=None, timeout: int = 30, raise_error: bool = False):
    """Ambil halaman sebagai BeautifulSoup. Gagal -> None (atau raise bila raise_error=True)."""
    try:
        resp = sess.get(url, params=params, timeout=timeout)
        resp.raise_for_status()
        return _soup(resp.text)
    except Exception as exc:
        if raise_error:
            raise
        print(f"    [WARN] Gagal membuka {url}: {exc}")
        return None


def parse_date_flexible(value) -> date | None:
    """'2026-11-25T08:42:00+07:00' / '25 November 2026' / '25-11-2026' -> date."""
    text = clean_text(value)
    if not text or text.lower() in PLACEHOLDERS:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except ValueError:
        pass
    norm = text.lower().replace(",", "")
    match = re.fullmatch(r"(\d{1,2})\s+([a-z]+)\s+(\d{4})", norm)
    if match and match.group(2) in MONTHS:
        try:
            return date(int(match.group(3)), MONTHS[match.group(2)], int(match.group(1)))
        except ValueError:
            return None
    for fmt in ("%d-%m-%Y", "%d/%m/%Y", "%Y/%m/%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(norm, fmt).date()
        except ValueError:
            continue
    return None


def _walk_jsonld(value):
    if isinstance(value, list):
        for item in value:
            yield from _walk_jsonld(item)
    elif isinstance(value, dict):
        yield value
        if value.get("@graph"):
            yield from _walk_jsonld(value["@graph"])


def find_job_postings(soup) -> list[dict]:
    """Semua objek JobPosting dari JSON-LD halaman."""
    jobs = []
    for script in soup.find_all("script", type="application/ld+json"):
        raw = script.string or script.get_text()
        if not raw or not raw.strip():
            continue
        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            continue
        for item in _walk_jsonld(data):
            item_type = item.get("@type", [])
            if isinstance(item_type, str):
                item_type = [item_type]
            if "JobPosting" in item_type:
                jobs.append(item)
    return jobs


def html_to_text(value, drop_scripts: bool = False) -> str:
    if not value:
        return ""
    soup = _soup(str(value))
    if drop_scripts:
        for tag in soup(["script", "style"]):
            tag.decompose()
    return clean_text(soup.get_text(" ", strip=True))


# ---------------------------------------------------------------------------
# Scraper Jobnesia (jobnesia.id) - data diambil dari JSON-LD JobPosting
# ---------------------------------------------------------------------------
def _jobnesia_links(soup) -> list[str]:
    host = urlparse(JOBNESIA_BASE_URL).netloc
    links: list[str] = []
    for tag in soup.find_all("a", href=True):
        parsed = urlparse(urljoin(JOBNESIA_BASE_URL, tag["href"]))
        url = urlunparse(parsed._replace(fragment=""))
        path = parsed.path.rstrip("/")
        if parsed.netloc != host or not path.startswith("/jobs/"):
            continue
        if path == "/jobs" or re.match(r"^/jobs/page/\d+$", path):
            continue
        if url not in links:
            links.append(url)
    return links


def _jobnesia_next_page(soup, current_url: str) -> str | None:
    for tag in soup.find_all("a", href=True):
        label = tag.get_text(" ", strip=True).lower()
        aria = tag.get("aria-label", "").lower()
        rel = tag.get("rel", [])
        rel = [rel] if isinstance(rel, str) else rel
        if "next" in rel or "berikutnya" in label or "selanjutnya" in label or "next" in label or "next" in aria:
            parsed = urlparse(urljoin(current_url, tag["href"]))
            if parsed.netloc != urlparse(JOBNESIA_BASE_URL).netloc:
                return None
            query = urlencode(parse_qs(parsed.query), doseq=True)
            return urlunparse(parsed._replace(query=query))
    return None


def _jobnesia_work_mode(schema: dict, description: str) -> str:
    if "TELECOMMUTE" in str(schema.get("jobLocationType", "")).upper():
        return "Remote"
    text = clean_text(description).lower()
    if re.search(r"\b(on[\s-]?site|onsite|work from office|wfo)\b", text):
        return "On-site"
    if re.search(r"\b(hybrid|hibrid)\b", text):
        return "Hybrid"
    if re.search(r"\b(remote|work from home|wfh)\b", text):
        return "Remote"
    return ""


def _jobnesia_salary(schema: dict, soup) -> str:
    salary_data = schema.get("baseSalary", {})
    if isinstance(salary_data, dict):
        currency = salary_data.get("currency", "IDR")
        value = salary_data.get("value", {})
        if isinstance(value, dict):
            minimum, maximum = value.get("minValue"), value.get("maxValue")
            amount, unit = value.get("value"), value.get("unitText", "")
            if minimum and maximum:
                return f"{currency} {minimum} - {maximum} {unit}".strip()
            if amount:
                return f"{currency} {amount} {unit}".strip()
            if minimum:
                return f"{currency} {minimum} {unit}".strip()
        elif value:
            return f"{currency} {value}".strip()

    page_text = soup.get_text(" ", strip=True)
    salary_pattern = (
        r"(?:Rp\.?\s*|IDR\s*)\d[\d.,]*"
        r"(?:\s*(?:-|–|sampai|hingga)\s*(?:Rp\.?\s*|IDR\s*)?\d[\d.,]*)?"
        r"(?:\s*/\s*(?:bulan|bln|month|tahun|year))?"
    )
    context = re.search(r"(?:gaji|salary|upah|remunerasi|kompensasi)[^.;]{0,120}", page_text, re.IGNORECASE)
    if context:
        amounts = re.findall(salary_pattern, context.group(0), re.IGNORECASE)
        if amounts:
            return " ".join(amounts).strip()
    amounts = re.findall(salary_pattern, page_text, re.IGNORECASE)
    return amounts[0].strip() if amounts else ""


def _jobnesia_detail(sess, job_url: str) -> dict | None:
    soup = get_soup(sess, job_url, timeout=20)
    if soup is None:
        return None

    postings = find_job_postings(soup)
    schema = postings[0] if postings else {}
    title_tag = soup.find("h1")
    job_title = clean_text(schema.get("title") or (title_tag.get_text(" ", strip=True) if title_tag else ""))

    org = schema.get("hiringOrganization", {})
    company = clean_text(org.get("name", "") if isinstance(org, dict) else "")

    loc = schema.get("jobLocation", {})
    if isinstance(loc, list):
        loc = loc[0] if loc else {}
    location = ""
    if isinstance(loc, dict) and isinstance(loc.get("address", {}), dict):
        address = loc.get("address", {})
        location = ", ".join(
            str(address[f]) for f in ("addressLocality", "addressRegion", "addressCountry") if address.get(f)
        )

    description = html_to_text(schema.get("description", ""))
    employment_type = schema.get("employmentType", "")
    if isinstance(employment_type, list):
        employment_type = ", ".join(employment_type)

    return {
        "job_title": job_title,
        "company": company,
        "sector": classify_industry(company, description),
        "job_category": (
            match_job_category(job_title)
            or match_job_category(description[:300])
            or JOB_CATEGORY_UNCLASSIFIED
        ),
        "location": clean_text(location),
        "salary": _jobnesia_salary(schema, soup),
        "employment_type": clean_text(employment_type),
        "work_mode": _jobnesia_work_mode(schema, description),
        "posting_date": clean_text(schema.get("datePosted", "")),
        "job_description": description,
        "job_url": job_url,
        "source": "Jobnesia",
    }


def scrape_jobnesia() -> list[dict]:
    sess = _session(JOBNESIA_HEADERS)
    job_urls: list[str] = []
    visited: set[str] = set()
    current_url = JOBNESIA_SEARCH_URL

    print(f"[*] Mengumpulkan link lowongan Jobnesia (maks {JOBNESIA_MAX_PAGES} halaman)...")
    for page in range(1, JOBNESIA_MAX_PAGES + 1):
        if current_url in visited:
            break
        visited.add(current_url)
        soup = get_soup(sess, current_url, timeout=20)
        if soup is None:
            break
        new_links = [url for url in _jobnesia_links(soup) if url not in job_urls]
        job_urls.extend(new_links)
        print(f"    [Page {page}] {len(new_links)} link baru (total {len(job_urls)}).")
        next_url = _jobnesia_next_page(soup, current_url)
        if not next_url:
            break
        current_url = next_url
        time.sleep(JOBNESIA_DELAY)

    if not job_urls:
        raise RuntimeError("Jobnesia: tidak ada link lowongan yang ditemukan.")

    targets = job_urls[:JOBNESIA_MAX_DETAILS]
    print(f"[*] Mengambil detail {len(targets)} lowongan Jobnesia...")
    rows: list[dict] = []
    for idx, url in enumerate(targets, start=1):
        try:
            row = _jobnesia_detail(sess, url)
            if row:
                rows.append(row)
        except Exception as exc:
            print(f"    [WARN] ({idx}/{len(targets)}) gagal detail {url}: {exc}")
        if idx % 50 == 0:
            print(f"    ({idx}/{len(targets)}) detail diproses, {len(rows)} berhasil.")
        if idx < len(targets):
            time.sleep(JOBNESIA_DELAY)

    if not rows:
        raise RuntimeError("Jobnesia: tidak ada detail lowongan yang berhasil diambil.")
    print(f"[Jobnesia] Total lowongan: {len(rows)}")
    return rows


# ---------------------------------------------------------------------------
# Scraper Magenta (magentaku.id) - hanya lowongan yang masih bisa dilamar
# ---------------------------------------------------------------------------
def _magenta_clean(value) -> str:
    """Seperti clean_text, tapi teks yang mengandung HTML diubah dulu menjadi teks biasa."""
    if value is None:
        return ""
    value = str(value)
    if "<" in value and ">" in value:
        value = _soup(value).get_text(" ", strip=True)
    return re.sub(r"\s+", " ", value).strip()


def _magenta_join(lines: list[str]) -> str:
    cleaned: list[str] = []
    for line in lines:
        line = _magenta_clean(line)
        if line and line not in cleaned:
            cleaned.append(line)
    return " | ".join(cleaned)


def _magenta_lines(soup) -> list[str]:
    lines: list[str] = []
    for line in soup.get_text("\n", strip=True).splitlines():
        line = _magenta_clean(line)
        if line and (not lines or line != lines[-1]):
            lines.append(line)
    return lines


def _label_index(lines: list[str], labels) -> int:
    labels = [labels] if isinstance(labels, str) else labels
    labels = [label.lower().strip() for label in labels]
    for index, line in enumerate(lines):
        norm = line.lower().strip()
        if any(norm == label or norm.startswith(label + ":") for label in labels):
            return index
    return -1


def _value_after(lines: list[str], labels, stop_labels=None) -> str:
    stops = [item.lower().strip() for item in (stop_labels or [])]
    index = _label_index(lines, labels)
    if index == -1:
        return ""
    if ":" in lines[index]:
        value = lines[index].split(":", 1)[1].strip()
        if value:
            return value
    for line in lines[index + 1:index + 5]:
        norm = line.lower().strip()
        if norm in stops or any(norm.startswith(label + ":") for label in stops):
            break
        if norm not in {"", ":", "•", "-", "|"}:
            return line.strip()
    return ""


def _section(lines: list[str], start_labels, end_labels) -> list[str]:
    start = _label_index(lines, start_labels)
    if start == -1:
        return []
    start += 1
    ends = [label.lower().strip() for label in end_labels]
    for index in range(start, len(lines)):
        norm = lines[index].lower().strip()
        if norm in ends or any(norm.startswith(label + ":") for label in ends):
            return lines[start:index]
    return lines[start:]


def _magenta_listing_pages(sess) -> list[str]:
    pages: list[str] = []
    current, last = 1, 1
    while current <= last:
        url = f"{MAGENTA_LIST_URL}?page={current}"
        soup = get_soup(sess, url, raise_error=True)
        pages.append(url)
        for link in soup.select("a[href]"):
            match = re.search(r"[?&]page=(\d+)", link.get("href", ""))
            if match:
                last = max(last, int(match.group(1)))
        current += 1
    return pages


def _magenta_cards(sess, page_url: str) -> list[dict]:
    soup = get_soup(sess, page_url, raise_error=True)
    jobs = []
    for card in soup.select(".job-posting-item[data-id]"):
        job_id = card.get("data-id", "").strip()
        title_el = card.select_one(".title")
        title = _magenta_clean(title_el.get_text()) if title_el else ""
        details = card.select(".content-detail")
        closing = published = ""
        for element in card.select(".caption"):
            caption = _magenta_clean(element.get_text())
            if re.search("penutupan", caption, re.IGNORECASE):
                closing = re.sub(r"(?i)^.*?penutupan\s*:?", "", caption).strip()
            elif re.search("diterbitkan", caption, re.IGNORECASE):
                published = re.sub(r"(?i)^.*?diterbitkan\s*:?", "", caption).strip()
        if not job_id or not title:
            continue
        location_id = card.get("data-kota", "").strip()
        jobs.append({
            "job_id": job_id,
            "job_title": title,
            "company": _magenta_clean(details[0].get_text()) if len(details) > 0 else "",
            "location": _magenta_clean(details[1].get_text()) if len(details) > 1 else "",
            "closing_date": closing,
            "published_date": published,
            "detail_url": f"{MAGENTA_LIST_URL}?posting={job_id}&lokasi={location_id}#features" if location_id else "",
        })
    return jobs


def _magenta_apply_open(soup) -> bool:
    for element in soup.select("a, button"):
        if "daftar sekarang" not in _magenta_clean(element.get_text()).lower():
            continue
        classes = " ".join(element.get("class", [])).lower()
        if element.has_attr("disabled") or "disabled" in classes:
            continue
        if element.get("aria-disabled", "").lower() == "true":
            continue
        return True
    return False


def _magenta_detail(sess, job: dict) -> dict | None:
    """Detail lowongan; None bila gagal atau lowongan sudah tidak bisa dilamar."""
    if not job["detail_url"]:
        return None
    soup = get_soup(sess, job["detail_url"])
    if soup is None:
        return None
    lines = _magenta_lines(soup)
    if job["job_title"].lower() not in " ".join(lines).lower():
        return None

    edu = _section(lines, "Pendidikan", ["Persyaratan Dokumen", "Tanggal penting", "Rincian Lowongan", "Tentang Perusahaan"])
    docs = _section(lines, "Persyaratan Dokumen", ["Tanggal penting", "Rincian Lowongan", "Tentang Perusahaan"])
    dates = _section(lines, "Tanggal penting", ["Rincian Lowongan", "Tentang Perusahaan"])
    detail = _section(lines, "Rincian Lowongan", ["Tentang Perusahaan"])

    qualifications = job_description = ""
    if detail:
        q_idx = _label_index(detail, "Kualifikasi")
        d_idx = _label_index(detail, ["Jobdesc", "Job Description"])
        if q_idx != -1:
            q_lines = detail[q_idx:(d_idx if d_idx > q_idx else len(detail))]
            if q_lines:
                q_lines[0] = re.sub(r"(?i)^kualifikasi\s*:?\s*", "", q_lines[0])
            qualifications = _magenta_join(q_lines)
        if d_idx != -1:
            job_description = _magenta_join(detail[d_idx + 1:])

    closing_text = _value_after(dates, "Penutupan lamaran", ["Pengumuman lolos seleksi"]) or job["closing_date"]
    closing = parse_date_flexible(closing_text)
    if not (_magenta_apply_open(soup) and closing is not None and closing >= datetime.now(JAKARTA).date()):
        return None

    majors = _value_after(edu, "Jurusan")
    published = parse_date_flexible(job["published_date"])
    announcement = parse_date_flexible(_value_after(dates, "Pengumuman lolos seleksi"))
    return {
        "job_title": job["job_title"],
        "company": job["company"],
        "sector": classify_industry(job["company"], qualifications + " " + job_description),
        "job_category": (
            match_job_category(_magenta_clean(job["job_title"]), drop_uninformative=True)
            or match_job_category(_magenta_clean(majors), drop_uninformative=True)
            or match_job_category(_magenta_clean((qualifications + " " + job_description)[:300]), drop_uninformative=True)
            or JOB_CATEGORY_UNCLASSIFIED
        ),
        "location": job["location"],
        "test_location": _value_after(lines, ["Lokasi Tes", "Lokasi Seleksi", "Tempat Tes"]),
        "education_level": _value_after(edu, ["Jenjang pendidikan", "Jenjang Pendidikan"]),
        "majors": majors,
        "documents": _magenta_join(docs),
        "duration": _value_after(dates, "Durasi", ["Penutupan lamaran", "Pengumuman lolos seleksi"]),
        "closing_date": closing.isoformat(),
        "published_date": published.isoformat() if published else "",
        "announcement_date": announcement.isoformat() if announcement else "",
        "qualifications": qualifications,
        "job_description": job_description,
        "job_url": job["detail_url"],
        "source": "Magenta",
    }


def scrape_magenta() -> list[dict]:
    sess = _session({"User-Agent": BROWSER_UA})
    pages = _magenta_listing_pages(sess)
    print(f"[*] Magenta: {len(pages)} halaman daftar lowongan.")

    all_jobs: dict[str, dict] = {}
    for page_url in pages:
        try:
            for job in _magenta_cards(sess, page_url):
                all_jobs[job["job_id"]] = job
        except Exception as exc:
            print(f"    [WARN] Gagal membuka {page_url}: {exc}")
        time.sleep(1)

    print(f"[*] Mengambil detail {len(all_jobs)} lowongan Magenta...")
    rows: list[dict] = []
    for job in all_jobs.values():
        row = _magenta_detail(sess, job)
        if row:
            rows.append(row)
        time.sleep(1)

    if not rows:
        raise RuntimeError("Magenta: tidak ada lowongan OPEN yang berhasil diambil.")
    print(f"[Magenta] Total lowongan OPEN: {len(rows)} dari {len(all_jobs)} lowongan.")
    return rows


# ---------------------------------------------------------------------------
# Scraper BersamaBUMN (bersamabumn.com) - data diambil dari JSON-LD JobPosting
# ---------------------------------------------------------------------------
def _bumn_is_detail_url(url: str) -> bool:
    path = urlparse(url).path.rstrip("/")
    if not path.startswith("/lowongan/"):
        return False
    if any(part in path for part in ("/posisi/", "/lokasi/", "/status/", "/pendidikan/", "/page/")):
        return False
    return bool(re.search(r"/\d+$", path))


def _bumn_next_page(soup, current_url: str) -> str | None:
    anchor = soup.find("a", rel=lambda value: value and "next" in value)
    if anchor and anchor.get("href"):
        return urljoin(current_url, anchor["href"])
    for anchor in soup.find_all("a", href=True):
        label = anchor.get_text(" ", strip=True).lower()
        if "berikutnya" in label or label in {"next", "next page", "→"}:
            return urljoin(current_url, anchor["href"])
    return None


def _get_name(value) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        return str(value.get("name") or value.get("value") or "").strip()
    if isinstance(value, list):
        return "; ".join(item for item in (_get_name(v) for v in value) if item)
    return ""


def _bumn_location(job: dict) -> str:
    locations = job.get("jobLocation", [])
    locations = [locations] if isinstance(locations, dict) else locations
    results = []
    for location in locations or []:
        if not isinstance(location, dict):
            continue
        address = location.get("address", {})
        if isinstance(address, str):
            results.append(address)
        elif isinstance(address, dict):
            parts = [address.get(k) for k in ("streetAddress", "addressLocality", "addressRegion", "addressCountry")]
            text = ", ".join(str(part).strip() for part in parts if part)
            if text:
                results.append(text)
    return "; ".join(dict.fromkeys(results))


def _bumn_education(job: dict) -> str:
    value = job.get("educationRequirements")
    if isinstance(value, dict):
        return value.get("credentialCategory") or value.get("name") or value.get("description") or ""
    return _get_name(value)


def _bumn_experience(job: dict) -> str:
    value = job.get("experienceRequirements")
    if isinstance(value, dict):
        months = value.get("monthsOfExperience")
        if months is not None:
            try:
                years = float(months) / 12
                return f"{int(years)} tahun" if years.is_integer() else f"{years:g} tahun"
            except (TypeError, ValueError):
                pass
        return value.get("description") or value.get("monthsOfExperience") or ""
    return _get_name(value)


def _bumn_job_section(description: str) -> str:
    """Isi 'Deskripsi Lowongan' saja (tanpa Kualifikasi yang berisi syarat umum)."""
    match = re.search(r"Deskripsi Lowongan\s*(.*?)(?:\bKualifikasi\b|$)", clean_text(description), re.IGNORECASE)
    if not match:
        return ""
    return RECRUITMENT_INTRO_PATTERN.sub(" ", match.group(1)).strip()[:300]


def _bumn_row(job: dict, page_url: str) -> dict:
    org = job.get("hiringOrganization", {})
    org = org if isinstance(org, dict) else {}
    job_url = job.get("url") or page_url
    if isinstance(job_url, list):
        job_url = job_url[0] if job_url else page_url
    title = clean_text(job.get("title"))
    company = _get_name(org)
    description = html_to_text(job.get("description"), drop_scripts=True)
    return {
        "job_title": title,
        "company": company,
        "sector": classify_industry(company, description, bumn=True),
        "job_category": (
            match_job_category(title)
            or match_job_category(_bumn_job_section(description))
            or match_job_category(_get_name(job.get("occupationalCategory")))
            or JOB_CATEGORY_UNCLASSIFIED
        ),
        "location": clean_text(_bumn_location(job)),
        "employment_type": clean_text(_get_name(job.get("employmentType"))),
        "education_level": clean_text(_bumn_education(job)),
        "experience": clean_text(_bumn_experience(job)),
        "published_date": clean_text(job.get("datePosted", "")),
        "closing_date": clean_text(job.get("validThrough", "")),
        "job_description": description,
        "job_url": urljoin(BERSAMABUMN_BASE_URL, str(job_url)),
        "source": "BersamaBUMN",
    }


def scrape_bersamabumn() -> list[dict]:
    sess = _session({"User-Agent": BROWSER_UA})
    detail_urls: set[str] = set()
    visited: set[str] = set()
    current_url = BERSAMABUMN_START_URL

    print(f"[*] Mengumpulkan link lowongan BersamaBUMN (maks {BERSAMABUMN_MAX_PAGES} halaman)...")
    for page in range(1, BERSAMABUMN_MAX_PAGES + 1):
        if not current_url or current_url in visited:
            break
        visited.add(current_url)
        soup = get_soup(sess, current_url)
        if soup is None:
            break
        for anchor in soup.find_all("a", href=True):
            href = urljoin(BERSAMABUMN_BASE_URL, anchor["href"])
            if urlparse(href).netloc.endswith("bersamabumn.com") and _bumn_is_detail_url(href):
                detail_urls.add(href.split("#")[0])
        print(f"    [Page {page}] total link unik: {len(detail_urls)}")
        next_url = _bumn_next_page(soup, current_url)
        if not next_url or next_url in visited:
            break
        current_url = next_url
        time.sleep(BERSAMABUMN_DELAY)

    if not detail_urls:
        raise RuntimeError("BersamaBUMN: tidak ada link lowongan yang ditemukan.")

    print(f"[*] Mengambil detail {len(detail_urls)} lowongan BersamaBUMN...")
    rows_by_key: dict[str, dict] = {}
    for url in sorted(detail_urls):
        soup = get_soup(sess, url)
        if soup is not None:
            for posting in find_job_postings(soup):
                row = _bumn_row(posting, url)
                if row["job_title"]:
                    rows_by_key[row["job_url"].rstrip("/").lower()] = row
        time.sleep(BERSAMABUMN_DELAY)

    rows = sorted(rows_by_key.values(), key=lambda r: r.get("published_date") or "", reverse=True)
    if not rows:
        raise RuntimeError("BersamaBUMN: tidak ada detail lowongan yang berhasil diambil.")
    print(f"[BersamaBUMN] Total lowongan: {len(rows)}")
    return rows


# ---------------------------------------------------------------------------
# Helper Database (Neon DB via Airflow Variable / Env Server)
# ---------------------------------------------------------------------------
def resolve_db_url() -> str:
    value = None
    try:
        from airflow.sdk import Variable

        value = Variable.get("SECTOR_GROWTH_DB_URL", default=None)
    except Exception:
        value = None
    value = (value or os.getenv("SECTOR_GROWTH_DB_URL") or "").strip()
    if not value:
        raise RuntimeError("Koneksi DB belum diatur! Set Airflow Variable atau env 'SECTOR_GROWTH_DB_URL'.")
    for prefix in ("postgres://", "postgresql://"):
        if value.startswith(prefix):
            return "postgresql+psycopg2://" + value[len(prefix):]
    return value


def get_neon_engine(max_retries: int = 5):
    from sqlalchemy import create_engine, text

    engine = create_engine(resolve_db_url(), connect_args={"connect_timeout": 20}, pool_pre_ping=True)
    for attempt in range(1, max_retries + 1):
        try:
            print(f"Mencoba koneksi ke Neon DB ({attempt}/{max_retries})...")
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            print("Koneksi Neon berhasil!")
            return engine
        except Exception as exc:
            print(f"Koneksi gagal: {exc}")
            if attempt == max_retries:
                engine.dispose()
                raise
            time.sleep(10 * attempt)


# ---------------------------------------------------------------------------
# Transform & Load ke public.arza_job_portals
# ---------------------------------------------------------------------------
def _value(row: dict, key: str) -> str | None:
    value = clean_text(row.get(key))
    return None if value.casefold() in PLACEHOLDERS else value


def transform_job_rows(rows: list[dict], source: str) -> list[dict]:
    """Ubah hasil scraping menjadi baris tabel public.arza_job_portals."""
    records: list[dict] = []
    for row in rows:
        record = {col: _value(row, col) for col in DB_COLUMNS if col not in ("source", "record_hash")}
        for col, label in MISSING_LABELS.items():
            record[col] = record[col] or label
        for col in ("published_date", "closing_date", "posting_date", "announcement_date"):
            record[col] = parse_date_flexible(record[col])
        record["source"] = source
        identity = f"{source.casefold()}|{(record['job_url'] or '').rstrip('/').casefold()}"
        if not record["job_url"]:
            identity = "|".join([
                source.casefold(),
                (record["job_title"] or "").casefold(),
                (record["company"] or "").casefold(),
                (record["location"] or "").casefold(),
                str(record["published_date"] or ""),
            ])
        record["record_hash"] = hashlib.sha256(identity.encode("utf-8")).hexdigest()
        records.append(record)

    hashes = [r["record_hash"] for r in records]
    if len(hashes) != len(set(hashes)):
        raise ValueError(f"{source}: ada lowongan duplikat (record_hash sama). Load dibatalkan.")
    return records


def load_job_portals(jobnesia_rows: list[dict], magenta_rows: list[dict], bersamabumn_rows: list[dict]) -> dict:
    """Full refresh ketiga sumber dalam SATU transaksi; gagal -> data lama tetap utuh."""
    from psycopg2.extras import execute_batch

    batches = {
        "Jobnesia": transform_job_rows(jobnesia_rows, "Jobnesia"),
        "Magenta": transform_job_rows(magenta_rows, "Magenta"),
        "BersamaBUMN": transform_job_rows(bersamabumn_rows, "BersamaBUMN"),
    }
    for source, records in batches.items():
        if not records:
            raise ValueError(f"{source}: tidak ada data valid. Load dibatalkan agar data lama tidak terhapus.")

    engine = get_neon_engine()
    raw_conn = engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            cur.execute("DELETE FROM public.arza_job_portals WHERE source = ANY(%s)", (list(SOURCES),))
            print(f"[*] Baris lama yang diganti: {cur.rowcount}")
            for records in batches.values():
                execute_batch(cur, INSERT_JOB_PORTALS_SQL, records, page_size=200)
            cur.execute(
                "SELECT source, COUNT(*) FROM public.arza_job_portals WHERE source = ANY(%s) GROUP BY source",
                (list(SOURCES),),
            )
            actual = dict(cur.fetchall())
        for source, records in batches.items():
            if actual.get(source, 0) != len(records):
                raise RuntimeError(f"Validasi {source} gagal: target {len(records)}, hasil {actual.get(source, 0)}.")
        raw_conn.commit()
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()
        engine.dispose()

    counts = {source: len(records) for source, records in batches.items()}
    print(f"[Job Portals] Full refresh berhasil: {counts} (total {sum(counts.values())}).")
    return counts