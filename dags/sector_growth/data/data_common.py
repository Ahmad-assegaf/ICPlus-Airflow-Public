"""Helper pipeline Data Center & Cloud; dipakai DAG per sumber."""

from __future__ import annotations
import os
import re
import math
import time
import logging
from datetime import datetime, date, timedelta
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

JAKARTA = ZoneInfo("Asia/Jakarta")
LOG = logging.getLogger(__name__)
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0 Safari/537.36", "Accept-Language": "id-ID,id;q=0.9,en;q=0.8"}
MONTHS = {"januari":1,"februari":2,"maret":3,"april":4,"mei":5,"juni":6,"juli":7,"agustus":8,"september":9,"oktober":10,"november":11,"desember":12,"jan":1,"feb":2,"mar":3,"apr":4,"jun":6,"jul":7,"agu":8,"sep":9,"okt":10,"nov":11,"des":12}
TOPICS = {"Investment":["investasi","investor","pendanaan","modal","dana","invest","proyek"],"Infrastructure":["data center","data centre","pusat data","infrastruktur","kapasitas","fasilitas","server"],"Energy":["listrik","energi","geothermal","panas bumi","green data center","pendingin","cooling"],"Cloud":["cloud","cloud computing","cloud infrastructure","cloud region","hyperscaler"],"Market":["pasar","pertumbuhan","permintaan","peluang","bisnis","regional"],"Government & Regulation":["pemerintah","kementerian","regulasi","kebijakan","aturan","bkpm"]}
DC_TERMS = ("data center", "data centre", "pusat data", "hyperscale")
ID_TERMS = ("indonesia", "jakarta", "banten", "tangerang", "bsd", "karawang", "cikarang", "bekasi", "jawa barat", "jawa tengah", "jawa timur", "batam", "kepulauan riau", "surabaya", "pln", "telkom indonesia", "indosat", "dci indonesia", "neutradc", "danantara")
FOREIGN_TITLE = ("korea selatan", "south korea", "finlandia", "finland", "amerika serikat", "amerika", "cina", "china", "singapura", "singapore")
IRRELEVANT_TITLE = ("ihsg", "wall street", "saham", "indeks harga saham")
TARGET_COLUMNS = ("title","published_date","summary","article_url","image_url","source","tag","sector","topic","relevance","relevance_score","technology","investment_value","investment_type","capacity","capacity_type","company","organization","project_location","insight_type","subtopic","content")


def _is_missing(value):
    return value is None or (isinstance(value, float) and math.isnan(value))


def _today():
    """Tanggal hari ini menurut WIB (container server biasanya UTC)."""
    return datetime.now(JAKARTA).date()


def clean(value):
    return re.sub(r"\s+", " ", str(value or "")).strip()

def parse_date(value):
    if isinstance(value, datetime): return value.date()
    if isinstance(value, date): return value
    text = str(value or "").strip().lower()
    iso = re.search(r"(20\d{2})[-/](\d{1,2})[-/](\d{1,2})", text)
    if iso:
        try: return date(*map(int,iso.groups()))
        except ValueError: return None
    match = re.search(r"(\d{1,2})\s+([a-z]+)\s+(20\d{2})", text)
    if match:
        day,month,year = match.groups()
        if month in MONTHS:
            try: return date(int(year),MONTHS[month],int(day))
            except ValueError: return None
    return None

def is_current(value):
    d = parse_date(value)
    today = _today()
    return d is not None and today-timedelta(days=365) <= d <= today

def session():
    import requests
    s=requests.Session(); s.headers.update(HEADERS); return s

def get_soup(s,url):
    from bs4 import BeautifulSoup
    r=s.get(url,timeout=30); r.raise_for_status()
    return BeautifulSoup(r.text,"html.parser")

def text_from(soup, selectors):
    for selector in selectors:
        node=soup.select_one(selector)
        if node:
            txt=clean(node.get_text(" ",strip=True))
            if txt: return txt
    return ""

def get_meta(soup, property_name):
    node=soup.find("meta",attrs={"property":property_name}) or soup.find("meta",attrs={"name":property_name})
    return clean(node.get("content","")) if node else ""

def detail(s,url,selectors):
    soup=get_soup(s,url)
    content=""
    for selector in selectors:
        node=soup.select_one(selector)
        if node:
            paras=[clean(p.get_text(" ",strip=True)) for p in node.select("p")]
            content=" ".join(p for p in paras if p)
            if content: break
    if not content: content=" ".join(clean(p.get_text(" ",strip=True)) for p in soup.select("article p") if len(p.get_text(" ",strip=True))>30)
    img=get_meta(soup,"og:image") or get_meta(soup,"twitter:image")
    return soup,clean(content),img

def scrape_antara():
    s=session(); rows=[]; seen=set()
    for page in range(1,9):
        url="https://www.antaranews.com/tag/data-center-di-indonesia"+(f"/{page}" if page>1 else "")
        soup=get_soup(s,url)
        cards=soup.select("div.wrapper__list__article div.card__post.card__post-list")
        if not cards:
            if page==1: raise RuntimeError("ANTARA: selector kartu tidak menemukan artikel pada halaman pertama")
            LOG.warning("ANTARA page %s: no cards",page); break
        for card in cards:
            a=card.select_one(".card__post__title h2 a")
            if not a: continue
            link=urljoin(url,a.get("href", ""))
            if not link or link in seen: continue
            seen.add(link)
            dt=text_from(card,[".card__post__author-info span"])
            if not is_current(dt): continue
            rows.append({"title":clean(a.get_text(" ",strip=True)),"published_date":dt,"summary":text_from(card,["p"]),"article_url":link,"source":"ANTARA","tag":"Data Center di Indonesia"})
        time.sleep(1)
    for row in rows:
        try:
            _,content,img=detail(s,row["article_url"],["div.wrap__article-detail-content.post-content","article"])
            row["content"]=content; row["image_url"]=img
        except Exception as exc: LOG.warning("ANTARA detail failed %s: %s",row["article_url"],exc); row["content"]=""; row["image_url"]=""
        time.sleep(0.5)
    return rows

def scrape_katadata():
    s=session(); base="https://katadata.co.id/tags/data-center"; soup=get_soup(s,base)
    rows=[]; seen=set()
    for a in soup.select("a[href]"):
        link=urljoin(base,a.get("href", "")); title=clean(a.get_text(" ",strip=True))
        if len(title)<20 or link in seen or not any(x in link for x in ("/digital/","/berita/","/finansial/","/ekonomi/")): continue
        seen.add(link)
        try:
            doc,content,img=detail(s,link,["article","div.article-content","div.content"])
            date_raw=get_meta(doc,"article:published_time") or get_meta(doc,"publishdate")
            if not date_raw:
                m=re.search(r"\d{1,2}\s+(?:Januari|Februari|Maret|April|Mei|Juni|Juli|Agustus|September|Oktober|November|Desember)\s+20\d{2}",doc.get_text(" ",strip=True),re.I)
                date_raw=m.group() if m else ""
            if not is_current(date_raw): continue
            rows.append({"title":text_from(doc,["h1"]) or title,"published_date":date_raw,"summary":get_meta(doc,"description") or get_meta(doc,"og:description"),"article_url":link,"image_url":img,"content":content,"source":"Katadata","tag":"Data Center"})
        except Exception as exc: LOG.warning("Katadata detail failed %s: %s",link,exc)
        time.sleep(0.5)
    return rows

def scrape_kompas():
    s=session(); base="https://www.kompas.com/tag/data-center"; rows=[]; seen=set()
    for page in range(1,51):
        soup=get_soup(s,f"{base}?type=artikel&sort=terbaru&page={page}")
        cards=soup.select("div.articleList div.articleItem")
        if not cards:
            if page==1: raise RuntimeError("KOMPAS: selector kartu tidak menemukan artikel pada halaman pertama")
            break
        older=0
        for card in cards:
            a=card.select_one("a.article-link") or card.select_one("a[href]")
            if not a: continue
            link=urljoin(base,a.get("href", "")); dt=text_from(card,["div.articlePost"])
            if not is_current(dt):
                if parse_date(dt) and parse_date(dt)<_today()-timedelta(days=365): older+=1
                continue
            if link in seen: continue
            seen.add(link)
            title=text_from(card,["h2.articleTitle","h2"])
            rows.append({"title":title,"published_date":dt,"summary":text_from(card,["p"]),"article_url":link,"source":"KOMPAS","tag":"Data Center"})
        if older>=len(cards): break
        time.sleep(1)
    for row in rows:
        try:
            _,content,img=detail(s,row["article_url"],[".read__content",".read__content__body"])
            row["content"]=content; row["image_url"]=img
        except Exception as exc: LOG.warning("Kompas detail failed %s: %s",row["article_url"],exc); row["content"]=""; row["image_url"]=""
        time.sleep(0.5)
    return rows

def relevance_generic(row):
    title=clean(row.get("title")).lower()
    text=" ".join(clean(row.get(k)) for k in ("title","summary","content")).lower()
    if any(k in title for k in FOREIGN_TITLE+IRRELEVANT_TITLE): return "Not Relevant"
    if not any(k in text for k in DC_TERMS): return "Not Relevant"
    return "Relevant" if any(k in text for k in ID_TERMS) else "Review"

def detect_topic(text):
    text=text.lower(); scores={name:sum(text.count(word) for word in terms) for name,terms in TOPICS.items()}
    return max(scores,key=scores.get) if max(scores.values())>0 else "Other"

def enrich(rows,source):
    enriched=[]; seen=set()
    for row in rows:
        link=row.get("article_url", "")
        if not link or link in seen or not is_current(row.get("published_date")): continue
        seen.add(link)
        row=dict(row); row["sector"]="Data Center & Cloud"
        # Simpan sebagai string ISO (YYYY-MM-DD) supaya aman diserialisasi ke XCom (JSON) di Airflow 3.
        parsed_dt=parse_date(row["published_date"])
        row["published_date"]=parsed_dt.isoformat() if parsed_dt else None
        row["content"]=clean(row.get("content")); row["summary"]=clean(row.get("summary"))
        text=" ".join((row.get("title", ""),row["summary"],row["content"]))
        if source=="ANTARA":
            row["topic"]=detect_topic(text)
            row["content_clean"]=row["content"]
            label,score=antara_calculate_relevance(row)
            if label not in ("Relevant","Review") or (label=="Review" and antara_is_excluded_review(row.get("title",""))): continue
            row["relevance"]=label; row["relevance_score"]=score
            row["technology"]=antara_extract_technology(text)
            row["investment_value"],row["investment_type"],_=antara_extract_investment(text)
            row["capacity"],row["capacity_type"],_=antara_extract_capacity(text)
            row["company"]=antara_extract_company(text)
            row["organization"]=antara_extract_organization(text)
            row["project_location"]=antara_extract_project_location(text)
            row["insight_type"]=antara_determine_insight_type(row)
        elif source=="Katadata":
            label=relevance_generic(row)
            if label=="Not Relevant": continue
            row["topic"]="Data Center"; row["relevance"]=label; row["relevance_score"]=1 if label=="Relevant" else 0
            row["technology"]=katadata_extract_technology(text)
            row["capacity"]=katadata_extract_capacity(text)
            row["investment_value"]=katadata_extract_investment(text)
            row["investment_type"]="Investment" if row["investment_value"] else ""
            row["capacity_type"]="Power Capacity" if row["capacity"] else ""
            row["company"]=katadata_extract_company(text)
            row["organization"]=row["company"]
            row["project_location"]=katadata_extract_location(text)
            row["insight_type"]=katadata_determine_insight_type(row["investment_value"],row["capacity"],row["technology"],text)
        else:
            label=relevance_generic(row)
            if label=="Not Relevant": continue
            row["relevance"]=label; row["relevance_score"]=1 if label=="Relevant" else 0
            row["technology"]=kompas_extract_technology(text)
            row["investment_value"]=kompas_extract_investment(text)
            row["capacity"]=kompas_extract_capacity(text)
            row["company"]=kompas_extract_company(text)
            row["organization"]=kompas_extract_organization(text)
            row["project_location"]=kompas_extract_location(text)
            row["analysis_text"]=text
            row["investment_type"]=kompas_determine_investment_type(row)
            row["capacity_type"]=kompas_determine_capacity_type(text)
            row["topic"]=kompas_determine_topic(row)
            row["insight_type"]=row["topic"]
        row["subtopic"]=subtopic_determine_subtopic(row)
        # Buang field sementara supaya payload XCom lebih ringan.
        row.pop("content_clean", None)
        row.pop("analysis_text", None)
        enriched.append(row)
    return enriched

def resolve_db_url():
    value = None
    try:
        from airflow.sdk import Variable
        value = Variable.get("SECTOR_GROWTH_DB_URL", default=None)
    except Exception:
        value = None

    if not value:
        value = os.getenv("SECTOR_GROWTH_DB_URL")

    if not value:
        raise RuntimeError(
            "Koneksi DB belum diatur! Set Airflow Variable atau env 'SECTOR_GROWTH_DB_URL'."
        )

    value = value.strip()
    if value.startswith("postgres://"):
        value = "postgresql+psycopg2://" + value[len("postgres://"):]
    elif value.startswith("postgresql://"):
        value = "postgresql+psycopg2://" + value[len("postgresql://"):]
    return value

def load_rows(rows):
    from sqlalchemy import create_engine
    from psycopg2.extras import execute_values
    if not rows: return 0
    engine=create_engine(resolve_db_url(),connect_args={"connect_timeout":20},pool_pre_ping=True)
    cols=", ".join(TARGET_COLUMNS)
    sql=f"INSERT INTO public.arza_data_center_news ({cols}) VALUES %s ON CONFLICT (article_url) DO UPDATE SET "
    sql+=", ".join(f"{col}=EXCLUDED.{col}" for col in TARGET_COLUMNS if col not in ("article_url","subtopic"))
    sql+=", subtopic=COALESCE(NULLIF(BTRIM(public.arza_data_center_news.subtopic),''),EXCLUDED.subtopic)"
    vals=[]
    for row in rows:
        values=[]
        for col in TARGET_COLUMNS:
            value=row.get(col)
            if value is not None and not isinstance(value,(str,int,float,date,datetime)):
                value=str(value)
            values.append(value)
        vals.append(tuple(values))
    raw=engine.raw_connection()
    try:
        with raw.cursor() as cur: execute_values(cur,sql,vals,page_size=100)
        raw.commit()
    except Exception:
        raw.rollback(); raise
    finally:
        raw.close(); engine.dispose()
    return len(vals)

def update_status(source):
    """
    Perbarui pipeline_last_updated untuk SATU sumber saja.
    `source` wajib diisi dan harus sama dengan kolom source di tabel:
    "ANTARA", "Katadata", atau "KOMPAS".
    """
    from sqlalchemy import create_engine, text
    engine = create_engine(resolve_db_url(), connect_args={"connect_timeout": 20}, pool_pre_ping=True)
    try:
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE public.arza_data_center_news SET pipeline_last_updated = NOW() WHERE article_url IS NOT NULL AND source = :src"),
                {"src": source},
            )
    finally:
        engine.dispose()


# Constants referenced by original Antara relevance function
data_center_keywords=["data center","data centre","pusat data"]
strong_topic_keywords=["data center","data centre","pusat data","data center indonesia","pusat data indonesia","infrastruktur data center","infrastruktur pusat data"]
def antara_clean_text(text):
    if _is_missing(text):
        return ''
    return str(text)

def antara_unique_join(items):
    result = []
    for item in items:
        item = item.strip()
        if item and item not in result:
            result.append(item)
    return '; '.join(result)

def antara_get_context(text, position, window=220):
    start = max(0, position - window)
    end = min(len(text), position + window)
    return text[start:end]

def antara_extract_technology(text):
    text_lower = text.lower()
    technologies = []
    technology_keywords = {'Geothermal': ['geothermal', 'panas bumi'], 'Renewable Energy': ['renewable energy', 'energi terbarukan', 'energi baru terbarukan', 'ebt', 'green energy'], 'Cloud': ['cloud computing', 'cloud'], 'AI Data Center': ['ai data center', 'pusat data berbasis ai', 'data center berbasis ai', 'artificial intelligence', 'kecerdasan buatan'], 'Liquid Cooling': ['liquid cooling', 'pendingin cair', 'direct to chip'], '5G': ['5g'], 'Fiber Optic': ['fiber optik', 'serat optik'], 'Cybersecurity': ['cybersecurity', 'keamanan siber']}
    digital_context = ['data center', 'pusat data', 'digital', 'komputasi', 'ai', 'kecerdasan buatan', 'cloud', '5g']
    has_digital_context = any((keyword in text_lower for keyword in digital_context))
    if not has_digital_context:
        return ''
    for technology, keywords in technology_keywords.items():
        for keyword in keywords:
            if keyword in text_lower:
                technologies.append(technology)
                break
    return antara_unique_join(technologies)

def antara_extract_investment(text):
    text_lower = text.lower()
    money_pattern = '\n        (?:\n            us\\$|usd|\\$\n        )\n        \\s*\n        [\\d.,]+\n        (?:\n            \\s*-\\s*[\\d.,]+\n        )?\n        \\s*\n        (?:\n            miliar|juta|triliun|\n            billion|million|trillion\n        )\n        |\n        (?:\n            rp|idr\n        )\n        \\s*\n        [\\d.,]+\n        (?:\n            \\s*-\\s*[\\d.,]+\n        )?\n        \\s*\n        (?:\n            miliar|juta|triliun\n        )\n    '
    matches = list(re.finditer(money_pattern, text_lower, flags=re.IGNORECASE | re.VERBOSE))
    investment_values = []
    investment_types = []
    investment_contexts = []
    investment_keywords = ['investasi', 'investor', 'investment', 'pendanaan', 'funding', 'financing', 'nilai proyek', 'nilai investasi', 'investment pipeline', 'pipeline investasi']
    data_center_keywords = ['data center', 'pusat data', 'data centre']
    market_keywords = ['pasar', 'market', 'ukuran pasar', 'market size', 'nilai pasar']
    for match in matches:
        value = match.group(0).strip()
        position = match.start()
        context = antara_get_context(text_lower, position, window=250)
        has_data_center = any((keyword in context for keyword in data_center_keywords))
        has_investment = any((keyword in context for keyword in investment_keywords))
        has_market = any((keyword in context for keyword in market_keywords))
        if not has_data_center:
            continue
        if not has_investment and (not has_market):
            continue
        if has_market:
            investment_type = 'Market Value'
        elif 'pipeline' in context or 'on the pipeline' in context:
            investment_type = 'Investment Pipeline'
        elif 'pendanaan' in context or 'funding' in context or 'financing' in context:
            investment_type = 'Funding'
        else:
            investment_type = 'Project Investment'
        context_clean = re.sub('\\s+', ' ', text[max(0, position - 150):min(len(text), position + 200)]).strip()
        investment_values.append(value)
        investment_types.append(investment_type)
        investment_contexts.append(context_clean)
    return (antara_unique_join(investment_values), antara_unique_join(investment_types), antara_unique_join(investment_contexts))

def antara_extract_capacity(text):
    text_lower = text.lower()
    capacity_pattern = '\n        \\b\n        \\d+(?:[.,]\\d+)?\n        (?:\n            \\s*-\\s*\n            \\d+(?:[.,]\\d+)?\n        )?\n        \\s*\n        (?:\n            mw|\n            megawatt|\n            megawatts|\n            gw|\n            gigawatt|\n            gigawatts|\n            mva|\n            kva\n        )\n        \\b\n    '
    matches = list(re.finditer(capacity_pattern, text_lower, flags=re.IGNORECASE | re.VERBOSE))
    capacity_values = []
    capacity_types = []
    capacity_contexts = []
    capacity_keywords = ['data center', 'pusat data', 'kapasitas data center', 'kapasitas pusat data', 'proyek data center', 'pembangunan data center', 'listrik untuk data center']
    for match in matches:
        value = match.group(0).strip()
        position = match.start()
        context = antara_get_context(text_lower, position, window=250)
        has_data_center = any((keyword in context for keyword in capacity_keywords))
        if not has_data_center:
            continue
        if any((keyword in context for keyword in ['tambahan', 'additional', 'akan dibangun', 'rencana', 'rencananya', 'pipeline', 'minat investor', 'investor berminat'])):
            capacity_type = 'Planned / Additional'
        elif any((keyword in context for keyword in ['telah beroperasi', 'sudah beroperasi', 'operasional', 'existing', 'terpasang'])):
            capacity_type = 'Existing'
        elif any((keyword in context for keyword in ['pasok listrik', 'suplai listrik', 'menyuplai listrik', 'supply listrik', 'daya listrik'])):
            capacity_type = 'Power Supply'
        else:
            capacity_type = 'Capacity'
        context_clean = re.sub('\\s+', ' ', text[max(0, position - 150):min(len(text), position + 200)]).strip()
        capacity_values.append(value)
        capacity_types.append(capacity_type)
        capacity_contexts.append(context_clean)
    return (antara_unique_join(capacity_values), antara_unique_join(capacity_types), antara_unique_join(capacity_contexts))

def antara_extract_company(text):
    text_lower = text.lower()
    company_keywords = {'PLN': ['pt pln', 'pln (persero)', 'pln'], 'Pertamina Geothermal Energy': ['pertamina geothermal energy', 'pge'], 'Danantara': ['danantara'], 'JLL': ['jll', 'jones lang lasalle'], 'Telkom': ['telkom'], 'Nvidia': ['nvidia'], 'Schneider Electric': ['schneider electric'], 'DAMAC Digital': ['damac digital'], 'Arm': ['arm ltd', 'arm']}
    companies = []
    for company, keywords in company_keywords.items():
        for keyword in keywords:
            if keyword in text_lower:
                companies.append(company)
                break
    return antara_unique_join(companies)

def antara_extract_organization(text):
    text_lower = text.lower()
    organization_keywords = {'Kementerian ESDM': ['kementerian energi dan sumber daya mineral', 'esdm'], 'Kementerian Investasi / BKPM': ['kementerian investasi', 'bkpm', 'badan koordinasi penanaman modal'], 'Kementerian Komunikasi dan Digital': ['kementerian komunikasi dan digital', 'komdigi'], 'Kementerian Koordinator Bidang Perekonomian': ['kementerian koordinator bidang perekonomian', 'menko perekonomian'], 'IDPRO': ['idpro', 'indonesia data center provider organization']}
    organizations = []
    for organization, keywords in organization_keywords.items():
        for keyword in keywords:
            if keyword in text_lower:
                organizations.append(organization)
                break
    return antara_unique_join(organizations)

def antara_extract_project_location(text):
    text_lower = text.lower()
    locations = {'Jakarta': ['jakarta'], 'Batam': ['batam', 'nongsa'], 'Karawang': ['karawang'], 'Cikarang': ['cikarang'], 'Bekasi': ['bekasi'], 'Jawa Barat': ['jawa barat', 'bandung'], 'Kepulauan Riau': ['kepulauan riau'], 'Surabaya': ['surabaya']}
    explicit_location_patterns = ['(?:data center|data centre|pusat data)\\s+(?:yang\\s+)?(?:berlokasi|berada|dibangun|akan dibangun|dikembangkan|didirikan)\\s+(?:di|pada)\\s+{location}', '(?:data center|data centre|pusat data)\\s+(?:di|pada)\\s+{location}', '(?:lokasi|site)\\s+(?:data center|data centre|pusat data)\\s+(?:berada\\s+)?(?:di|pada)?\\s*{location}', '(?:berlokasi|berada|dibangun|akan dibangun|dikembangkan|didirikan)\\s+(?:di|pada)\\s+{location}\\s+(?:dan\\s+)?(?:data center|data centre|pusat data)', '(?:membangun|mengembangkan|mendirikan)\\s+(?:data center|data centre|pusat data)\\s+(?:di|pada)\\s+{location}', '(?:proyek|pembangunan|kawasan)\\s+(?:data center|data centre|pusat data)\\s+(?:di|pada)\\s+{location}']
    site_contexts = {'Batam': ['kabil industrial estate', 'nongsa digital park', 'nongsa'], 'Karawang': ['suryacipta', 'karawang'], 'Cikarang': ['cikarang'], 'Jawa Barat': ['suryacipta', 'jawa barat'], 'Kepulauan Riau': ['kabil industrial estate', 'nongsa digital park']}
    project_locations = []
    for location, keywords in locations.items():
        found = False
        for keyword in keywords:
            escaped_location = re.escape(keyword)
            for pattern_template in explicit_location_patterns:
                pattern = pattern_template.format(location=escaped_location)
                if re.search(pattern, text_lower):
                    project_locations.append(location)
                    found = True
                    break
            if found:
                break
    for location, site_keywords in site_contexts.items():
        found = False
        for site_keyword in site_keywords:
            if site_keyword not in text_lower:
                continue
            for match in re.finditer(re.escape(site_keyword), text_lower):
                context = antara_get_context(text_lower, match.start(), window=250)
                has_data_center_context = any((keyword in context for keyword in ['data center', 'data centre', 'pusat data']))
                if has_data_center_context:
                    project_locations.append(location)
                    found = True
                    break
            if found:
                break
    return antara_unique_join(project_locations)

def antara_determine_insight_type(row):
    insight_types = []
    if row['investment_value']:
        insight_types.append('Investment')
    if row['capacity']:
        insight_types.append('Capacity')
    if row['technology']:
        insight_types.append('Technology')
    if row['company']:
        insight_types.append('Company')
    if row['project_location']:
        insight_types.append('Location')
    return antara_unique_join(insight_types)

def antara_contains_data_center(text):
    text_lower = str(text).lower()
    return any((keyword in text_lower for keyword in data_center_keywords))

def antara_calculate_relevance(row):
    title = str(row.get('title', '')).lower()
    summary = str(row.get('summary', '')).lower()
    content = str(row.get('content_clean', '')).lower()
    score = 0
    if any((keyword in title for keyword in strong_topic_keywords)):
        score += 5
    if any((keyword in summary for keyword in data_center_keywords)):
        score += 2
    content_count = sum((content.count(keyword) for keyword in data_center_keywords))
    if content_count >= 3:
        score += 3
    elif content_count >= 1:
        score += 1
    topic = str(row.get('topic', '')).lower()
    if topic in ['infrastructure', 'investment', 'energy', 'cloud', 'market', 'government & regulation']:
        score += 1
    has_context = antara_contains_data_center(title) or antara_contains_data_center(summary) or antara_contains_data_center(content)
    if not has_context:
        return ('Not Relevant', score)
    if score >= 5:
        return ('Relevant', score)
    elif score >= 2:
        return ('Review', score)
    else:
        return ('Not Relevant', score)

def antara_is_excluded_review(title):
    title_lower = str(title).lower()
    return any((keyword in title_lower for keyword in exclude_title_keywords))

def katadata_clean_text(value):
    if _is_missing(value):
        return ''
    return str(value).strip()

def katadata_find_keywords(text, keywords):
    found = []
    text_lower = text.lower()
    for keyword in keywords:
        if keyword.lower() in text_lower:
            if keyword not in found:
                found.append(keyword)
    return found

def katadata_extract_technology(text):
    technologies = []
    technology_keywords = {'AI': ['artificial intelligence', 'kecerdasan buatan', 'ai'], 'Cloud': ['cloud', 'cloud computing'], 'Data Center': ['data center', 'data centre', 'pusat data'], 'Green Data Center': ['green data center', 'energi terbarukan', 'renewable energy', 'panas bumi'], 'Fiber Optic': ['fiber optik', 'fiber']}
    text_lower = text.lower()
    for technology, keywords in technology_keywords.items():
        if any((keyword in text_lower for keyword in keywords)):
            technologies.append(technology)
    return '; '.join(technologies)

def katadata_extract_capacity(text):
    patterns = ['(?:kapasitas|capacity|berkapasitas|mencapai|sebesar|hingga|total)\\s*(?:sekitar\\s*)?(\\d+(?:[.,]\\d+)?)\\s*(MW|GW)', '(\\d+(?:[.,]\\d+)?)\\s*(MW|GW)\\s*(?:data center|pusat data)']
    capacities = []
    for pattern in patterns:
        matches = re.findall(pattern, text, flags=re.IGNORECASE)
        for number, unit in matches:
            value = f'{number} {unit}'
            if value not in capacities:
                capacities.append(value)
    return '; '.join(capacities)

def katadata_extract_investment(text):
    investment_sentences = re.split('(?<=[.!?])\\s+', text)
    patterns = ['Rp\\s?[\\d.,]+\\s?(?:triliun|miliar|juta)', 'US\\$?\\s?[\\d.,]+\\s?(?:triliun|miliar|juta|billion|million|trillion)', '\\$\\s?[\\d.,]+\\s?(?:billion|million|trillion)']
    investments = []
    investment_keywords = ['investasi', 'investasikan', 'menanamkan', 'dana', 'modal', 'proyek', 'investor', 'pendanaan']
    for sentence in investment_sentences:
        sentence_lower = sentence.lower()
        if not any((keyword in sentence_lower for keyword in investment_keywords)):
            continue
        for pattern in patterns:
            matches = re.findall(pattern, sentence, flags=re.IGNORECASE)
            for match in matches:
                match = match.strip()
                if match not in investments:
                    investments.append(match)
    return '; '.join(investments)

def katadata_extract_company(text):
    company_keywords = ['PLN', 'PLN Icon Plus', 'Telkom Indonesia', 'Telkom', 'Indosat', 'DCI Indonesia', 'NeutraDC', 'Danantara', 'Google', 'Microsoft', 'Amazon', 'AWS', 'TikTok', 'Meta', 'Alibaba', 'PGEO', 'Pertamina', 'JLL', 'DMAS']
    found = katadata_find_keywords(text, company_keywords)
    return '; '.join(found)

def katadata_extract_location(text):
    location_keywords = ['Jakarta', 'Banten', 'Tangerang', 'BSD', 'Karawang', 'Cikarang', 'Bekasi', 'Jawa Barat', 'Jawa Tengah', 'Jawa Timur', 'Batam', 'Kepulauan Riau', 'Surabaya', 'Serang']
    found = katadata_find_keywords(text, location_keywords)
    return '; '.join(found)

def katadata_determine_insight_type(investment, capacity, technology, text):
    insight = []
    text_lower = text.lower()
    if investment:
        insight.append('Investment')
    if capacity:
        insight.append('Capacity')
    if any((tech in technology for tech in ['AI', 'Cloud', 'Green Data Center', 'Fiber Optic'])):
        insight.append('Technology')
    if any((keyword in text_lower for keyword in ['proyek data center', 'pembangunan data center', 'bangun data center', 'membangun data center'])):
        insight.append('Project')
    if any((keyword in text_lower for keyword in ['pasokan listrik', 'kebutuhan listrik', 'energi terbarukan', 'panas bumi'])):
        insight.append('Energy')
    return '; '.join(dict.fromkeys(insight))

def kompas_extract_technology(text):
    technologies = []
    keyword_mapping = {'AI': ['artificial intelligence', 'kecerdasan buatan', ' AI ', 'AI,AI.'], 'Cloud': ['cloud', 'cloud computing'], 'GPU': ['GPU', 'grafis'], 'Server': ['server', 'server AI'], 'Storage': ['storage', 'penyimpanan data', 'petabyte'], 'Data Center': ['data center', 'data centre', 'pusat data']}
    text_lower = text.lower()
    for technology, keywords in keyword_mapping.items():
        for keyword in keywords:
            if keyword.lower() in text_lower:
                technologies.append(technology)
                break
    return ', '.join(dict.fromkeys(technologies))

def kompas_extract_investment(text):
    patterns = ['Rp\\s?[\\d.,]+\\s?(?:triliun|miliar|juta)', 'Rp[\\d.,]+', '\\$\\s?[\\d.,]+\\s?(?:miliar|juta|billion|million)', 'USD\\s?[\\d.,]+\\s?(?:miliar|juta|billion|million)']
    results = []
    for pattern in patterns:
        matches = re.findall(pattern, text, flags=re.IGNORECASE)
        results.extend(matches)
    return ', '.join(dict.fromkeys(results))

def kompas_extract_capacity(text):
    patterns = ['[\\d.,]+\\s?MW', '[\\d.,]+\\s?GW', '[\\d.,]+\\s?GWh', '[\\d.,]+\\s?MW\\s?data center']
    results = []
    for pattern in patterns:
        matches = re.findall(pattern, text, flags=re.IGNORECASE)
        results.extend(matches)
    return ', '.join(dict.fromkeys(results))

def kompas_extract_company(text):
    companies = ['Telkom', 'TelkomGroup', 'Google', 'Microsoft', 'Amazon', 'AWS', 'Nvidia', 'Intel', 'AMD', 'Meta', 'OpenAI', 'Cisco', 'Huawei', 'PLN', 'TrendAI', 'Digital Edge', 'TikTok', 'SpaceX', 'Alibaba', 'SoftBank']
    found = []
    text_lower = text.lower()
    for company in companies:
        if company.lower() in text_lower:
            found.append(company)
    return ', '.join(dict.fromkeys(found))

def kompas_extract_organization(text):
    organizations = ['Pemerintah', 'Kementerian', 'PLN', 'SKK Migas', 'BP Batam', 'Komdigi', 'Deloitte', 'Forbes']
    found = []
    text_lower = text.lower()
    for organization in organizations:
        if organization.lower() in text_lower:
            found.append(organization)
    return ', '.join(dict.fromkeys(found))

def kompas_extract_location(text):
    locations = ['Jakarta', 'Batam', 'Bekasi', 'Cikarang', 'Jatiluhur', 'Surabaya', 'Papua', 'Jayapura', 'Jawa Barat', 'Jawa Tengah', 'Jawa Timur', 'Indonesia', 'Finlandia', 'Bahrain', 'Malaysia', 'Singapura', 'India', 'Dubai', 'Kenya']
    found = []
    text_lower = text.lower()
    for location in locations:
        if location.lower() in text_lower:
            found.append(location)
    return ', '.join(dict.fromkeys(found))

def kompas_determine_investment_type(row):
    text = row['analysis_text']
    if row['investment_value']:
        if any((word in text.lower() for word in ['investasi', 'investor', 'pendanaan', 'modal'])):
            return 'Investment'
        elif any((word in text.lower() for word in ['akuisisi', 'beli', 'membeli'])):
            return 'Acquisition'
    return ''

def kompas_determine_capacity_type(text):
    text_lower = text.lower()
    if 'mw' in text_lower or 'gw' in text_lower:
        return 'Power Capacity'
    elif 'gwh' in text_lower:
        return 'Energy Consumption'
    elif 'petabyte' in text_lower:
        return 'Storage Capacity'
    return ''

def kompas_determine_topic(row):
    text = row['analysis_text'].lower()
    if row['investment_type'] == 'Investment' or row['investment_value'] or 'investasi' in text or ('investor' in text) or ('pendanaan' in text) or ('modal' in text) or ('akuisisi' in text):
        return 'Investment'
    if 'energi' in text or 'listrik' in text or 'power' in text or ('air' in text) or ('kwh' in text) or ('gwh' in text):
        return 'Energy'
    if row['technology']:
        return 'Technology'
    if 'pemerintah' in text or 'kementerian' in text or 'regulasi' in text or ('aturan' in text) or ('izin' in text) or ('amdal' in text):
        return 'Government & Regulation'
    if row['capacity'] or row['capacity_type'] or 'data center' in text or ('data centre' in text) or ('pusat data' in text) or ('server' in text) or ('gedung' in text) or ('fasilitas' in text):
        return 'Infrastructure'
    return ''

def subtopic_clean_text(value):
    if _is_missing(value):
        return ''
    return re.sub('\\s+', ' ', str(value)).strip().lower()

def subtopic_contains_keyword(text, keywords):
    return any((keyword in text for keyword in keywords))

def subtopic_determine_subtopic(row):
    title = subtopic_clean_text(row.get('title', ''))
    summary = subtopic_clean_text(row.get('summary', ''))
    content = subtopic_clean_text(row.get('content_clean', ''))
    if not content:
        content = subtopic_clean_text(row.get('content', ''))
    primary_text = f'{title} {summary}'
    full_text = f'{primary_text} {content}'
    if subtopic_contains_keyword(primary_text, ['transfer teknologi', 'alih teknologi', 'peningkatan kompetensi sdm', 'kemampuan nasional', 'tenaga kerja lokal']):
        return 'Transfer Teknologi'
    if subtopic_contains_keyword(primary_text, ['konektivitas digital', 'konektivitas jaringan', 'jaringan telekomunikasi', 'konektivitas internet']):
        return 'Konektivitas Digital'
    if subtopic_contains_keyword(primary_text, ['liquid cooling', 'pendingin cair', 'direct to chip', 'teknologi pendinginan', 'sistem pendingin']):
        return 'Teknologi Pendinginan'
    if subtopic_contains_keyword(primary_text, ['kebutuhan listrik', 'pasokan listrik', 'pasok listrik', 'suplai listrik', 'daya listrik', 'panas bumi', 'geothermal', 'energi terbarukan', 'green data center', 'krisis listrik', 'boros listrik', 'pasokan energi', 'kebutuhan energi', 'megawatt', 'gigawatt', 'mva', 'listrik baseload']):
        return 'Kebutuhan Energi'
    if subtopic_contains_keyword(primary_text, ['infrastruktur ai', 'ai data center', 'data center ai', 'ai factory', 'gpu', 'komputasi ai', 'chip ai', 'chip semikonduktor', 'infrastruktur kecerdasan buatan', 'pusat data ai']):
        return 'Infrastruktur AI'
    if subtopic_contains_keyword(primary_text, ['data center', 'pusat data']):
        if subtopic_contains_keyword(full_text, ['ai factory', 'infrastruktur ai', 'gpu untuk ai', 'komputasi ai', 'infrastruktur kecerdasan buatan']):
            return 'Infrastruktur AI'
    if subtopic_contains_keyword(primary_text, ['cloud computing', 'layanan cloud', 'cloud service', 'komputasi awan', 'cloud provider', 'penyedia cloud']):
        return 'Cloud Computing'
    if subtopic_contains_keyword(primary_text, ['perizinan', 'izin pembangunan', 'izin proyek', 'regulasi', 'kebijakan pemerintah', 'aturan pemerintah', 'moratorium', 'rekomendasi kebijakan', 'amdal', 'persetujuan lingkungan']):
        return 'Regulasi dan Perizinan'
    if subtopic_contains_keyword(primary_text, ['investasi', 'investor', 'pendanaan', 'funding', 'danantara', 'peluang investasi', 'minat investor', 'suntikan dana', 'modal proyek', 'pembelian saham', 'foreign direct investment', 'penanaman modal']):
        return 'Investasi dan Pendanaan'
    if subtopic_contains_keyword(full_text, ['data center', 'pusat data']):
        return 'Infrastruktur Data Center'
    return 'Lainnya'


# Exclusion keywords from extract_business_insight.py (original Antara pipeline).
exclude_title_keywords = ["jampidsus mundur", "dampak fta"]