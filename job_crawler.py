#!/usr/bin/env python3
"""
Autonomous Israeli Tech Job Crawler (v4.0 - Hybrid ATS API + Playwright + Strict YOE Guard).

Key Upgrades:
1. Hybrid Scraping Engine:
   - Direct ATS JSON APIs (Greenhouse, Lever, Ashby) for 100% structured data, location, and full descriptions.
   - Fast parallel `requests` for standard HTML career pages (extracting card titles even behind "Read More" links).
   - Optional Playwright Headless Chromium fallback for JS-rendered SPAs (Wix, Workday, React sites) when `requests` fails.
2. Strict Anti-Guessing & Minimum-YOE Guard:
   - NEVER sends empty/missing job descriptions to AI (minimum 150 chars required, zero blind title guessing).
   - Deterministic `has_excessive_min_yoe()` filter: keeps ranges like "1-3 years" or "2-3 years" (min <= max_yoe),
     while strictly rejecting postings whose minimum required experience is >= max_yoe + 1 (e.g. "3+ years", "3-5 years", "at least 3 years").
3. High-Precision Small-Batch AI Verification:
   - Evaluates batches of 4 jobs at a time with full clean text (up to 6,000 chars) so requirements are never lost in the middle.
4. Config-Driven (`config.json`) & Referral-Aware:
   - Reads `min_yoe`, `max_yoe`, `location`, `target_roles`, `excluded_roles`, `include_student_and_graduate`.
"""

import os
import sys
import re
import json
import time
import hashlib
import threading
from datetime import datetime
from urllib.parse import urljoin, urlparse, parse_qs
from concurrent.futures import ThreadPoolExecutor, as_completed

from dotenv import load_dotenv
load_dotenv()

import requests
from bs4 import BeautifulSoup
import openpyxl

try:
    from playwright.sync_api import sync_playwright
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False

# --- Paths & Configuration ---
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

if os.path.exists(os.path.join(BASE_DIR, "master_companies_with_referrals.json")):
    MASTER_FILE = os.path.join(BASE_DIR, "master_companies_with_referrals.json")
elif os.path.exists(os.path.join(BASE_DIR, "master_companies.json")):
    MASTER_FILE = os.path.join(BASE_DIR, "master_companies.json")
else:
    MASTER_FILE = os.path.join(BASE_DIR, "companies_registry_public.json")

CONFIG_FILE = os.path.join(BASE_DIR, "config.json")
SEEN_JOBS_FILE = os.path.join(BASE_DIR, "seen_jobs.json")
REJECTED_JOBS_FILE = os.path.join(BASE_DIR, "rejected_jobs.json")
REJECTED_TTL_DAYS = 30
CHECKPOINT_FILE = os.path.join(BASE_DIR, "progress_checkpoint.json")
OUTPUT_EXCEL = os.path.join(BASE_DIR, f"new_jobs_{datetime.now().strftime('%Y%m%d')}.xlsx")

MODEL_NAME = os.getenv("GEMINI_MODEL", "gemini-flash-lite-latest").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip().strip('"').strip("'")

DEFAULT_CONFIG = {
    "min_yoe": 0,
    "max_yoe": 2,
    "location": "Israel",
    "include_student_and_graduate": True,
    "target_roles": [
        "Software Development",
        "Backend",
        "Frontend",
        "Fullstack",
        "Mobile",
        "AI/ML",
        "Data Science",
        "Algorithms",
        "MLOps",
        "Software Automation"
    ],
    "excluded_roles": [
        "Manual QA",
        "DevOps",
        "Customer Success",
        "Operations",
        "Technical Support",
        "Sales",
        "Marketing",
        "HR",
        "Finance"
    ]
}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,he;q=0.8",
}


def load_json(filepath, default_val):
    if os.path.exists(filepath):
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            print(f"[!] Error loading {filepath}: {e}")
    return default_val


def save_json(filepath, data):
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)


def load_user_config():
    raw = load_json(CONFIG_FILE, {})
    cfg = DEFAULT_CONFIG.copy()
    if isinstance(raw, dict):
        for k in DEFAULT_CONFIG:
            if k in raw and raw[k] is not None:
                cfg[k] = raw[k]
    return cfg


USER_CONFIG = load_user_config()


def compute_config_hash(cfg):
    normalized = json.dumps(cfg, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:16]


def load_rejected_jobs(cfg, today=None):
    """
    Returns {job_hash: "YYYY-MM-DD"} of jobs already rejected under the CURRENT config.
    Starts empty if config.json changed since the file was written; drops entries older than REJECTED_TTL_DAYS.
    """
    today = today or datetime.now().date()
    data = load_json(REJECTED_JOBS_FILE, {})
    if not isinstance(data, dict) or data.get("config_hash") != compute_config_hash(cfg):
        if data:
            print("[*] config.json changed (or rejected list unreadable) -> re-checking previously rejected jobs.")
        return {}

    kept = {}
    for h, day in (data.get("jobs") or {}).items():
        try:
            if (today - datetime.strptime(day, "%Y-%m-%d").date()).days < REJECTED_TTL_DAYS:
                kept[h] = day
        except (TypeError, ValueError):
            continue
    return kept


def save_rejected_jobs(cfg, rejected):
    save_json(REJECTED_JOBS_FILE, {"config_hash": compute_config_hash(cfg), "jobs": rejected})
TARGET_LOCATION = str(USER_CONFIG.get("location", "Israel")).strip() or "Israel"
IS_ISRAEL_TARGET = TARGET_LOCATION.lower() in ("israel", "ישראל")

# --- Strict Deterministic Regex Rules (Config-Aware) ---

EUROPE_GENDER_REGEX = re.compile(
    r"\b(m/f/d|m/w/d|d/m/w|m/f/x|w/m/d)\b",
    re.IGNORECASE
)

FOREIGN_LOCATION_REGEX = re.compile(
    r"\b(bangkok|thailand|singapore|australia|sydney|melbourne|london|uk\b|united kingdom|"
    r"germany|deutschland|berlin|munich|walldorf|potsdam|frankfurt|dresden|hamburg|"
    r"poland|warsaw|krakow|india|bangalore|bengaluru|hyderabad|pune|gurgaon|"
    r"canada|toronto|vancouver|new[\s\-_]+york|nyc\b|san[\s\-_]+francisco|california|seattle|"
    r"chicago|austin|texas|boston|paris|france|amsterdam|netherlands|dublin|ireland|"
    r"tokyo|japan|spain|madrid|barcelona|brazil|mexico|colombia|philippines|vietnam)\b",
    re.IGNORECASE
)

ISRAEL_LOCATION_REGEX = re.compile(
    r"\b(israel|ישראל|tel[\s\-_]+aviv|תל[\s\-_]+אביב|haifa|חיפה|herzliya|הרצליה|jerusalem|ירושלים|"
    r"beer[\s\-_]+sheva|באר[\s\-_]+שבע|petah[\s\-_]+tikva|פתח[\s\-_]+תקווה|raanana|רעננה|rehovot|רחובות|"
    r"ramat[\s\-_]+gan|רמת[\s\-_]+גן|yokneam|יוקנעם|glil[\s\-_]+yam|גליל[\s\-_]+ים|netanya|נתניה|"
    r"kfar[\s\-_]+saba|כפר[\s\-_]+סבא|holon|חולון|remote\s*\(?israel\)?)\b",
    re.IGNORECASE
)

NON_JOB_URL_PATTERNS = re.compile(
    r"("
    r"[?&]search="
    r"|/search\?"
    r"|searchresults"
    r"|/jobslobby/"
    r"|/categories/"
    r"|/all-jobs/"
    r"|/all_jobs/"
    r"|/alljobs"
    r"|/career-opportunities/students-internship"
    r"|developer-zone|developer_zone|developers|documentation|/docs/|/blog/|/resources/|/community/|/about/|/contact/|/news/"
    r")",
    re.IGNORECASE
)

AGENCY_CATEGORY_REGEX = re.compile(
    r"(gotfriends\.co\.il/jobslobby/|"
    r"nisha\.co\.il/positions/[a-z\-]+/?$|"
    r"alljobs\.co\.il/search|"
    r"experis\.co\.il/search)",
    re.IGNORECASE
)

NAV_EXCLUDE_REGEX = re.compile(
    r"^(developer zone|developer portal|developer community|developer guide|developer hub|"
    r"developers|for developers|developer docs|documentation|api documentation|resources|"
    r"community|blog|news|about us|contact us|sign in|log in|sign up|products|solutions|privacy policy|terms|view all jobs|search jobs)$",
    re.IGNORECASE
)

GENERIC_CTA_REGEX = re.compile(
    r"^(read more|learn more|apply now|apply|view job|see details|more details|details|לפרטים|הגש מועמדות|למשרה|קרא עוד)$",
    re.IGNORECASE
)


def build_reject_title_regex(cfg):
    excluded_lower = " ".join(str(x).lower() for x in cfg.get("excluded_roles", []))
    max_yoe = int(cfg.get("max_yoe", 2))

    patterns = [
        r"legal", r"counsel", r"office manager", r"administrative",
        r"receptionist", r"executive assistant", r"payroll", r"accounting",
        r"מדריך", r"קורס", r"הכשרה", r"הכשרות", r"סדנה", r"טיפים", r"איך להצליח"
    ]

    if "customer success" in excluded_lower or "csm" in excluded_lower:
        patterns.extend([r"customer success", r"csm\b"])
    if "support" in excluded_lower:
        patterns.extend([r"support engineer", r"support specialist", r"it support", r"helpdesk", r"technical support"])
    if "operations" in excluded_lower:
        patterns.extend([r"operations", r"supply chain", r"logistics", r"procurement", r"supply operation"])
    if "sales" in excluded_lower:
        patterns.extend([r"sales", r"account executive", r"bdr\b", r"sdr\b", r"business development"])
    if "marketing" in excluded_lower:
        patterns.extend([r"marketing", r"content writer", r"growth", r"copywriter", r"seo\b"])
    if "hr" in excluded_lower or "recruiter" in excluded_lower:
        patterns.extend([r"recruiter", r"talent acquisition", r"hr\b", r"human resources"])
    if "finance" in excluded_lower:
        patterns.append(r"finance")
    if "qa" in excluded_lower:
        patterns.extend([r"qa\b", r"manual tester", r"qc\b", r"quality assurance"])
    if "devops" in excluded_lower:
        patterns.extend([r"devops", r"sre\b", r"infrastructure engineer", r"sysadmin", r"system administrator"])
    if not cfg.get("include_student_and_graduate", True):
        # Student / intern / academic-degree positions. New-grad roles are still kept.
        patterns.extend([
            r"students?", r"interns?", r"internships?", r"working student", r"co-?op",
            r"ph\.?\s?d\.?", r"m\.?\s?sc\.?", r"master'?s", r"post-?doc\w*", r"thesis",
            r"סטודנט\w*", r"מתמח\w*", r"תואר שני", r"דוקטורט"
        ])

    # Leadership / very-senior titles are always rejected, regardless of max_yoe.
    # "Senior" / "Sr" are intentionally NOT filtered here (left to the YOE guard + AI check).
    patterns.extend([
        r"vp\b", r"director", r"chief", r"head of", r"lead\b", r"leader\b",
        r"principal", r"staff\b", r"architect", r"manager\b", r"expert"
    ])

    return re.compile(r"\b(" + "|".join(patterns) + r")\b", re.IGNORECASE)


def build_candidate_title_regex(cfg):
    base_keywords = [
        r"software", r"developer", r"engineer", r"fullstack", r"full-stack",
        r"backend", r"back-end", r"frontend", r"front-end",
        r"ai\b", r"ml\b", r"machine learning", r"deep learning",
        r"data scientist", r"data science", r"data analyst", r"algorithms?",
        r"computer vision", r"nlp\b", r"mlops", r"embedded", r"firmware",
        r"python", r"java\b", r"c\+\+", r"golang", r"react", r"node",
        r"automation", r"tools developer", r"product engineer",
        r"forward[\s\-]*deployed", r"fde"
    ]

    base_keywords.extend([r"graduate", r"grad\b"])
    if cfg.get("include_student_and_graduate", True):
        base_keywords.extend([r"intern\b", r"internship", r"student"])

    if int(cfg.get("max_yoe", 2)) <= 2:
        base_keywords.extend([r"junior", r"entry[\s\-_]*level"])

    for role in cfg.get("target_roles", []):
        tokens = re.findall(r"[a-zA-Z0-9\+\-#]+", str(role).lower())
        for tok in tokens:
            if len(tok) >= 2:
                base_keywords.append(re.escape(tok))

    unique_keywords = list(dict.fromkeys(base_keywords))
    return re.compile(r"\b(" + "|".join(unique_keywords) + r")\b", re.IGNORECASE)


REJECT_TITLE_REGEX = build_reject_title_regex(USER_CONFIG)
CANDIDATE_TITLE_REGEX = build_candidate_title_regex(USER_CONFIG)


def has_excessive_min_yoe(text, max_allowed_yoe):
    """
    Checks if the job text explicitly requires a minimum number of years > max_allowed_yoe.
    - Allows ranges like '1-3 years' or '2-4 years' (because minimum is <= 2).
    - Rejects '3+ years', '3-5 years', 'at least 3 years', 'minimum 3 years', '4+ years of experience', etc.
    """
    if not text:
        return False

    # Match English and Hebrew minimum-experience patterns:
    # e.g., "3+ years", "3-5 years", "at least 3 years", "minimum of 4 years", "לפחות 3 שנות ניסיון", "3+ שנים"
    pattern = re.compile(
        r"(?:at\s+least|minimum(?:\s+of)?|min\.?|לפחות)?\s*"
        r"(\d{1,2})\s*(?:\+|(?:\s*[-–—to]+\s*\d{1,2}))?\s*"
        r"(?:years?|yrs?|שנים|שנות)\s*(?:of)?\s*(?:experience|industry|hands-on|ניסיון)?",
        re.IGNORECASE
    )

    for match in pattern.finditer(text):
        full_phrase = match.group(0).lower()
        min_years = int(match.group(1))
        # Ignore company age / founding references like "25 years of experience in insurance"
        if "company" in full_phrase or "founded" in full_phrase or "industry leader" in full_phrase:
            continue
        # Only trigger if it clearly refers to experience or has a '+' / range / 'at least' / 'minimum'
        has_qualifier = any(q in full_phrase for q in ["+", "-", "–", "—", "to", "at least", "minimum", "min", "לפחות", "experience", "ניסיון"])
        if has_qualifier and min_years > max_allowed_yoe and min_years <= 15:
            return True, match.group(0).strip()

    return False


# --- Helper Functions ---

def compute_job_hash(company, title, url):
    normalized = f"{company.strip().lower()}::{title.strip().lower()}::{url.strip().lower()}"
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:16]


def call_gemini_with_retries(payload, timeout=45):
    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY is missing from environment or .env file!")

    url = (
        "https://generativelanguage.googleapis.com/v1beta/"
        f"models/{MODEL_NAME}:generateContent?key={GEMINI_API_KEY}"
    )
    max_attempts = 5

    for attempt in range(1, max_attempts + 1):
        try:
            res = requests.post(url, json=payload, timeout=timeout)
            if res.status_code == 200:
                return res.json()

            print(f"    [!] Gemini HTTP {res.status_code} ({attempt}/{max_attempts})")
            if res.status_code not in (408, 429, 500, 502, 503, 504):
                print(f"        Details: {res.text[:200]}")
                raise RuntimeError(f"Non-retryable HTTP {res.status_code}")

            if attempt == max_attempts:
                break

            wait_time = min(4 * (2 ** (attempt - 1)), 45)
            print(f"        Retrying in {wait_time}s...")
            time.sleep(wait_time)

        except requests.exceptions.RequestException as exc:
            print(f"    [!] Gemini network error ({attempt}/{max_attempts}): {exc}")
            if attempt == max_attempts:
                raise RuntimeError("Gemini API unreachable after retries") from exc
            wait_time = min(4 * (2 ** (attempt - 1)), 45)
            print(f"        Retrying in {wait_time}s...")
            time.sleep(wait_time)

    raise RuntimeError("Gemini API unavailable after maximum retries.")


def test_gemini_preflight():
    print("=" * 60)
    print(f" [*] PRE-FLIGHT CHECK: Testing Gemini AI ({MODEL_NAME})...")
    print(f" [*] Active Config: YOE {USER_CONFIG['min_yoe']}-{USER_CONFIG['max_yoe']} | Location: {TARGET_LOCATION}")
    print(f" [*] Playwright Headless Fallback: {'ENABLED' if PLAYWRIGHT_AVAILABLE else 'DISABLED'}")
    print("=" * 60)

    if not GEMINI_API_KEY:
        print("[!] ERROR: GEMINI_API_KEY is not defined in your environment or GitHub Secrets!")
        sys.exit(1)

    payload = {
        "contents": [{"parts": [{"text": "Reply with strictly the word: OK"}]}],
        "generationConfig": {"temperature": 0.0}
    }

    call_gemini_with_retries(payload, timeout=20)
    print(f"[✓] AI Pre-flight Check SUCCESSFUL! Model {MODEL_NAME} is active.\n")
    return True


# --- ATS API Direct Scrapers ---

def is_ats_location_in_target(loc):
    """
    ATS boards give a structured location field, so for an Israel target we whitelist:
    keep Israeli locations and empty / generic values ("Remote", "Unspecified"); drop any other named place.
    """
    if not IS_ISRAEL_TARGET:
        return True
    loc = str(loc or "").strip()
    if not loc or ISRAEL_LOCATION_REGEX.search(loc):
        return True
    return re.fullmatch(r"(remote|unspecified|hybrid|anywhere|global)", loc, re.IGNORECASE) is not None


def try_ats_api_scrape(company_info, url):
    """
    Detects Greenhouse, Lever, or Ashby URLs and queries their official public JSON APIs directly.
    Returns (handled: bool, candidates: list)
    """
    name = company_info["name"]
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    path_parts = [p for p in parsed.path.split("/") if p]

    # 1. Greenhouse API
    if "greenhouse.io" in host and path_parts:
        board = path_parts[0]
        api_url = f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs?content=true"
        try:
            r = requests.get(api_url, timeout=10)
            if r.status_code == 200:
                jobs_data = r.json().get("jobs", [])
                candidates = []
                for j in jobs_data:
                    title = j.get("title", "")
                    loc = (j.get("location") or {}).get("name", "Unspecified")
                    job_url = j.get("absolute_url", "")
                    if not is_title_candidate(title, job_url):
                        continue
                    if not is_ats_location_in_target(loc):
                        continue
                    raw_html = j.get("content", "")
                    clean_text = BeautifulSoup(raw_html, "html.parser").get_text(separator="\n", strip=True)
                    candidates.append({
                        "company": name,
                        "title": title,
                        "url": job_url,
                        "context_snippet": f"{title} - {loc}",
                        "requirements_text": clean_text[:6000],
                        "page_location": loc,
                        "referral_contact": company_info.get("referral_contact", "הגשה ישירה באתר (ללא רפרל)"),
                        "referral_type": company_info.get("referral_type", "הגשה ישירה")
                    })
                return True, candidates
        except Exception:
            pass

    # 2. Lever API
    if host in ("jobs.lever.co", "jobs.eu.lever.co") and path_parts:
        slug = path_parts[0]
        api_host = "api.eu.lever.co" if host == "jobs.eu.lever.co" else "api.lever.co"
        api_url = f"https://{api_host}/v0/postings/{slug}?mode=json"
        try:
            r = requests.get(api_url, timeout=10)
            if r.status_code == 200:
                jobs_data = r.json()
                candidates = []
                for j in jobs_data:
                    title = j.get("text", "")
                    loc = (j.get("categories") or {}).get("location", "Unspecified")
                    job_url = j.get("hostedUrl", "")
                    if not is_title_candidate(title, job_url):
                        continue
                    if not is_ats_location_in_target(loc):
                        continue
                    desc = j.get("descriptionPlain", "") + "\n" + "\n".join(
                        lst.get("text", "") + "\n" + BeautifulSoup(lst.get("content", ""), "html.parser").get_text("\n", strip=True)
                        for lst in j.get("lists", [])
                    )
                    candidates.append({
                        "company": name,
                        "title": title,
                        "url": job_url,
                        "context_snippet": f"{title} - {loc}",
                        "requirements_text": desc.strip()[:6000],
                        "page_location": loc,
                        "referral_contact": company_info.get("referral_contact", "הגשה ישירה באתר (ללא רפרל)"),
                        "referral_type": company_info.get("referral_type", "הגשה ישירה")
                    })
                return True, candidates
        except Exception:
            pass

    # 3. Ashby API
    if "jobs.ashbyhq.com" in host and path_parts:
        slug = path_parts[0]
        api_url = f"https://api.ashbyhq.com/posting-api/job-board/{slug}"
        try:
            r = requests.get(api_url, timeout=10)
            if r.status_code == 200:
                jobs_data = r.json().get("jobs", [])
                candidates = []
                for j in jobs_data:
                    title = j.get("title", "")
                    loc = j.get("location", "Unspecified")
                    job_url = j.get("jobUrl", "")
                    if not is_title_candidate(title, job_url):
                        continue
                    if not is_ats_location_in_target(loc):
                        continue
                    desc = j.get("descriptionPlain", "") or BeautifulSoup(j.get("descriptionHtml", ""), "html.parser").get_text("\n", strip=True)
                    candidates.append({
                        "company": name,
                        "title": title,
                        "url": job_url,
                        "context_snippet": f"{title} - {loc}",
                        "requirements_text": desc.strip()[:6000],
                        "page_location": loc,
                        "referral_contact": company_info.get("referral_contact", "הגשה ישירה באתר (ללא רפרל)"),
                        "referral_type": company_info.get("referral_type", "הגשה ישירה")
                    })
                return True, candidates
        except Exception:
            pass

    # 4. Comeet hosted careers page (comeet.com/jobs/<slug>/<company-uid>) - very common in Israel
    if "comeet.com" in host and len(path_parts) >= 3 and path_parts[0] == "jobs":
        handled, candidates = scrape_comeet_board(company_info, path_parts[1], path_parts[2])
        if handled:
            return True, candidates

    # 5. Workday (<tenant>.wdN.myworkdayjobs.com/<site>) - filtered to the target country server-side
    if "myworkdayjobs.com" in host and path_parts:
        handled, candidates = scrape_workday_board(company_info, parsed.scheme, host, path_parts)
        if handled:
            return True, candidates

    # 6. SmartRecruiters (jobs.smartrecruiters.com/<company-id>) - official public Posting API
    if "smartrecruiters.com" in host and path_parts:
        handled, candidates = scrape_smartrecruiters_board(company_info, path_parts[0])
        if handled:
            return True, candidates

    query = parse_qs(parsed.query)

    # 6b. TalentBrew (Radancy) career sites: <host>/search-jobs/<location>/... already filtered by location
    if path_parts[:1] == ["search-jobs"]:
        handled, candidates = scrape_talentbrew_search(company_info, url)
        if handled:
            return True, candidates

    # 7. Oracle Recruiting Cloud (<pod>.oraclecloud.com/hcmUI/CandidateExperience/en/sites/<site>[?publicHost=..&locationId=..])
    if "oraclecloud.com" in host and "sites" in path_parts:
        site = path_parts[path_parts.index("sites") + 1] if len(path_parts) > path_parts.index("sites") + 1 else ""
        if site:
            handled, candidates = scrape_oracle_hcm_board(company_info, host, site,
                                                          (query.get("publicHost") or [host])[0],
                                                          (query.get("locationId") or [""])[0])
            if handled:
                return True, candidates

    # 8. Eightfold career sites (<host>/careers?domain=<company domain>) - public PCSX search API
    if path_parts[:1] == ["careers"] and query.get("domain"):
        handled, candidates = scrape_eightfold_board(company_info, f"{parsed.scheme or 'https'}://{host}", query["domain"][0])
        if handled:
            return True, candidates

    # 9. HiBob hosted career sites (<company-id>.careers.hibob.com)
    if host.endswith(".careers.hibob.com"):
        handled, candidates = scrape_hibob_careers(company_info, host)
        if handled:
            return True, candidates

    return False, []


def scrape_hibob_careers(company_info, host):
    """HiBob career sites are an Angular app; its job-ad API returns every ad with full text as long
    as the request carries the company subdomain in a `companyIdentifier` header."""
    try:
        r = requests.get(f"https://{host}/api/job-ad",
                         headers={**HEADERS, "Accept": "application/json",
                                  "companyIdentifier": host.split(".")[0]}, timeout=20)
        r.raise_for_status()
        ads = r.json().get("jobAdDetails") or []
    except Exception:
        return False, []
    candidates = []
    for ad in ads:
        title = (ad.get("title") or "").strip()
        job_url = f"https://{host}/jobs/{ad.get('id')}"
        locs = [ad.get("country") or "", ad.get("site") or ""] + [
            str(p.get("name") or p.get("country") or p) if isinstance(p, dict) else str(p)
            for p in (ad.get("postingLocations") or [])]
        if not ad.get("id") or not is_title_candidate(title, job_url):
            continue
        if not any(l and is_ats_location_in_target(l) for l in locs):
            continue
        loc = ", ".join(x for x in (ad.get("country"), ad.get("workspaceType")) if x) or "Unspecified"
        html = "\n".join(ad.get(k) or "" for k in ("description", "responsibilities", "requirements"))
        text = BeautifulSoup(html, "html.parser").get_text("\n", strip=True)
        candidates.append(_ats_candidate(company_info, title, job_url, loc, text))
    return True, candidates


def scrape_talentbrew_search(company_info, url):
    """TalentBrew search pages are server-rendered: each result is <a href="/job/..."><h2>title</h2>
    <span class="job-location">. The job page itself is static HTML, so Stage 2 reads the description."""
    try:
        r = requests.get(url, headers=HEADERS, timeout=20)
        r.raise_for_status()
    except Exception:
        return False, []
    soup = BeautifulSoup(r.text, "html.parser")
    candidates, seen = [], set()
    for a in soup.select('a[href^="/job/"]'):
        h2 = a.find("h2")
        title = (h2.get_text(" ", strip=True) if h2 else "").strip()
        job_url = urljoin(url, a["href"])
        if not title or job_url in seen:
            continue
        seen.add(job_url)
        loc_el = a.select_one(".job-location")
        loc = loc_el.get_text(" ", strip=True) if loc_el else "Unspecified"
        if not is_title_candidate(title, job_url) or not is_ats_location_in_target(loc):
            continue
        candidates.append(_ats_candidate(company_info, title, job_url, loc, ""))
    return True, candidates


def scrape_oracle_hcm_board(company_info, host, site, public_host, location_id=""):
    """Oracle Recruiting Cloud: the candidate-experience REST API is public (no auth), even when the
    company's own careers domain is behind a bot wall."""
    api = f"https://{host}/hcmRestApi/resources/latest"
    reqs, offset = [], 0
    try:
        while True:
            finder = f"findReqs;siteNumber={site},limit=100,offset={offset},sortBy=POSTING_DATES_DESC"
            if location_id:
                finder += f",locationId={location_id}"
            r = requests.get(f"{api}/recruitingCEJobRequisitions",
                             params={"onlyData": "true", "expand": "requisitionList.secondaryLocations", "finder": finder},
                             headers=HEADERS, timeout=20)
            r.raise_for_status()
            item = (r.json().get("items") or [{}])[0]
            batch = item.get("requisitionList") or []
            reqs.extend(batch)
            offset += len(batch)
            if not batch or offset >= min(item.get("TotalJobsCount") or 0, 1000):
                break
    except Exception:
        return False, []

    candidates = []
    for q in reqs:
        title = (q.get("Title") or "").strip()
        locs = [q.get("PrimaryLocation") or ""] + [x.get("Name", "") for x in (q.get("secondaryLocations") or [])]
        loc = q.get("PrimaryLocation") or "Unspecified"
        job_url = f"https://{public_host}/en/sites/{site}/job/{q.get('Id')}"
        if not q.get("Id") or not is_title_candidate(title, job_url):
            continue
        if not any(is_ats_location_in_target(l) for l in locs):
            continue
        text = ""
        try:
            d = requests.get(f"{api}/recruitingCEJobRequisitionDetails",
                             params={"expand": "all", "onlyData": "true",
                                     "finder": f'ById;Id="{q["Id"]}",siteNumber={site}'},
                             headers=HEADERS, timeout=20).json()["items"][0]
            html = "\n".join(d.get(k) or "" for k in ("ExternalDescriptionStr", "ExternalResponsibilitiesStr",
                                                         "ExternalQualificationsStr"))
            text = BeautifulSoup(html, "html.parser").get_text("\n", strip=True)
        except Exception:
            pass
        candidates.append(_ats_candidate(company_info, title, job_url, loc, text))
    return True, candidates


def _eightfold_get(url, params):
    """Eightfold rate-limits quickly (HTTP 429), so pace requests and back off."""
    for attempt in range(5):
        r = requests.get(url, params=params, headers=HEADERS, timeout=20)
        if r.status_code != 429:
            r.raise_for_status()
            time.sleep(1)
            return r.json().get("data") or {}
        time.sleep(5 * (attempt + 1))
    raise RuntimeError("Eightfold rate limit")


def scrape_eightfold_board(company_info, base, domain):
    country = "Israel" if IS_ISRAEL_TARGET else TARGET_LOCATION
    positions, start = [], 0
    try:
        while True:
            data = _eightfold_get(f"{base}/api/pcsx/search",
                                  {"domain": domain, "location": country, "start": start, "num": 10})
            batch = data.get("positions") or []
            positions.extend(batch)
            start += len(batch)
            if not batch or start >= min(data.get("count") or 0, 300):
                break
    except Exception:
        if not positions:
            return False, []

    candidates = []
    for p in positions:
        title = (p.get("name") or "").strip()
        job_url = f"{base}/careers/job/{p.get('id')}"
        locs = p.get("locations") or []
        if not p.get("id") or not is_title_candidate(title, job_url):
            continue
        if locs and not any(is_ats_location_in_target(l) for l in locs):
            continue
        text = ""
        try:
            d = _eightfold_get(f"{base}/api/pcsx/position_details", {"position_id": p["id"], "domain": domain})
            text = BeautifulSoup(d.get("jobDescription") or "", "html.parser").get_text("\n", strip=True)
        except Exception:
            pass
        candidates.append(_ats_candidate(company_info, title, job_url, ", ".join(locs) or "Unspecified", text))
    return True, candidates


def scrape_smartrecruiters_board(company_info, company_id):
    api = f"https://api.smartrecruiters.com/v1/companies/{company_id}/postings"
    params = {"limit": 100, "offset": 0}
    if IS_ISRAEL_TARGET:
        params["country"] = "il"
    postings = []
    try:
        while True:
            r = requests.get(api, params=params, headers=HEADERS, timeout=15)
            r.raise_for_status()
            data = r.json()
            batch = data.get("content", [])
            postings.extend(batch)
            params["offset"] += len(batch)
            if not batch or params["offset"] >= min(data.get("totalFound", 0), 1000):
                break
    except Exception:
        return False, []

    candidates = []
    for p in postings:
        title = (p.get("name") or "").strip()
        job_url = f"https://jobs.smartrecruiters.com/{company_id}/{p.get('id')}"
        if not p.get("id") or not is_title_candidate(title, job_url):
            continue
        loc_info = p.get("location") or {}
        loc = ", ".join(x for x in (loc_info.get("city"), loc_info.get("country", "").upper()) if x) or "Unspecified"
        text = ""
        try:
            d = requests.get(f"{api}/{p['id']}", headers=HEADERS, timeout=15).json()
            sections = (d.get("jobAd") or {}).get("sections") or {}
            html = "\n".join((sections.get(k) or {}).get("text", "")
                             for k in ("jobDescription", "qualifications", "additionalInformation"))
            text = BeautifulSoup(html, "html.parser").get_text("\n", strip=True)
        except Exception:
            pass
        candidates.append(_ats_candidate(company_info, title, job_url, loc, text))
    return True, candidates


def _ats_candidate(company_info, title, job_url, loc, text):
    return {
        "company": company_info["name"],
        "title": title,
        "url": job_url,
        "context_snippet": f"{title} - {loc}",
        "requirements_text": (text or "").strip()[:6000],
        "page_location": loc,
        "referral_contact": company_info.get("referral_contact", "הגשה ישירה באתר (ללא רפרל)"),
        "referral_type": company_info.get("referral_type", "הגשה ישירה")
    }


def scrape_comeet_board(company_info, slug, uid):
    """
    Reads the COMPANY_POSITIONS_DATA JSON embedded in a Comeet hosted careers page.
    The list has no descriptions; Stage 2 fetches each job page for the full text.
    """
    try:
        r = requests.get(f"https://www.comeet.com/jobs/{slug}/{uid}", headers=HEADERS, timeout=15)
        m = re.search(r"COMPANY_POSITIONS_DATA\s*=\s*(\[.*?\]);\s*\n", r.text, re.S)
        if r.status_code != 200 or not m:
            return False, []
        positions = json.loads(m.group(1))
    except Exception:
        return False, []

    candidates = []
    for p in positions:
        loc_info = p.get("location") or {}
        if IS_ISRAEL_TARGET:
            if loc_info.get("country") and loc_info.get("country") != "IL":
                continue
            if not loc_info.get("country") and not is_ats_location_in_target(loc_info.get("name") or loc_info.get("city")):
                continue
        title = (p.get("name") or "").strip()
        job_url = p.get("url_comeet_hosted_page") or p.get("url_active_page") or ""
        if not job_url or not is_title_candidate(title, job_url):
            continue
        loc = loc_info.get("city") or loc_info.get("name") or "Unspecified"
        candidates.append(_ats_candidate(company_info, title, job_url, loc, ""))
    return True, candidates


# Workday tenants share infrastructure and answer bursts with HTTP 429, so scrape one tenant at a time.
WORKDAY_LOCK = threading.Lock()
WORKDAY_PAUSE_SECONDS = 1.0

# Hashes of jobs already approved or rejected in earlier runs (filled by main() before scraping).
# Scrapers that need one request per job for its description skip these, since Stage 2 would drop them anyway.
KNOWN_JOB_HASHES = set()


def workday_request(method, url, **kwargs):
    """Workday request with a pause and backoff on HTTP 429/503 (honors Retry-After)."""
    for attempt in range(5):
        time.sleep(WORKDAY_PAUSE_SECONDS)
        r = requests.request(method, url, **kwargs)
        if r.status_code not in (429, 503):
            return r
        retry_after = r.headers.get("Retry-After", "")
        wait = int(retry_after) if retry_after.isdigit() else 5 * (2 ** attempt)
        time.sleep(min(wait, 60))
    return r


def scrape_workday_board(company_info, scheme, host, path_parts):
    with WORKDAY_LOCK:
        return _scrape_workday_board(company_info, scheme, host, path_parts)


def _scrape_workday_board(company_info, scheme, host, path_parts):
    """
    Uses Workday's public CXS JSON API. Applies the country location facet so only target-country
    jobs are listed, then fetches each title-matching job's description.
    """
    tenant = host.split(".")[0]
    # Skip a leading locale segment such as "en-US"
    site_parts = [p for p in path_parts if not re.fullmatch(r"[a-z]{2}-[A-Z]{2}", p)]
    if not site_parts:
        return False, []
    site = site_parts[0]
    base = f"{scheme or 'https'}://{host}/wday/cxs/{tenant}/{site}"
    api_headers = dict(HEADERS, **{"Content-Type": "application/json", "Accept": "application/json"})
    country = "Israel" if IS_ISRAEL_TARGET else TARGET_LOCATION

    def list_jobs(offset, facets):
        body = {"appliedFacets": facets, "limit": 20, "offset": offset, "searchText": ""}
        r = workday_request("POST", f"{base}/jobs", headers=api_headers, json=body, timeout=20)
        r.raise_for_status()
        return r.json()

    try:
        first = list_jobs(0, {})
        # Prefer a country-level facet (e.g. locationHierarchy1 = Israel); fall back to every city facet in that country.
        country_facet, city_facets = None, {}
        for group in first.get("facets", []):
            for v in group.get("values", []):
                nested = v.get("values") if isinstance(v.get("values"), list) else None
                for item, param in ([(x, v.get("facetParameter")) for x in nested] if nested
                                    else [(v, group.get("facetParameter"))]):
                    desc = str(item.get("descriptor", ""))
                    if desc.strip().lower() == country.lower() and not country_facet:
                        country_facet = (param, [item["id"]])
                    elif country.lower() in desc.lower():
                        city_facets.setdefault(param, []).append(item["id"])
        if country_facet:
            facets = {country_facet[0]: country_facet[1]}
        elif city_facets:
            param = max(city_facets, key=lambda k: len(city_facets[k]))
            facets = {param: city_facets[param]}
        else:
            return False, []

        postings, offset, total = [], 0, None
        while total is None or offset < min(total, 1000):
            try:
                page = list_jobs(offset, facets)
            except Exception as e:
                if not postings:
                    raise
                # Rate-limited mid-list: keep the pages already collected instead of losing the whole company.
                print(f"    [!] Workday {company_info['name']}: listing stopped at {offset}/{total} ({e}); keeping partial list")
                break
            total = page.get("total", 0) if total is None else total
            batch = page.get("jobPostings", [])
            if not batch:
                break
            postings.extend(batch)
            offset += len(batch)
    except Exception:
        return False, []

    site_root = f"{scheme or 'https'}://{host}/{site}"
    candidates = []
    for p in postings:
        title = (p.get("title") or "").strip()
        ext = p.get("externalPath") or ""
        job_url = site_root + ext
        if not ext or not is_title_candidate(title, job_url):
            continue
        # Already approved or rejected in an earlier run: don't spend a request on its description.
        if compute_job_hash(company_info["name"], title, job_url) in KNOWN_JOB_HASHES:
            continue
        loc = p.get("locationsText") or country
        text = ""
        try:
            d = workday_request("GET", base + ext, headers=api_headers, timeout=15).json().get("jobPostingInfo", {})
            text = BeautifulSoup(d.get("jobDescription", ""), "html.parser").get_text("\n", strip=True)
            loc = d.get("location") or loc
        except Exception:
            pass
        candidates.append(_ats_candidate(company_info, title, job_url, loc, text))
    return True, candidates


# --- HTML Scraping Logic ---

def is_title_candidate(title, url=""):
    t = title.strip()
    if len(t) < 4 or len(t) > 130:
        return False
    if NAV_EXCLUDE_REGEX.match(t):
        return False
    if NON_JOB_URL_PATTERNS.search(url):
        return False
    if AGENCY_CATEGORY_REGEX.search(url):
        return False
    if IS_ISRAEL_TARGET:
        if EUROPE_GENDER_REGEX.search(t):
            return False
        if FOREIGN_LOCATION_REGEX.search(f"{t} {url}") and not ISRAEL_LOCATION_REGEX.search(f"{t} {url}"):
            return False
    if REJECT_TITLE_REGEX.search(t):
        return False
    if CANDIDATE_TITLE_REGEX.search(t):
        return True
    return False


def extract_candidates_from_soup(soup, base_url, company_info):
    name = company_info["name"]
    links = soup.find_all("a", href=True)
    found_candidates = []

    for a in links:
        raw_title = a.get_text(separator=" ", strip=True)
        href = a["href"].strip()
        if not href or href.startswith("#") or href.startswith("javascript:"):
            continue

        title = raw_title
        parent_context = a.parent.get_text(separator=" ", strip=True) if a.parent else ""

        # If link text is just a generic CTA like "Read More" / "Apply", inspect nearby heading in parent card
        if GENERIC_CTA_REGEX.match(title) and a.parent:
            heading = a.parent.find(["h1", "h2", "h3", "h4", "strong"])
            if heading:
                title = heading.get_text(separator=" ", strip=True)
            elif a.parent.parent:
                heading = a.parent.parent.find(["h1", "h2", "h3", "h4", "strong"])
                if heading:
                    title = heading.get_text(separator=" ", strip=True)
                    parent_context = a.parent.parent.get_text(separator=" ", strip=True)

        full_url = urljoin(base_url, href)
        if is_title_candidate(title, full_url):
            if IS_ISRAEL_TARGET:
                if (FOREIGN_LOCATION_REGEX.search(parent_context) or EUROPE_GENDER_REGEX.search(parent_context)) and not ISRAEL_LOCATION_REGEX.search(parent_context):
                    continue

            found_candidates.append({
                "company": name,
                "title": title,
                "url": full_url,
                "context_snippet": parent_context[:300],
                "referral_contact": company_info.get("referral_contact", "הגשה ישירה באתר (ללא רפרל)"),
                "referral_type": company_info.get("referral_type", "הגשה ישירה")
            })

    return found_candidates


def scrape_eladsoft_jobs(company_info, index_url):
    """Traverse Elad's public listing and fail visibly if a page is incomplete."""
    listings = {}
    page = 1
    try:
        while True:
            url = index_url if page == 1 else f"{index_url}?pg={page}"
            response = requests.get(url, headers=HEADERS, timeout=15)
            if response.status_code != 200:
                raise ValueError(f"HTTP {response.status_code}")
            if urlparse(response.url) != urlparse(url):
                raise ValueError("unexpected page redirect")
            soup = BeautifulSoup(response.text, "html.parser")
            count_heading = soup.find("h2", class_="jobs-count")
            count = re.search(r"([0-9,]+)\s+משרות", count_heading.get_text(" ", strip=True)) if count_heading else None
            if not count:
                raise ValueError("missing listing count")
            total = int(count.group(1).replace(",", ""))
            cards = soup.find_all("article", class_="job-card")
            if page == 1:
                expected = total
                page_size = len(cards)
                if expected and not page_size:
                    raise ValueError("listing reports jobs but provides no cards")
                page_count = (expected + page_size - 1) // page_size if page_size else 1
                if page_count > 50:
                    raise ValueError(f"page count exceeds limit ({page_count})")
            if total != expected or len(cards) != min(page_size, expected - len(listings)):
                raise ValueError("listing count or page size changed")
            if page_count > 1:
                marker = soup.find("a", class_="page-btn", attrs={"aria-current": "page"})
                if not marker or marker.get_text(" ", strip=True) != str(page):
                    raise ValueError("requested page not confirmed")
            for card in cards:
                heading = card.find("h3", class_="job-title")
                anchor = heading.find("a", href=True) if heading else None
                url = urljoin(index_url, anchor["href"]) if anchor else ""
                title = anchor.get_text(" ", strip=True) if anchor else ""
                if not title or not re.fullmatch(r"https://careers\.eladsoft\.com/jobs/[0-9]+/", url):
                    raise ValueError("malformed job card")
                if url in listings:
                    raise ValueError("repeated requisition across listing cards")
                listings[url] = title
            if page == page_count:
                break
            page += 1
        if len(listings) != expected:
            raise ValueError(f"collected {len(listings)} of {expected} listings")
    except (ValueError, requests.exceptions.RequestException) as exc:
        return company_info["name"], False, [], f"Elad listings (page {page}): {exc}", company_info

    jobs = [
        _ats_candidate(company_info, title, url, "Unspecified", "")
        for url, title in listings.items()
        if is_title_candidate(title, url)
    ]
    return company_info["name"], True, jobs, f"Elad listings: {len(listings)} verified", company_info


def scrape_single_company(company_info):
    name = company_info["name"]
    url = (
        company_info.get("official_scrape_url") or
        company_info.get("career_url") or
        company_info.get("link", "")
    ).strip()

    if not url:
        return name, False, [], "Missing career URL", company_info
    if "linkedin.com/in/" in url or "linkedin.com/company/" in url:
        return name, False, [], "LinkedIn profile/company page (direct outreach recommended)", company_info

    if url == "https://careers.eladsoft.com/jobs/":
        return scrape_eladsoft_jobs(company_info, url)

    # Try direct ATS JSON API first (Greenhouse, Lever, Ashby)
    ats_handled, ats_candidates = try_ats_api_scrape(company_info, url)
    if ats_handled:
        return name, True, ats_candidates, "ATS API scrape successful", company_info

    try:
        resp = requests.get(url, headers=HEADERS, timeout=8)
        if resp.status_code in [403, 429, 503]:
            return name, False, [], f"Blocked by server (HTTP {resp.status_code})", company_info
        if resp.status_code != 200:
            return name, False, [], f"HTTP error {resp.status_code}", company_info
        if "challenge-running" in resp.text or "cf-browser-verification" in resp.text:
            return name, False, [], "Cloudflare bot challenge detected", company_info

        soup = BeautifulSoup(resp.text, "html.parser")
        found_candidates = extract_candidates_from_soup(soup, url, company_info)

        body_len = len(soup.get_text(strip=True))
        if len(found_candidates) == 0 and body_len < 600:
            return name, False, [], "Client-side rendered SPA (requires JS/browser)", company_info

        return name, True, found_candidates, "Scrape successful", company_info

    except requests.exceptions.RequestException as e:
        return name, False, [], f"Network exception: {type(e).__name__}", company_info


def scrape_spa_with_playwright(failed_list, companies_by_name):
    """Uses Headless Chromium to render JS-heavy career pages that failed static requests."""
    if not PLAYWRIGHT_AVAILABLE or not failed_list:
        return [], failed_list

    retryable = [
        f for f in failed_list
        if not f.get("reason", "").startswith("Elad listings (")
        and ("SPA" in f.get("reason", "") or "403" in f.get("reason", ""))
    ]
    non_retryable = [f for f in failed_list if f not in retryable]

    if not retryable:
        return [], failed_list

    print(f"\n=== STAGE 1B: Headless Browser (Playwright) Fallback ({len(retryable)} JS/protected sites) ===")
    recovered_candidates = []
    still_failed = list(non_retryable)

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(user_agent=HEADERS["User-Agent"])
            page = context.new_page()

            for item in retryable:
                c_name = item["name"]
                url = item["link"]
                c_info = companies_by_name.get(c_name, {"name": c_name})
                try:
                    page.goto(url, wait_until="domcontentloaded", timeout=15000)
                    page.wait_for_timeout(2500)
                    html = page.content()
                    soup = BeautifulSoup(html, "html.parser")
                    cands = extract_candidates_from_soup(soup, url, c_info)
                    if cands:
                        recovered_candidates.extend(cands)
                        print(f"  [+] Playwright recovered {len(cands)} candidates from {c_name}")
                    else:
                        still_failed.append(item)
                except Exception:
                    still_failed.append(item)

            browser.close()
    except Exception as exc:
        print(f"  [!] Playwright stage error: {exc}")
        return recovered_candidates, failed_list

    return recovered_candidates, still_failed


def extract_clean_text_from_soup(soup):
    extracted_text = ""
    detected_loc = "Unspecified"

    for script_tag in soup.find_all("script", type="application/ld+json"):
        try:
            js_data = json.loads(script_tag.string or "{}")
            if isinstance(js_data, list):
                js_data = js_data[0] if js_data else {}
            if js_data.get("@type") == "JobPosting":
                loc_obj = js_data.get("jobLocation", {})
                if isinstance(loc_obj, list):
                    loc_obj = loc_obj[0] if loc_obj else {}
                addr = loc_obj.get("address", {})
                locality = addr.get("addressLocality") or ""
                country = addr.get("addressCountry") or ""
                if locality or country:
                    detected_loc = f"{locality}, {country}".strip(", ")
                desc = js_data.get("description", "")
                if desc:
                    clean_desc = BeautifulSoup(desc, "html.parser").get_text(separator="\n", strip=True)
                    if len(clean_desc) > 200:
                        extracted_text = clean_desc[:6000]
                        break
        except Exception:
            pass

    if detected_loc == "Unspecified":
        loc_candidates = []
        for tag in soup.find_all(["span", "div", "p", "li"], class_=re.compile(r"locat|workplace|city|country", re.I)):
            txt = tag.get_text(strip=True)
            if 2 < len(txt) < 60:
                loc_candidates.append(txt)
        if loc_candidates:
            detected_loc = " / ".join(loc_candidates[:2])

    if not extracted_text:
        for elem in soup(["script", "style", "nav", "footer", "noscript", "svg"]):
            elem.decompose()
        body_text = soup.get_text(separator="\n", strip=True)
        lines = [line.strip() for line in body_text.splitlines() if len(line.strip()) > 3]
        extracted_text = "\n".join(lines)[:6000]

    return extracted_text, detected_loc


def fetch_job_details(job):
    # If ATS API already populated full requirements text, keep it!
    if len(job.get("requirements_text", "")) >= 200:
        return job

    url = job["url"]
    extracted_text = ""
    detected_loc = job.get("page_location", "Unspecified")

    try:
        r = requests.get(url, headers=HEADERS, timeout=8)
        if r.status_code == 200:
            soup = BeautifulSoup(r.text, "html.parser")
            extracted_text, detected_loc = extract_clean_text_from_soup(soup)
    except Exception:
        pass

    # JS-template shells (e.g. Comeet's "{{position.name}}") carry no real description:
    # clear them so the Playwright pass renders the page instead.
    if re.search(r"\{\{\s*[\w.]+", extracted_text):
        extracted_text = ""
        detected_loc = job.get("page_location", "Unspecified")

    job["requirements_text"] = extracted_text
    job["page_location"] = detected_loc
    return job


def fetch_missing_details_with_playwright(jobs_list):
    """For candidate jobs where static requests returned empty/JS shell, render with Playwright."""
    if not PLAYWRIGHT_AVAILABLE:
        return jobs_list

    missing = [j for j in jobs_list if len(j.get("requirements_text", "")) < 150]
    if not missing:
        return jobs_list

    print(f"[*] Rendering {len(missing)} JS job pages with Playwright to read full requirements...")
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(user_agent=HEADERS["User-Agent"])
            page = context.new_page()

            for job in missing:
                try:
                    page.goto(job["url"], wait_until="domcontentloaded", timeout=15000)
                    page.wait_for_timeout(2000)
                    soup = BeautifulSoup(page.content(), "html.parser")
                    txt, loc = extract_clean_text_from_soup(soup)
                    if len(txt) > len(job.get("requirements_text", "")):
                        job["requirements_text"] = txt
                    if loc != "Unspecified":
                        job["page_location"] = loc
                except Exception:
                    pass

            browser.close()
    except Exception as exc:
        print(f"  [!] Playwright job detail fetch error: {exc}")

    return jobs_list


# --- Strict 4-Way Config-Driven Batch AI Evaluation ---

AI_CRITERIA_FIELDS = ("is_single_specific_job", "is_target_role", "is_matching_yoe", "is_matching_location")


def is_ai_approved(ev):
    """
    Approval is derived from the four criteria, not from the model's free 'approved' flag,
    which flash-lite sometimes contradicts. Falls back to 'approved' if the criteria are missing.
    """
    if all(f in ev for f in AI_CRITERIA_FIELDS):
        return all(ev.get(f) is True for f in AI_CRITERIA_FIELDS)
    return ev.get("approved") is True


def batch_verify_jobs_with_ai(jobs_batch):
    min_yoe = int(USER_CONFIG.get("min_yoe", 0))
    max_yoe = int(USER_CONFIG.get("max_yoe", 2))
    target_roles_str = ", ".join(USER_CONFIG.get("target_roles", []))
    excluded_roles_str = ", ".join(USER_CONFIG.get("excluded_roles", []))
    include_students = USER_CONFIG.get("include_student_and_graduate", True)

    fde_clause = (
        "   - Forward Deployed Engineer / FDE roles (engineers embedded with customers who write production code, "
        "build integrations, AI agents or deployments) ARE target roles even though they are customer-facing; "
        "do NOT treat them as Sales, Support, Operations or Customer Success.\n"
        if any("forward deployed" in str(r).lower() for r in USER_CONFIG.get("target_roles", [])) else ""
    )

    student_clause = (
        "including Junior, Graduate, Student Developer, Intern, or Entry Level roles"
        if include_students else
        "STRICTLY REJECT Student, Intern, Working Student, PhD, MSc/Master's or Postdoc positions; "
        "full-time New Grad / Entry Level roles are fine"
    )

    location_clause = (
        f"MUST be located in {TARGET_LOCATION} (Tel Aviv, Haifa, Herzliya, Jerusalem, etc., Hybrid, Remote {TARGET_LOCATION}, or an Israeli company with no foreign office mentioned). "
        f"STRICTLY REJECT any position located outside {TARGET_LOCATION} (e.g. Germany, Walldorf, Berlin, Bangkok, London, New York, Poland, India, or having (m/f/d))."
        if IS_ISRAEL_TARGET else
        f"MUST match the target location: {TARGET_LOCATION}."
    )

    items_text = []
    for idx, j in enumerate(jobs_batch, 1):
        snippet = j.get("requirements_text", "").strip()
        loc = j.get("page_location", "Unspecified")
        items_text.append(
            f"=== Job #{idx} ===\n"
            f"Company: {j['company']}\n"
            f"Title: {j['title']}\n"
            f"URL: {j['url']}\n"
            f"Detected Page Location: {loc}\n"
            f"Full Job Description & Requirements:\n{snippet[:5500]}\n"
        )

    prompt = (
        "You are an expert technical hiring validator.\n"
        "Carefully read the FULL text of each job posting below, paying close attention to the requirements section "
        "and location specifications, and evaluate each posting based on 4 mandatory criteria:\n\n"
        "1. Single Specific Job Vacancy (is_single_specific_job):\n"
        "   - MUST be an actual, individual, open job vacancy posting with a concrete description.\n"
        "   - STRICTLY REJECT: Category lobbies, search results pages, recruitment agency general hubs, generic 'Send CV / Join Talent Pool' forms.\n\n"
        "2. Target Role Match (is_target_role):\n"
        f"   - MUST match one of these target roles: {target_roles_str}.\n"
        f"   - STRICTLY REJECT these excluded roles: {excluded_roles_str}.\n"
        f"{fde_clause}\n"
        f"3. Experience Level {min_yoe}-{max_yoe} YOE (is_matching_yoe):\n"
        f"   - MUST accept candidates within {min_yoe} to {max_yoe} years of experience ({student_clause}).\n"
        f"   - Ranges whose MINIMUM is <= {max_yoe} (such as '1-3 years' or '2-3 years') ARE ALLOWED.\n"
        f"   - The ONLY number that matters is the MINIMUM years required. 'N+ years', 'at least N years', 'N-M years' and 'N or more years' all mean MINIMUM = N.\n"
        f"   - is_matching_yoe = true  if MINIMUM <= {max_yoe} (e.g. '{max_yoe}+ years' -> minimum {max_yoe} -> ALLOWED).\n"
        f"   - is_matching_yoe = false ONLY if MINIMUM >= {max_yoe + 1} (e.g. '{max_yoe + 1}+ years', '{max_yoe + 1}-{max_yoe + 3} years', 'at least {max_yoe + 1} years').\n"
        "   - If no number of years is stated, judge by the requirements text; do NOT reject just because the title says 'Senior' or 'Sr'.\n"
        "   - Do NOT reject because the role 'seems more senior' or because skills are demanding: decide only by the stated minimum years.\n\n"
        f"4. Target Location (is_matching_location):\n"
        f"   - {location_clause}\n\n"
        "Candidate Postings:\n"
        f"{''.join(items_text)}\n"
        "A job is APPROVED only if ALL FOUR criteria are strictly TRUE.\n"
        "\"approved\" MUST equal (is_single_specific_job AND is_target_role AND is_matching_yoe AND is_matching_location). "
        "Decide each field once; rejection_reason must name the criterion that failed and must be empty if approved.\n\n"
        "Output strictly valid JSON with this exact structure:\n"
        "{\n"
        '  "evaluations": [\n'
        "    {\n"
        '      "job_index": 1,\n'
        '      "is_single_specific_job": true/false,\n'
        '      "is_target_role": true/false,\n'
        '      "is_matching_yoe": true/false,\n'
        '      "is_matching_location": true/false,\n'
        '      "approved": true/false,\n'
        f'      "experience_summary": "e.g. {min_yoe}-{max_yoe} YOE summary",\n'
        f'      "detected_city": "e.g. Tel Aviv / {TARGET_LOCATION}",\n'
        '      "rejection_reason": "short explanation if rejected"\n'
        "    }\n"
        "  ]\n"
        "}"
    )

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.0,
            "responseMimeType": "application/json"
        }
    }

    try:
        data = call_gemini_with_retries(payload, timeout=45)
        raw_text = data["candidates"][0]["content"]["parts"][0]["text"].strip()
        parsed = json.loads(raw_text)
        # The model sometimes returns the evaluations list itself instead of {"evaluations": [...]}.
        if isinstance(parsed, list):
            return parsed
        return parsed.get("evaluations", [])
    except Exception as e:
        print(f"    [!] Error during batch AI verification: {e}")
        return []


# --- Excel Generation ---

def export_to_excel(confirmed_jobs, unreached_companies, filepath):
    wb = openpyxl.Workbook()
    ws1 = wb.active
    ws1.title = "New Jobs with Referrals"
    ws1.append([
        "שם החברה",
        "שם המשרה",
        "איש קשר להגשת רפרל",
        "סוג רפרל / הגשה",
        "מיקום",
        "קישור למשרה",
        "דרישות ניסיון",
        "תאריך גילוי"
    ])

    default_exp_label = f"{USER_CONFIG['min_yoe']}-{USER_CONFIG['max_yoe']} YOE (AI Verified)"
    for nj in confirmed_jobs:
        ws1.append([
            nj["company"],
            nj["title"],
            nj.get("referral_contact", "הגשה ישירה באתר (ללא רפרל)"),
            nj.get("referral_type", "הגשה ישירה"),
            nj.get("location", TARGET_LOCATION),
            nj["url"],
            nj.get("experience", default_exp_label),
            nj.get("discovered_at", datetime.now().strftime("%Y-%m-%d"))
        ])

    if unreached_companies:
        ws2 = wb.create_sheet(title="לבדיקה ידנית ורפרל ישיר")
        ws2.append(["שם החברה", "איש קשר לרפרל", "קישור / פרופיל", "סיבה"])
        for uc in unreached_companies:
            ws2.append([
                uc["name"],
                uc.get("referral_contact", ""),
                uc.get("link", ""),
                uc.get("reason", "Requires manual check")
            ])

    for sheet in wb.worksheets:
        for col in sheet.columns:
            max_len = max(len(str(cell.value or '')) for cell in col)
            col_letter = openpyxl.utils.get_column_letter(col[0].column)
            sheet.column_dimensions[col_letter].width = min(max(max_len + 3, 12), 55)

    wb.save(filepath)
    print(f"[✓] Real-time Excel exported: {len(confirmed_jobs)} confirmed job(s) -> {filepath}")


# --- Main Execution ---

def main():
    test_gemini_preflight()

    print(f"[{datetime.now().strftime('%H:%M:%S')}] Loading companies registry: {os.path.basename(MASTER_FILE)}...")

    companies = load_json(MASTER_FILE, [])
    companies_by_name = {c["name"]: c for c in companies}
    seen_jobs = load_json(SEEN_JOBS_FILE, [])
    seen_hashes = {compute_job_hash(j["company"], j["title"], j["url"]) for j in seen_jobs}
    rejected_jobs = load_rejected_jobs(USER_CONFIG)
    KNOWN_JOB_HASHES.update(seen_hashes)
    KNOWN_JOB_HASHES.update(rejected_jobs)
    today_str = datetime.now().strftime("%Y-%m-%d")
    print(f"[*] Remembered rejections (skipped this run): {len(rejected_jobs)}")

    checkpoint = load_json(CHECKPOINT_FILE, {
        "scraped_companies": [],
        "confirmed_jobs": [],
        "failed_companies": [],
        "pending_candidates": []
    })

    scraped_set = set(checkpoint.get("scraped_companies", []))
    confirmed_new_jobs = checkpoint.get("confirmed_jobs", [])
    failed_companies = checkpoint.get("failed_companies", [])
    direct_candidates = checkpoint.get("pending_candidates", [])

    if scraped_set:
        print(f"[*] Resuming from checkpoint: {len(scraped_set)}/{len(companies)} processed, {len(confirmed_new_jobs)} jobs found.")

    # --- STAGE 1: Parallel Deterministic & ATS API Scrape ---
    remaining_companies = [c for c in companies if c["name"] not in scraped_set]

    if remaining_companies:
        print(f"\n=== STAGE 1: High-Speed Parallel Scraping ({len(remaining_companies)} companies) ===")
        max_workers = 12

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_company = {
                executor.submit(scrape_single_company, c): c for c in remaining_companies
            }

            completed_count = 0
            for future in as_completed(future_to_company):
                c = future_to_company[future]
                completed_count += 1
                try:
                    c_name, success, jobs, reason, c_info = future.result()
                    if not success:
                        failed_companies.append({
                            "name": c_name,
                            "link": c_info.get("career_url") or c_info.get("link", ""),
                            "referral_contact": c_info.get("referral_contact", ""),
                            "reason": reason
                        })
                    else:
                        if jobs:
                            direct_candidates.extend(jobs)

                    scraped_set.add(c["name"])

                except Exception as exc:
                    failed_companies.append({
                        "name": c["name"],
                        "link": c.get("career_url") or c.get("link", ""),
                        "referral_contact": c.get("referral_contact", ""),
                        "reason": f"Execution error: {exc}"
                    })
                    scraped_set.add(c["name"])

                if completed_count % 30 == 0 or completed_count == len(remaining_companies):
                    checkpoint["scraped_companies"] = list(scraped_set)
                    checkpoint["failed_companies"] = failed_companies
                    checkpoint["pending_candidates"] = direct_candidates
                    save_json(CHECKPOINT_FILE, checkpoint)
                    print(f"  -> Progress: {completed_count}/{len(remaining_companies)} companies scraped ({len(direct_candidates)} candidates found)...")

        # STAGE 1B: Playwright Headless Fallback for JS/SPA sites
        recovered, failed_companies = scrape_spa_with_playwright(failed_companies, companies_by_name)
        if recovered:
            direct_candidates.extend(recovered)
            checkpoint["failed_companies"] = failed_companies
            checkpoint["pending_candidates"] = direct_candidates
            save_json(CHECKPOINT_FILE, checkpoint)

        export_to_excel(confirmed_new_jobs, failed_companies, OUTPUT_EXCEL)

    print(f"\n[Stage 1 Summary] Successful: {len(companies) - len(failed_companies)} | Un-scraped/LinkedIn: {len(failed_companies)}")
    print(f"[*] Total candidate links collected: {len(direct_candidates)}")

    unique_candidates = []
    candidate_hashes = set()
    for cand in direct_candidates:
        h = compute_job_hash(cand["company"], cand["title"], cand["url"])
        if h not in seen_hashes and h not in rejected_jobs and h not in candidate_hashes:
            candidate_hashes.add(h)
            unique_candidates.append(cand)

    print(f"[*] Brand-new unseen candidates to process: {len(unique_candidates)}")

    # --- STAGE 2: Parallel Page Details Fetching + Playwright + Deterministic YOE Guard ---
    if unique_candidates:
        print(f"\n=== STAGE 2: Deep Fetching Job Details ({len(unique_candidates)} jobs) ===")
        with ThreadPoolExecutor(max_workers=8) as executor:
            fetched_candidates = list(executor.map(fetch_job_details, unique_candidates))

        fetched_candidates = fetch_missing_details_with_playwright(fetched_candidates)

        max_allowed_yoe = int(USER_CONFIG.get("max_yoe", 2))
        ai_ready_candidates = []

        for job in fetched_candidates:
            txt = job.get("requirements_text", "").strip()
            # Strict Anti-Guessing Rule: Reject if description could not be extracted
            if len(txt) < 150:
                print(f"  [X] SKIPPED (No readable description): {job['company']} - {job['title']}")
                continue
            # Strict Minimum-YOE Regex Guard (keeps 1-3, rejects 3+, 3-5, 4+, 5+)
            excessive = has_excessive_min_yoe(txt, max_allowed_yoe)
            if excessive:
                print(f"  [X] REJECTED (Min YOE > {max_allowed_yoe}: '{excessive[1]}'): {job['company']} - {job['title']}")
                rejected_jobs[compute_job_hash(job["company"], job["title"], job["url"])] = today_str
                continue
            ai_ready_candidates.append(job)

        print(f"[*] Candidates passing description & YOE pre-checks for AI review: {len(ai_ready_candidates)}")

        # --- STAGE 3: High-Precision Small-Batch AI Verification ---
        if ai_ready_candidates:
            print(f"\n=== STAGE 3: Precision Batch AI Verification ({len(ai_ready_candidates)} jobs) ===")
            batch_size = 4
            batches = [ai_ready_candidates[i:i + batch_size] for i in range(0, len(ai_ready_candidates), batch_size)]
            print(f"[*] Grouped into {len(batches)} batches of up to {batch_size} jobs each.\n")

            default_exp_label = f"{USER_CONFIG['min_yoe']}-{USER_CONFIG['max_yoe']} YOE (AI Verified)"

            for b_idx, batch in enumerate(batches, 1):
                print(f"[*] Sending Batch {b_idx}/{len(batches)} ({len(batch)} jobs) to Gemini...")
                evaluations = batch_verify_jobs_with_ai(batch)

                eval_map = {ev.get("job_index"): ev for ev in evaluations}

                for idx, job in enumerate(batch, 1):
                    ev = eval_map.get(idx)
                    h = compute_job_hash(job["company"], job["title"], job["url"])

                    if ev and is_ai_approved(ev):
                        location = ev.get("detected_city") or TARGET_LOCATION
                        exp_sum = ev.get("experience_summary") or default_exp_label

                        entry = {
                            "company": job["company"],
                            "title": job["title"],
                            "referral_contact": job.get("referral_contact", "הגשה ישירה באתר (ללא רפרל)"),
                            "referral_type": job.get("referral_type", "הגשה ישירה"),
                            "location": location,
                            "url": job["url"],
                            "experience": exp_sum,
                            "discovered_at": datetime.now().isoformat()
                        }
                        confirmed_new_jobs.append(entry)
                        seen_jobs.append(entry)
                        seen_hashes.add(h)
                        print(f"  [✓] APPROVED: {job['company']} - {job['title']} [{location}] -> [Referral: {entry['referral_contact']}]")
                    else:
                        reason = ev.get("rejection_reason") if ev else "Unconfirmed by AI"
                        print(f"  [X] REJECTED: {job['company']} - {job['title']} (Reason: {reason})")
                        # Remember only real AI verdicts; API errors / missing answers get retried next run.
                        if ev:
                            rejected_jobs[h] = today_str

                checkpoint["confirmed_jobs"] = confirmed_new_jobs
                checkpoint["pending_candidates"] = []
                save_json(CHECKPOINT_FILE, checkpoint)
                save_json(SEEN_JOBS_FILE, seen_jobs)
                save_rejected_jobs(USER_CONFIG, rejected_jobs)
                export_to_excel(confirmed_new_jobs, failed_companies, OUTPUT_EXCEL)

    # --- STAGE 4: Finalization ---
    save_json(SEEN_JOBS_FILE, seen_jobs)
    save_rejected_jobs(USER_CONFIG, rejected_jobs)
    export_to_excel(confirmed_new_jobs, failed_companies, OUTPUT_EXCEL)

    if os.path.exists(CHECKPOINT_FILE):
        os.remove(CHECKPOINT_FILE)

    print(f"\n" + "=" * 60)
    print(f"[✓] CRAWL COMPLETED SUCCESSFULLY!")
    print(f"[*] Newly Discovered Jobs: {len(confirmed_new_jobs)}")
    print(f"[*] Results saved to: {OUTPUT_EXCEL}")
    print("=" * 60)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\n[!] Unexpected exit: {exc}")
        print("Progress checkpoint and Excel are preserved.")
        # Fail the run so GitHub Actions shows it (and emails) instead of a silent green run.
        sys.exit(1)