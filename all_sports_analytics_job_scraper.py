#!/usr/bin/env python3
"""
All-Sports Analytics Job Scraper & Organizer
============================================
Aggregates, filters, enriches, and tracks full-time sports analytics,
quantitative R&D, data engineering, computer vision, and biomechanics roles
across MLB, NBA, NFL, NHL, MLS/Soccer, WNBA, sports tech vendors, and sportsbooks.

Supported Sources:
  1. Greenhouse Public JSON API (MLB clubs, tracking vendors, sportsbooks)
  2. Lever Public JSON API (MLB clubs & sports groups)
  3. Ashby Public JSON API (Multi-sport analytics vendors & tracking AI)
  4. TeamWork Online HTML Search (League-wide NBA, NFL, NHL, MLB, MLS, WNBA)

Outputs:
  - SQLite database (sports_jobs.db) with deduplication & active-status tracking
  - Clean CSV tracker (sports_analytics_jobs.csv) for Sheets/Excel/Notion
  - Interactive local HTML dashboard (sports_jobs_report.html) for browsing

Setup:
  pip install requests beautifulsoup4

Usage:
  python sports_analytics_scraper.py
  python sports_analytics_scraper.py --include-fellowships
  python sports_analytics_scraper.py --skip-teamwork
  python sports_analytics_scraper.py --sport MLB
  python sports_analytics_scraper.py --list-targets
"""

import argparse
import concurrent.futures
import csv
import html
import logging
import re
import sqlite3
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import quote_plus, urljoin

try:
    import requests
    from bs4 import BeautifulSoup
except ImportError as exc:
    print(
        f"Missing dependency: {exc}. Install required packages with:\n"
        "  pip install requests beautifulsoup4"
    )
    sys.exit(1)


# =============================================================================
# LOGGING CONFIGURATION
# =============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("sports_scraper")


# =============================================================================
# TARGET ORGANIZATIONS & ATS REGISTRY
# =============================================================================
# Add more clubs/companies anytime by checking their career page URL:
#   - Greenhouse: https://job-boards.greenhouse.io/{token}
#   - Lever:      https://jobs.lever.co/{token}
#   - Ashby:      https://jobs.ashbyhq.com/{token}
@dataclass(frozen=True)
class TargetBoard:
    organization: str
    ats: str          # "greenhouse", "lever", or "ashby"
    token: str        # Board slug in the ATS URL
    default_sport: str
    sector: str       # "Pro Team", "Sports Tech", "Sports Betting", "League/Media"


TARGET_BOARDS: List[TargetBoard] = [
    # --- Pro Teams (Verified Direct ATS Boards) ---
    TargetBoard("Philadelphia Phillies", "greenhouse", "philliesbaseballoperations", "MLB", "Pro Team"),
    TargetBoard("Cleveland Guardians", "greenhouse", "clevelandguardiansbops", "MLB", "Pro Team"),
    TargetBoard("Athletics (Baseball Ops)", "greenhouse", "athleticsbaseballops", "MLB", "Pro Team"),
    TargetBoard("Baltimore Orioles", "greenhouse", "baltimoreorioles", "MLB", "Pro Team"),
    TargetBoard("Boston Red Sox", "lever", "redsox", "MLB", "Pro Team"),
    TargetBoard("MLB Network", "greenhouse", "mlbnetwork", "MLB", "League/Media"),

    # --- Multi-Sport Tracking, Analytics & Performance Tech ---
    TargetBoard("Teamworks (incl. Zelus Analytics)", "ashby", "teamworks", "Multi-Sport", "Sports Tech"),
    TargetBoard("Beyond Sports (Sony / Hawk-Eye)", "ashby", "wearebeyondsports", "Multi-Sport", "Sports Tech"),
    TargetBoard("Genius Sports (Second Spectrum)", "greenhouse", "geniussports", "Multi-Sport", "Sports Tech"),
    TargetBoard("Hudl", "greenhouse", "hudl", "Multi-Sport", "Sports Tech"),
    TargetBoard("Catapult Sports", "greenhouse", "catapultsports", "Multi-Sport", "Sports Tech"),

    # --- Sportsbooks, Fantasy & Sports Markets ---
    TargetBoard("FanDuel", "greenhouse", "fanduel", "Multi-Sport", "Sports Betting"),
    TargetBoard("PrizePicks", "greenhouse", "prizepicks", "Multi-Sport", "Sports Betting"),
    TargetBoard("Underdog Fantasy", "greenhouse", "underdog", "Multi-Sport", "Sports Betting"),
    TargetBoard("Sleeper", "ashby", "sleeper", "Multi-Sport", "Sports Betting"),
    TargetBoard("Kalshi", "greenhouse", "kalshi", "Multi-Sport", "Sports Betting"),
    TargetBoard("Fanatics Collectibles", "greenhouse", "fanaticscollectibles", "Multi-Sport", "League/Media"),
]

# TeamWork Online search queries (captures NBA, NFL, NHL, MLB, MLS, WNBA front offices)
TEAMWORK_SEARCH_QUERIES: List[str] = [
    "Data Scientist",
    "Quantitative Analyst",
    "Baseball Analytics",
    "Basketball Analytics",
    "Football Analytics",
    "Hockey Analytics",
    "Analytics Engineer",
    "Biomechanics",
    "Systems Developer",
]


# =============================================================================
# KEYWORD CLUSTERS & CLASSIFICATION RULES
# =============================================================================
ROLE_CATEGORY_KEYWORDS: Dict[str, List[str]] = {
    "Modeling & R&D": [
        "data scientist", "data science", "quantitative analyst", "quantitative researcher",
        "quant analyst", "research and development", "r&d", "applied scientist",
        "decision scientist", "statistical analyst", "statistician", "predictive modeling",
        "baseball analytics", "basketball analytics", "football analytics",
        "hockey analytics", "soccer analytics", "sports analytics", "strategy & analytics",
        "strategy and analytics", "player evaluation", "on-field strategy",
        "pitching analyst", "hitting analyst", "scouting analyst", "machine learning",
        "ai scientist", "ml scientist",
    ],
    "Systems & Data Eng": [
        "baseball systems", "basketball systems", "football systems", "hockey systems",
        "systems developer", "systems engineer", "analytics engineer", "data engineer",
        "machine learning engineer", "mlops", "data architect", "software engineer",
        "full stack", "backend engineer", "platform engineer", "core video & data",
    ],
    "CV & Biomechanics": [
        "computer vision", "biomechanics", "biomechanist", "tracking data",
        "spatial", "kinematics", "performance science", "sport science",
        "sports science", "imaging engineer", "optical tracking",
    ],
    "Sports Betting & Quant": [
        "pricing analyst", "trading quant", "sportsbook", "odds", "sports modeling",
        "sports operations engineer", "risk & trading", "quantitative trading",
    ],
}

# Flatten positive keywords for quick matching
ALL_INCLUDE_KEYWORDS: List[str] = [
    kw for kws in ROLE_CATEGORY_KEYWORDS.values() for kw in kws
]

# Roles to exclude by default (non-technical, sales/business ops, or Jan/Feb seasonal tracks)
DEFAULT_EXCLUDE_KEYWORDS: List[str] = [
    "fellow", "fellowship", "intern", "internship", "seasonal", "trainee", "co-op",
    "part-time", "part time", "video coordinator", "video assistant", "clubhouse",
    "ticket", "account executive", "sales", "recruiter", "hr ", "human resources",
    "legal", "counsel", "chef", "culinary", "facilities", "security", "usher",
    "athletic trainer", "physical therapist", "massage", "marketing", "social media",
    "content curator", "customer success", "customer support", "finops", "payroll",
    "accountant", "accounting", "tax", "compliance", "vip account",
]

# Keywords to drop from exclusion list if user passes --include-fellowships
FELLOWSHIP_WORDS = {"fellow", "fellowship", "intern", "internship", "seasonal", "trainee", "co-op"}

# Sports-specific keywords used to infer sport on multi-sport boards
SPORT_DETECTION_PATTERNS: Dict[str, List[str]] = {
    "MLB": [r"\bmlb\b", r"\bbaseball\b", r"\bpitching\b", r"\bhitting\b", r"\bstatcast\b", r"\btrackman\b"],
    "NBA": [r"\bnba\b", r"\bwnba\b", r"\bbasketball\b", r"\bg league\b"],
    "NFL": [r"\bnfl\b", r"\bamerican football\b", r"\bfootball ops\b", r"\bfootball analytics\b", r"\bquarterback\b"],
    "NHL": [r"\bnhl\b", r"\bhockey\b", r"\bice hockey\b"],
    "Soccer": [r"\bmls\b", r"\bsoccer\b", r"\bpremier league\b", r"\bfifa\b", r"\buefa\b"],
}


# =============================================================================
# DATA MODEL
# =============================================================================
@dataclass
class JobPosting:
    job_id: str
    organization: str
    sport: str
    sector: str
    ats_source: str
    title: str
    department: str
    location: str
    work_type: str
    role_category: str
    salary_range: str
    start_date_signal: str
    matched_keywords: str
    url: str
    published_at: str
    description: str
    first_seen: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    last_seen: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


# =============================================================================
# TEXT CLEANING & ENRICHMENT UTILITIES
# =============================================================================
def create_http_session() -> requests.Session:
    """Create a requests session with clean browser-like headers."""
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/128.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/html;q=0.9, */*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    })
    return session


def strip_html(raw_html: str) -> str:
    """Convert raw/escaped HTML job descriptions into clean, readable plain text."""
    if not raw_html:
        return ""
    unescaped = html.unescape(raw_html)
    soup = BeautifulSoup(unescaped, "html.parser")
    text = soup.get_text(separator=" ")
    return re.sub(r"\s+", " ", text).strip()


def evaluate_title_match(
    title: str,
    department: str,
    include_fellowships: bool = False,
) -> Tuple[bool, str, List[str]]:
    """
    Check whether a job title/department matches our target analytics criteria.
    Returns: (is_match, role_category, matched_keywords)
    """
    title_l = title.lower()
    dept_l = (department or "").lower()
    combined = f"{title_l} | {dept_l}"

    # 1. Apply exclusion filters against the title first
    active_excludes = (
        [w for w in DEFAULT_EXCLUDE_KEYWORDS if w not in FELLOWSHIP_WORDS]
        if include_fellowships
        else DEFAULT_EXCLUDE_KEYWORDS
    )
    for bad in active_excludes:
        if bad in title_l:
            return False, "", []

    # 2. Match against positive role clusters
    matched: List[str] = []
    best_category = ""
    best_count = 0

    for category, keywords in ROLE_CATEGORY_KEYWORDS.items():
        hits = [kw for kw in keywords if kw in title_l]
        if hits:
            matched.extend(hits)
            if len(hits) > best_count:
                best_count = len(hits)
                best_category = category

    # 3. Secondary check: generic "Analyst" or "Engineer" inside a sports R&D/Analytics department
    if not matched:
        is_generic_tech = any(
            w in title_l for w in ("analyst", "scientist", "developer", "engineer", "modeler")
        )
        is_analytics_dept = any(
            d in dept_l for d in ("analytics", "r&d", "research", "data", "baseball operations", "basketball operations", "football operations")
        )
        if is_generic_tech and is_analytics_dept:
            matched.append("dept-match")
            best_category = "Modeling & R&D" if "analyst" in title_l or "scientist" in title_l else "Systems & Data Eng"

    # Prevent pure corporate/IT software roles at large sportsbooks unless clearly data/sports/ML
    if matched and best_category == "Systems & Data Eng":
        if "analyst" not in combined and not any(
            k in combined for k in (
                "data", "machine learning", "ml", "ai", "baseball", "basketball",
                "football", "hockey", "sports", "video", "tracking", "analytics", "systems",
            )
        ):
            return False, "", []

    if matched:
        unique_hits = sorted(set(matched))
        return True, best_category, unique_hits

    return False, "", []


def infer_sport(default_sport: str, title: str, department: str, description: str, url: str = "") -> str:
    """Detect the specific sport from URL, title, department, or description."""
    if default_sport and default_sport != "Multi-Sport":
        return default_sport

    # Check URL path hints (especially helpful for TeamWork Online)
    url_l = url.lower()
    if "/baseball-jobs/" in url_l:
        return "MLB"
    if "/basketball-jobs/" in url_l:
        return "NBA"
    if "/football-jobs/" in url_l:
        return "NFL"
    if "/hockey-jobs/" in url_l:
        return "NHL"
    if "/soccer-jobs/" in url_l:
        return "Soccer"

    # Check title and department first (higher precision than full description)
    header_text = f"{title} {department}".lower()
    hits = []
    for sport, patterns in SPORT_DETECTION_PATTERNS.items():
        if any(re.search(pat, header_text) for pat in patterns):
            hits.append(sport)
    if len(hits) == 1:
        return hits[0]
    if len(hits) > 1:
        return "Multi-Sport"

    # Fallback: scan description snippet
    desc_l = (description or "")[:1500].lower()
    desc_hits = [
        sport
        for sport, patterns in SPORT_DETECTION_PATTERNS.items()
        if any(re.search(pat, desc_l) for pat in patterns)
    ]
    if len(desc_hits) == 1:
        return desc_hits[0]
    return "Multi-Sport"


def detect_work_type(location: str, description: str, is_remote_flag: Optional[bool] = None) -> str:
    """Classify work arrangement as Remote, Hybrid, or On-site."""
    if is_remote_flag is True:
        return "Remote"
    combined = f"{location} {(description or '')[:1000]}".lower()
    if "remote" in location.lower() or "fully remote" in combined or "100% remote" in combined:
        return "Remote"
    if "hybrid" in combined:
        return "Hybrid"
    if "on-site" in combined or "onsite" in combined or "in-office" in combined or "relocate" in combined:
        return "On-site"
    return "Unspecified"


def extract_salary_range(description: str, explicit_summary: str = "") -> str:
    """Extract compensation range from structured metadata or job description text."""
    if explicit_summary:
        return explicit_summary.strip()

    if not description:
        return ""

    # Match patterns like "$60,000 - $125,000", "$115,000–$145,000", or "$120k - $150k"
    range_pattern = re.compile(
        r"\$\s?\d{2,3}(?:,\d{3}|\.\d+)?\s?[kK]?\s*(?:-|–|—|to)\s*\$\s?\d{2,3}(?:,\d{3}|\.\d+)?\s?[kK]?"
    )
    match = range_pattern.search(description)
    if match:
        return re.sub(r"\s+", " ", match.group(0)).strip()

    # Fallback: single salary figure (e.g., "$145K" or "$110,000")
    single_pattern = re.compile(r"\$\s?\d{2,3}(?:,\d{3}|[kK])\b")
    match_single = single_pattern.search(description)
    if match_single:
        return match_single.group(0).strip()

    return ""


def detect_start_date_signal(title: str, description: str) -> str:
    """
    Highlight timing signals specifically relevant to a June/July Master's graduation.
    """
    text = f"{title} {description}".lower()
    signals: List[str] = []

    if re.search(r"summer\s*202[6-8]|new\s*grad|recent\s*grad|june\s*202[6-8]|july\s*202[6-8]", text):
        signals.append("Summer/New-Grad Fit")
    if re.search(r"flexible\s+(on\s+)?start\s+date|start\s+date\s+is\s+flexible", text):
        signals.append("Flexible Start")
    if re.search(r"part-time/seasonal|spring\s+training|january\s+202[6-8]|february\s+202[6-8]", text):
        signals.append("Check Start Date (Early/Seasonal)")

    return " | ".join(signals) if signals else "Rolling / Standard"


# =============================================================================
# ATS & JOB BOARD FETCHERS
# =============================================================================
def fetch_greenhouse(
    session: requests.Session,
    target: TargetBoard,
    include_fellowships: bool,
) -> List[JobPosting]:
    """Fetch and filter jobs from a Greenhouse public JSON board."""
    api_url = f"https://boards-api.greenhouse.io/v1/boards/{target.token}/jobs?content=true"
    postings: List[JobPosting] = []

    try:
        resp = session.get(api_url, timeout=20)
        if resp.status_code == 404:
            logger.warning("Greenhouse board '%s' (%s) returned 404. Token may have changed.", target.organization, target.token)
            return postings
        resp.raise_for_status()
        jobs = resp.json().get("jobs", [])
    except Exception as exc:
        logger.error("Failed Greenhouse fetch for %s: %s", target.organization, exc)
        return postings

    for job in jobs:
        title = (job.get("title") or "").strip()
        depts = [d.get("name", "") for d in (job.get("departments") or []) if d.get("name")]
        dept_str = ", ".join(depts)

        is_match, category, hits = evaluate_title_match(title, dept_str, include_fellowships)
        if not is_match:
            continue

        desc = strip_html(job.get("content", ""))
        location = (job.get("location") or {}).get("name", "") or "Unspecified"
        job_url = job.get("absolute_url") or f"https://job-boards.greenhouse.io/{target.token}/jobs/{job.get('id')}"
        published = job.get("first_published") or job.get("updated_at") or ""

        postings.append(
            JobPosting(
                job_id=f"gh_{target.token}_{job.get('id')}",
                organization=target.organization,
                sport=infer_sport(target.default_sport, title, dept_str, desc, job_url),
                sector=target.sector,
                ats_source="greenhouse",
                title=title,
                department=dept_str,
                location=location,
                work_type=detect_work_type(location, desc),
                role_category=category,
                salary_range=extract_salary_range(desc),
                start_date_signal=detect_start_date_signal(title, desc),
                matched_keywords=", ".join(hits),
                url=job_url,
                published_at=published[:10] if published else "",
                description=desc,
            )
        )

    logger.info("Greenhouse | %-34s | %d total -> %d matched", target.organization, len(jobs), len(postings))
    return postings


def fetch_lever(
    session: requests.Session,
    target: TargetBoard,
    include_fellowships: bool,
) -> List[JobPosting]:
    """Fetch and filter jobs from a Lever public JSON board."""
    api_url = f"https://api.lever.co/v0/postings/{target.token}?mode=json"
    postings: List[JobPosting] = []

    try:
        resp = session.get(api_url, timeout=20)
        if resp.status_code == 404:
            logger.warning("Lever board '%s' (%s) returned 404.", target.organization, target.token)
            return postings
        resp.raise_for_status()
        jobs = resp.json()
        if not isinstance(jobs, list):
            return postings
    except Exception as exc:
        logger.error("Failed Lever fetch for %s: %s", target.organization, exc)
        return postings

    for job in jobs:
        title = (job.get("text") or "").strip()
        cats = job.get("categories") or {}
        dept_parts = [cats.get("department", ""), cats.get("team", "")]
        dept_str = " / ".join(p for p in dept_parts if p)

        is_match, category, hits = evaluate_title_match(title, dept_str, include_fellowships)
        if not is_match:
            continue

        # Combine main description, bulleted sections, and additional text
        sections = [job.get("descriptionPlain") or strip_html(job.get("description", ""))]
        for lst in job.get("lists") or []:
            sections.append(f"{lst.get('text', '')}: {strip_html(lst.get('content', ''))}")
        sections.append(job.get("additionalPlain") or "")
        desc = re.sub(r"\s+", " ", " ".join(s for s in sections if s)).strip()

        location = cats.get("location") or "Unspecified"
        workplace_type = (job.get("workplaceType") or "").lower()
        is_remote = True if workplace_type == "remote" else None

        created_ms = job.get("createdAt")
        published = ""
        if isinstance(created_ms, (int, float)):
            published = datetime.fromtimestamp(created_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")

        job_url = job.get("hostedUrl") or f"https://jobs.lever.co/{target.token}/{job.get('id')}"

        postings.append(
            JobPosting(
                job_id=f"lever_{target.token}_{job.get('id')}",
                organization=target.organization,
                sport=infer_sport(target.default_sport, title, dept_str, desc, job_url),
                sector=target.sector,
                ats_source="lever",
                title=title,
                department=dept_str,
                location=location,
                work_type=detect_work_type(location, desc, is_remote_flag=is_remote),
                role_category=category,
                salary_range=extract_salary_range(desc),
                start_date_signal=detect_start_date_signal(title, desc),
                matched_keywords=", ".join(hits),
                url=job_url,
                published_at=published,
                description=desc,
            )
        )

    logger.info("Lever      | %-34s | %d total -> %d matched", target.organization, len(jobs), len(postings))
    return postings


def fetch_ashby(
    session: requests.Session,
    target: TargetBoard,
    include_fellowships: bool,
) -> List[JobPosting]:
    """Fetch and filter jobs from an Ashby public JSON job board."""
    api_url = f"https://api.ashbyhq.com/posting-api/job-board/{target.token}?includeCompensation=true"
    postings: List[JobPosting] = []

    try:
        resp = session.get(api_url, timeout=20)
        if resp.status_code == 404:
            logger.warning("Ashby board '%s' (%s) returned 404.", target.organization, target.token)
            return postings
        resp.raise_for_status()
        jobs = resp.json().get("jobs", [])
    except Exception as exc:
        logger.error("Failed Ashby fetch for %s: %s", target.organization, exc)
        return postings

    for job in jobs:
        title = (job.get("title") or "").strip()
        dept_parts = [job.get("department", ""), job.get("team", "")]
        dept_str = " / ".join(p for p in dept_parts if p)

        is_match, category, hits = evaluate_title_match(title, dept_str, include_fellowships)
        if not is_match:
            continue

        desc = (job.get("descriptionPlain") or strip_html(job.get("descriptionHtml", ""))).strip()
        location = job.get("location") or "Unspecified"
        is_remote = job.get("isRemote")
        comp_obj = job.get("compensation") or {}
        comp_summary = comp_obj.get("compensationTierSummary") or comp_obj.get("scrapeableCompensationSalarySummary") or ""
        published = (job.get("publishedAt") or "")[:10]
        job_url = job.get("jobUrl") or f"https://jobs.ashbyhq.com/{target.token}/{job.get('id')}"

        postings.append(
            JobPosting(
                job_id=f"ashby_{target.token}_{job.get('id')}",
                organization=target.organization,
                sport=infer_sport(target.default_sport, title, dept_str, desc, job_url),
                sector=target.sector,
                ats_source="ashby",
                title=title,
                department=dept_str,
                location=location,
                work_type=detect_work_type(location, desc, is_remote_flag=is_remote),
                role_category=category,
                salary_range=extract_salary_range(desc, explicit_summary=comp_summary),
                start_date_signal=detect_start_date_signal(title, desc),
                matched_keywords=", ".join(hits),
                url=job_url,
                published_at=published,
                description=desc,
            )
        )

    logger.info("Ashby      | %-34s | %d total -> %d matched", target.organization, len(jobs), len(postings))
    return postings


def fetch_teamwork_online(
    session: requests.Session,
    queries: List[str],
    include_fellowships: bool,
    fetch_details: bool = True,
) -> List[JobPosting]:
    """
    Scrape public TeamWork Online search results across NBA, NFL, NHL, MLB, MLS, and WNBA.
    Handles HTML parsing gracefully so any rate-limit or layout change won't break ATS scrapes.
    """
    base_url = "https://www.teamworkonline.com"
    discovered: Dict[str, Dict[str, str]] = {}
    postings: List[JobPosting] = []

    # Regex matching individual TeamWork Online job posting URLs (ending in -<numeric_id>)
    job_href_pattern = re.compile(r"^/[a-z0-9-]+-jobs/[a-z0-9-]+/[a-z0-9-]+/[a-z0-9-]+-(\d+)$", re.IGNORECASE)

    for q in queries:
        search_url = f"{base_url}/jobs-in-sports?employment_opportunity_search%5Bquery%5D={quote_plus(q)}"
        try:
            resp = session.get(search_url, timeout=20)
            if resp.status_code != 200:
                logger.warning("TeamWork Online query '%s' returned HTTP %d (skipping).", q, resp.status_code)
                continue

            soup = BeautifulSoup(resp.text, "html.parser")
            for link in soup.find_all("a", href=True):
                href = link["href"].split("?")[0].strip()
                m = job_href_pattern.match(href)
                if not m:
                    continue

                ext_id = m.group(1)
                if ext_id in discovered:
                    continue

                raw_title = link.get_text(" ", strip=True)
                if not raw_title or len(raw_title) < 4:
                    continue

                # Attempt to extract organization slug from URL path as clean fallback
                path_parts = href.strip("/").split("/")
                org_guess = path_parts[1].replace("-jobs", "").replace("-", " ").title() if len(path_parts) > 1 else "Pro Sports Org"

                # Look at parent container for more accurate org/location strings
                parent_text = link.parent.get_text(" | ", strip=True) if link.parent else ""
                discovered[ext_id] = {
                    "ext_id": ext_id,
                    "title": raw_title,
                    "org": org_guess,
                    "url": urljoin(base_url, href),
                    "context": parent_text,
                }

            # Polite delay between search requests
            time.sleep(0.5)
        except Exception as exc:
            logger.warning("TeamWork Online query '%s' failed: %s", q, exc)

    logger.info("TeamWork   | Discovered %d candidate URLs across %d queries", len(discovered), len(queries))

    for ext_id, item in discovered.items():
        title = item["title"]
        is_match, category, hits = evaluate_title_match(title, item["context"], include_fellowships)
        if not is_match:
            continue

        desc = ""
        location = "See Posting"
        org_name = item["org"]

        # Optionally fetch individual job page to extract full description, location, and salary
        if fetch_details:
            try:
                detail_resp = session.get(item["url"], timeout=15)
                if detail_resp.status_code == 200:
                    detail_soup = BeautifulSoup(detail_resp.text, "html.parser")
                    # Extract page title if it contains "Title - Organization | TeamWork Online"
                    if detail_soup.title and detail_soup.title.string:
                        page_t = detail_soup.title.string.split("|")[0].strip()
                        if " - " in page_t:
                            org_name = page_t.rsplit(" - ", 1)[-1].strip() or org_name

                    main_el = detail_soup.find("main") or detail_soup.find("article") or detail_soup.body
                    if main_el:
                        desc = re.sub(r"\s+", " ", main_el.get_text(" ", strip=True))
                        # Try to pull a "Location: ..." line from the description
                        loc_match = re.search(r"Location:\s*([A-Za-z0-9,\s\-\(\)]{3,60})", desc)
                        if loc_match:
                            location = loc_match.group(1).strip(" .|")
                time.sleep(0.35)
            except Exception as exc:
                logger.debug("Could not fetch TeamWork details for %s: %s", item["url"], exc)

        postings.append(
            JobPosting(
                job_id=f"teamwork_{ext_id}",
                organization=org_name,
                sport=infer_sport("Multi-Sport", title, "", desc, item["url"]),
                sector="Pro Team",
                ats_source="teamwork",
                title=title,
                department="",
                location=location,
                work_type=detect_work_type(location, desc),
                role_category=category,
                salary_range=extract_salary_range(desc),
                start_date_signal=detect_start_date_signal(title, desc),
                matched_keywords=", ".join(hits),
                url=item["url"],
                published_at="",
                description=desc[:8000],
            )
        )

    logger.info("TeamWork   | Final matched roles: %d", len(postings))
    return postings


# =============================================================================
# DATABASE PERSISTENCE (SQLite)
# =============================================================================
def init_db(db_path: Path) -> sqlite3.Connection:
    """Initialize SQLite schema for job tracking and deduplication."""
    conn = sqlite3.connect(str(db_path))
    conn.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
            job_id TEXT PRIMARY KEY,
            organization TEXT NOT NULL,
            sport TEXT NOT NULL,
            sector TEXT NOT NULL,
            ats_source TEXT NOT NULL,
            title TEXT NOT NULL,
            department TEXT,
            location TEXT,
            work_type TEXT,
            role_category TEXT,
            salary_range TEXT,
            start_date_signal TEXT,
            matched_keywords TEXT,
            url TEXT NOT NULL,
            published_at TEXT,
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL,
            is_active INTEGER DEFAULT 1,
            app_status TEXT DEFAULT 'new',
            description TEXT
        )
    """)
    conn.commit()
    return conn


def upsert_jobs(conn: sqlite3.Connection, jobs: List[JobPosting]) -> Tuple[List[JobPosting], int]:
    """
    Insert new jobs or update last_seen timestamps for existing jobs.
    Marks previously active roles not seen in this full run as inactive (closed).
    Returns: (list_of_newly_discovered_jobs, total_updated_count)
    """
    now = datetime.now(timezone.utc).isoformat()
    new_jobs: List[JobPosting] = []
    updated_count = 0
    seen_ids = set()

    for job in jobs:
        if job.job_id in seen_ids:
            continue
        seen_ids.add(job.job_id)

        existing = conn.execute(
            "SELECT job_id FROM jobs WHERE job_id = ?", (job.job_id,)
        ).fetchone()

        if existing:
            conn.execute(
                """
                UPDATE jobs
                SET last_seen = ?,
                    is_active = 1,
                    location = ?,
                    work_type = ?,
                    salary_range = CASE WHEN ? != '' THEN ? ELSE salary_range END,
                    start_date_signal = ?,
                    description = CASE WHEN length(?) > length(COALESCE(description, '')) THEN ? ELSE description END
                WHERE job_id = ?
                """,
                (
                    now,
                    job.location,
                    job.work_type,
                    job.salary_range,
                    job.salary_range,
                    job.start_date_signal,
                    job.description,
                    job.description,
                    job.job_id,
                ),
            )
            updated_count += 1
        else:
            conn.execute(
                """
                INSERT INTO jobs (
                    job_id, organization, sport, sector, ats_source, title,
                    department, location, work_type, role_category, salary_range,
                    start_date_signal, matched_keywords, url, published_at,
                    first_seen, last_seen, is_active, app_status, description
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 'new', ?)
                """,
                (
                    job.job_id, job.organization, job.sport, job.sector, job.ats_source,
                    job.title, job.department, job.location, job.work_type,
                    job.role_category, job.salary_range, job.start_date_signal,
                    job.matched_keywords, job.url, job.published_at, now, now,
                    job.description,
                ),
            )
            new_jobs.append(job)

    conn.commit()
    return new_jobs, updated_count


# =============================================================================
# EXPORTERS (CSV & INTERACTIVE HTML REPORT)
# =============================================================================
def export_csv(conn: sqlite3.Connection, csv_path: Path, sport_filter: Optional[str] = None) -> int:
    """Export active roles to a structured CSV ready for Excel, Google Sheets, or Notion."""
    query = """
        SELECT
            sport, sector, organization, title, role_category,
            location, work_type, salary_range, start_date_signal,
            published_at, first_seen, app_status, url,
            substr(description, 1, 350) as snippet
        FROM jobs
        WHERE is_active = 1
    """
    params: List[str] = []
    if sport_filter:
        query += " AND UPPER(sport) = UPPER(?)"
        params.append(sport_filter)

    query += " ORDER BY first_seen DESC, sport ASC, organization ASC"
    rows = conn.execute(query, params).fetchall()

    headers = [
        "Sport", "Sector", "Organization", "Title", "Category",
        "Location", "Work Type", "Salary Range", "Start-Date Signal",
        "Published", "First Seen", "Status", "Apply URL", "Description Snippet",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)

    return len(rows)


def export_html_report(conn: sqlite3.Connection, html_path: Path, sport_filter: Optional[str] = None) -> None:
    """Generate a self-contained, searchable HTML dashboard of all active roles."""
    query = """
        SELECT
            sport, sector, organization, title, role_category,
            location, work_type, salary_range, start_date_signal,
            published_at, first_seen, url, substr(description, 1, 400)
        FROM jobs
        WHERE is_active = 1
    """
    params: List[str] = []
    if sport_filter:
        query += " AND UPPER(sport) = UPPER(?)"
        params.append(sport_filter)
    query += " ORDER BY first_seen DESC, organization ASC"

    rows = conn.execute(query, params).fetchall()
    generated_at = datetime.now().strftime("%Y-%m-%d %H:%M")

    cards_html: List[str] = []
    for r in rows:
        (
            sport, sector, org, title, category, loc, work_type,
            salary, start_sig, pub, first_seen, url, snippet
        ) = r

        sig_class = "badge-green" if "Summer" in start_sig or "Flexible" in start_sig else (
            "badge-warn" if "Check" in start_sig else "badge-muted"
        )
        salary_html = f'<span class="badge badge-salary">{html.escape(salary)}</span>' if salary else ""
        snippet_clean = html.escape((snippet or "") + ("..." if snippet and len(snippet) >= 400 else ""))

        cards_html.append(f"""
        <article class="card" data-sport="{html.escape(sport)}" data-category="{html.escape(category)}" data-search="{html.escape(f'{org} {title} {sport} {loc} {category} {snippet}'.lower())}">
          <div class="card-top">
            <div class="badges">
              <span class="badge badge-sport">{html.escape(sport)}</span>
              <span class="badge badge-cat">{html.escape(category)}</span>
              <span class="badge {sig_class}">{html.escape(start_sig)}</span>
              {salary_html}
            </div>
            <span class="meta-date">Seen: {html.escape(first_seen[:10])}</span>
          </div>
          <h3><a href="{html.escape(url)}" target="_blank" rel="noopener noreferrer">{html.escape(title)}</a></h3>
          <p class="org-line"><strong>{html.escape(org)}</strong> &middot; {html.escape(sector)} &middot; {html.escape(loc)} ({html.escape(work_type)})</p>
          <p class="snippet">{snippet_clean}</p>
        </article>
        """)

    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Sports Analytics Job Board ({len(rows)} Active Roles)</title>
  <style>
    :root {{
      --bg: #0f172a; --card: #1e293b; --border: #334155;
      --text: #f8fafc; --muted: #94a3b8; --accent: #38bdf8;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg); color: var(--text); padding: 2rem 1.25rem; line-height: 1.5;
    }}
    .container {{ max-width: 1080px; margin: 0 auto; }}
    header {{ display: flex; flex-wrap: wrap; justify-content: space-between; align-items: baseline; gap: 1rem; margin-bottom: 1.5rem; }}
    h1 {{ margin: 0; font-size: 1.65rem; }}
    .sub {{ color: var(--muted); font-size: 0.9rem; }}
    .controls {{ display: flex; flex-wrap: wrap; gap: 0.75rem; margin-bottom: 1.5rem; }}
    input, select {{
      background: var(--card); color: var(--text); border: 1px solid var(--border);
      padding: 0.6rem 0.9rem; border-radius: 8px; font-size: 0.95rem;
    }}
    input {{ flex: 1 1 280px; }}
    .card {{
      background: var(--card); border: 1px solid var(--border); border-radius: 12px;
      padding: 1.15rem 1.35rem; margin-bottom: 1rem; transition: border-color 0.15s;
    }}
    .card:hover {{ border-color: var(--accent); }}
    .card-top {{ display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 0.5rem; margin-bottom: 0.45rem; }}
    .badges {{ display: flex; flex-wrap: wrap; gap: 0.4rem; }}
    .badge {{ font-size: 0.75rem; font-weight: 600; padding: 0.2rem 0.55rem; border-radius: 999px; }}
    .badge-sport {{ background: #1d4ed8; color: #dbeafe; }}
    .badge-cat {{ background: #334155; color: #e2e8f0; }}
    .badge-green {{ background: #065f46; color: #a7f3d0; }}
    .badge-warn {{ background: #92400e; color: #fde68a; }}
    .badge-muted {{ background: #1e293b; border: 1px solid #475569; color: #cbd5e1; }}
    .badge-salary {{ background: #3b0764; color: #e9d5ff; }}
    .meta-date {{ font-size: 0.8rem; color: var(--muted); }}
    h3 {{ margin: 0.2rem 0 0.35rem; font-size: 1.12rem; }}
    h3 a {{ color: var(--accent); text-decoration: none; }}
    h3 a:hover {{ text-decoration: underline; }}
    .org-line {{ margin: 0 0 0.5rem; font-size: 0.92rem; color: #cbd5e1; }}
    .snippet {{ margin: 0; font-size: 0.86rem; color: var(--muted); }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <h1>Sports Analytics Job Tracker</h1>
      <span class="sub">Updated {generated_at} &middot; <span id="visibleCount">{len(rows)}</span> roles shown</span>
    </header>
    <div class="controls">
      <input id="searchBox" type="text" placeholder="Search title, team, stack (e.g. Python, Hawk-Eye, NBA, Dodgers)..." />
      <select id="sportFilter">
        <option value="">All Sports</option>
        <option value="MLB">MLB</option>
        <option value="NBA">NBA</option>
        <option value="NFL">NFL</option>
        <option value="NHL">NHL</option>
        <option value="Soccer">Soccer</option>
        <option value="Multi-Sport">Multi-Sport</option>
      </select>
      <select id="catFilter">
        <option value="">All Categories</option>
        <option value="Modeling & R&D">Modeling &amp; R&amp;D</option>
        <option value="Systems & Data Eng">Systems &amp; Data Eng</option>
        <option value="CV & Biomechanics">CV &amp; Biomechanics</option>
        <option value="Sports Betting & Quant">Sports Betting &amp; Quant</option>
      </select>
    </div>
    <main id="jobList">
      {"".join(cards_html) if cards_html else "<p>No matching active jobs found yet.</p>"}
    </main>
  </div>
  <script>
    const searchBox = document.getElementById("searchBox");
    const sportFilter = document.getElementById("sportFilter");
    const catFilter = document.getElementById("catFilter");
    const cards = Array.from(document.querySelectorAll(".card"));
    const countEl = document.getElementById("visibleCount");

    function applyFilters() {{
      const q = searchBox.value.trim().toLowerCase();
      const sp = sportFilter.value;
      const cat = catFilter.value;
      let shown = 0;

      for (const card of cards) {{
        const matchQ = !q || card.dataset.search.includes(q);
        const matchSp = !sp || card.dataset.sport === sp;
        const matchCat = !cat || card.dataset.category === cat;
        const visible = matchQ && matchSp && matchCat;
        card.style.display = visible ? "" : "none";
        if (visible) shown++;
      }}
      countEl.textContent = shown;
    }}

    searchBox.addEventListener("input", applyFilters);
    sportFilter.addEventListener("change", applyFilters);
    catFilter.addEventListener("change", applyFilters);
  </script>
</body>
</html>
"""
    html_path.write_text(page, encoding="utf-8")


# =============================================================================
# ORCHESTRATOR & CLI ENTRY POINT
# =============================================================================
def run_pipeline(args: argparse.Namespace) -> None:
    """Execute all configured fetchers concurrently, persist to SQLite, and export reports."""
    session = create_http_session()
    all_jobs: List[JobPosting] = []

    def dispatch_board(board: TargetBoard) -> List[JobPosting]:
        if board.ats == "greenhouse":
            return fetch_greenhouse(session, board, args.include_fellowships)
        if board.ats == "lever":
            return fetch_lever(session, board, args.include_fellowships)
        if board.ats == "ashby":
            return fetch_ashby(session, board, args.include_fellowships)
        logger.warning("Unknown ATS type '%s' for %s", board.ats, board.organization)
        return []

    logger.info("Starting scrape across %d ATS boards...", len(TARGET_BOARDS))
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as executor:
        futures = [executor.submit(dispatch_board, board) for board in TARGET_BOARDS]
        for fut in concurrent.futures.as_completed(futures):
            try:
                all_jobs.extend(fut.result())
            except Exception as exc:
                logger.error("Worker exception: %s", exc)

    # Run TeamWork Online scraper for broad NBA / NFL / NHL / MLB / MLS coverage
    if not args.skip_teamwork:
        tw_jobs = fetch_teamwork_online(
            session,
            TEAMWORK_SEARCH_QUERIES,
            include_fellowships=args.include_fellowships,
            fetch_details=not args.fast,
        )
        all_jobs.extend(tw_jobs)

    # Save to SQLite
    db_path = Path(args.db)
    conn = init_db(db_path)
    try:
        new_jobs, updated_count = upsert_jobs(conn, all_jobs)

        csv_path = Path(args.csv)
        html_path = Path(args.html)
        exported_count = export_csv(conn, csv_path, sport_filter=args.sport)
        export_html_report(conn, html_path, sport_filter=args.sport)
    finally:
        conn.close()

    # Print clear summary to terminal
    print("\n" + "=" * 72)
    print(f"SCRAPE COMPLETE | New Roles: {len(new_jobs)} | Updated: {updated_count} | Active Exported: {exported_count}")
    print(f"Database : {db_path.resolve()}")
    print(f"CSV File : {csv_path.resolve()}")
    print(f"Dashboard: {html_path.resolve()}")
    print("=" * 72)

    if new_jobs:
        print("\nNEWLY DISCOVERED ROLES:")
        for j in new_jobs:
            sal = f" | {j.salary_range}" if j.salary_range else ""
            print(f"  [{j.sport:<11}] {j.organization} — {j.title}")
            print(f"                {j.location} ({j.work_type}) | {j.start_date_signal}{sal}")
            print(f"                {j.url}")
    else:
        print("\nNo brand-new roles since your last run. Open the HTML dashboard to browse active listings.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Scrape and organize sports analytics roles across all major leagues and sports tech."
    )
    parser.add_argument("--db", default="sports_jobs.db", help="Path to SQLite database file.")
    parser.add_argument("--csv", default="sports_analytics_jobs.csv", help="Path to output CSV file.")
    parser.add_argument("--html", default="sports_jobs_report.html", help="Path to output HTML dashboard.")
    parser.add_argument("--sport", default=None, help="Filter exported reports to a single sport (e.g., MLB, NBA, NFL, NHL).")
    parser.add_argument("--include-fellowships", action="store_true", help="Include fellowships, internships, and seasonal roles.")
    parser.add_argument("--skip-teamwork", action="store_true", help="Only query direct JSON ATS boards (fastest).")
    parser.add_argument("--fast", action="store_true", help="Skip fetching individual TeamWork Online job description pages.")
    parser.add_argument("--list-targets", action="store_true", help="List all configured ATS organizations and exit.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if args.list_targets:
        print(f"\nConfigured Direct ATS Boards ({len(TARGET_BOARDS)}):")
        for b in TARGET_BOARDS:
            print(f"  - {b.organization:<35} | {b.ats:<10} | {b.default_sport:<11} | {b.sector}")
        print(f"\nPlus TeamWork Online multi-sport search ({len(TEAMWORK_SEARCH_QUERIES)} queries across NBA/NFL/NHL/MLB/MLS/WNBA).")
        return

    run_pipeline(args)


if __name__ == "__main__":
    main()