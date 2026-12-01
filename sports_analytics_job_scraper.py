#!/usr/bin/env python3
"""
Sports Analytics Job Scraper & GitHub Repo Scaffolder
=====================================================
Automatically scrapes sports analytics, data science, ML, and R&D roles from:
  1. Greenhouse public ATS JSON APIs (leagues, teams, sports-tech, betting)
  2. Lever public ATS JSON APIs
  3. Ashby public ATS JSON APIs
  4. TeamWork Online public listings

Outputs (organized for GitHub + GitHub Pages):
  - data/jobs.db      : SQLite database for deduplication & first-seen tracking
  - data/jobs.csv     : Flat CSV export sorted by newest discoveries first
  - docs/index.html   : Interactive, searchable dashboard (GitHub Pages ready)

Usage:
  1. Scaffold GitHub repo files (README, workflow, requirements, .gitignore):
       python sports_analytics_scraper.py --init-repo
  2. Run the scraper and regenerate outputs:
       python sports_analytics_scraper.py
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import html
import json
import logging
import os
import re
import sqlite3
import sys
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import quote_plus, urljoin

# Graceful check for third-party dependencies so users get clear setup guidance
try:
    import requests
    from bs4 import BeautifulSoup
except ImportError as exc:
    sys.stderr.write(
        f"[ERROR] Missing dependency: {exc.name}\n"
        "Install required packages with:\n"
        "  pip install requests beautifulsoup4\n"
    )
    sys.exit(1)

# ---------------------------------------------------------------------------
# Configuration & Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("sports_scraper")

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
DOCS_DIR = BASE_DIR / "docs"
DB_PATH = DATA_DIR / "jobs.db"
CSV_PATH = DATA_DIR / "jobs.csv"
HTML_PATH = DOCS_DIR / "index.html"

REQUEST_TIMEOUT = 15
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/128.0.0.0 Safari/537.36"
)

# ---------------------------------------------------------------------------
# Target Organizations by ATS Platform
# Format: (ats_slug, Display Name, Sector/League)
# Note: Organizations occasionally migrate ATS providers; 404s are handled safely.
# ---------------------------------------------------------------------------

GREENHOUSE_TARGETS: List[Tuple[str, str, str]] = [
    # Major Leagues & Broadcasters
    ("mlb", "Major League Baseball (MLB)", "MLB"),
    ("nba", "National Basketball Association (NBA)", "NBA"),
    ("nfl", "National Football League (NFL)", "NFL"),
    ("nhl", "National Hockey League (NHL)", "NHL"),
    ("mlssoccer", "Major League Soccer (MLS)", "MLS"),
    # Sports Tech, Tracking, Computer Vision & Analytics Vendors
    ("geniussports", "Genius Sports", "Sports Tech"),
    ("secondspectrum", "Second Spectrum", "Sports Tech"),
    ("statsperform", "Stats Perform", "Sports Tech"),
    ("sportradar", "Sportradar", "Sports Tech"),
    ("hudl", "Hudl", "Sports Tech"),
    ("catapult", "Catapult Sports", "Sports Tech"),
    ("hawkeyeinnovations", "Hawk-Eye Innovations", "Sports Tech"),
    ("teamworks", "Teamworks", "Sports Tech"),
    ("trackman", "TrackMan", "Sports Tech"),
    ("gamechanger", "GameChanger", "Sports Tech"),
    ("kitmanlabs", "Kitman Labs", "Sports Tech"),
    ("pixellot", "Pixellot", "Sports Tech"),
    ("veotechnologies", "Veo Technologies", "Sports Tech"),
    ("rapsodo", "Rapsodo", "Sports Tech"),
    ("fanatics", "Fanatics", "Sports Tech"),
    ("topgolf", "Topgolf", "Sports Tech"),
    # Fitness Tech, Wearables & Connected Health (Strong SF / Bay Area & Remote footprint)
    ("strava", "Strava", "Fitness / Wearables"),
    ("ouraring", "Oura", "Fitness / Wearables"),
    ("tonal", "Tonal", "Fitness / Wearables"),
    ("peloton", "Peloton", "Fitness / Wearables"),
    ("zwift", "Zwift", "Fitness / Wearables"),
    ("alltrails", "AllTrails", "Fitness / Wearables"),
    ("whoop", "WHOOP", "Fitness / Wearables"),
    ("eightsleep", "Eight Sleep", "Fitness / Wearables"),
    # Live Events, Ticketing & Sports Media (Sports-Adjacent Tech)
    ("gametime", "Gametime", "Live Events / Ticketing"),
    ("seatgeek", "SeatGeek", "Live Events / Ticketing"),
    ("stubhub", "StubHub", "Live Events / Ticketing"),
    ("vividseats", "Vivid Seats", "Live Events / Ticketing"),
    ("theathletic", "The Athletic", "Sports Media"),
    ("fubo", "Fubo", "Sports Media"),
    ("dazn", "DAZN", "Sports Media"),
    ("flosports", "FloSports", "Sports Media"),
    ("overtime", "Overtime", "Sports Media"),
    ("actionnetwork", "Action Network", "Sports Media"),
    ("bettercollective", "Better Collective", "Sports Media"),
    # Sports Betting & Fantasy Operators
    ("draftkings", "DraftKings", "Betting / Gaming"),
    ("fanduel", "FanDuel", "Betting / Gaming"),
    ("prizepicks", "PrizePicks", "Betting / Gaming"),
    ("underdogfantasy", "Underdog Fantasy", "Betting / Gaming"),
    ("betmgm", "BetMGM", "Betting / Gaming"),
    ("betr", "Betr", "Betting / Gaming"),
    ("pennentertainment", "PENN Entertainment", "Betting / Gaming"),
    # Pro Clubs known to use Greenhouse (including Bay Area)
    ("sanfranciscogiants", "San Francisco Giants", "MLB"),
    ("goldenstatewarriors", "Golden State Warriors", "NBA"),
    ("sanfrancisco49ers", "San Francisco 49ers", "NFL"),
    ("sanjosesharks", "San Jose Sharks", "NHL"),
    ("bostonredsox", "Boston Red Sox", "MLB"),
    ("chicagocubs", "Chicago Cubs", "MLB"),
    ("dodgers", "Los Angeles Dodgers", "MLB"),
    ("newyorkmets", "New York Mets", "MLB"),
    ("philadelphiaphillies", "Philadelphia Phillies", "MLB"),
    ("bostonceltics", "Boston Celtics", "NBA"),
]

LEVER_TARGETS: List[Tuple[str, str, str]] = [
    ("whoop", "WHOOP", "Fitness / Wearables"),
    ("strava", "Strava", "Fitness / Wearables"),
    ("alltrails", "AllTrails", "Fitness / Wearables"),
    ("eightsleep", "Eight Sleep", "Fitness / Wearables"),
    ("hyperice", "Hyperice", "Fitness / Wearables"),
    ("therabody", "Therabody", "Fitness / Wearables"),
    ("mindbody", "Mindbody / ClassPass", "Fitness / Wearables"),
    ("swishanalytics", "Swish Analytics", "Sports Tech"),
    ("zelusanalytics", "Zelus Analytics", "Sports Tech"),
    ("kagr", "Kraft Analytics Group (KAGR)", "Sports Tech"),
    ("sorare", "Sorare", "Sports Tech"),
    ("shottracker", "ShotTracker", "Sports Tech"),
    ("swingvision", "SwingVision", "Sports Tech"),
    ("kinexon", "KINEXON", "Sports Tech"),
    ("blastmotion", "Blast Motion", "Sports Tech"),
    ("arccosgolf", "Arccos Golf", "Sports Tech"),
    ("gametime", "Gametime", "Live Events / Ticketing"),
]

ASHBY_TARGETS: List[Tuple[str, str, str]] = [
    ("kalshi", "Kalshi", "Prediction Markets"),
    ("polymarket", "Polymarket", "Prediction Markets"),
    ("sleeper", "Sleeper", "Betting / Gaming"),
    ("novig", "Novig", "Betting / Gaming"),
    ("chalkboard", "Chalkboard", "Betting / Gaming"),
    ("underdog", "Underdog", "Betting / Gaming"),
    ("splashsports", "Splash Sports", "Betting / Gaming"),
    ("rebet", "Rebet", "Betting / Gaming"),
    ("ouraring", "Oura", "Fitness / Wearables"),
    ("eightsleep", "Eight Sleep", "Fitness / Wearables"),
    ("strava", "Strava", "Fitness / Wearables"),
    ("alltrails", "AllTrails", "Fitness / Wearables"),
    ("gametime", "Gametime", "Live Events / Ticketing"),
    ("realsports", "Real Sports", "Sports Media"),
]

TEAMWORK_ONLINE_QUERIES: List[Tuple[str, str]] = [
    ("analytics", "Pro Teams / Leagues"),
    ("data scientist", "Pro Teams / Leagues"),
    ("baseball systems", "MLB"),
    ("basketball analytics", "NBA"),
    ("quantitative", "Pro Teams / Leagues"),
    ("research and development", "Pro Teams / Leagues"),
    ("machine learning", "Pro Teams / Leagues"),
    ("forward deployed", "Pro Teams / Leagues"),
    ("player projections", "MLB"),
    ("product engineering", "Pro Teams / Leagues"),
    ("computer vision", "Pro Teams / Leagues"),
]

# ---------------------------------------------------------------------------
# Keyword Filters for Technical Sports Analytics Roles
# ---------------------------------------------------------------------------

INCLUDE_KEYWORDS = [
    "data scien",
    "machine learning",
    "ml engineer",
    "mlops",
    "ai engineer",
    "artificial intelligence",
    "llm",
    "quantitative",
    "quant ",
    "analytics",
    "baseball systems",
    "baseball operations",
    "basketball systems",
    "basketball strategy",
    "football research",
    "hockey operations",
    "player projections",
    "r&d",
    "research and development",
    "research & development",
    "research scientist",
    "computer vision",
    "biomechanic",
    "kinematic",
    "telemetry",
    "sensor",
    "wearable",
    "sport scien",
    "sports scien",
    "performance science",
    "statistic",
    "predictive model",
    "data engineer",
    "analytics engineer",
    "decision science",
    "applied scientist",
    "software engineer",
    "product engineer",
    "forward deployed",
    "modeling",
    "pricing analyst",
    "trading analyst",
]

EXCLUDE_KEYWORDS = [
    "ticket sales",
    "account executive",
    "inside sales",
    "season ticket",
    "retail",
    "merchandise",
    "custodian",
    "janitor",
    "security officer",
    "guest services",
    "usher",
    "bartender",
    "cook",
    "culinary",
    "housekeeping",
    "parking",
    "social media",
    "graphic design",
    "copywriter",
    "public relations",
    "communications coordinator",
    "human resources",
    "recruiter",
    "payroll",
    "accounts payable",
    "facilities",
    "groundskeeper",
]

FELLOWSHIP_KEYWORDS = [
    "intern",
    "internship",
    "fellow",
    "fellowship",
    "seasonal",
    "associate, baseball",
    "co-op",
    "apprentice",
]


# ---------------------------------------------------------------------------
# Data Model
# ---------------------------------------------------------------------------

@dataclass
class JobPosting:
    """Normalized representation of a single job listing."""

    job_id: str
    title: str
    organization: str
    sector: str
    location: str
    url: str
    source: str
    is_fellowship: int  # 1 if internship/fellowship/seasonal, 0 if full-time
    first_seen: str     # ISO date YYYY-MM-DD
    last_seen: str      # ISO date YYYY-MM-DD


# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------

def make_job_id(source: str, organization: str, title: str, url: str) -> str:
    """Generate a deterministic SHA-256 hash ID for deduplication."""
    raw = f"{source.lower()}|{organization.lower()}|{title.lower().strip()}|{url.strip()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def is_relevant_role(title: str, department: str = "") -> bool:
    """Return True if the job title/department matches technical sports analytics."""
    combined = f"{title} {department}".lower()
    if any(bad in combined for bad in EXCLUDE_KEYWORDS):
        return False
    return any(good in combined for good in INCLUDE_KEYWORDS)


def detect_fellowship(title: str) -> int:
    """Return 1 if the title indicates an internship, fellowship, or seasonal role."""
    lowered = title.lower()
    return 1 if any(kw in lowered for kw in FELLOWSHIP_KEYWORDS) else 0


def infer_sector(text: str, default_sector: str) -> str:
    """Refine the league/sector label based on organization or title text."""
    t = text.lower()
    if any(k in t for k in ["mlb", "baseball", "red sox", "dodgers", "yankees", "giants", "cubs", "mets", "phillies", "astros", "braves", "padres", "mariners", "orioles", "rays", "guardians", "twins", "tigers", "royals", "rangers", "angels", "athletics", "rockies", "diamondbacks", "marlins", "nationals", "pirates", "reds", "brewers", "cardinals", "blue jays", "white sox"]):
        return "MLB"
    if any(k in t for k in ["nba", "wnba", "basketball", "warriors", "celtics", "lakers", "knicks", "heat", "spurs", "nuggets", "thunder", "mavs", "mavericks", "suns", "bucks", "76ers", "sixers", "clippers", "nets", "bulls", "raptors", "rockets", "grizzlies", "pelicans", "timberwolves", "kings", "blazers", "jazz", "hawks", "hornets", "magic", "wizards", "pistons", "pacers", "cavaliers"]):
        return "NBA / WNBA"
    if any(k in t for k in ["nfl", "football", "49ers", "patriots", "chiefs", "eagles", "cowboys", "ravens", "bills", "packers", "lions", "rams", "chargers", "seahawks", "bears", "vikings", "saints", "falcons", "buccaneers", "panthers", "steelers", "bengals", "browns", "texans", "colts", "jaguars", "titans", "broncos", "raiders", "dolphins", "jets", "commanders", "cardinals"]):
        return "NFL"
    if any(k in t for k in ["nhl", "hockey", "bruins", "rangers", "maple leafs", "canadiens", "blackhawks", "red wings", "penguins", "oilers", "avalanche", "kraken", "sharks", "knights"]):
        return "NHL"
    if any(k in t for k in ["mls", "soccer", "nwsl", "fc ", "united"]):
        return "Soccer"
    return default_sector


def create_http_session() -> requests.Session:
    """Create a configured requests Session with consistent headers."""
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json, text/html"})
    return session


# ---------------------------------------------------------------------------
# Scrapers by Source
# ---------------------------------------------------------------------------

def scrape_greenhouse(session: requests.Session, today: str) -> List[JobPosting]:
    """Query Greenhouse's public board JSON API for each target organization."""
    jobs: List[JobPosting] = []
    for slug, org_name, default_sector in GREENHOUSE_TARGETS:
        api_url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"
        try:
            resp = session.get(api_url, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            payload = resp.json()
        except Exception as exc:
            logger.debug("Greenhouse [%s] skipped: %s", slug, exc)
            continue

        for item in payload.get("jobs", []):
            title = (item.get("title") or "").strip()
            departments = ", ".join(d.get("name", "") for d in item.get("departments", []))
            if not is_relevant_role(title, departments):
                continue

            location = (item.get("location") or {}).get("name") or "Unspecified"
            job_url = item.get("absolute_url") or f"https://boards.greenhouse.io/{slug}"
            sector = infer_sector(f"{org_name} {title}", default_sector)

            jobs.append(
                JobPosting(
                    job_id=make_job_id("greenhouse", org_name, title, job_url),
                    title=title,
                    organization=org_name,
                    sector=sector,
                    location=location.strip(),
                    url=job_url,
                    source="Greenhouse",
                    is_fellowship=detect_fellowship(title),
                    first_seen=today,
                    last_seen=today,
                )
            )
    logger.info("Greenhouse: found %d matching roles", len(jobs))
    return jobs


def scrape_lever(session: requests.Session, today: str) -> List[JobPosting]:
    """Query Lever's public postings JSON API for each target organization."""
    jobs: List[JobPosting] = []
    for slug, org_name, default_sector in LEVER_TARGETS:
        api_url = f"https://api.lever.co/v0/postings/{slug}?mode=json"
        try:
            resp = session.get(api_url, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            payload = resp.json()
            if not isinstance(payload, list):
                continue
        except Exception as exc:
            logger.debug("Lever [%s] skipped: %s", slug, exc)
            continue

        for item in payload:
            title = (item.get("text") or "").strip()
            categories = item.get("categories") or {}
            dept = f"{categories.get('department', '')} {categories.get('team', '')}"
            if not is_relevant_role(title, dept):
                continue

            location = categories.get("location") or "Unspecified"
            job_url = item.get("hostedUrl") or f"https://jobs.lever.co/{slug}"
            sector = infer_sector(f"{org_name} {title}", default_sector)

            jobs.append(
                JobPosting(
                    job_id=make_job_id("lever", org_name, title, job_url),
                    title=title,
                    organization=org_name,
                    sector=sector,
                    location=str(location).strip(),
                    url=job_url,
                    source="Lever",
                    is_fellowship=detect_fellowship(title),
                    first_seen=today,
                    last_seen=today,
                )
            )
    logger.info("Lever: found %d matching roles", len(jobs))
    return jobs


def scrape_ashby(session: requests.Session, today: str) -> List[JobPosting]:
    """Query Ashby's public job board JSON API for each target organization."""
    jobs: List[JobPosting] = []
    for slug, org_name, default_sector in ASHBY_TARGETS:
        api_url = f"https://api.ashbyhq.com/posting-api/job-board/{slug}"
        try:
            resp = session.get(api_url, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            payload = resp.json()
        except Exception as exc:
            logger.debug("Ashby [%s] skipped: %s", slug, exc)
            continue

        for item in payload.get("jobs", []):
            title = (item.get("title") or "").strip()
            dept = item.get("department") or ""
            if not is_relevant_role(title, dept):
                continue

            location = item.get("location") or "Unspecified"
            job_url = item.get("jobUrl") or f"https://jobs.ashbyhq.com/{slug}"
            sector = infer_sector(f"{org_name} {title}", default_sector)

            jobs.append(
                JobPosting(
                    job_id=make_job_id("ashby", org_name, title, job_url),
                    title=title,
                    organization=org_name,
                    sector=sector,
                    location=str(location).strip(),
                    url=job_url,
                    source="Ashby",
                    is_fellowship=detect_fellowship(title),
                    first_seen=today,
                    last_seen=today,
                )
            )
    logger.info("Ashby: found %d matching roles", len(jobs))
    return jobs


def scrape_teamwork_online(session: requests.Session, today: str) -> List[JobPosting]:
    """Scrape public search result pages from TeamWork Online."""
    jobs: List[JobPosting] = []
    seen_urls: set[str] = set()
    base_url = "https://www.teamworkonline.com"

    for query, default_sector in TEAMWORK_ONLINE_QUERIES:
        search_url = f"{base_url}/jobs-in-sports?employment_opportunity_search%5Bquery%5D={quote_plus(query)}"
        try:
            resp = session.get(search_url, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                continue
            soup = BeautifulSoup(resp.text, "html.parser")
        except Exception as exc:
            logger.debug("TeamWork Online [%s] skipped: %s", query, exc)
            continue

        # TeamWork Online lists opportunities in anchor tags containing /jobs/
        for link in soup.select("a[href*='/jobs/']"):
            href = link.get("href", "")
            if not href or "/jobs-in-sports" in href:
                continue
            full_url = urljoin(base_url, href.split("?")[0])
            if full_url in seen_urls:
                continue

            title = " ".join(link.get_text(" ", strip=True).split())
            if len(title) < 4 or not is_relevant_role(title):
                continue

            # Extract organization & location from nearby parent container if available
            container = link.find_parent(["div", "li", "article"])
            org_name = "TeamWork Online Club"
            location = "United States"
            if container:
                text_parts = [t.strip() for t in container.stripped_strings if t.strip() != title]
                if text_parts:
                    org_name = text_parts[0][:80]
                if len(text_parts) > 1:
                    location = text_parts[1][:80]

            seen_urls.add(full_url)
            sector = infer_sector(f"{org_name} {title}", default_sector)

            jobs.append(
                JobPosting(
                    job_id=make_job_id("teamwork", org_name, title, full_url),
                    title=title,
                    organization=org_name,
                    sector=sector,
                    location=location,
                    url=full_url,
                    source="TeamWork Online",
                    is_fellowship=detect_fellowship(title),
                    first_seen=today,
                    last_seen=today,
                )
            )

    logger.info("TeamWork Online: found %d matching roles", len(jobs))
    return jobs


# ---------------------------------------------------------------------------
# SQLite Storage & Deduplication
# ---------------------------------------------------------------------------

def init_database(db_path: Path) -> sqlite3.Connection:
    """Ensure data/ exists and initialize the SQLite jobs table."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS jobs (
            job_id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            organization TEXT NOT NULL,
            sector TEXT NOT NULL,
            location TEXT NOT NULL,
            url TEXT NOT NULL,
            source TEXT NOT NULL,
            is_fellowship INTEGER NOT NULL DEFAULT 0,
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1
        )
        """
    )
    conn.commit()
    return conn


def sync_jobs_to_db(conn: sqlite3.Connection, scraped: List[JobPosting], today: str) -> Tuple[int, int]:
    """
    Upsert scraped jobs into SQLite.
    - Preserves original `first_seen` date for existing jobs.
    - Marks jobs not seen in the current run as inactive (is_active = 0) if we fetched results.
    Returns (new_count, total_active_count).
    """
    # Deduplicate in-memory batch by job_id
    unique_batch: Dict[str, JobPosting] = {job.job_id: job for job in scraped}
    cur = conn.cursor()

    existing_ids = {row["job_id"] for row in cur.execute("SELECT job_id FROM jobs")}
    new_count = 0

    if unique_batch:
        cur.execute("UPDATE jobs SET is_active = 0")

    for job in unique_batch.values():
        if job.job_id in existing_ids:
            cur.execute(
                """
                UPDATE jobs
                SET title = ?, organization = ?, sector = ?, location = ?,
                    url = ?, source = ?, is_fellowship = ?, last_seen = ?, is_active = 1
                WHERE job_id = ?
                """,
                (
                    job.title,
                    job.organization,
                    job.sector,
                    job.location,
                    job.url,
                    job.source,
                    job.is_fellowship,
                    today,
                    job.job_id,
                ),
            )
        else:
            new_count += 1
            cur.execute(
                """
                INSERT INTO jobs (
                    job_id, title, organization, sector, location, url,
                    source, is_fellowship, first_seen, last_seen, is_active
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                """,
                (
                    job.job_id,
                    job.title,
                    job.organization,
                    job.sector,
                    job.location,
                    job.url,
                    job.source,
                    job.is_fellowship,
                    job.first_seen,
                    job.last_seen,
                ),
            )

    conn.commit()
    total_active = cur.execute("SELECT COUNT(*) FROM jobs WHERE is_active = 1").fetchone()[0]
    return new_count, total_active


def fetch_active_jobs(conn: sqlite3.Connection) -> List[Dict[str, object]]:
    """Fetch all active jobs sorted newest-first."""
    rows = conn.execute(
        """
        SELECT job_id, title, organization, sector, location, url,
               source, is_fellowship, first_seen, last_seen
        FROM jobs
        WHERE is_active = 1
        ORDER BY first_seen DESC, organization ASC, title ASC
        """
    ).fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# Exports: CSV & GitHub Pages HTML Dashboard
# ---------------------------------------------------------------------------

def export_csv(jobs: List[Dict[str, object]], csv_path: Path) -> None:
    """Write active jobs to data/jobs.csv."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "first_seen",
        "title",
        "organization",
        "sector",
        "location",
        "is_fellowship",
        "source",
        "url",
        "last_seen",
        "job_id",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in jobs:
            writer.writerow(row)
    logger.info("Exported %d active jobs to %s", len(jobs), csv_path)


def export_html_dashboard(jobs: List[Dict[str, object]], html_path: Path, today: str) -> None:
    """Generate a sleek, self-contained HTML dashboard in docs/index.html."""
    html_path.parent.mkdir(parents=True, exist_ok=True)
    jobs_json = json.dumps(jobs, ensure_ascii=False).replace("</", "<\\/")
    sectors = sorted({str(j["sector"]) for j in jobs})
    sectors_json = json.dumps(sectors, ensure_ascii=False)
    updated_stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Sports Analytics Job Tracker</title>
  <style>
    :root {{
      --bg: #0b0f17;
      --surface: #121826;
      --surface-hover: #192235;
      --border: #232f46;
      --text: #e6edf7;
      --muted: #93a4bd;
      --accent: #38bdf8;
      --accent-soft: rgba(56, 189, 248, 0.14);
      --green: #34d399;
      --green-soft: rgba(52, 211, 153, 0.14);
      --amber: #fbbf24;
      --amber-soft: rgba(251, 191, 36, 0.15);
    }}
    @media (prefers-color-scheme: light) {{
      :root {{
        --bg: #f6f8fb;
        --surface: #ffffff;
        --surface-hover: #f0f4fa;
        --border: #dce3ee;
        --text: #111827;
        --muted: #5b687c;
        --accent: #0284c7;
        --accent-soft: rgba(2, 132, 199, 0.10);
        --green: #059669;
        --green-soft: rgba(5, 150, 105, 0.12);
        --amber: #b45309;
        --amber-soft: rgba(180, 83, 9, 0.12);
      }}
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }}
    .wrap {{
      max-width: 1180px;
      margin: 0 auto;
      padding: 28px 20px 60px;
    }}
    header {{
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: flex-end;
      gap: 16px;
      margin-bottom: 24px;
    }}
    h1 {{
      margin: 0;
      font-size: 1.75rem;
      letter-spacing: -0.02em;
    }}
    .subtitle {{
      margin: 4px 0 0;
      color: var(--muted);
      font-size: 0.92rem;
    }}
    .stats {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
      gap: 12px;
      margin-bottom: 22px;
    }}
    .stat-card {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 14px 16px;
    }}
    .stat-label {{
      font-size: 0.78rem;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--muted);
    }}
    .stat-value {{
      font-size: 1.6rem;
      font-weight: 700;
      margin-top: 4px;
    }}
    .controls {{
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      margin-bottom: 18px;
      align-items: center;
    }}
    input[type="search"], select {{
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 10px 14px;
      font-size: 0.92rem;
      outline: none;
    }}
    input[type="search"] {{
      flex: 1 1 280px;
    }}
    input[type="search"]:focus, select:focus {{
      border-color: var(--accent);
    }}
    .toggle-btn {{
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 9px 14px;
      font-size: 0.88rem;
      cursor: pointer;
      transition: all 0.15s ease;
    }}
    .toggle-btn.active {{
      background: var(--accent-soft);
      border-color: var(--accent);
      color: var(--accent);
      font-weight: 600;
    }}
    .table-wrap {{
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 14px;
      overflow-x: auto;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 0.92rem;
    }}
    th, td {{
      text-align: left;
      padding: 13px 16px;
      border-bottom: 1px solid var(--border);
    }}
    th {{
      font-size: 0.76rem;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--muted);
      background: rgba(128, 128, 128, 0.04);
    }}
    tr:last-child td {{ border-bottom: none; }}
    tbody tr:hover {{ background: var(--surface-hover); }}
    .job-link {{
      color: var(--text);
      font-weight: 600;
      text-decoration: none;
    }}
    .job-link:hover {{ color: var(--accent); text-decoration: underline; }}
    .badge {{
      display: inline-block;
      padding: 3px 8px;
      border-radius: 999px;
      font-size: 0.74rem;
      font-weight: 600;
      white-space: nowrap;
    }}
    .badge-sector {{ background: var(--accent-soft); color: var(--accent); }}
    .badge-new {{ background: var(--green-soft); color: var(--green); margin-left: 6px; }}
    .badge-fellow {{ background: var(--amber-soft); color: var(--amber); margin-left: 6px; }}
    .apply-check {{
      cursor: pointer;
      width: 17px;
      height: 17px;
      accent-color: var(--green);
    }}
    .muted {{ color: var(--muted); font-size: 0.84rem; }}
    .empty {{
      text-align: center;
      padding: 40px 20px;
      color: var(--muted);
    }}
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>Sports Analytics Job Tracker</h1>
        <p class="subtitle">Automated daily scan across MLB, NBA, NFL, NHL, Soccer, and Sports Tech &bull; Updated {html.escape(updated_stamp)}</p>
      </div>
    </header>

    <section class="stats">
      <div class="stat-card">
        <div class="stat-label">Active Roles</div>
        <div class="stat-value" id="stat-total">0</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">New (Last 7 Days)</div>
        <div class="stat-value" id="stat-new">0</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">Showing</div>
        <div class="stat-value" id="stat-showing">0</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">Marked Applied</div>
        <div class="stat-value" id="stat-applied">0</div>
      </div>
    </section>

    <section class="controls">
      <input type="search" id="search" placeholder="Search title, team, company, or city..." />
      <select id="sector-filter">
        <option value="ALL">All Leagues &amp; Sectors</option>
      </select>
      <button class="toggle-btn" id="btn-new-only" type="button">New (7d) Only</button>
      <button class="toggle-btn" id="btn-bay-remote" type="button">SF / Bay Area / Remote</button>
      <button class="toggle-btn" id="btn-hide-fellows" type="button">Hide Internships/Fellowships</button>
      <button class="toggle-btn" id="btn-hide-applied" type="button">Hide Applied</button>
    </section>

    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th style="width: 44px;">Done</th>
            <th>Role</th>
            <th>Organization</th>
            <th>Sector</th>
            <th>Location</th>
            <th>First Seen</th>
          </tr>
        </thead>
        <tbody id="jobs-body"></tbody>
      </table>
    </div>
  </div>

  <script>
    const JOBS = {jobs_json};
    const SECTORS = {sectors_json};
    const TODAY = "{html.escape(today)}";
    const STORAGE_KEY = "sports_analytics_applied_jobs_v1";

    let appliedSet = new Set();
    try {{
      const saved = JSON.parse(localStorage.getItem(STORAGE_KEY) || "[]");
      if (Array.isArray(saved)) appliedSet = new Set(saved);
    }} catch (_) {{}}

    let newOnly = false;
    let bayRemoteOnly = false;
    let hideFellows = false;
    let hideApplied = false;

    const BAY_REMOTE_REGEX = /san francisco|\\bsf\\b|bay area|oakland|san jose|palo alto|menlo park|mountain view|redwood city|santa clara|berkeley|emeryville|san mateo|sunnyvale|remote/i;

    const sectorSelect = document.getElementById("sector-filter");
    SECTORS.forEach(sec => {{
      const opt = document.createElement("option");
      opt.value = sec;
      opt.textContent = sec;
      sectorSelect.appendChild(opt);
    }});

    function daysAgo(isoDate) {{
      const d1 = new Date(TODAY + "T00:00:00Z");
      const d2 = new Date(isoDate + "T00:00:00Z");
      return Math.round((d1 - d2) / 86400000);
    }}

    function saveApplied() {{
      try {{
        localStorage.setItem(STORAGE_KEY, JSON.stringify([...appliedSet]));
      }} catch (_) {{}}
    }}

    function escapeHtml(str) {{
      return String(str)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
    }}

    function render() {{
      const q = document.getElementById("search").value.trim().toLowerCase();
      const sector = sectorSelect.value;

      const filtered = JOBS.filter(j => {{
        const age = daysAgo(j.first_seen);
        if (sector !== "ALL" && j.sector !== sector) return false;
        if (newOnly && age > 7) return false;
        if (bayRemoteOnly && !BAY_REMOTE_REGEX.test(j.location || "")) return false;
        if (hideFellows && j.is_fellowship === 1) return false;
        if (hideApplied && appliedSet.has(j.job_id)) return false;
        if (q) {{
          const hay = `${{j.title}} ${{j.organization}} ${{j.location}} ${{j.sector}} ${{j.source}}`.toLowerCase();
          if (!hay.includes(q)) return false;
        }}
        return true;
      }});

      document.getElementById("stat-total").textContent = JOBS.length;
      document.getElementById("stat-new").textContent = JOBS.filter(j => daysAgo(j.first_seen) <= 7).length;
      document.getElementById("stat-showing").textContent = filtered.length;
      document.getElementById("stat-applied").textContent = appliedSet.size;

      const tbody = document.getElementById("jobs-body");
      if (filtered.length === 0) {{
        tbody.innerHTML = `<tr><td colspan="6" class="empty">No matching jobs found. Try clearing a filter.</td></tr>`;
        return;
      }}

      tbody.innerHTML = filtered.map(j => {{
        const isNew = daysAgo(j.first_seen) <= 7;
        const isApplied = appliedSet.has(j.job_id);
        return `
          <tr style="${{isApplied ? "opacity: 0.55;" : ""}}">
            <td>
              <input type="checkbox" class="apply-check" data-id="${{escapeHtml(j.job_id)}}" ${{isApplied ? "checked" : ""}} title="Mark as applied" />
            </td>
            <td>
              <a class="job-link" href="${{escapeHtml(j.url)}}" target="_blank" rel="noopener noreferrer">${{escapeHtml(j.title)}}</a>
              ${{isNew ? '<span class="badge badge-new">NEW</span>' : ''}}
              ${{j.is_fellowship ? '<span class="badge badge-fellow">Fellowship / Intern</span>' : ''}}
              <div class="muted">${{escapeHtml(j.source)}}</div>
            </td>
            <td>${{escapeHtml(j.organization)}}</td>
            <td><span class="badge badge-sector">${{escapeHtml(j.sector)}}</span></td>
            <td>${{escapeHtml(j.location)}}</td>
            <td class="muted">${{escapeHtml(j.first_seen)}}</td>
          </tr>
        `;
      }}).join("");

      tbody.querySelectorAll(".apply-check").forEach(cb => {{
        cb.addEventListener("change", (e) => {{
          const id = e.target.getAttribute("data-id");
          if (e.target.checked) appliedSet.add(id);
          else appliedSet.delete(id);
          saveApplied();
          render();
        }});
      }});
    }}

    document.getElementById("search").addEventListener("input", render);
    sectorSelect.addEventListener("change", render);

    document.getElementById("btn-new-only").addEventListener("click", (e) => {{
      newOnly = !newOnly;
      e.target.classList.toggle("active", newOnly);
      render();
    }});
    document.getElementById("btn-bay-remote").addEventListener("click", (e) => {{
      bayRemoteOnly = !bayRemoteOnly;
      e.target.classList.toggle("active", bayRemoteOnly);
      render();
    }});
    document.getElementById("btn-hide-fellows").addEventListener("click", (e) => {{
      hideFellows = !hideFellows;
      e.target.classList.toggle("active", hideFellows);
      render();
    }});
    document.getElementById("btn-hide-applied").addEventListener("click", (e) => {{
      hideApplied = !hideApplied;
      e.target.classList.toggle("active", hideApplied);
      render();
    }});

    render();
  </script>
</body>
</html>
"""
    html_path.write_text(page, encoding="utf-8")
    logger.info("Generated searchable dashboard at %s", html_path)


# ---------------------------------------------------------------------------
# GitHub Repository Scaffolder (--init-repo)
# ---------------------------------------------------------------------------

def scaffold_github_repo() -> None:
    """
    Generate all supporting files required for a turnkey GitHub repository:
      - requirements.txt
      - .gitignore
      - .github/workflows/daily_scrape.yml
      - README.md
    """
    files_to_create: Dict[Path, str] = {
        BASE_DIR / "requirements.txt": "requests>=2.31.0\nbeautifulsoup4>=4.12.0\n",
        BASE_DIR / ".gitignore": (
            "__pycache__/\n"
            "*.py[cod]\n"
            ".venv/\n"
            "venv/\n"
            ".DS_Store\n"
            ".env\n"
        ),
        BASE_DIR / ".github" / "workflows" / "daily_scrape.yml": """name: Daily Sports Analytics Job Scrape

on:
  schedule:
    # Runs every day at 13:00 UTC (6:00 AM PT / 9:00 AM ET)
    - cron: '0 13 * * *'
  workflow_dispatch:

permissions:
  contents: write

jobs:
  scrape:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'

      - name: Install dependencies
        run: pip install -r requirements.txt

      - name: Run job scraper
        run: python sports_analytics_scraper.py

      - name: Commit and push updated data & dashboard
        run: |
          git config user.name "github-actions[bot]"
          git config user.email "github-actions[bot]@users.noreply.github.com"
          git add data/ docs/
          git diff --staged --quiet || git commit -m "chore: update sports analytics jobs ($(date -u +'%Y-%m-%d'))"
          git push
""",
        BASE_DIR / "README.md": """# Sports Analytics Job Scraper

Automated daily tracker for sports analytics, data science, machine learning, and front-office R&D roles across MLB, NBA, NFL, NHL, Soccer, and sports-tech vendors.

## Where Outputs Are Stored
- `data/jobs.db` — SQLite database tracking `first_seen`, `last_seen`, and active status (deduplicated).
- `data/jobs.csv` — Flat spreadsheet export sorted newest-first.
- `docs/index.html` — Live, searchable dashboard ready for **GitHub Pages**.

## Quick Setup
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python sports_analytics_scraper.py
```

## Enable Free Live Dashboard (GitHub Pages)
1. Push this repo to GitHub.
2. Go to **Settings -> Pages**.
3. Under **Build and deployment**, select **Deploy from a branch**, choose `main` and `/docs`, then click **Save**.
4. GitHub Actions will automatically refresh your dashboard every morning at 6:00 AM PT.
""",
    }

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    for path, content in files_to_create.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        logger.info("Created %s", path.relative_to(BASE_DIR))

    logger.info("GitHub repository scaffolding complete! Run `python sports_analytics_scraper.py` next.")


# ---------------------------------------------------------------------------
# Main Entrypoint
# ---------------------------------------------------------------------------

def run_scraper() -> None:
    """Execute all scrapers, update SQLite, and regenerate CSV + HTML dashboard."""
    today = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    session = create_http_session()

    logger.info("Starting sports analytics job scrape for %s...", today)
    all_jobs: List[JobPosting] = []
    all_jobs.extend(scrape_greenhouse(session, today))
    all_jobs.extend(scrape_lever(session, today))
    all_jobs.extend(scrape_ashby(session, today))
    all_jobs.extend(scrape_teamwork_online(session, today))

    conn = init_database(DB_PATH)
    try:
        new_count, total_active = sync_jobs_to_db(conn, all_jobs, today)
        active_jobs = fetch_active_jobs(conn)
    finally:
        conn.close()

    export_csv(active_jobs, CSV_PATH)
    export_html_dashboard(active_jobs, HTML_PATH, today)

    logger.info(
        "Done! Discovered %d brand-new roles today (%d total active roles).",
        new_count,
        total_active,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Sports Analytics Job Scraper")
    parser.add_argument(
        "--init-repo",
        action="store_true",
        help="Scaffold GitHub repo files (README, workflow, requirements.txt, .gitignore)",
    )
    args = parser.parse_args()

    if args.init_repo:
        scaffold_github_repo()
    else:
        run_scraper()


if __name__ == "__main__":
    main()