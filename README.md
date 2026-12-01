# Sports Analytics & Sports-Tech Job Scraper

[![Daily Sports Jobs Scrape](https://github.com/brendanw1/sports-job-scraper/actions/workflows/daily_scrape.yml/badge.svg)](https://github.com/brendanw1/sports-job-scraper/actions/workflows/daily_scrape.yml)

Automated daily aggregator for **Sports Analytics, Baseball R&D, Quantitative Modeling, ML/AI Engineering, and Sports-Tech** roles across major professional leagues (MLB, NBA, NFL, NHL, MLS, WNBA) and sports-adjacent technology companies.

**Live Searchable Dashboard:** [brendanw1.github.io/sports-job-scraper](https://brendanw1.github.io/sports-job-scraper/)

---

## What It Does
- **Multi-Source Ingestion:** Queries public ATS JSON APIs (Greenhouse, Lever, Ashby) and TeamWork Online across pro front offices, sports-tech vendors, wearables, ticketing, and sports media.
- **Technical Filtering:** Targets Data Science, Machine Learning, Quantitative Analyst, Baseball Systems/R&D, Computer Vision, Forward-Deployed Engineer, and Product Engineering roles.
- **Deduplication & History:** Persists seen postings in a local SQLite database (`sports_jobs.db`) so new listings are tracked cleanly over time.
- **Automated Daily Publishing:** Runs every morning via GitHub Actions, updates `sports_jobs.db` and `sports_analytics_jobs.csv`, and deploys the refreshed HTML dashboard to GitHub Pages.

## Repository Structure
```text
.
├── .github/workflows/daily_scrape.yml   # Scheduled daily scrape + GitHub Pages deploy
├── all_sports_analytics_job_scraper.py  # Main scraper & HTML report generator
├── docs/
│   ├── index.html                       # Live GitHub Pages dashboard
│   └── .nojekyll                        # Serves static HTML directly without Jekyll
├── sports_jobs.db                       # SQLite database for deduplication & tracking
├── sports_analytics_jobs.csv            # Flat CSV export of scraped listings
├── sports_jobs_report.html              # Latest generated HTML dashboard
└── requirements.txt                     # Python dependencies
