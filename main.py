#!/usr/bin/env python3
"""
Main scheduler script that runs all scrapers every hour.
Executes scrapers sequentially and handles errors gracefully.
"""

import time
import schedule
from datetime import datetime
import sys
import traceback
import io
import os
from pathlib import Path
import notifier
import db

# Import all scraper modules
import digital_health
import contract_finder
import find_tender
import htn_co
import startups_co
import ukri
import eu_startups
import businesscloud
import htworld
import energyvoice
import marineindustrynews
import themanufacturer
import prnewswire
import ukdefencejournal
import consultancy_eu
import consultancy_uk
import erp_today
import computable_nl
import capgemini
import oracle
import deloitte
import homes_england
import bidstats
import huntingdonshire
import planning_inspectorate
import eastcambs
import greater_cambridge
import cambridge_news
import companies_house
import thedrum
import businesswire
import marketingweek
import prolificnorth
import thegrocer
import fca_news
import finextra
import cityam
import lawgazette
import datacenterdynamics
import heatmap_news
import utilitydive
import boem
import energy_gov
import sec_gov
import universitybusiness
import jisc
import ucisa
import publictechnology
import balderton
import silicon_canals
import tech_eu
import inoapps
import ey
import kpmg
import theengineer
import adsgroup
import business_live
import clearwater
import insidermedia
import privateequitywire
import rcpmag
import techcrunch
import crn
import channeldive
import bgf
import internetretailing
import globenewswire
import newswire_ca
import google_scraper
import betakit
import builtinnyc
import builtinboston
import builtincharlotte
import financialpost
import logisticsmanager
import retailgazette
import exchangewire
import martech
import harpermacleod
import scottishlegal
import brodies
import shepwedd
import burnesspaull
import scottishfinancialnews
import lindsays


class TeeStream:
    """Mirrors writes to both an original stream and a log file."""
    def __init__(self, original_stream, log_file):
        self.original = original_stream
        self.log_file = log_file

    def write(self, data):
        self.original.write(data)
        self.log_file.write(data)
        self.log_file.flush()

    def flush(self):
        self.original.flush()
        self.log_file.flush()

    def fileno(self):
        return self.original.fileno()

    def isatty(self):
        return False


# Tracks (name, status) for every scraper in the current run
_run_results: list = []


def run_scraper(scraper_name, scraper_function, scraper_module=None):
    """
    Run a single scraper with error handling and logging.
    For single-company scrapers, pass the module so the subscription
    is_active check can be performed before running.
    """
    # Check subscription status for single-company scrapers
    if scraper_module is not None:
        scraper_id = getattr(scraper_module, 'SCRAPER_ID', None)
        company_id = getattr(scraper_module, 'COMPANY_ID', None)
        if scraper_id is not None and company_id is not None:
            if not db.is_subscription_active(scraper_id, company_id):
                print(f"\n⏭️  Skipping {scraper_name} — subscription is inactive")
                _run_results.append((scraper_name, "skipped"))
                return

    print("\n" + "=" * 80)
    print(f"🚀 Starting {scraper_name}")
    print(f"⏰ Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 80)

    try:
        scraper_function()
        print(f"✅ {scraper_name} completed successfully")
        _run_results.append((scraper_name, "success"))
    except Exception as e:
        print(f"❌ {scraper_name} failed with error:")
        print(f"Error: {str(e)}")
        traceback.print_exc()
        notifier.notify_error(scraper_name, e)
        print(f"Continuing with next scraper...")
        _run_results.append((scraper_name, "failed"))

    print("=" * 80)


def run_all_scrapers():
    """
    Run all scrapers sequentially.
    """
    global _run_results
    _run_results = []

    # ── Set up log file ───────────────────────────────────────────────────────
    logs_dir = Path(__file__).parent / "logs"
    logs_dir.mkdir(exist_ok=True)
    run_ts = datetime.now().strftime('%Y-%m-%d_%H-%M-%S')
    log_path = logs_dir / f"run_{run_ts}.log"

    log_file = open(log_path, 'w', encoding='utf-8')
    original_stdout = sys.stdout
    original_stderr = sys.stderr
    sys.stdout = TeeStream(original_stdout, log_file)
    sys.stderr = TeeStream(original_stderr, log_file)
    # ─────────────────────────────────────────────────────────────────────────

    print("\n" + "🔄" * 40)
    print(f"Starting scraper run at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Log file: {log_path}")
    print("🔄" * 40 + "\n")

    start_time = time.time()

    # Load subscription statuses from DB once for the entire run
    print("🔍 Loading company-scraper subscription statuses...")
    db.load_active_subscriptions()
    print()

    # Run each scraper
    # run_scraper("Digital Health", digital_health.main, digital_health)
    # time.sleep(5)  # Small delay between scrapers
    
    run_scraper("Contract Finder", contract_finder.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Find Tender", find_tender.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("HTN.co", htn_co.main, htn_co)
    time.sleep(5)

    run_scraper("Startups.co", startups_co.main, startups_co)
    time.sleep(5)

    run_scraper("UKRI", ukri.main, ukri)
    time.sleep(5)

    run_scraper("EU-Startups", eu_startups.main, eu_startups)
    time.sleep(5)

    run_scraper("BusinessCloud", businesscloud.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("HT World", htworld.main, htworld)
    time.sleep(5)

    run_scraper("Energy Voice", energyvoice.main, energyvoice)
    time.sleep(5)

    run_scraper("Marine Industry News", marineindustrynews.main, marineindustrynews)
    time.sleep(5)

    run_scraper("The Manufacturer", themanufacturer.main, themanufacturer)
    time.sleep(5)

    run_scraper("PR Newswire UK", prnewswire.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("UK Defence Journal", ukdefencejournal.main, ukdefencejournal)
    time.sleep(5)

    run_scraper("Consultancy EU", consultancy_eu.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Consultancy UK", consultancy_uk.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("ERP Today", erp_today.main, erp_today)
    time.sleep(5)

    run_scraper("Computable NL", computable_nl.main, computable_nl)
    time.sleep(5)

    run_scraper("Capgemini", capgemini.main, capgemini)
    time.sleep(5)

    run_scraper("Oracle", oracle.main, oracle)
    time.sleep(5)

    run_scraper("Deloitte", deloitte.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Homes England", homes_england.main, homes_england)
    time.sleep(5)

    run_scraper("Bidstats", bidstats.main, bidstats)
    time.sleep(5)

    run_scraper("Huntingdonshire", huntingdonshire.main, huntingdonshire)
    time.sleep(5)

    run_scraper("Planning Inspectorate", planning_inspectorate.main, planning_inspectorate)
    time.sleep(5)

    run_scraper("East Cambs", eastcambs.main, eastcambs)
    time.sleep(5)

    # run_scraper("Greater Cambridge", greater_cambridge.main, greater_cambridge)
    # time.sleep(5)

    run_scraper("Cambridge News", cambridge_news.main, cambridge_news)
    time.sleep(5)

    run_scraper("Companies House", companies_house.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("The Drum", thedrum.main, thedrum)
    time.sleep(5)

    # run_scraper("Business Wire", businesswire.main)  # multi-company: checked internally
    # time.sleep(5)

    run_scraper("GlobeNewswire", globenewswire.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Marketing Week", marketingweek.main, marketingweek)
    time.sleep(5)

    run_scraper("Prolific North", prolificnorth.main, prolificnorth)
    time.sleep(5)

    run_scraper("The Grocer", thegrocer.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("FCA News", fca_news.main, fca_news)
    time.sleep(5)

    run_scraper("Finextra", finextra.main, finextra)
    time.sleep(5)

    run_scraper("City AM", cityam.main, cityam)
    time.sleep(5)

    run_scraper("Law Gazette", lawgazette.main, lawgazette)
    time.sleep(5)

    run_scraper("Data Center Dynamics", datacenterdynamics.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Heatmap News", heatmap_news.main, heatmap_news)
    time.sleep(5)

    run_scraper("Utility Dive", utilitydive.main, utilitydive)
    time.sleep(5)

    run_scraper("BOEM", boem.main, boem)
    time.sleep(5)

    run_scraper("Energy.gov", energy_gov.main, energy_gov)
    time.sleep(5)

    run_scraper("SEC EDGAR", sec_gov.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("University Business", universitybusiness.main)  # multi-company: checked internally
    time.sleep(5)

    # run_scraper("Jisc", jisc.main)  # multi-company: checked internally
    # time.sleep(5)

    run_scraper("UCISA", ucisa.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Public Technology", publictechnology.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Balderton", balderton.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Silicon Canals", silicon_canals.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Tech.eu", tech_eu.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Inoapps", inoapps.main, inoapps)
    time.sleep(5)

    run_scraper("EY", ey.main, ey)
    time.sleep(5)

    run_scraper("KPMG", kpmg.main, kpmg)
    time.sleep(5)

    run_scraper("The Engineer", theengineer.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("ADS Group", adsgroup.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Business Live", business_live.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Clearwater", clearwater.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Insider Media", insidermedia.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Private Equity Wire", privateequitywire.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("RCP Magazine", rcpmag.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("TechCrunch", techcrunch.main)  # multi-company: checked internally
    time.sleep(5)

    # run_scraper("CRN", crn.main)  # multi-company: checked internally
    # time.sleep(5)

    run_scraper("Channel Dive", channeldive.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("BGF", bgf.main)
    time.sleep(5)

    run_scraper("Internet Retailing", internetretailing.main)
    time.sleep(5)

    run_scraper("Newswire.ca", newswire_ca.main, newswire_ca)
    time.sleep(5)

    run_scraper("Google News", google_scraper.main, google_scraper)
    time.sleep(5)

    run_scraper("BetaKit", betakit.main, betakit)
    time.sleep(5)

    run_scraper("Built In NYC", builtinnyc.main, builtinnyc)
    time.sleep(5)

    run_scraper("Built In Boston", builtinboston.main, builtinboston)
    time.sleep(5)

    run_scraper("Built In Charlotte", builtincharlotte.main, builtincharlotte)
    time.sleep(5)

    run_scraper("Financial Post", financialpost.main, financialpost)
    time.sleep(5)

    run_scraper("Logistics Manager", logisticsmanager.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Retail Gazette", retailgazette.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("ExchangeWire", exchangewire.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("MarTech", martech.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Harper Macleod", harpermacleod.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Scottish Legal", scottishlegal.main)  # multi-company: checked internally
    time.sleep(5)

    # run_scraper("Brodies", brodies.main)  # multi-company: checked internally
    # time.sleep(5)

    run_scraper("Shepherd and Wedderburn", shepwedd.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Burness Paull", burnesspaull.main)  # multi-company: checked internally
    time.sleep(5)

    run_scraper("Scottish Financial News", scottishfinancialnews.main)  # multi-company: checked internally
    time.sleep(5)

    # run_scraper("Lindsays", lindsays.main)  # multi-company: checked internally
    # time.sleep(5)

    elapsed_time = time.time() - start_time
    minutes = int(elapsed_time // 60)
    seconds = int(elapsed_time % 60)

    print("\n" + "🎉" * 40)
    print(f"All scrapers completed!")
    print(f"Total time: {minutes}m {seconds}s")
    print(f"Next run scheduled in 1 hour")
    print("🎉" * 40 + "\n")

    # ── Flush + restore streams, then send log to Slack ──────────────────────
    sys.stdout = original_stdout
    sys.stderr = original_stderr
    log_file.flush()
    log_file.close()
    notifier.send_run_log(str(log_path), _run_results, elapsed_time)
    # ─────────────────────────────────────────────────────────────────────────


def main():
    """
    Main function that sets up the schedule and runs continuously.
    """
    print("=" * 80)
    print("📊 SCRAPER SCHEDULER STARTED")
    print("=" * 80)
    print(f"Current time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("Schedule: Every 2 hour")
    print("Press Ctrl+C to stop")
    print("=" * 80 + "\n")
    
    # Run immediately on start
    print("Running initial scrape...")
    run_all_scrapers()
    
    # Schedule to run every hour
    schedule.every(5).hours.do(run_all_scrapers)
    
    # Keep running
    try:
        while True:
            schedule.run_pending()
            time.sleep(120)  # Check every minute
    except KeyboardInterrupt:
        print("\n\n" + "=" * 80)
        print("🛑 Scheduler stopped by user")
        print("=" * 80)
        sys.exit(0)


if __name__ == "__main__":
    main()
