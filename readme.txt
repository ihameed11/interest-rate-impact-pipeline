WHO WAS HURT BY RISING INTEREST RATES?
A distributed data pipeline on US company filings (SEC) and the US policy rate (NY Fed)
Data Intensive Scalable Systems - Project, Semester 1 2026
=======================================================================================

1. WHAT THE PROJECT DOES
------------------------
Between 2022 and 2023 the US policy rate rose from near 0% to over 5%. The project asks
which listed companies were hurt most, using the annual reports (10-K) that every US
listed company files with the SEC.

  RQ1  Did the cost of debt and interest coverage change more for companies that were
       highly indebted before rates rose (2021 debt-to-assets terciles)?
  RQ2  Which sectors kept or lost profitability (net margin, ROA, ROE) as rates rose?
  RQ3  Did overall financial health weaken (liquidity, cash, Altman Z'' distress zone,
       "zombie" firms), and how do Ireland-based SEC filers compare?

Analysis covers established non-financial companies (revenue >= $100M in 2021),
fiscal years 2019-2025, split into low-rate (2019-2021), rising (2022) and
high-rate (2023-2025) periods.


2. DATASETS (3 sources, 2 of them APIs)
---------------------------------------
  a) SEC Financial Statement Data Sets - quarterly zip files, 2020 Q1 to 2026 Q3
     (27 quarters, tens of millions of reported values).
     https://www.sec.gov/dera/data/financial-statement-data-sets
  b) SEC company tickers & exchanges - JSON API, 10,399 companies.
     https://www.sec.gov/files/company_tickers_exchange.json
  c) New York Fed Effective Federal Funds Rate (EFFR) - JSON API, daily from 2019.
     https://markets.newyorkfed.org/api/rates/unsecured/effr/search.json


3. ARCHITECTURE
---------------
Everything runs as 10 Docker containers on one machine (docker-compose.yml):

  Hadoop 3.4.1   namenode, datanode1, datanode2 (HDFS, replication 2),
                 resourcemanager, nodemanager1, nodemanager2 (YARN)
  Spark 3.5.3    spark-master, spark-worker1, spark-worker2 (standalone cluster)
  PostgreSQL 16  postgres (results database)

Cloud storage: Azure Blob Storage (ADLS Gen2), containers "raw" and "processed".

Pipeline flow (run_pipeline.sh runs every step in order):

  Step 1  Ingest (Python)       APIs / SEC website  ->  Azure Blob  raw/
  Step 2  Prepare (Python)      raw zips -> num.txt files + list of 10-K filings
  Step 3  MapReduce (Python,    HDFS: keep only the 10-K values for 23 chosen tags,
          Hadoop Streaming)     latest filing wins  ->  facts.tsv  ->  Blob processed/
  Step 4  Spark (PySpark)       reads facts + companies + rates directly from Blob
                                (abfss://), builds company-year table and ratios,
                                answers RQ1-RQ3, writes each table to PostgreSQL
                                (JDBC) and to Blob processed/ as Parquet
  Step 5  Follow-up (Python)    reads PostgreSQL (SQL), difference-in-differences
                                regression, Wilcoxon tests, charts, findings.md


4. FOLDER STRUCTURE
-------------------
  run_pipeline.sh            one command that runs the whole project (Steps 0-5)
  Makefile                   short commands: make up / down / status / run / test-run
  docker-compose.yml         the 10-container cluster
  docker/                    Dockerfiles for the Hadoop and Spark images
  config/hadoop/             core-site, hdfs-site, yarn-site, mapred-site XML
  config/spark/              spark-defaults.conf (Azure connector, memory)
  .env.example               template for passwords and keys (copy to .env)
  requirements.txt           Python packages for the host machine
  src/common/                settings (config.py), Azure Blob helpers (blob.py),
                             the list of financial line items and tags (line_items.csv)
  src/ingest/                Step 1: download SEC statements, SEC companies, NY Fed rates
  src/mapreduce/             Steps 2-3: prepare inputs, mapper, reducer, job script
  src/spark/                 Step 4: company-years, ratios, RQ1, RQ2, RQ3, submit script
  analysis/                  Step 5: followup_analysis.py
  analysis/output/           figures (PNG), findings.md, exported CSV tables
  scripts/smoke_test.py      small test that HDFS, Spark and PostgreSQL talk to each other
  logs/                      one log file per pipeline run


5. HOW TO RUN
-------------
Requirements: Docker Desktop (8 GB+ memory for Docker), Python 3.10+, an Azure
storage account (Azure for Students is enough), internet access.

  1. Copy .env.example to .env and fill in:
       POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB
       AZURE_STORAGE_ACCOUNT, AZURE_STORAGE_KEY
       SEC_USER_AGENT   (your name and e-mail - the SEC requires it)
  2. Create a Python environment:
       python3 -m venv .venv
       source .venv/bin/activate
       pip install -r requirements.txt
  3. Build the images (first time only, ~10 minutes):
       docker compose build
  4. Run everything:
       ./run_pipeline.sh            (full run, ~10-15 minutes after the first download)
       ./run_pipeline.sh --test     (quick run on 2 quarters only)

Web pages while the cluster is running:
  HDFS     http://localhost:9870
  YARN     http://localhost:8088
  Spark    http://localhost:8080

Re-running is safe: files already in Azure Blob are skipped, HDFS output and
PostgreSQL tables are overwritten.


6. OUTPUT TABLES (PostgreSQL database, also Parquet in Blob processed/)
----------------------------------------------------------------------
  company_years              one row per company and fiscal year (line items + rate)
  company_ratios             financial ratios, Altman Z'', sector, flags
  rq1_interest_burden        cost of debt and interest coverage by debt group and year
  rq2_sector_profitability   profitability by sector, low vs high rate period
  rq3_financial_health       liquidity, distress and zombie share by year (all vs Ireland)
  rq3_zombie_firms           list of zombie company-years


7. NOTES
--------
  - Financial companies (SIC 6000-6799) and shell companies (SIC 6770) are excluded.
  - Ratios with tiny denominators are removed before statistical tests
    (cost of debt outside 0-25%, interest coverage outside -20 to 100),
    then values are winsorized at the 1st and 99th percentiles.
  - .env and data/ are not included in the zip/repository (they hold keys and large files).
  - Code repository: https://github.com/ihameed11/interest-rate-impact-pipeline
