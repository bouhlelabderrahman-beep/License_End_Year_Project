# NafNaf ERP — Automated Reporting & Monitoring System
**PFE 2024-2025 | ISSAT Sousse — Licence Science Informatique**
Student: Bouhlel Abderrahmen | Host: Diva Software, Sousse

---

## Overview

A fully automated on-premise ERP reporting system that processes **16+ million rows** of sales data from a MySQL database and delivers scheduled Excel and PDF reports to stakeholders via email — with a web-based control panel for the client and a real-time monitoring dashboard for the developer.

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Apache Airflow                        │
│  Daily DAG ──► Weekly DAG ──► Monthly DAG               │
│       │              │               │                   │
│  Health check    Weekly report   Monthly report          │
└──────────────────────┬──────────────────────────────────┘
                       │ DockerOperator
                       ▼
              ┌─────────────────┐
              │  rep:v1 Image   │  report_generator.py
              │  Excel + PDF    │  Queries MySQL
              │  Email delivery │  Sends via Gmail SMTP
              └─────────────────┘
                       │
          ┌────────────┴────────────┐
          ▼                         ▼
   ┌─────────────┐         ┌──────────────┐
   │  Flask UI   │         │   Grafana    │
   │  port 5000  │         │  port 3000   │
   │  Client     │         │  Admin only  │
   └─────────────┘         └──────────────┘
```

---

## Tech Stack

| Component | Technology | Version |
|---|---|---|
| Orchestration | Apache Airflow | 2.7.1 |
| Report Engine | Python (pandas, fpdf2) | 3.10 |
| Database | MySQL | 8.0 |
| Metadata DB | PostgreSQL | 13 |
| Web UI | Flask | 3.0.3 |
| Monitoring | Grafana | 10.4.2 |
| Containerization | Docker + Docker Compose | — |
| Email | Gmail SMTP | — |

---

## Project Structure

```
PFE/
├── dags/                        # Airflow DAG files
│   ├── daily_report_test.py     # nafnaf_daily_v1
│   ├── nafnaf_weekly_summary.py # nafnaf_weekly_v1
│   ├── nafnaf_monthly_summary.py# nafnaf_monthly_v1
│   └── job_history.csv          # Pipeline audit trail
├── web_ui/                      # Flask Web UI
│   ├── app.py                   # Main Flask application
│   ├── database.py              # SQLite user management
│   ├── templates/               # HTML templates
│   └── requirements.txt
├── grafana/                     # Grafana provisioning
│   ├── provisioning/
│   │   ├── datasources/         # PostgreSQL + MySQL datasources
│   │   └── dashboards/          # Dashboard auto-provisioning
│   └── dashboards/
│       └── nafnaf_pipeline.json # Admin monitoring dashboard
├── outputs/                     # Generated reports (kept: last 10)
├── scripts/                     # Client-uploaded DAG scripts
├── sql/
│   └── DB.sql                   # Database schema
├── report_generator.py          # Report engine (built into rep:v1)
├── config.yaml                  # Business rules + schedules
├── .env                         # Secrets + period config
├── docker-compose.yml           # Full stack definition
└── dockerfile                   # rep:v1 image build
```

---

## Quick Start

### 1. Prerequisites
- Docker Desktop running
- WSL2 (Ubuntu 22.04) on Windows

### 2. Start the full stack
```bash
cd /home/bouhlel/PFE
docker compose up -d
```

### 3. Verify all containers are healthy
```bash
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Expected: 6 containers running — `pfe_mysql_container` shows `(healthy)`

### 4. Access the interfaces

| Interface | URL | Credentials |
|---|---|---|
| Flask Web UI | http://localhost:5000 | manager / manager123 |
| Airflow | http://localhost:8080 | airflow / airflow |
| Grafana | http://localhost:3000 | admin / admin123 |

---

## The 3 Airflow DAGs

### Daily DAG — `nafnaf_daily_v1`
**Schedule:** `0 5 * * *` (06:00 Tunisia time)
- `verify_mysql_connection` — checks MySQL is reachable
- `log_run_history` — appends SUCCESS to `job_history.csv`
- On failure: sends alert email + logs FAILED to CSV

### Weekly DAG — `nafnaf_weekly_v1`
**Schedule:** `0 7 * * 0` (Sunday 08:00 Tunisia time)
- `wait_for_daily_health_check` — ExternalTaskSensor waits for today's daily
- `generate_weekly_report` — runs `rep:v1` with `DIST_INDEX=1`
- `advance_weekly_end_date` — advances `WEEKLY_END_DATE` +7 days in `.env`
- `log_weekly_history` — cleanup old outputs + log to CSV

### Monthly DAG — `nafnaf_monthly_v1`
**Schedule:** `0 7 1 * *` (1st of month 08:00 Tunisia time)
- `wait_for_daily_health_check` — ExternalTaskSensor waits for today's daily
- `generate_monthly_report` — runs `rep:v1` with `DIST_INDEX=0`
- `advance_report_period` — advances `REPORT_MONTH/YEAR` + resets `WEEKLY_END_DATE` to 7th of new month
- `log_monthly_history` — cleanup old outputs + log to CSV

---

## Flask Web UI — Client Portal

**Port:** 5000 | **Login:** manager / manager123 | **Session:** 8 hours

| Page | Features |
|---|---|
| Dashboard | Pipeline status, recent reports, manual report generation |
| Monitoring | Donut chart (success rate), bar chart (runs per job), audit trail |
| Report Config | Period, language (fr/eng), formats, VAT rate, margin |
| Email Config | Subject, body, auto-generate subject toggle |
| Recipients | Add/update/delete, access level (monthly/weekly/both/none) |
| Settings | Password change, schedule config, script upload |

---

## Grafana — Admin Monitoring

**Port:** 3000 | **Login:** admin / admin123 | **Admin only — not for client**

### Dashboard panels
- Total / Successful / Failed runs (stat cards)
- Success rate gauge (red < 80% / yellow < 95% / green)
- Weekly summary (runs, failures, scripts pending, login failures)
- DAG runs over time (stacked bar chart — 90 days)
- Average task duration (horizontal bar)
- Recent failed runs table
- All runs last 30 days
- Script uploads + UI events (from `erp_events` MySQL table)

### Alert rules (fires email to developer)
| Alert | Condition |
|---|---|
| DAG Failure Alert | Any DAG fails in last 5 minutes |
| Script Upload Alert | Client uploads a script |
| Login Brute Force | 3+ failed logins in 5 minutes |
| SMTP Failure Alert | 2+ email failures in 10 minutes |
| Report Generation Failed | Any report fails in 10 minutes |

---

## Configuration

### `.env` — Secrets & period
```env
DB_USER=root
DB_PASSWORD=1234
DB_HOST=pfe_mysql
DB_PORT=3306
DB_NAME=nafnaf_db
REPORT_MONTH=09
REPORT_YEAR=2023
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=your@gmail.com
SMTP_PASSWORD=your_app_password
WEEKLY_END_DATE=2023-09-07
```

### `config.yaml` — Business rules
```yaml
business_rules:
  excluded_families: [NAF NAF]
  margin_fallback: 0.33
  vat_rate: 20.0
report_settings:
  formats: [xlsx, pdf]
  language: fr
  top_n_stores: 30
```

---

## Report Output

Reports are saved to `/home/bouhlel/PFE/outputs/` with period in filename:

| Type | Filename example |
|---|---|
| Monthly | `Monthly_Sales_C001_2023_09.xlsx` |
| Weekly | `Weekly_Sales_C001_2023_09_07.xlsx` |

- Last **10 reports per type** are kept automatically
- Both Excel and PDF generated per run
- Sent by email to configured recipients

---

## Event Logging — `erp_events` (MySQL)

All Web UI actions are logged to the `erp_events` table in `nafnaf_db` and displayed in Grafana:

| Event | Trigger |
|---|---|
| LOGIN / LOGIN_FAILED / LOGOUT | Authentication |
| REPORT_GENERATED / REPORT_FAILED | Manual generation |
| REPORT_DOWNLOADED / REPORT_PREVIEWED | File access |
| CONFIG_SAVED | Settings changes |
| SCRIPT_UPLOADED | Script upload |
| TEST_EMAIL_SENT / SMTP_FAILURE | Email test |
| PASSWORD_CHANGED | Security |
| RECIPIENT_ADDED / RECIPIENT_DELETED | Recipients management |

---

## Documentation

| File | Content |
|---|---|
| `INSTALLATION_GUIDE.md` | Full setup from scratch |
| `CONFIG_GUIDE.md` | Configuration reference |
| `README.md` | This file |