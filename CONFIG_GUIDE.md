# Configuration Guide
**NafNaf ERP — Automated Reporting & Monitoring System**

---

## Overview

The system has two configuration files:

| File | Purpose | Edit when |
|---|---|---|
| `config.yaml` | Business rules, email settings, schedules | Changing VAT, language, recipients, schedules |
| `.env` | Secrets and report period | Changing passwords, SMTP, report month/year |

> **Never commit `.env` to Git** — it contains passwords and API keys.

---

## 1. `config.yaml` — Business Rules

```yaml
business_rules:
  excluded_families:        # Product families to exclude from calculations
    - NAF NAF               # Add more: - FAMILY_CODE
  margin_fallback: 0.33     # Default margin (33%) when purchase price is missing
  vat_rate: 20.0            # VAT rate in percent (20.0 = 20%)

dag_configuration:
  schedule_daily: "30 5 * * *"      # Daily: 06:30 Tunisia (UTC+1)
  schedule_weekly: "0 7 * * 0"      # Weekly: Sunday 08:00 Tunisia
  schedule_monthly: "0 7 1 * *"     # Monthly: 1st of month 08:00 Tunisia

email_notifications:
  enabled: true             # false = generate files only, no email sent

mail_distribution:
  - file_name: Monthly_Sales_C001
    email_subject: Monthly ERP Report
    email_body: Please find attached...
    auto_subject: false     # true = computer generates subject automatically
    recipients:
      - manager@company.com

  - file_name: Weekly_Sales_C001
    email_subject: Weekly ERP Report
    email_body: Please find attached the weekly report.
    auto_subject: false
    recipients:
      - manager@company.com

report_settings:
  formats: [xlsx, pdf]      # Output formats
  language: fr              # fr = French / eng = English
  top_n_stores: 30          # Stores shown in PDF table
```

---

## 2. `.env` — Secrets & Period

```env
# Database
DB_USER=root
DB_PASSWORD=1234
DB_HOST=pfe_mysql
DB_PORT=3306
DB_NAME=nafnaf_db

# Report period (auto-advances after each successful run)
REPORT_MONTH=09
REPORT_YEAR=2023
WEEKLY_END_DATE=2023-09-07

# Gmail SMTP
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=your@gmail.com
SMTP_PASSWORD=xxxx xxxx xxxx xxxx
```

> **Gmail App Password:** Google Account → Security → 2-Step Verification → App passwords

---

## 3. Common Scenarios

### Change the VAT rate
Edit `config.yaml` → `vat_rate: 20.0` → save. Takes effect on next run.

### Add a product family exclusion
Edit `config.yaml` → under `excluded_families` add `- NEW_FAMILY_CODE`

### Change report language
Edit `config.yaml` → `language: fr` or `language: eng`

### Change report schedules
Use **Flask Web UI → Settings** or edit `config.yaml` directly.
Cron format: `minute hour day_of_month month day_of_week`
Tunisia = UTC+1 (add 1 hour to UTC times)

### Change the report period manually
Edit `.env` → change `REPORT_MONTH` and `REPORT_YEAR`
> The pipeline auto-advances period after each successful run. Only change manually to reprocess a specific month.

### Switch from Gmail to Outlook
Edit `.env`:
```env
SMTP_SERVER=smtp.office365.com
SMTP_USER=your@outlook.com
SMTP_PASSWORD=your_outlook_app_password
```

### Add or remove recipients
Use **Flask Web UI → Recipients** (recommended) or edit `config.yaml` directly.

---

## 4. Airflow Pipeline Monitoring

URL: `http://localhost:8080` | Login: `airflow / airflow`

### DAG status colors
| Color | Meaning |
|---|---|
| Dark green | All tasks succeeded |
| Red | Task failed — check logs |
| Yellow | Task is retrying |
| Light green | Task is running |

### Key log phrases
- `Database ready` — MySQL connection OK
- `FINISH` — report generated successfully
- `CRITICAL` — fatal error, report not generated
- `Success criteria met` — ExternalTaskSensor found daily success

### Triggering manually
Click DAG → click the Trigger DAG button → monitor in Grid view.

> Always trigger Daily DAG before Weekly or Monthly — they wait for today's daily to succeed.

---

## 5. Job History Audit Trail

Location: `/home/bouhlel/PFE/dags/job_history.csv`

Columns: `Run_Date, DAG, Task, Status, Try_Number, Log_Time, Error`

```
2026-05-11,nafnaf_daily_v1,log_run_history,SUCCESS,1,2026-05-11 16:04:01,
2026-05-11,nafnaf_weekly_v1,log_weekly_history,SUCCESS,1,2026-05-11 16:07:03,
2026-05-11,nafnaf_monthly_v1,log_monthly_history,SUCCESS,1,2026-05-11 16:15:50,
```

View in **Flask Web UI → Monitoring** or:
```bash
tail -20 /home/bouhlel/PFE/dags/job_history.csv
```

---

## 6. Report Output Reference

Location: `/home/bouhlel/PFE/outputs/`

| Type | Filename format | Example |
|---|---|---|
| Monthly | `{file_name}_{YEAR}_{MONTH}.xlsx/pdf` | `Monthly_Sales_C001_2023_09.xlsx` |
| Weekly | `{file_name}_{YEAR}_{MONTH}_{DAY}.xlsx/pdf` | `Weekly_Sales_C001_2023_09_07.xlsx` |

- Last **10 reports per type** kept automatically
- Both Excel and PDF generated per run
- Sent by email to configured recipients

---

## 7. Grafana Admin Dashboard

URL: `http://localhost:3000` | Login: `admin / admin123`
**Admin/developer use only — not for the client.**

Dashboard auto-provisions from `grafana/dashboards/nafnaf_pipeline.json`

### Alert rules
| Alert | Condition |
|---|---|
| DAG Failure Alert | Any DAG fails in last 5 min |
| Script Upload Alert | Client uploads a script |
| Login Brute Force | 3+ failed logins in 5 min |
| SMTP Failure Alert | 2+ email failures in 10 min |
| Report Generation Failed | Report fails in 10 min |

To reset Grafana:
```bash
docker compose down grafana
docker volume rm pfe_grafana_data
docker compose up -d grafana
```

---

## 8. Security Notes

- `.env` contains passwords — never share or commit to Git
- Flask Web UI session expires after 8 hours
- Failed logins are logged to `erp_events` and monitored by Grafana
- Docker socket is exposed inside containers — restrict server access