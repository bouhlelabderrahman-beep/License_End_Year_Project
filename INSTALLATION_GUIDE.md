# Installation & Setup Guide
**NafNaf ERP — Automated Reporting & Monitoring System**

---

## 1. Prerequisites

| Requirement | Minimum | Notes |
|---|---|---|
| OS | Windows 10/11 with WSL2 | Ubuntu 22.04 recommended |
| Docker Desktop | 4.x+ | Must be running before any command |
| RAM | 8GB | 16GB recommended for full stack |
| Disk space | 25GB free | 19GB database + containers + outputs |
| Internet | Required | First-time image pulls only |

---

## 2. Project Structure

```
PFE/
├── dags/                        # Airflow DAG files + job_history.csv
├── web_ui/                      # Flask Web UI (app.py, templates, static)
├── grafana/                     # Grafana provisioning files
│   ├── provisioning/
│   │   ├── datasources/         # datasources.yaml
│   │   └── dashboards/          # dashboards.yaml
│   └── dashboards/
│       └── nafnaf_pipeline.json # Admin dashboard
├── outputs/                     # Generated reports
├── scripts/                     # Client-uploaded scripts
├── sql/
│   └── DB.sql                   # Database schema + initial data
├── data/                        # Source CSV/XLSX files
├── mysql/
│   └── my.cnf                   # MySQL performance tuning
├── report_generator.py          # Report engine (built into rep:v1)
├── config.yaml                  # Business rules + email config
├── .env                         # Secrets (never commit to Git)
├── docker-compose.yml           # Full stack definition
├── dockerfile                   # rep:v1 image build
└── requirements.txt             # Python dependencies
```

---

## 3. Step-by-Step Installation

### Step 1 — Clone or copy the project
```bash
cd /home/your_user/
# Copy the PFE folder to this location
ls PFE/  # Verify the structure above is present
```

### Step 2 — Configure the `.env` file
Create `.env` in the project root:
```bash
nano /home/your_user/PFE/.env
```

Paste and fill in your values:
```env
# Database
DB_USER=root
DB_PASSWORD=1234
DB_HOST=pfe_mysql
DB_PORT=3306
DB_NAME=nafnaf_db

# Report period (start here — best demo month)
REPORT_MONTH=09
REPORT_YEAR=2023
WEEKLY_END_DATE=2023-09-07

# Gmail SMTP (use App Password — not your Gmail password)
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=your@gmail.com
SMTP_PASSWORD=xxxx xxxx xxxx xxxx
```

> **How to get a Gmail App Password:**
> Google Account → Security → 2-Step Verification → App passwords → Create

### Step 3 — Configure `config.yaml`
The file is already set up. Verify the key values:
```bash
cat /home/your_user/PFE/config.yaml
```

Key sections:
```yaml
business_rules:
  excluded_families: [NAF NAF]
  margin_fallback: 0.33
  vat_rate: 20.0
report_settings:
  formats: [xlsx, pdf]
  language: fr          # or eng
  top_n_stores: 30
```

### Step 4 — Fix Docker socket permissions (WSL2 only)
This is required on every WSL2 session. Make it permanent:
```bash
# Add to sudoers (run once)
sudo visudo
# Add this line at the bottom:
# your_user ALL=(ALL) NOPASSWD: /bin/chmod 666 /var/run/docker.sock

# Add to .bashrc (run once)
echo 'sudo chmod 666 /var/run/docker.sock' >> ~/.bashrc
source ~/.bashrc
```

### Step 5 — Initialize Airflow database
Run this once before the first launch:
```bash
cd /home/your_user/PFE
docker compose run --rm airflow-webserver airflow db init
docker compose run --rm airflow-webserver airflow users create \
  --username airflow \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password airflow
```

### Step 6 — Build the report generator image
```bash
cd /home/your_user/PFE
docker build -t rep:v1 .
```

Verify the image was built:
```bash
docker images | grep rep
```

### Step 7 — Create the erp_events table in MySQL
Start MySQL first, then run the SQL:
```bash
docker compose up -d pfe_mysql
# Wait 30 seconds for MySQL to be healthy
docker exec -i pfe_mysql_container mysql -uroot -p1234 nafnaf_db < grafana/erp_events.sql
```

Verify:
```bash
docker exec -i pfe_mysql_container mysql -uroot -p1234 nafnaf_db \
  -e "DESCRIBE erp_events;" 2>/dev/null
```

### Step 8 — Start the full stack
```bash
cd /home/your_user/PFE
docker compose up -d
```

Wait 30 seconds, then verify all containers:
```bash
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Expected output:
```
NAMES                 STATUS                        PORTS
airflow_scheduler     Up X minutes                  8080/tcp
airflow_webserver     Up X minutes                  0.0.0.0:8080->8080/tcp
nafnaf_web_ui         Up X minutes                  0.0.0.0:5000->5000/tcp
pfe_grafana           Up X minutes                  0.0.0.0:3000->3000/tcp
postgres_airflow      Up X minutes                  5432/tcp
pfe_mysql_container   Up X minutes (healthy)        0.0.0.0:3306->3306/tcp
```

---

## 4. Access the Interfaces

| Interface | URL | Default credentials |
|---|---|---|
| Flask Web UI (client) | http://localhost:5000 | manager / manager123 |
| Airflow UI | http://localhost:8080 | airflow / airflow |
| Grafana (admin) | http://localhost:3000 | admin / admin123 |

---

## 5. First Run Checklist

After starting the stack, verify the system is working:

```bash
# 1. Check MySQL has data
docker exec -i pfe_mysql_container mysql -uroot -p1234 nafnaf_db \
  -e "SELECT COUNT(*) FROM histovente;" 2>/dev/null

# 2. Check erp_events table exists
docker exec -i pfe_mysql_container mysql -uroot -p1234 nafnaf_db \
  -e "SELECT COUNT(*) FROM erp_events;" 2>/dev/null

# 3. Check job_history CSV
cat /home/your_user/PFE/dags/job_history.csv | tail -5

# 4. Check outputs folder
ls /home/your_user/PFE/outputs/
```

Then:
- Go to **Airflow UI** → enable all 3 DAGs → trigger `nafnaf_daily_v1` manually
- Go to **Flask Web UI** → login → generate a manual report
- Go to **Grafana** → verify NafNaf Pipeline Monitor dashboard loads

---

## 6. Grafana Alert Setup (one-time)

After first launch, configure the email contact point in Grafana:

1. Go to **Alerting → Contact points → Add contact point**
   - Name: `Admin Alert`
   - Integration: Email
   - Address: your developer email
   - Save

2. Go to **Alerting → Notification policies → Edit default policy**
   - Contact point: `Admin Alert`
   - Save

3. The 5 alert rules are already provisioned:
   - DAG Failure Alert
   - Script Upload Alert
   - Login Brute Force Alert
   - SMTP Failure Alert
   - Report Generation Failed

---

## 7. Stopping and Restarting

```bash
# Stop all containers (data is preserved)
docker compose down

# Start again
docker compose up -d

# Stop and remove all data (full reset — use with caution)
docker compose down -v
```

---

## 8. Troubleshooting

| Problem | Solution |
|---|---|
| Docker socket permission denied | Run `sudo chmod 666 /var/run/docker.sock` |
| MySQL container not healthy | Wait 60s — it initializes slowly with large dataset |
| Airflow DAG not visible | Wait 30s for scheduler to parse DAGs |
| rep:v1 image not found | Run `docker build -t rep:v1 .` from project root |
| Grafana dashboard empty | Check datasource connection: Connections → Data sources → Test |
| Report not saved to outputs | Check bind mount: `docker inspect nafnaf_web_ui \| grep Binds` |
| Web UI shows old data | Restart container: `docker restart nafnaf_web_ui` |

---

## 9. Updating the Web UI

Since `app.py` is mounted as a volume, changes take effect after a restart — no rebuild needed:

```bash
# After editing web_ui/app.py or any template
docker restart nafnaf_web_ui
```

To rebuild the full web_ui image (only needed if requirements.txt changes):
```bash
docker compose build web_ui
docker compose up -d web_ui
```