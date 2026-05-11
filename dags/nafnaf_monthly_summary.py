"""
PFE 2026 - NafNaf Monthly Report DAG
Author: Bouhlel
Description: Runs on the 1st of every month at 08:30 Tunisia (07:30 UTC).
             Waits for daily health check, then runs report_generator.py.
             After successful generation, automatically advances REPORT_MONTH
             and REPORT_YEAR in .env for the next month's run.
             Schedule is read from config.yaml.
"""
import yaml
import os
import csv
import calendar
import logging
import smtplib
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.models import DagRun
from airflow.utils.state import State
from airflow.utils.session import provide_session
from datetime import datetime, timedelta, timezone
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dotenv import dotenv_values
from docker.types import Mount

CONFIG_PATH = '/opt/airflow/config.yaml'
ENV_PATH    = '/opt/airflow/.env'

def get_config():
    with open(CONFIG_PATH, 'r') as f:
        return yaml.safe_load(f)

def get_env():
    return dotenv_values(ENV_PATH)

# Read at module level — schedule updates automatically within 30 seconds
config  = get_config()
dag_cfg = config.get('dag_configuration', {})
env     = get_env()

def send_failure_email(context):
    """Sends an email alert when any task fails."""
    try:
        env_          = get_env()
        smtp_server   = env_.get('SMTP_SERVER', 'smtp.gmail.com')
        smtp_port     = int(env_.get('SMTP_PORT', 587))
        smtp_user     = env_.get('SMTP_USER')
        smtp_password = env_.get('SMTP_PASSWORD')
        if not smtp_user or not smtp_password:
            return
        ti        = context.get('task_instance')
        dag_id    = context.get('dag').dag_id
        exception = str(context.get('exception', 'Unknown error'))
        msg = MIMEMultipart()
        msg['From']    = smtp_user
        msg['To']      = smtp_user
        msg['Subject'] = f"ALERT: {dag_id}.{ti.task_id} FAILED"
        body = (
            f"Task '{ti.task_id}' in DAG '{dag_id}' has failed.\n"
            f"Execution date: {context.get('execution_date')}\n"
            f"Error: {exception}\n"
            f"Please check: http://localhost:8080"
        )
        msg.attach(MIMEText(body, 'plain'))
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)
            server.send_message(msg)
    except Exception as e:
        logging.getLogger("airflow.task").error(f"Alert email failed: {e}")

def log_failure_to_csv(context):
    """
    Writes FAILED row to job_history.csv when any task fails.
    Runs via on_failure_callback — fires for each failed task individually.

    Examples:
    - generate_monthly_report fails → writes FAILED for generate_monthly_report
    - advance_report_period fails   → writes FAILED for advance_report_period
    Each task failure is recorded independently with its own error message.
    """
    try:
        path        = '/opt/airflow/dags/job_history.csv'
        file_exists = os.path.isfile(path)
        ti          = context.get('task_instance')
        ds          = context.get('ds')
        exception   = str(context.get('exception', 'Unknown error'))

        with open(path, 'a', newline='') as f:
            writer = csv.writer(f)
            if not file_exists:
                writer.writerow(['Run_Date', 'DAG', 'Task', 'Status',
                                 'Try_Number', 'Log_Time', 'Error'])
            writer.writerow([
                ds,
                ti.dag_id,
                ti.task_id,
                'FAILED',
                ti.try_number,
                datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                exception[:200]
            ])
    except Exception as e:
        logging.getLogger("airflow.task").error(f"Failed to log to CSV: {e}")

default_args = {
    'owner':               dag_cfg.get('owner', 'bouhlel'),
    'depends_on_past':     False,
    'start_date':          datetime(2024, 1, 1),
    'retries':             1,
    'retry_delay':         timedelta(minutes=5),
    'on_failure_callback': [send_failure_email, log_failure_to_csv],
}

from datetime import timezone

@provide_session
def get_last_daily_execution(execution_date, session=None, **kwargs):
    """
    Finds the most recent successful daily run from TODAY only.
    Uses timezone-aware datetime to match Airflow's UTC stored dates.
    """
    today = datetime.now(timezone.utc).date()
    today_midnight = datetime(today.year, today.month, today.day, tzinfo=timezone.utc)

    last_run = session.query(DagRun).filter(
        DagRun.dag_id == 'nafnaf_daily_v1',
        DagRun.state  == State.SUCCESS,
        DagRun.execution_date >= today_midnight
    ).order_by(DagRun.execution_date.desc()).first()

    if last_run:
        return last_run.execution_date
    return execution_date

def advance_report_period(**kwargs):
    """
    Automatically advances REPORT_MONTH and REPORT_YEAR in .env
    after a successful monthly report generation.
    Also resets WEEKLY_END_DATE to the 7th of the new month
    so weekly reports stay in sync with the new period.

    Logic:
        April 2026   → May 2026,   WEEKLY_END_DATE → 2026-05-07
        December 2026 → January 2027, WEEKLY_END_DATE → 2027-01-07
    """
    logger = logging.getLogger("airflow.task")

    env           = get_env()
    current_month = int(env.get('REPORT_MONTH', datetime.now().strftime('%m')))
    current_year  = int(env.get('REPORT_YEAR',  datetime.now().strftime('%Y')))

    logger.info(f"Current period: {current_month:02d}/{current_year}")

    if current_month == 12:
        next_month = 1
        next_year  = current_year + 1
    else:
        next_month = current_month + 1
        next_year  = current_year

    # Reset WEEKLY_END_DATE to 7th of new month
    new_weekly_end = f"{next_year}-{str(next_month).zfill(2)}-07"

    # Read current .env content
    with open(ENV_PATH, 'r') as f:
        lines = f.readlines()

    # Replace REPORT_MONTH, REPORT_YEAR and WEEKLY_END_DATE lines
    new_lines = []
    for line in lines:
        if line.startswith('REPORT_MONTH'):
            new_lines.append(f"REPORT_MONTH={str(next_month).zfill(2)}\n")
        elif line.startswith('REPORT_YEAR'):
            new_lines.append(f"REPORT_YEAR={next_year}\n")
        elif line.startswith('WEEKLY_END_DATE'):
            new_lines.append(f"WEEKLY_END_DATE={new_weekly_end}\n")
        else:
            new_lines.append(line)

    # Write back directly — avoids set_key() temp file issue on Docker mounts
    with open(ENV_PATH, 'r+') as f:
        f.seek(0)
        f.writelines(new_lines)
        f.truncate()

    logger.info(f"Period advanced to: {next_month:02d}/{next_year}")
    logger.info(f"WEEKLY_END_DATE reset to: {new_weekly_end}")
    logger.info(f".env updated successfully")

def cleanup_old_outputs():
    """Keep only last 10 report files per type in outputs folder."""
    import glob as _glob
    outputs_dir = '/home/bouhlel/PFE/outputs'
    if not os.path.exists(outputs_dir):
        return
    for prefix in ['Monthly_Sales', 'Weekly_Sales']:
        for ext in ['.xlsx', '.pdf']:
            pattern = os.path.join(outputs_dir, f'{prefix}*{ext}')
            files   = sorted(_glob.glob(pattern), key=os.path.getmtime, reverse=True)
            for old_file in files[10:]:
                try:
                    os.remove(old_file)
                    logging.getLogger("airflow.task").info(f"Cleaned up old report: {old_file}")
                except Exception as e:
                    logging.getLogger("airflow.task").error(f"Cleanup error: {e}")

def log_monthly_to_csv(ds, **kwargs):
    """Appends monthly SUCCESS execution to job_history.csv audit trail."""
    cleanup_old_outputs()
    path        = '/opt/airflow/dags/job_history.csv'
    file_exists = os.path.isfile(path)
    ti          = kwargs['ti']
    with open(path, 'a', newline='') as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(['Run_Date', 'DAG', 'Task', 'Status',
                             'Try_Number', 'Log_Time', 'Error'])
        writer.writerow([
            ds, ti.dag_id, ti.task_id, 'SUCCESS',
            ti.try_number, datetime.now().strftime("%Y-%m-%d %H:%M:%S"), ''
        ])

# Read from .env — client can override via Web UI for historical reports
report_month = env.get('REPORT_MONTH', datetime.now().strftime('%m'))
report_year  = env.get('REPORT_YEAR',  datetime.now().strftime('%Y'))

with DAG(
    'nafnaf_monthly_v1',
    default_args=default_args,
    description='Monthly report — waits for daily health check, runs report_generator.py, advances period',
    schedule_interval=dag_cfg.get('schedule_monthly', '30 7 1 * *'),
    catchup=False
) as dag:

    # 1. SAFETY GATE: Wait for today's daily health check
    wait_for_daily = ExternalTaskSensor(
        task_id='wait_for_daily_health_check',
        external_dag_id='nafnaf_daily_v1',
        external_task_id='verify_mysql_connection',
        execution_date_fn=get_last_daily_execution,
        check_existence=True,
        allowed_states=['success'],
        poke_interval=30,
        timeout=600,
        mode='poke'
    )

    # 2. REPORT GENERATION: Run report_generator.py via DockerOperator
    run_report = DockerOperator(
        task_id='generate_monthly_report',
        image='rep:v1',
        api_version='auto',
        auto_remove=True,
        command='python report_generator.py',
        docker_url='unix://var/run/docker.sock',
        network_mode='pfe_pfe_network',
        environment={
            'DB_USER':      'root',
            'DB_PASSWORD':  '1234',
            'DB_HOST':      'pfe_mysql',
            'DB_PORT':      '3306',
            'DB_NAME':      'nafnaf_db',
            'REPORT_MONTH': report_month,
            'REPORT_YEAR':  report_year,
        },
        mounts=[
            Mount(source='/home/bouhlel/PFE/config.yaml',target='/app/config.yaml', type='bind', read_only=True),
            Mount(source='/home/bouhlel/PFE/outputs',target='/app/outputs', type='bind'),
            Mount(source='/home/bouhlel/PFE/data',target='/app/data', type='bind', read_only=True),
            Mount(source='/home/bouhlel/PFE/.env',target='/app/.env', type='bind', read_only=True),
        ],
        mount_tmp_dir=False,
    )

    # 3. AUTO-ADVANCE: Update REPORT_MONTH and REPORT_YEAR in .env
    advance_period = PythonOperator(
        task_id='advance_report_period',
        python_callable=advance_report_period,
        provide_context=True
    )

    # 4. AUDIT: Log SUCCESS to job_history.csv
    task_history = PythonOperator(
        task_id='log_monthly_history',
        python_callable=log_monthly_to_csv,
        provide_context=True
    )

    # Pipeline: health check → generate → advance period → log
    wait_for_daily >> run_report >> advance_period >> task_history