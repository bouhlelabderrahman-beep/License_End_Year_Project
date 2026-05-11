"""
PFE 2026 - NafNaf Weekly Report DAG
Author: Bouhlel
Description: Runs every Sunday at 08:30 Tunisia time (07:30 UTC).
             Waits for daily health check, then runs report_generator.py
             via DockerOperator. After successful generation, automatically
             advances WEEKLY_END_DATE by 7 days in .env.
             If WEEKLY_END_DATE goes past month end, resets to 7th of next month.
             Schedule is read from config.yaml.
"""
import yaml
import os
import csv
import logging
import smtplib
import calendar
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.models import DagRun
from airflow.utils.state import State
from airflow.utils.session import provide_session
from datetime import datetime, timedelta, timezone, date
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
    """Writes FAILED row to job_history.csv when any task fails."""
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
                ds, ti.dag_id, ti.task_id, 'FAILED',
                ti.try_number, datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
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

@provide_session
def get_last_daily_execution(execution_date, session=None, **kwargs):
    """
    Finds the most recent successful daily run from TODAY only.
    Uses timezone-aware datetime to match Airflow's UTC stored dates.
    """
    today          = datetime.now(timezone.utc).date()
    today_midnight = datetime(today.year, today.month, today.day, tzinfo=timezone.utc)
    last_run = session.query(DagRun).filter(
        DagRun.dag_id == 'nafnaf_daily_v1',
        DagRun.state  == State.SUCCESS,
        DagRun.execution_date >= today_midnight
    ).order_by(DagRun.execution_date.desc()).first()
    if last_run:
        return last_run.execution_date
    return execution_date

def advance_weekly_end_date(**kwargs):
    """
    Advances WEEKLY_END_DATE by 7 days after each successful weekly report.

    Logic:
        2023-09-07 → 2023-09-14
        2023-09-14 → 2023-09-21
        2023-09-21 → 2023-09-28
        2023-09-28 → would be 2023-10-05 BUT past month end
                   → resets to 2023-10-07 (7th of next month)

    Stays in sync with REPORT_MONTH — when monthly advances the month,
    this function resets to the 7th of the new month automatically.
    """
    logger = logging.getLogger("airflow.task")

    env           = get_env()
    current_end   = env.get('WEEKLY_END_DATE', '')
    report_month  = int(env.get('REPORT_MONTH', '09'))
    report_year   = int(env.get('REPORT_YEAR', '2023'))

    if not current_end:
        logger.warning("WEEKLY_END_DATE not set — skipping advance")
        return

    # Parse current end date
    current_date  = datetime.strptime(current_end, '%Y-%m-%d').date()

    # Advance by 7 days
    next_date = current_date + timedelta(days=7)

    # Get last day of current report month
    last_day_of_month = calendar.monthrange(report_year, report_month)[1]
    month_end = date(report_year, report_month, last_day_of_month)

    # If next date goes past month end → reset to 7th of next month
    if next_date > month_end:
        if report_month == 12:
            next_month = 1
            next_year  = report_year + 1
        else:
            next_month = report_month + 1
            next_year  = report_year
        next_date = date(next_year, next_month, 7)
        logger.info(f"Past month end — resetting to {next_date} (7th of next month)")
    
    next_end_str = next_date.strftime('%Y-%m-%d')

    # Write back to .env directly
    with open(ENV_PATH, 'r') as f:
        lines = f.readlines()

    new_lines = []
    for line in lines:
        if line.startswith('WEEKLY_END_DATE'):
            new_lines.append(f"WEEKLY_END_DATE={next_end_str}\n")
        else:
            new_lines.append(line)

    with open(ENV_PATH, 'r+') as f:
        f.seek(0)
        f.writelines(new_lines)
        f.truncate()

    logger.info(f"WEEKLY_END_DATE advanced: {current_end} → {next_end_str}")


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

def log_weekly_to_csv(ds, **kwargs):
    """Appends weekly SUCCESS execution to job_history.csv audit trail."""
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

with DAG(
    'nafnaf_weekly_v1',
    default_args=default_args,
    description='Weekly report — waits for daily health check, runs report_generator.py, advances WEEKLY_END_DATE',
    schedule_interval=dag_cfg.get('schedule_weekly', '30 7 * * 0'),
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
        task_id='generate_weekly_report',
        image='rep:v1',
        api_version='auto',
        auto_remove=True,
        command='python report_generator.py',
        docker_url='unix://var/run/docker.sock',
        network_mode='pfe_pfe_network',
        environment={
            'DIST_INDEX':   '1',
            'DB_USER':      'root',
            'DB_PASSWORD':  '1234',
            'DB_HOST':      'pfe_mysql',
            'DB_PORT':      '3306',
            'DB_NAME':      'nafnaf_db',
        },
        mounts=[
            Mount(source='/home/bouhlel/PFE/config.yaml',
                  target='/app/config.yaml', type='bind', read_only=True),
            Mount(source='/home/bouhlel/PFE/outputs',
                  target='/app/outputs', type='bind'),
            Mount(source='/home/bouhlel/PFE/data',
                  target='/app/data', type='bind', read_only=True),
            Mount(source='/home/bouhlel/PFE/.env',
                  target='/app/.env', type='bind', read_only=True),
        ],
        mount_tmp_dir=False,
    )

    # 3. AUTO-ADVANCE: Update WEEKLY_END_DATE in .env by 7 days
    advance_date = PythonOperator(
        task_id='advance_weekly_end_date',
        python_callable=advance_weekly_end_date,
        provide_context=True
    )

    # 4. AUDIT: Log SUCCESS to job_history.csv
    task_history = PythonOperator(
        task_id='log_weekly_history',
        python_callable=log_weekly_to_csv,
        provide_context=True
    )

    # Pipeline: health check → generate report → advance date → log
    wait_for_daily >> run_report >> advance_date >> task_history