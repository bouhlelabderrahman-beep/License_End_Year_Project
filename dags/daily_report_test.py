"""
PFE 2026 - NafNaf Daily Health Check DAG
Author: Bouhlel
Description: Runs every day at 06:00 Tunisia time (05:00 UTC).
             Verifies MySQL connectivity and logs to job_history.csv.
             Acts as safety gate for weekly and monthly report jobs.
             Schedule is read from config.yaml — change it there.
"""
import yaml
import os
import csv
import logging
import smtplib
from airflow import DAG
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime, timedelta
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from dotenv import dotenv_values

CONFIG_PATH = '/opt/airflow/config.yaml'
ENV_PATH    = '/opt/airflow/.env'

def get_config():
    with open(CONFIG_PATH, 'r') as f:
        return yaml.safe_load(f)

def get_env():
    return dotenv_values(ENV_PATH)

# Read config at module level — Airflow re-reads every 30 seconds
# so schedule changes in config.yaml are picked up automatically
config    = get_config()
dag_cfg   = config.get('dag_configuration', {})
biz_rules = config.get('business_rules', {})

def send_failure_email(context):
    """Sends an email alert when any task fails."""
    try:
        env           = get_env()
        smtp_server   = env.get('SMTP_SERVER', 'smtp.gmail.com')
        smtp_port     = int(env.get('SMTP_PORT', 587))
        smtp_user     = env.get('SMTP_USER')
        smtp_password = env.get('SMTP_PASSWORD')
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
    Runs via on_failure_callback — even if downstream tasks are blocked.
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

def check_nafnaf_database():
    """
    Health check — verifies MySQL is alive and histovente has data.
    Safety gate for weekly and monthly report jobs.
    """
    logger = logging.getLogger("airflow.task")
    try:
        target_table = dag_cfg.get('target_table', 'histovente')
        vat          = biz_rules.get('vat_rate', 0)

        logger.info("--- DAILY HEALTH CHECK STARTING ---")
        logger.info(f"Owner from config:     {dag_cfg.get('owner')}")
        logger.info(f"Target table:          {target_table}")
        logger.info(f"Extraction limit:      {dag_cfg.get('extract_limit')} rows")
        logger.info(f"Excluded families:     {biz_rules.get('excluded_families')}")
        logger.info(f"VAT rate from config:  {vat}%")
        logger.info(f"Daily schedule:        {dag_cfg.get('schedule_daily', '0 5 * * *')}")

        hook   = MySqlHook(mysql_conn_id='mysql_pfe')
        result = hook.get_first(f"SELECT COUNT(*) FROM {target_table};")

        if result and result[0] > 0:
            logger.info(f"--- SUCCESS: Connection to NafNaf DB is Active! ---")
            logger.info(f"--- Total records in {target_table}: {result[0]} ---")
        else:
            raise ValueError(f"Table {target_table} is empty or unreachable.")

    except Exception as e:
        logger.error(f"FAILURE: Health check failed. Error: {str(e)}")
        raise

def log_job_to_csv(ds, **kwargs):
    """Appends execution metadata to job_history.csv audit trail."""
    path        = '/opt/airflow/dags/job_history.csv'
    file_exists = os.path.isfile(path)
    ti          = kwargs['ti']

    with open(path, 'a', newline='') as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(['Run_Date', 'DAG', 'Task', 'Status',
                             'Try_Number', 'Log_Time', 'Error'])
        writer.writerow([
            ds,
            ti.dag_id,
            ti.task_id,
            'SUCCESS',
            ti.try_number,
            datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            ''
        ])

with DAG(
    'nafnaf_daily_v1',
    default_args=default_args,
    description=dag_cfg.get('description', 'Daily MySQL health check'),
    schedule_interval=dag_cfg.get('schedule_daily', '0 5 * * *'),
    catchup=False
) as dag:

    task_verify_db = PythonOperator(
        task_id='verify_mysql_connection',
        python_callable=check_nafnaf_database
    )

    task_history = PythonOperator(
        task_id='log_run_history',
        python_callable=log_job_to_csv,
        provide_context=True,
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    task_verify_db >> task_history
