from flask import Flask, render_template, request, redirect, url_for, session, jsonify, send_file
import os, csv, yaml, glob, json
from datetime import datetime
from database import get_db, hash_password, init_db
from dotenv import dotenv_values
import pymysql

app = Flask(__name__)
app.secret_key = 'nafnaf_pfe_secret_2025'
from datetime import timedelta
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(hours=8)
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'
app.config['SESSION_COOKIE_HTTPONLY'] = True

# ── erp_events logger — feeds Grafana admin dashboard ──────────────────────
def log_event(event_type: str, description: str,
              level: str = 'INFO', username: str = None, extra: dict = None):
    """Write one row to erp_events in nafnaf_db. Silent — never raises."""
    try:
        conn = pymysql.connect(
            host='pfe_mysql',
            port=3306,
            user='root',
            password='1234',
            database='nafnaf_db',
            connect_timeout=3
        )
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO erp_events (level, event_type, description, username, extra) "
                "VALUES (%s, %s, %s, %s, %s)",
                (level, event_type, description[:255],
                 username or session.get('username'),
                 json.dumps(extra) if extra else None)
            )
        conn.commit()
        conn.close()
    except Exception:
        pass  # never block the main request

@app.context_processor
def inject_now():
    return {'now': datetime.now().strftime('%d %B %Y, %H:%M')}

ENV_PATH    = '/app/config/.env'
YAML_PATH   = '/app/config/config.yaml'
HISTORY_CSV = '/app/dags/job_history.csv'
OUTPUTS_DIR = '/app/outputs'
SCRIPTS_DIR = '/app/scripts'
MAX_REPORTS_PER_TYPE = 10  # keep last 10 reports per type

def login_required(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        if 'user_id' not in session:
            return redirect(url_for('login'))
        return f(*args, **kwargs)
    return decorated

def read_env():
    return dotenv_values(ENV_PATH)

def write_env_file(updates: dict):
    with open(ENV_PATH, 'r') as f:
        lines = f.readlines()
    new_lines = []
    updated_keys = set()
    for line in lines:
        key = line.split('=')[0].strip()
        if key in updates:
            new_lines.append(f"{key}={updates[key]}\n")
            updated_keys.add(key)
        else:
            new_lines.append(line)
    for key, val in updates.items():
        if key not in updated_keys:
            new_lines.append(f"{key}={val}\n")
    with open(ENV_PATH, 'r+') as f:
        f.seek(0)
        f.writelines(new_lines)
        f.truncate()

def read_yaml():
    with open(YAML_PATH, 'r') as f:
        return yaml.safe_load(f)

def write_yaml(data):
    with open(YAML_PATH, 'w') as f:
        yaml.dump(data, f, default_flow_style=False, allow_unicode=True)

def simplify_error(error_msg):
    if not error_msg:
        return ''
    e = error_msg.lower()
    if 'connection aborted' in e or ('permission denied' in e and 'docker' in e):
        return 'Docker socket error'
    if "conn_id" in e and "isn't defined" in e:
        return 'DB connection missing in Airflow'
    if 'sensor has timed out' in e:
        return 'Daily health check did not succeed today'
    if 'not found' in e and 'network' in e:
        return 'Docker network not found'
    if 'statuscode' in e:
        return 'Report generation failed'
    if 'permission denied' in e:
        return 'File permission error'
    if 'connection refused' in e:
        return 'Database connection refused'
    return error_msg[:70] + ('...' if len(error_msg) > 70 else '')

def read_history():
    rows = []
    if not os.path.exists(HISTORY_CSV):
        return rows
    with open(HISTORY_CSV, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            cleaned = {k.strip(): (v.strip() if v else '') for k, v in row.items() if k}
            dag_raw = cleaned.get("DAG") or cleaned.get("DAG_ID") or ''
            dag_names = {
                'nafnaf_daily_v1':   'Daily Job',
                'nafnaf_weekly_v1':  'Weekly Job',
                'nafnaf_monthly_v1': 'Monthly Job',
            }
            task_raw = cleaned.get("Task") or ''
            task_names = {
                'verify_mysql_connection':     'DB Health Check',
                'log_run_history':             'Done',
                'wait_for_daily_health_check': 'Waiting for Daily',
                'wait_for_daily_report':       'Waiting for Daily',
                'generate_weekly_report':      'Generate Report',
                'log_weekly_history':          'Done',
                'generate_monthly_report':     'Generate Report',
                'advance_report_period':       'Advance Period',
                'log_monthly_history':         'Done',
                'advance_weekly_end_date':     'Advance Week Date',
            }
            normalized = {
                "run_date":   cleaned.get("Run_Date") or cleaned.get("Timestamp"),
                "dag":        dag_names.get(dag_raw, dag_raw),
                "task":       task_names.get(task_raw, task_raw),
                "status":     cleaned.get("Status"),
                "try_number": cleaned.get("Try_Number") or cleaned.get("Retry_Count") or "1",
                "log_time":   cleaned.get("Log_Time") or "-",
                "error":      simplify_error(cleaned.get("Error") or "")
            }
            rows.append(normalized)
    return list(reversed(rows))

def get_recent_reports():
    """Return last 5 reports per type from outputs folder."""
    os.makedirs(OUTPUTS_DIR, exist_ok=True)
    files = []
    for f in glob.glob(os.path.join(OUTPUTS_DIR, '*')):
        if os.path.isfile(f) and f.endswith(('.xlsx', '.pdf')):
            stat = os.stat(f)
            files.append({
                'name': os.path.basename(f),
                'size': f"{stat.st_size / 1024:.1f} KB",
                'date': datetime.fromtimestamp(stat.st_mtime).strftime('%Y-%m-%d %H:%M'),
                'ext':  os.path.splitext(f)[1].lower(),
                'mtime': stat.st_mtime
            })
    files.sort(key=lambda x: x['mtime'], reverse=True)
    # Return last 10 (5 xlsx + 5 pdf)
    return files[:10]

def cleanup_old_reports():
    """Keep only last MAX_REPORTS_PER_TYPE files per base name pattern."""
    os.makedirs(OUTPUTS_DIR, exist_ok=True)
    # Group files by type (Monthly vs Weekly) and extension
    groups = {}
    for f in glob.glob(os.path.join(OUTPUTS_DIR, '*')):
        if not os.path.isfile(f):
            continue
        name = os.path.basename(f)
        ext  = os.path.splitext(name)[1].lower()
        if ext not in ('.xlsx', '.pdf'):
            continue
        # Determine group key from prefix
        if name.startswith('Monthly'):
            key = f"monthly_{ext}"
        elif name.startswith('Weekly'):
            key = f"weekly_{ext}"
        else:
            key = f"other_{ext}"
        if key not in groups:
            groups[key] = []
        groups[key].append((os.path.getmtime(f), f))

    # Delete oldest files beyond MAX_REPORTS_PER_TYPE
    for key, file_list in groups.items():
        file_list.sort(reverse=True)  # newest first
        for _, filepath in file_list[MAX_REPORTS_PER_TYPE:]:
            try:
                os.remove(filepath)
            except:
                pass

def check_data_availability(month, year):
    """
    Check if data exists in MySQL for the given month/year.
    Returns (has_data: bool, message: str)
    """
    try:
        import pymysql
        env = read_env()
        conn = pymysql.connect(
            host='pfe_mysql',
            user=env.get('DB_USER', 'root'),
            password=env.get('DB_PASSWORD', '1234'),
            database=env.get('DB_NAME', 'nafnaf_db'),
            port=int(env.get('DB_PORT', 3306)),
            connect_timeout=5
        )
        cursor = conn.cursor()

        # Check data range in database
        cursor.execute("""
            SELECT 
                MIN(DATE(reception)) as first_date,
                MAX(DATE(reception)) as last_date
            FROM histovente
            WHERE reception > '2020-01-01'
        """)
        row = cursor.fetchone()
        db_start = row[0]
        db_end   = row[1]

        # Check if requested period has data
        from datetime import date
        import calendar as cal
        last_day      = cal.monthrange(int(year), int(month))[1]
        period_start  = date(int(year), int(month), 1)
        period_end    = date(int(year), int(month), last_day)

        # Check if period is within database range
        if period_end < db_start:
            return False, f"No data available before {db_start.strftime('%B %Y')}. Database starts from {db_start.strftime('%B %Y')}."
        if period_start > db_end:
            return False, f"No data available after {db_end.strftime('%B %Y')}. Database ends at {db_end.strftime('%B %Y')}."

        # Check actual count for this month
        cursor.execute("""
            SELECT COUNT(*) FROM histovente
            WHERE reception BETWEEN %s AND %s
            AND typevente IN ('Avoir', 'Vente')
        """, (period_start.strftime('%Y-%m-%d'), period_end.strftime('%Y-%m-%d')))
        count = cursor.fetchone()[0]
        cursor.close()
        conn.close()

        if count == 0:
            return False, f"No sales records found for {month}/{year}. The period may have no transactions."
        return True, f"{count:,} records found for {month}/{year}."

    except Exception as e:
        # If check fails, allow generation to proceed
        return True, f"Could not verify data ({str(e)[:50]}). Proceeding anyway."


def get_pipeline_status():
    """Get last run info per DAG from job_history.csv."""
    history = read_history()
    status = {
        'Daily Job':   {'last_run': None, 'status': None, 'time': None},
        'Weekly Job':  {'last_run': None, 'status': None, 'time': None},
        'Monthly Job': {'last_run': None, 'status': None, 'time': None},
    }
    for row in history:
        dag = row.get('dag')
        if dag in status and status[dag]['last_run'] is None:
            status[dag]['last_run'] = row.get('run_date')
            status[dag]['status']   = row.get('status')
            status[dag]['time']     = row.get('log_time')
    return status

# ── Auth ───────────────────────────────────────────────────────
@app.route('/', methods=['GET', 'POST'])
def login():
    if 'user_id' in session:
        return redirect(url_for('dashboard'))
    error = None
    if request.method == 'POST':
        username = request.form.get('username', '').strip()
        password = request.form.get('password', '').strip()
        db   = get_db()
        user = db.execute(
            'SELECT * FROM users WHERE username=? AND password=? AND role="manager"',
            (username, hash_password(password))
        ).fetchone()
        db.close()
        if user:
            session.permanent   = True
            session['user_id']   = user['id']
            session['username']  = user['username']
            session['full_name'] = user['full_name']
            log_event('LOGIN', f"User '{username}' logged in successfully",
                      level='INFO', username=username)
            return redirect(url_for('dashboard'))
        error = 'Invalid credentials or insufficient permissions.'
        log_event('LOGIN_FAILED', f"Failed login attempt for '{username}'",
                  level='WARNING', username=username)
    return render_template('login.html', error=error)

@app.route('/logout')
def logout():
    log_event('LOGOUT', f"User '{session.get('username')}' logged out", level='INFO')
    session.clear()
    return redirect(url_for('login'))

# ── Dashboard ──────────────────────────────────────────────────
@app.route('/dashboard')
@login_required
def dashboard():
    history         = read_history()
    total           = len(history)
    success         = sum(1 for r in history if (r.get('status') or '').upper() == 'SUCCESS')
    failed          = sum(1 for r in history if (r.get('status') or '').upper() in ('FAILED', 'FAILURE'))
    reports         = get_recent_reports()
    env             = read_env()
    pipeline_status = get_pipeline_status()
    return render_template('dashboard.html',
        total=total, success=success, failed=failed,
        reports=reports, env=env,
        pipeline_status=pipeline_status,
        history=history)

# ── Generate Report (AJAX) ─────────────────────────────────────
@app.route('/generate', methods=['POST'])
@login_required
def generate_report():
    month    = request.form.get('month', '').zfill(2)
    year     = request.form.get('year', '')
    dist_idx = request.form.get('dist_index', '0')

    # Step 1 — Check data availability before running Docker
    has_data, data_msg = check_data_availability(month, year)
    if not has_data:
        return jsonify({'success': False, 'message': data_msg})

    # Step 2 — Run Docker container via raw Unix socket (no SDK needed)
    try:
        import socket, json, time

        DOCKER_SOCKET = '/var/run/docker.sock'

        def docker_request(method, path, body=None):
            """Make HTTP request to Docker daemon via Unix socket."""
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.connect(DOCKER_SOCKET)
            sock.settimeout(300)
            if body:
                body_bytes = json.dumps(body).encode('utf-8')
                request = (
                    f"{method} {path} HTTP/1.0\r\n"
                    f"Host: localhost\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(body_bytes)}\r\n\r\n"
                ).encode() + body_bytes
            else:
                request = f"{method} {path} HTTP/1.0\r\nHost: localhost\r\n\r\n".encode()
            sock.send(request)
            response = b""
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                response += chunk
            sock.close()
            # Parse HTTP response
            header_end = response.find(b"\r\n\r\n")
            body_raw   = response[header_end + 4:]
            try:
                return json.loads(body_raw)
            except:
                return body_raw.decode('utf-8', errors='replace')

        def docker_stream(method, path, body=None):
            """Stream response from Docker daemon (for logs)."""
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.connect(DOCKER_SOCKET)
            sock.settimeout(300)
            if body:
                body_bytes = json.dumps(body).encode('utf-8')
                request = (
                    f"{method} {path} HTTP/1.0\r\n"
                    f"Host: localhost\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(body_bytes)}\r\n\r\n"
                ).encode() + body_bytes
            else:
                request = f"{method} {path} HTTP/1.0\r\nHost: localhost\r\n\r\n".encode()
            sock.send(request)
            response = b""
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                response += chunk
            sock.close()
            return response

        # Build container config
        env = read_env()
        container_config = {
            "Image": "rep:v1",
            "Cmd": ["python", "report_generator.py"],
            "Env": [
                f"REPORT_MONTH={month}",
                f"REPORT_YEAR={year}",
                f"DIST_INDEX={dist_idx}",
                f"DB_USER={env.get('DB_USER','root')}",
                f"DB_PASSWORD={env.get('DB_PASSWORD','1234')}",
                f"DB_HOST={env.get('DB_HOST','pfe_mysql')}",
                f"DB_PORT={env.get('DB_PORT','3306')}",
                f"DB_NAME={env.get('DB_NAME','nafnaf_db')}",
                f"SMTP_SERVER={env.get('SMTP_SERVER','smtp.gmail.com')}",
                f"SMTP_PORT={env.get('SMTP_PORT','587')}",
                f"SMTP_USER={env.get('SMTP_USER','')}",
                f"SMTP_PASSWORD={env.get('SMTP_PASSWORD','')}",
                f"WEEKLY_END_DATE=",
            ],
            "HostConfig": {
                "Binds": [
                    "/home/bouhlel/PFE/config.yaml:/app/config.yaml:ro",
                    "/home/bouhlel/PFE/outputs:/app/outputs:rw",
                    "/home/bouhlel/PFE/data:/app/data:ro",
                    "/home/bouhlel/PFE/.env:/app/.env:ro",
                ],
                "NetworkMode": "pfe_pfe_network",
                "AutoRemove": False,
            },
            "AttachStdout": True,
            "AttachStderr": True,
        }

        # Create container
        create_resp = docker_request('POST', '/containers/create', container_config)
        if not isinstance(create_resp, dict) or 'Id' not in create_resp:
            return jsonify({'success': False, 'message': f'Failed to create container: {create_resp}'})

        container_id = create_resp['Id']

        # Start container
        docker_request('POST', f'/containers/{container_id}/start')

        # Wait for container to finish
        wait_resp = docker_request('POST', f'/containers/{container_id}/wait')

        # Get logs
        logs_resp = docker_stream('GET', f'/containers/{container_id}/logs?stdout=1&stderr=1')
        header_end = logs_resp.find(b"\r\n\r\n")
        logs_raw   = logs_resp[header_end + 4:]
        # Docker log format has 8-byte header per frame — strip them
        output = ""
        i = 0
        while i < len(logs_raw):
            if i + 8 <= len(logs_raw):
                frame_size = int.from_bytes(logs_raw[i+4:i+8], 'big')
                output += logs_raw[i+8:i+8+frame_size].decode('utf-8', errors='replace')
                i += 8 + frame_size
            else:
                output += logs_raw[i:].decode('utf-8', errors='replace')
                break

        # Remove container
        docker_request('DELETE', f'/containers/{container_id}?force=1')

        exit_code = wait_resp.get('StatusCode', 1) if isinstance(wait_resp, dict) else 1

        if exit_code == 0 or 'FINISH' in output:
            cleanup_old_reports()
            log_event('REPORT_GENERATED',
                      f"Manual report generated for {month}/{year} (dist={dist_idx})",
                      level='INFO', extra={'month': month, 'year': year, 'dist_index': dist_idx})
            return jsonify({
                'success': True,
                'message': f'Report for {month}/{year} generated successfully.'
            })
        else:
            error_line = [l for l in output.split('\n') if 'Error' in l or 'CRITICAL' in l]
            err_msg = error_line[-1] if error_line else output[-200:]
            log_event('REPORT_FAILED',
                      f"Manual report failed for {month}/{year}: {err_msg[:120]}",
                      level='ERROR', extra={'month': month, 'year': year})
            return jsonify({'success': False, 'message': f'Generation failed: {err_msg}'})

    except Exception as e:
        log_event('REPORT_FAILED', f"Docker error for {month}/{year}: {str(e)[:120]}",
                  level='ERROR', extra={'month': month, 'year': year})
        return jsonify({'success': False, 'message': f'Docker error: {str(e)[:200]}'})

# ── Download Report ────────────────────────────────────────────
@app.route('/download/<filename>')
@login_required
def download_report(filename):
    filepath = os.path.join(OUTPUTS_DIR, filename)
    if os.path.exists(filepath) and os.path.isfile(filepath):
        log_event('REPORT_DOWNLOADED', f"Report downloaded: {filename}", level='INFO')
        return send_file(filepath, as_attachment=True)
    return "File not found", 404


@app.route('/preview/<filename>')
@login_required
def preview_report(filename):
    filepath = os.path.join(OUTPUTS_DIR, filename)
    if os.path.exists(filepath) and os.path.isfile(filepath):
        log_event('REPORT_PREVIEWED', f"Report previewed: {filename}", level='INFO')
        return send_file(filepath, as_attachment=False)
    return "File not found", 404

# ── Report Configuration ───────────────────────────────────────
@app.route('/reports', methods=['GET', 'POST'])
@login_required
def reports():
    env = read_env()
    cfg = read_yaml()
    msg = None
    if request.method == 'POST':
        write_env_file({
            'REPORT_MONTH': request.form.get('month', '01').zfill(2),
            'REPORT_YEAR':  request.form.get('year', '2023'),
        })
        cfg['report_settings']['language']       = request.form.get('language', 'eng')
        cfg['report_settings']['top_n_stores']   = int(request.form.get('top_n', 30))
        cfg['business_rules']['vat_rate']        = float(request.form.get('vat_rate', 20))
        cfg['business_rules']['margin_fallback'] = float(request.form.get('margin', 0.33))
        excl = request.form.get('excluded', '')
        cfg['business_rules']['excluded_families'] = [x.strip() for x in excl.split(',') if x.strip()]
        fmt = request.form.get('format', 'both')
        cfg['report_settings']['formats'] = ['xlsx', 'pdf'] if fmt == 'both' else [fmt]
        write_yaml(cfg)
        msg = 'Report configuration saved successfully.'
        log_event('CONFIG_SAVED', 'Report configuration updated', level='INFO')
    env = read_env()
    cfg = read_yaml()
    excluded_str = ', '.join(cfg.get('business_rules', {}).get('excluded_families', []))
    formats      = cfg.get('report_settings', {}).get('formats', ['xlsx', 'pdf'])
    return render_template('reports.html', env=env, cfg=cfg,
                           excluded_str=excluded_str, msg=msg, formats=formats)

# ── Email Configuration ────────────────────────────────────────
@app.route('/email', methods=['GET', 'POST'])
@login_required
def email_config():
    cfg = read_yaml()
    env = read_env()
    msg = None
    if request.method == 'POST':
        dist = cfg.get('mail_distribution', [{}, {}])
        while len(dist) < 2:
            dist.append({})

        # Monthly
        auto_monthly = request.form.get('auto_subject_monthly') == 'on'
        report_month = env.get('REPORT_MONTH', '01').zfill(2)
        report_year  = env.get('REPORT_YEAR', '2023')
        from datetime import date
        try:
            month_name = date(int(report_year), int(report_month), 1).strftime('%B %Y')
        except Exception:
            month_name = f"{report_month}/{report_year}"
        subject_monthly = f"NafNaf ERP Report — Monthly | {month_name}" if auto_monthly \
                          else request.form.get('subject', '').strip()
        dist[0]['email_subject']      = subject_monthly
        dist[0]['email_body']         = request.form.get('body', '').strip()
        dist[0]['file_name']          = request.form.get('file_name_monthly', 'Monthly_Sales_C001').strip()
        dist[0]['auto_subject']       = auto_monthly

        # Weekly
        auto_weekly     = request.form.get('auto_subject_weekly') == 'on'
        weekly_end      = env.get('WEEKLY_END_DATE', '')
        subject_weekly  = f"NafNaf ERP Report — Weekly | {weekly_end}" if auto_weekly \
                          else request.form.get('subject_weekly', '').strip()
        dist[1]['email_subject']      = subject_weekly
        dist[1]['email_body']         = request.form.get('body_weekly', '').strip()
        dist[1]['file_name']          = request.form.get('file_name_weekly', 'Weekly_Sales_C001').strip()
        dist[1]['auto_subject']       = auto_weekly

        cfg['mail_distribution'] = dist
        write_yaml(cfg)
        msg = 'Email configuration saved successfully.'
        log_event('CONFIG_SAVED', 'Email configuration updated', level='INFO')
    cfg  = read_yaml()
    dist = cfg.get('mail_distribution', [{}, {}])
    while len(dist) < 2:
        dist.append({})
    return render_template('email.html', monthly=dist[0], weekly=dist[1], msg=msg)

# ── Recipients ─────────────────────────────────────────────────
@app.route('/recipients', methods=['GET', 'POST'])
@login_required
def recipients():
    db  = get_db()
    msg = None
    if request.method == 'POST':
        action = request.form.get('action')
        if action == 'add':
            try:
                db.execute(
                    'INSERT INTO users (username,password,full_name,email,role,receives_report) VALUES (?,?,?,?,?,?)',
                    (request.form['email'], hash_password('no_login_access'),
                     request.form['full_name'], request.form['email'],
                     'employee', request.form.get('receives_report', 'none'))
                )
                db.commit()
                sync_recipients_to_yaml(db)
                msg = f"Employee '{request.form['full_name']}' added successfully."
                log_event('RECIPIENT_ADDED',
                          f"Recipient added: {request.form['full_name']} ({request.form['email']})",
                          level='INFO')
            except Exception as e:
                msg = f'Error: {str(e)}'
        elif action == 'update':
            uid = request.form.get('user_id')
            db.execute(
                'UPDATE users SET full_name=?, email=?, receives_report=? WHERE id=?',
                (request.form.get('full_name'), request.form.get('email'),
                 request.form.get('receives_report', 'none'), uid)
            )
            db.commit()
            sync_recipients_to_yaml(db)
            msg = 'Employee updated successfully.'
        elif action == 'delete':
            uid = request.form.get('user_id')
            db.execute('DELETE FROM users WHERE id=? AND role="employee"', (uid,))
            db.commit()
            sync_recipients_to_yaml(db)
            msg = 'Employee removed successfully.'
            log_event('RECIPIENT_DELETED', f"Recipient deleted (id={uid})", level='WARNING')
    employees = db.execute('SELECT * FROM users WHERE role="employee" ORDER BY full_name').fetchall()
    db.close()
    return render_template('recipients.html', employees=employees, msg=msg)

def sync_recipients_to_yaml(db):
    monthly = [r['email'] for r in db.execute(
        "SELECT email FROM users WHERE role='employee' AND receives_report IN ('monthly','both')"
    ).fetchall()]
    weekly = [r['email'] for r in db.execute(
        "SELECT email FROM users WHERE role='employee' AND receives_report IN ('weekly','both')"
    ).fetchall()]
    cfg  = read_yaml()
    dist = cfg.get('mail_distribution', [{}, {}])
    while len(dist) < 2:
        dist.append({})
    dist[0]['recipients'] = monthly
    dist[1]['recipients'] = weekly
    cfg['mail_distribution'] = dist
    write_yaml(cfg)


@app.route('/test_email', methods=['POST'])
@login_required
def test_email():
    """Send a test email to verify SMTP configuration."""
    import smtplib
    from email.mime.text import MIMEText
    from email.mime.multipart import MIMEMultipart
    try:
        env           = read_env()
        smtp_server   = env.get('SMTP_SERVER', 'smtp.gmail.com')
        smtp_port     = int(env.get('SMTP_PORT', 587))
        smtp_user     = env.get('SMTP_USER')
        smtp_password = env.get('SMTP_PASSWORD')
        if not smtp_user or not smtp_password:
            return jsonify({'success': False, 'message': 'SMTP credentials not configured in .env'})
        msg = MIMEMultipart()
        msg['From']    = smtp_user
        msg['To']      = smtp_user
        msg['Subject'] = 'ERP Portal — Test Email'
        msg.attach(MIMEText(
            f"This is a test email from ERP Client Portal.\n\n"
            f"Sent at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
            f"If you received this, SMTP is configured correctly.",
            'plain'
        ))
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_password)
            server.send_message(msg)
        log_event('TEST_EMAIL_SENT', f"Test email sent to {smtp_user}", level='INFO')
        return jsonify({'success': True, 'message': f'Test email sent to {smtp_user}'})
    except Exception as e:
        log_event('SMTP_FAILURE', f"Test email failed: {str(e)[:120]}", level='WARNING')
        return jsonify({'success': False, 'message': f'SMTP Error: {str(e)[:200]}'})

# ── Monitoring ─────────────────────────────────────────────────
@app.route('/monitoring')
@login_required
def monitoring():
    history  = read_history()
    status   = request.args.get('status', 'all')
    filtered = history if status == 'all' else [
        r for r in history if (r.get('status') or '').upper() == status.upper()
    ]
    total   = len(history)
    success = sum(1 for r in history if (r.get('status') or '').upper() == 'SUCCESS')
    failed  = sum(1 for r in history if (r.get('status') or '').upper() in ('FAILED', 'FAILURE'))
    return render_template('monitoring.html',
        history=filtered, status=status,
        total=total, success=success, failed=failed)

# ── Settings ───────────────────────────────────────────────────
@app.route('/settings', methods=['GET', 'POST'])
@login_required
def settings():
    cfg      = read_yaml()
    msg      = None
    msg_type = 'success'
    if request.method == 'POST':
        action = request.form.get('action')
        if action == 'change_password':
            current = request.form.get('current_password', '')
            new_pw  = request.form.get('new_password', '')
            confirm = request.form.get('confirm_password', '')
            db      = get_db()
            user    = db.execute(
                'SELECT * FROM users WHERE id=? AND password=?',
                (session['user_id'], hash_password(current))
            ).fetchone()
            if not user:
                msg = 'Current password is incorrect.'
                msg_type = 'danger'
            elif new_pw != confirm:
                msg = 'New passwords do not match.'
                msg_type = 'danger'
            elif len(new_pw) < 6:
                msg = 'Password must be at least 6 characters.'
                msg_type = 'danger'
            else:
                db.execute('UPDATE users SET password=? WHERE id=?',
                           (hash_password(new_pw), session['user_id']))
                db.commit()
                msg = 'Password changed successfully.'
                log_event('PASSWORD_CHANGED', 'Admin password changed', level='WARNING')
            db.close()
        elif action == 'save_schedules':
            daily_h    = int(request.form.get('daily_hour', 5))
            daily_m    = int(request.form.get('daily_minute', 0))
            weekly_h   = int(request.form.get('weekly_hour', 7))
            weekly_m   = int(request.form.get('weekly_minute', 30))
            weekly_day = int(request.form.get('weekly_day', 0))   # 0=Mon...6=Sun
            monthly_h  = int(request.form.get('monthly_hour', 7))
            monthly_m  = int(request.form.get('monthly_minute', 30))
            monthly_day = int(request.form.get('monthly_day', 1))  # 1-28
            cfg['dag_configuration']['schedule_daily']   = f"{daily_m} {daily_h} * * *"
            cfg['dag_configuration']['schedule_weekly']  = f"{weekly_m} {weekly_h} * * {weekly_day}"
            cfg['dag_configuration']['schedule_monthly'] = f"{monthly_m} {monthly_h} {monthly_day} * *"
            write_yaml(cfg)
            msg = 'Schedules updated. Airflow picks up changes within 30 seconds.'
        elif action == 'upload_script':
            file = request.files.get('script_file')
            if file and file.filename.endswith('.py'):
                os.makedirs(SCRIPTS_DIR, exist_ok=True)
                base     = os.path.splitext(file.filename)[0]
                existing = glob.glob(os.path.join(SCRIPTS_DIR, f"{base}_v*.py"))
                version  = len(existing) + 1
                savename = f"{base}_v{version}.py"
                file.save(os.path.join(SCRIPTS_DIR, savename))
                msg = f"Script saved as '{savename}'. Developer will review and activate."
                log_event('SCRIPT_UPLOADED', f"Script uploaded: {savename}",
                          level='INFO', extra={'filename': savename, 'original': file.filename})
            else:
                msg      = 'Please upload a valid .py file.'
                msg_type = 'danger'
                log_event('SCRIPT_UPLOAD_FAILED',
                          f"Invalid upload: {getattr(file, 'filename', 'no file')}",
                          level='WARNING')

    dag_cfg = cfg.get('dag_configuration', {})
    def parse_cron(cron, dh, dm, dd=None):
        try:
            p = cron.strip().split()
            hour = int(p[1])
            minute = int(p[0])
            day = int(p[2]) if dd == 'month' else int(p[4]) if dd == 'week' else None
            return (hour, minute, day) if dd else (hour, minute)
        except:
            return (dh, dm, 0) if dd else (dh, dm)
    daily_h,   daily_m            = parse_cron(dag_cfg.get('schedule_daily',   '0 5 * * *'),   5,  0)
    weekly_h,  weekly_m,  weekly_day  = parse_cron(dag_cfg.get('schedule_weekly',  '30 7 * * 0'),  7, 30, 'week')
    monthly_h, monthly_m, monthly_day = parse_cron(dag_cfg.get('schedule_monthly', '30 7 1 * *'),  7, 30, 'month')
    os.makedirs(SCRIPTS_DIR, exist_ok=True)
    scripts = sorted([f for f in os.listdir(SCRIPTS_DIR) if f.endswith('.py')], reverse=True)
    return render_template('settings.html',
        msg=msg, msg_type=msg_type,
        daily_h=daily_h, daily_m=daily_m,
        weekly_h=weekly_h, weekly_m=weekly_m, weekly_day=weekly_day,
        monthly_h=monthly_h, monthly_m=monthly_m, monthly_day=monthly_day,
        scripts=scripts)

if __name__ == '__main__':
    init_db()
    app.run(debug=True, host='0.0.0.0', port=5000)