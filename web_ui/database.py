#SQLite setup
import sqlite3
import hashlib
import os

DB_PATH = os.path.join(os.path.dirname(__file__), 'data', 'users.db')

def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def hash_password(password):
    return hashlib.sha256(password.encode()).hexdigest()

def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = get_db()
    c = conn.cursor()

    c.execute('''
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            password TEXT NOT NULL,
            full_name TEXT NOT NULL,
            email TEXT NOT NULL,
            role TEXT NOT NULL DEFAULT 'employee',
            receives_report TEXT NOT NULL DEFAULT 'none',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    # role: 'manager' = can log into UI
    # role: 'employee' = only receives emails, no UI access
    # receives_report: 'daily', 'monthly', 'both', 'none'

    # Insert default manager account if not exists
    c.execute("SELECT id FROM users WHERE username = 'manager'")
    if not c.fetchone():
        c.execute('''
            INSERT INTO users (username, password, full_name, email, role, receives_report)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', ('manager', hash_password('manager123'),
              'Client Manager', 'manager@company.com', 'manager', 'both'))

    conn.commit()
    conn.close()
    print("Database initialized.")

if __name__ == '__main__':
    init_db()
