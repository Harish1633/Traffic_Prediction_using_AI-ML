from flask import Flask, render_template, request, redirect, url_for, jsonify, session
import pickle
import pandas as pd
import os
import mysql.connector
from mysql.connector import Error
from werkzeug.security import generate_password_hash, check_password_hash
from sklearn.ensemble import RandomForestRegressor, GradientBoostingRegressor
import re
import json
from datetime import datetime
from flask_mail import Mail, Message
from itsdangerous import URLSafeTimedSerializer, SignatureExpired, BadSignature
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)
app.secret_key = 'your_super_secret_key'

# ================= EMAIL CONFIG =================
app.config['MAIL_SERVER'] = 'smtp.gmail.com'
app.config['MAIL_PORT'] = 587
app.config['MAIL_USE_TLS'] = True
app.config['MAIL_USERNAME'] = os.environ.get('MAIL_EMAIL')
app.config['MAIL_PASSWORD'] = os.environ.get('MAIL_PASSWORD')
app.config['MAIL_DEFAULT_SENDER'] = os.environ.get('MAIL_EMAIL')
mail = Mail(app)
serializer = URLSafeTimedSerializer(app.secret_key)

# Ensure directories exist
os.makedirs("ml/models", exist_ok=True)
os.makedirs("uploads", exist_ok=True)

# ================= DATABASE SETUP (MySQL) =================
DB_CONFIG = {
    'host': 'localhost',
    'user': 'root',       
    'password': 'password',  # <-- PUT YOUR MYSQL PASSWORD HERE!
}
DB_NAME = 'traffic_db'

def get_db_connection():
    return mysql.connector.connect(
        host=DB_CONFIG['host'],
        user=DB_CONFIG['user'],
        password=DB_CONFIG['password'],
        database=DB_NAME
    )

def init_db():
    try:
        conn = mysql.connector.connect(host=DB_CONFIG['host'], user=DB_CONFIG['user'], password=DB_CONFIG['password'])
        cursor = conn.cursor()
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")
        cursor.close()
        conn.close()

        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Create table with new email and mobile_no columns
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS users (
                id INT AUTO_INCREMENT PRIMARY KEY,
                username VARCHAR(255) UNIQUE NOT NULL,
                email VARCHAR(255) UNIQUE,
                mobile_no VARCHAR(20),
                password VARCHAR(255) NOT NULL,
                role VARCHAR(50) NOT NULL
            )
        ''')
        
        # AUTO-UPGRADE FEATURE: If table already existed from before, add the new columns dynamically
        try:
            cursor.execute("ALTER TABLE users ADD COLUMN email VARCHAR(255) UNIQUE")
            cursor.execute("ALTER TABLE users ADD COLUMN mobile_no VARCHAR(20)")
            print("Database Upgraded: Added email and mobile_no columns.")
        except Error:
            pass # Columns already exist, move on!
        
        # Ensure default admin exists
        cursor.execute("SELECT * FROM users WHERE username='admin' AND role='Admin'")
        if not cursor.fetchone():
            cursor.execute("INSERT INTO users (username, email, mobile_no, password, role) VALUES (%s, %s, %s, %s, %s)",
                           ('admin', 'admin@traffic.com', '0000000000', generate_password_hash('admin123'), 'Admin'))
        
        # live_traffic table - updated by Kafka consumer (current state only)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS live_traffic (
                route_id VARCHAR(10) PRIMARY KEY,
                source VARCHAR(100) NOT NULL,
                destination VARCHAR(100) NOT NULL,
                distance_km FLOAT,
                traffic_volume INT,
                speed_kmh FLOAT,
                weather VARCHAR(50),
                temp FLOAT,
                rain_1h FLOAT,
                congestion_level VARCHAR(20),
                updated_at DATETIME
            )
        ''')

        # traffic_history table - every reading stored for ML training
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS traffic_history (
                id INT AUTO_INCREMENT PRIMARY KEY,
                route_id VARCHAR(10) NOT NULL,
                source VARCHAR(100),
                destination VARCHAR(100),
                traffic_volume INT,
                speed_kmh FLOAT,
                congestion_level VARCHAR(20),
                hour INT,
                day_of_week INT,
                recorded_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        # reminders table - user route reminders
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS reminders (
                id INT AUTO_INCREMENT PRIMARY KEY,
                user_id INT NOT NULL,
                source VARCHAR(100) NOT NULL,
                destination VARCHAR(100) NOT NULL,
                notify_on ENUM('low', 'heavy', 'any') DEFAULT 'any',
                is_active TINYINT(1) DEFAULT 1,
                last_notified DATETIME,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
            )
        ''')

        # user_activity table - tracks what routes users fetched
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS user_activity (
                id INT AUTO_INCREMENT PRIMARY KEY,
                user_id INT NOT NULL,
                source VARCHAR(100),
                destination VARCHAR(100),
                state VARCHAR(100),
                distance_km FLOAT,
                traffic_volume INT,
                congestion_level VARCHAR(20),
                fetched_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
            )
        ''')

        conn.commit()
        cursor.close()
        conn.close()
        print("MySQL Database Initialized Successfully!")
    except Error as e:
        print(f"Error connecting to MySQL: {e}")

init_db()

# ================= AUTHENTICATION ROUTES =================
@app.route('/')
def landing():
    return render_template('index.html')

@app.route('/login_page')
def login_page():
    return render_template('login.html')

@app.route('/signup', methods=['POST'])
def signup():
    role = request.form.get('role')
    username = request.form.get('username')
    email = request.form.get('email')
    mobile = request.form.get('mobile')
    password = request.form.get('password')
    confirm_password = request.form.get('confirm_password')

    if role == 'Admin':
        return render_template('login.html', error="Admins cannot be registered here.")

    # Backend Validation Security Checks
    if password != confirm_password:
        return render_template('login.html', error="Passwords do not match!")
        
    if len(password) < 8 or not re.search(r"[A-Z]", password) or not re.search(r"[a-z]", password) or not re.search(r"[0-9]", password) or not re.search(r"[@$!%*?&#]", password):
        return render_template('login.html', error="Password does not meet the security requirements!")

    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        hashed_pw = generate_password_hash(password)
        
        # Now inserting email and mobile as well
        cursor.execute("INSERT INTO users (username, email, mobile_no, password, role) VALUES (%s, %s, %s, %s, %s)", 
                       (username, email, mobile, hashed_pw, role))
        conn.commit()
    except mysql.connector.IntegrityError as e:
        error_msg = str(e).lower()
        if 'email' in error_msg:
            return render_template('login.html', error="This Gmail address is already registered! Please Log In.")
        else:
            return render_template('login.html', error="Username already exists! Try another.")
    finally:
        if 'cursor' in locals() and cursor is not None: cursor.close()
        if 'conn' in locals() and conn is not None and conn.is_connected(): conn.close()

    # Passes the success flag and the username back to trigger the popup
    return render_template('login.html', success=True, registered_username=username)

@app.route('/login', methods=['POST'])
def login():
    role = request.form.get('role')
    email = request.form.get('email')  # <-- Now logging in with EMAIL
    password = request.form.get('password')

    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        # Check against email instead of username
        cursor.execute("SELECT * FROM users WHERE email=%s AND role=%s", (email, role))
        user = cursor.fetchone()
    finally:
        if 'cursor' in locals() and cursor is not None: cursor.close()
        if 'conn' in locals() and conn is not None and conn.is_connected(): conn.close()

    if user and check_password_hash(user['password'], password):
        session['username'] = user['username']
        session['role'] = user['role']
        session['email'] = user['email']
        session['mobile_no'] = user['mobile_no']
        
        if role == 'Admin': return redirect(url_for('admin_dashboard'))
        else: return redirect(url_for('user_dashboard'))
    else:
        # This error triggers the "Wrong Password" error modal dynamically
        return render_template('login.html', error="Invalid email or password! Please try again.")

@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('landing'))

# ================= ADMIN DASHBOARD (USER MANAGEMENT) =================
@app.route('/admin_dashboard')
def admin_dashboard():
    role = session.get('role')
    if role == 'User': return redirect(url_for('user_dashboard'))
    if role != 'Admin': return redirect(url_for('landing'))
    return render_template('admin_dashboard.html')

@app.route('/api/admin/stats')
def admin_stats():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT COUNT(*) as total FROM users WHERE role = 'User'")
        total_users = cursor.fetchone()['total']
        cursor.execute("SELECT COUNT(*) as total FROM live_traffic WHERE updated_at >= NOW() - INTERVAL 10 MINUTE")
        active_routes = cursor.fetchone()['total']
        cursor.execute("SELECT COUNT(*) as total FROM live_traffic WHERE congestion_level IN ('High','Severe') AND updated_at >= NOW() - INTERVAL 10 MINUTE")
        high_traffic = cursor.fetchone()['total']
        cursor.execute("SELECT COUNT(*) as total FROM reminders WHERE is_active = 1")
        active_reminders = cursor.fetchone()['total']
        cursor.execute("SELECT COUNT(*) as total FROM traffic_history")
        history_points = cursor.fetchone()['total']
        cursor.execute("SELECT AVG(traffic_volume) as avg FROM live_traffic WHERE updated_at >= NOW() - INTERVAL 10 MINUTE")
        avg_vol = cursor.fetchone()['avg']
        cursor.execute("SELECT COUNT(*) as total FROM live_traffic WHERE congestion_level = 'Low' AND updated_at >= NOW() - INTERVAL 10 MINUTE")
        low_routes = cursor.fetchone()['total']
        cursor.execute("SELECT COUNT(*) as total FROM reminders")
        total_reminders = cursor.fetchone()['total']
        return jsonify({
            "total_users": total_users,
            "active_routes": active_routes,
            "high_traffic": high_traffic,
            "active_reminders": active_reminders,
            "history_points": history_points,
            "avg_volume": round(avg_vol) if avg_vol else 0,
            "low_routes": low_routes,
            "total_reminders": total_reminders
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/admin/user_details')
def admin_user_details():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT u.id, u.username, u.email, u.mobile_no, u.role,
                   COUNT(r.id) as total_reminders,
                   SUM(r.is_active) as active_reminders,
                   MAX(r.last_notified) as last_notified
            FROM users u
            LEFT JOIN reminders r ON r.user_id = u.id
            WHERE u.role = 'User'
            GROUP BY u.id
            ORDER BY u.id DESC
        """)
        rows = cursor.fetchall()
        for r in rows:
            if r.get('last_notified'):
                r['last_notified'] = r['last_notified'].strftime('%d %b %Y %H:%M')
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()


@app.route('/api/admin/congestion_summary')
def admin_congestion_summary():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT congestion_level, COUNT(*) as count
            FROM live_traffic
            WHERE updated_at >= NOW() - INTERVAL 10 MINUTE
            GROUP BY congestion_level
        """)
        rows = cursor.fetchall()
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/admin/traffic_trend')
def admin_traffic_trend():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT recorded_at, traffic_volume, speed_kmh
            FROM traffic_history
            WHERE recorded_at >= NOW() - INTERVAL 2 HOUR
            ORDER BY recorded_at ASC
            LIMIT 200
        """)
        rows = cursor.fetchall()
        # Group by minute on Python side to avoid MySQL format string issues
        from collections import defaultdict
        groups = defaultdict(list)
        for r in rows:
            key = r['recorded_at'].strftime('%H:%M')
            groups[key].append(r)
        result = []
        for key in sorted(groups.keys()):
            grp = groups[key]
            result.append({
                'time_label': key,
                'avg_volume': round(sum(x['traffic_volume'] for x in grp) / len(grp)),
                'avg_speed': round(sum(x['speed_kmh'] for x in grp) / len(grp), 1)
            })
        return jsonify(result)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/admin/top_congested')
def admin_top_congested():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT source, destination, traffic_volume, speed_kmh, congestion_level, updated_at
            FROM live_traffic
            WHERE updated_at >= NOW() - INTERVAL 10 MINUTE
            ORDER BY traffic_volume DESC LIMIT 10
        """)
        rows = cursor.fetchall()
        for r in rows:
            if r.get('updated_at'): r['updated_at'] = r['updated_at'].strftime('%H:%M:%S')
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/admin/reminder_activity')
def admin_reminder_activity():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT u.username, u.email, r.source, r.destination,
                   r.notify_on, r.is_active, r.last_notified, r.created_at
            FROM reminders r JOIN users u ON r.user_id = u.id
            ORDER BY r.created_at DESC LIMIT 20
        """)
        rows = cursor.fetchall()
        for r in rows:
            if r.get('last_notified'): r['last_notified'] = r['last_notified'].strftime('%d %b %H:%M')
            if r.get('created_at'): r['created_at'] = r['created_at'].strftime('%d %b %Y')
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/admin/route_performance')
def admin_route_performance():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT source, destination,
                   COUNT(*) as readings,
                   ROUND(AVG(traffic_volume)) as avg_volume,
                   ROUND(AVG(speed_kmh),1) as avg_speed,
                   MAX(traffic_volume) as peak_volume,
                   MIN(speed_kmh) as min_speed
            FROM traffic_history
            WHERE recorded_at >= NOW() - INTERVAL 24 HOUR
            GROUP BY source, destination
            ORDER BY avg_volume DESC LIMIT 15
        """)
        rows = cursor.fetchall()
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/delete_user/<int:user_id>', methods=['POST'])
def delete_user(user_id):
    if session.get('role') != 'Admin': return redirect(url_for('landing'))
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("DELETE FROM users WHERE id = %s", (user_id,))
        conn.commit()
    finally:
        if 'cursor' in locals() and cursor is not None: cursor.close()
        if 'conn' in locals() and conn is not None and conn.is_connected(): conn.close()
    return redirect(url_for('admin_dashboard'))

@app.route('/update_password/<int:user_id>', methods=['POST'])
def update_password(user_id):
    if session.get('role') != 'Admin': return redirect(url_for('landing'))
    new_password = request.form.get('new_password')
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        hashed_pw = generate_password_hash(new_password)
        cursor.execute("UPDATE users SET password = %s WHERE id = %s", (hashed_pw, user_id))
        conn.commit()
    finally:
        if 'cursor' in locals() and cursor is not None: cursor.close()
        if 'conn' in locals() and conn is not None and conn.is_connected(): conn.close()
    return redirect(url_for('admin_dashboard'))

# ================= ADMIN UTILITY ENDPOINTS =================
@app.route('/api/admin/ml_status')
def admin_ml_status():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    return jsonify({
        "random_forest":    os.path.exists("ml/models/random_forest.pkl"),
        "gradient_boosting": os.path.exists("ml/models/gradient_boosting.pkl"),
        "feature_columns":  os.path.exists("ml/models/feature_columns.pkl"),
    })

@app.route('/api/admin/system_health')
def admin_system_health():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    tomtom_key = os.environ.get('TOMTOM_API_KEY', '')
    return jsonify({
        "flask": True,
        "mysql": True,
        "tomtom_ok": bool(tomtom_key and tomtom_key != 'your_tomtom_api_key_here'),
    })

@app.route('/api/admin/export_traffic_csv')
def export_traffic_csv():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    import csv, io
    from flask import Response
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT * FROM live_traffic ORDER BY updated_at DESC")
        rows = cursor.fetchall()
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()
    output = io.StringIO()
    if rows:
        writer = csv.DictWriter(output, fieldnames=rows[0].keys())
        writer.writeheader()
        for r in rows:
            writer.writerow({k: str(v) if v is not None else '' for k, v in r.items()})
    return Response(output.getvalue(), mimetype='text/csv',
                    headers={"Content-Disposition": "attachment;filename=live_traffic.csv"})

@app.route('/api/admin/export_routes_csv')
def export_routes_csv():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    import csv, io
    from flask import Response
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT source, destination,
                   COUNT(*) as readings,
                   ROUND(AVG(traffic_volume)) as avg_volume,
                   ROUND(AVG(speed_kmh),1) as avg_speed,
                   MAX(traffic_volume) as peak_volume,
                   MIN(speed_kmh) as min_speed,
                   MAX(recorded_at) as last_recorded
            FROM traffic_history
            GROUP BY source, destination
            ORDER BY avg_volume DESC
        """)
        rows = cursor.fetchall()
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()
    output = io.StringIO()
    if rows:
        writer = csv.DictWriter(output, fieldnames=rows[0].keys())
        writer.writeheader()
        for r in rows:
            writer.writerow({k: str(v) if v is not None else '' for k, v in r.items()})
    return Response(output.getvalue(), mimetype='text/csv',
                    headers={"Content-Disposition": "attachment;filename=route_performance.csv"})

@app.route('/api/admin/export_users_csv')
def export_users_csv():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    import csv, io
    from flask import Response
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id, username, email, mobile_no, role FROM users WHERE role='User' ORDER BY id")
        rows = cursor.fetchall()
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()
    output = io.StringIO()
    if rows:
        writer = csv.DictWriter(output, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    return Response(output.getvalue(), mimetype='text/csv',
                    headers={"Content-Disposition": "attachment;filename=users.csv"})

@app.route('/api/admin/broadcast', methods=['POST'])
def admin_broadcast():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    data = request.get_json()
    level   = data.get('level', 'info')
    route   = data.get('route', '').strip()
    message = data.get('message', '').strip()
    if not message: return jsonify({"error": "Message required"}), 400

    level_map = {
        'info':    {'color': '#00e5ff', 'icon': '[INFO]',    'label': 'Information'},
        'warning': {'color': '#ffea00', 'icon': '[WARNING]', 'label': 'Traffic Warning'},
        'severe':  {'color': '#ff5252', 'icon': '[ALERT]',   'label': 'Severe Alert'},
    }
    ldata = level_map.get(level, level_map['info'])

    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT email, username FROM users WHERE role='User' AND email IS NOT NULL AND email != ''")
        users = cursor.fetchall()
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

    if not users:
        return jsonify({"success": True, "sent": 0, "note": "No users with email found"})

    route_line = (f"<div style='color:#aaa;font-size:.85rem;margin-bottom:12px;'>"
                  f"Affected Route: <strong style='color:#fff;'>{route}</strong></div>") if route else ""

    sent  = 0
    errors = []

    for u in users:
        try:
            html = f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"></head>
<body style="margin:0;padding:0;background:#0d1117;font-family:'Segoe UI',Arial,sans-serif;">
<div style="max-width:520px;margin:30px auto;background:#0a0e17;border-radius:16px;overflow:hidden;border:1px solid {ldata['color']};box-shadow:0 8px 32px rgba(0,0,0,.6);">
  <div style="background:linear-gradient(135deg,#0d1b2a,#0a0e17);padding:24px 28px;border-bottom:1px solid rgba(255,255,255,.06);">
    <div style="color:#00e5ff;font-size:1.1rem;font-weight:700;">Traffic Predictor</div>
    <div style="color:{ldata['color']};font-size:1.3rem;font-weight:800;margin-top:6px;">{ldata['label']}</div>
  </div>
  <div style="padding:22px 28px;">
    <p style="color:#ccc;font-size:.9rem;margin:0 0 16px;">Hi <strong style="color:#fff;">{u['username']}</strong>,</p>
    {route_line}
    <div style="background:rgba(255,255,255,.04);border:1px solid {ldata['color']}44;border-radius:12px;padding:18px;border-left:4px solid {ldata['color']};">
      <p style="color:#fff;font-size:.9rem;margin:0;line-height:1.6;">{message}</p>
    </div>
    <p style="color:#444;font-size:.72rem;text-align:center;margin-top:18px;">
      This is an official broadcast from Traffic Predictor Admin.
    </p>
  </div>
</div>
</body>
</html>"""
            msg = Message(
                subject=f"Traffic Predictor {ldata['icon']}: {ldata['label']}",
                recipients=[u['email']],
                sender=os.environ.get('MAIL_EMAIL')
            )
            msg.html = html
            mail.send(msg)
            sent += 1
            print(f"[Broadcast] Sent to {u['email']}")
        except Exception as e:
            err = str(e)
            errors.append(f"{u['email']}: {err}")
            print(f"[Broadcast] Failed for {u['email']}: {err}")

    return jsonify({
        "success": True,
        "sent": sent,
        "total": len(users),
        "errors": errors if errors else None
    })

# ================= ML ROUTING LOGIC (PREDICTION & TRAINING) =================
@app.route('/admin_prediction', methods=['GET', 'POST'])
def admin_prediction():
    role = session.get('role')
    if role == 'User': return redirect(url_for('user_dashboard'))
    if role != 'Admin': return redirect(url_for('landing'))
    model_exists = os.path.exists("ml/models/random_forest.pkl")
    prediction = None
    selected_model = None
    risk_level = None
    risk_color = None

    if request.method == 'POST':
        model_choice = request.form.get('model_choice')
        temp = float(request.form['temp'])
        rain = float(request.form['rain'])
        snow = float(request.form['snow'])
        weather = request.form['weather']
        year = int(request.form['year'])
        month = int(request.form['month'])
        day = int(request.form['day'])
        hour = int(request.form['hour'])

        model = pickle.load(open(f"ml/models/{model_choice}.pkl", "rb"))
        feature_columns = pickle.load(open("ml/models/feature_columns.pkl", "rb"))
        input_data = {'temp': [temp], 'rain_1h': [rain], 'snow_1h': [snow], 'Year': [year], 'Month': [month], 'Day': [day], 'Hour': [hour], 'holiday': [0]}
        df_input = pd.DataFrame(input_data)
        df_input[f'weather_main_{weather}'] = 1
        df_input = df_input.reindex(columns=feature_columns, fill_value=0)
        
        prediction = int(model.predict(df_input)[0])
        selected_model = model_choice.replace('_', ' ').title()

        if prediction < 2000:
            risk_level = "Low (Smooth Traffic)"
            risk_color = "#00e676"
        elif prediction < 4000:
            risk_level = "Moderate (Busy Flow)"
            risk_color = "#ffea00"
        elif prediction < 5500:
            risk_level = "High (Heavy Traffic)"
            risk_color = "#ff9100"
        else:
            risk_level = "Severe (Gridlock)"
            risk_color = "#ff5252"

    feature_columns_len = 0
    if os.path.exists("ml/models/feature_columns.pkl"):
        feature_columns_len = len(pickle.load(open("ml/models/feature_columns.pkl", "rb")))

    return render_template('admin_prediction.html', 
                           model_exists=model_exists, 
                           prediction=prediction, 
                           selected_model=selected_model, 
                           total_columns=feature_columns_len,
                           risk_level=risk_level,
                           risk_color=risk_color)

@app.route('/upload_dataset', methods=['POST'])
def upload_dataset():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    if 'dataset' not in request.files: return jsonify({"error": "No file uploaded"}), 400
    file = request.files['dataset']
    path = os.path.join('uploads', 'latest_dataset.csv')
    file.save(path)
    try:
        df = pd.read_csv(path)
        df_preview = df.fillna("N/A") 
        preview_data = df_preview.to_dict(orient='records')
        columns = df_preview.columns.tolist()
        return jsonify({"columns": columns, "data": preview_data}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/train_models', methods=['POST'])
def train_models():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    path = os.path.join('uploads', 'latest_dataset.csv')
    if not os.path.exists(path): return "Dataset not found", 400
    df = pd.read_csv(path)
    df = df.loc[:, ~df.columns.duplicated()]
    if 'date_time' in df.columns: df = df.drop(columns=['date_time'])
    if 'weather_description' in df.columns: df = df.drop(columns=['weather_description'])
    if 'holiday' in df.columns: df['holiday'] = df['holiday'].apply(lambda x: 0 if pd.isna(x) or x == 'None' else 1)
    if 'weather_main' in df.columns: df = pd.get_dummies(df, columns=['weather_main'])

    X = df.drop(columns=['traffic_volume'])
    y = df['traffic_volume']
    rf_model = RandomForestRegressor(n_estimators=100)
    rf_model.fit(X, y)
    pickle.dump(rf_model, open("ml/models/random_forest.pkl", "wb"))
    gb_model = GradientBoostingRegressor(n_estimators=100)
    gb_model.fit(X, y)
    pickle.dump(gb_model, open("ml/models/gradient_boosting.pkl", "wb"))
    pickle.dump(X.columns, open("ml/models/feature_columns.pkl", "wb"))
    return "Success", 200

@app.route('/delete_models', methods=['POST'])
def delete_models():
    if session.get('role') != 'Admin': return jsonify({"error": "Unauthorized"}), 403
    files_to_delete = ["ml/models/random_forest.pkl", "ml/models/gradient_boosting.pkl", "ml/models/feature_columns.pkl"]
    for file in files_to_delete:
        if os.path.exists(file): os.remove(file)
    return jsonify({"status": "success"}), 200

# ================= USER DASHBOARD =================
@app.route('/user_dashboard')
def user_dashboard():
    role = session.get('role')
    if role == 'Admin': return redirect(url_for('admin_dashboard'))
    if role != 'User':
        return redirect(url_for('landing'))
    return render_template('user_dashboard.html',
                           username=session.get('username'),
                           email=session.get('email'))

from locations_data import INDIA_DISTRICT_DATA, INDIA_LOCATIONS, get_districts, get_district_cities

@app.route('/api/public_live_traffic')
def public_live_traffic():
    """Public endpoint — returns top 4 most recent live traffic routes for landing page."""
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT source, destination, traffic_volume, speed_kmh, congestion_level, updated_at
            FROM live_traffic
            WHERE updated_at >= NOW() - INTERVAL 30 MINUTE
            ORDER BY updated_at DESC
            LIMIT 4
        """)
        rows = cursor.fetchall()
        for r in rows:
            if r.get('updated_at'):
                r['updated_at'] = r['updated_at'].strftime('%H:%M:%S')
        return jsonify(rows)
    except Exception as e:
        return jsonify([]), 200
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/india_locations')
def api_india_locations():
    """Returns flat state->cities for backward compat."""
    return jsonify(INDIA_LOCATIONS)

@app.route('/api/districts/<state>')
def api_districts(state):
    """Returns list of districts for a given state."""
    return jsonify(get_districts(state))

@app.route('/api/district_cities/<state>/<district>')
def api_district_cities(state, district):
    """Returns list of cities in a given district."""
    return jsonify(get_district_cities(state, district))

@app.route('/api/fetch_route_traffic', methods=['POST'])
def fetch_route_traffic():
    """
    On-demand: geocode source+destination via Nominatim,
    get multiple route alternatives via OSRM with full geometry,
    compute traffic estimate per route, vehicle ETAs, store as user activity.
    """
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    import requests as req_lib
    data = request.get_json()
    source = data.get('source', '').strip()
    destination = data.get('destination', '').strip()
    state = data.get('state', '').strip()
    district = data.get('district', '').strip()
    if not source or not destination:
        return jsonify({"error": "Source and destination required"}), 400

    def geocode(place, st, dist=''):
        """Geocode using Nominatim — uses district for precision when available."""
        headers = {"User-Agent": "TrafficPredictorApp/1.0"}
        # Build queries from most specific to least specific
        queries = []
        if dist:
            queries.append(f"{place}, {dist} district, {st}, India")
            queries.append(f"{place}, {dist}, {st}, India")
        queries.append(f"{place}, {st}, India")
        queries.append(f"{place}, India")

        for q in queries:
            try:
                r = req_lib.get(
                    "https://nominatim.openstreetmap.org/search",
                    params={"q": q, "format": "json", "limit": 10,
                            "countrycodes": "in", "addressdetails": 1},
                    headers=headers, timeout=8
                )
                results = r.json()
                if not results:
                    continue
                # Score: exact first-word match + state match + importance
                def score(res):
                    display = res.get('display_name', '').lower()
                    first_word = display.split(',')[0].strip()
                    exact = (first_word == place.lower())
                    has_state = st.lower() in display
                    has_dist  = dist.lower() in display if dist else False
                    imp = float(res.get('importance', 0))
                    return exact * 10 + has_dist * 4 + has_state * 2 + imp
                best = max(results, key=score)
                return float(best['lat']), float(best['lon'])
            except Exception:
                pass
        return None, None

    src_lat, src_lon = geocode(source, state, district)
    dst_lat, dst_lon = geocode(destination, state, district)

    if not src_lat or not dst_lat:
        return jsonify({"error": f"Could not geocode '{source}' or '{destination}'. Try a more specific name."}), 400

    # Sanity check: if both places are in the same state, their coords should be within ~500km
    # If they're suspiciously far apart (>600km straight line), re-try with more specific query
    import math as _math
    def haversine_km(lat1, lon1, lat2, lon2):
        R = 6371
        dlat = _math.radians(lat2 - lat1)
        dlon = _math.radians(lon2 - lon1)
        a = _math.sin(dlat/2)**2 + _math.cos(_math.radians(lat1)) * _math.cos(_math.radians(lat2)) * _math.sin(dlon/2)**2
        return R * 2 * _math.atan2(_math.sqrt(a), _math.sqrt(1-a))

    straight_dist = haversine_km(src_lat, src_lon, dst_lat, dst_lon)

    # If straight-line distance > 400km for same-state route, geocoding is likely wrong
    if straight_dist > 400:
        # Try more specific search: add "city" to query
        def geocode_strict(place, st):
            headers = {"User-Agent": "TrafficPredictorApp/1.0"}
            try:
                r = req_lib.get(
                    "https://nominatim.openstreetmap.org/search",
                    params={"q": f"{place} city, {st}, India",
                            "format": "json", "limit": 3, "countrycodes": "in"},
                    headers=headers, timeout=8
                )
                results = r.json()
                for res in results:
                    if place.lower() in res.get('display_name', '').lower() and st.lower() in res.get('display_name', '').lower():
                        return float(res['lat']), float(res['lon'])
                if results:
                    return float(results[0]['lat']), float(results[0]['lon'])
            except Exception:
                pass
            return None, None

        new_src = geocode_strict(source, state)
        new_dst = geocode_strict(destination, state)
        if new_src[0] and new_dst[0]:
            new_dist = haversine_km(new_src[0], new_src[1], new_dst[0], new_dst[1])
            if new_dist < straight_dist:
                src_lat, src_lon = new_src
                dst_lat, dst_lon = new_dst
                straight_dist = new_dist

    # Get multiple route alternatives from OSRM with full geometry (polyline)
    osrm_url = f"http://router.project-osrm.org/route/v1/driving/{src_lon},{src_lat};{dst_lon},{dst_lat}"
    try:
        r = req_lib.get(osrm_url, params={
            "alternatives": "true",
            "overview": "full",
            "geometries": "geojson"
        }, timeout=12)
        osrm_data = r.json()
        if osrm_data.get('code') != 'Ok':
            return jsonify({"error": "Could not find a driving route between these locations."}), 400
        osrm_routes = osrm_data['routes']
    except Exception as e:
        return jsonify({"error": f"Routing service error: {str(e)}"}), 500

    # ── Real traffic via TomTom Flow API ──────────────────────────────────────
    # We sample TomTom at the midpoint of the route for a real congestion reading.
    import os as _os
    TOMTOM_KEY = _os.environ.get('TOMTOM_API_KEY', '')

    def get_tomtom_flow(lat, lon):
        """Fetch real traffic flow from TomTom for a coordinate."""
        if not TOMTOM_KEY:
            return None
        try:
            url = (f"https://api.tomtom.com/traffic/services/4/flowSegmentData"
                   f"/absolute/10/json?point={lat},{lon}&unit=KMPH&key={TOMTOM_KEY}")
            resp = req_lib.get(url, timeout=8)
            if resp.status_code == 200:
                seg = resp.json().get('flowSegmentData', {})
                current_speed   = seg.get('currentSpeed', 0)
                free_flow_speed = seg.get('freeFlowSpeed', 1)
                return {'current_speed': current_speed, 'free_flow_speed': free_flow_speed}
        except Exception:
            pass
        return None

    def flow_to_volume_and_level(current_speed, free_flow_speed, distance_km):
        """Convert TomTom speed ratio to realistic traffic volume."""
        ratio = current_speed / free_flow_speed if free_flow_speed > 0 else 1.0
        # Volume model: lower speed ratio = more vehicles
        if ratio >= 0.85:
            volume = int(800  + (1 - ratio) * 4000)
            level  = "Low"
        elif ratio >= 0.60:
            volume = int(2000 + (0.85 - ratio) * 8000)
            level  = "Moderate"
        elif ratio >= 0.35:
            volume = int(4000 + (0.60 - ratio) * 10000)
            level  = "High"
        else:
            volume = int(5500 + (0.35 - ratio) * 6000)
            level  = "Severe"
        volume = max(200, min(volume, 7000))
        return volume, level

    # Sample TomTom at route midpoint (most representative of actual road conditions)
    mid_lat = (src_lat + dst_lat) / 2
    mid_lon = (src_lon + dst_lon) / 2
    tomtom_flow = get_tomtom_flow(mid_lat, mid_lon)

    # Also sample at source and destination for better accuracy
    flow_src = get_tomtom_flow(src_lat, src_lon)
    flow_dst = get_tomtom_flow(dst_lat, dst_lon)

    # ── Build route results ────────────────────────────────────────────────────
    hour = datetime.now().hour
    day  = datetime.now().weekday()
    is_rush  = (7 <= hour <= 10 or 17 <= hour <= 20) and day < 5
    is_night = hour >= 22 or hour <= 5

    # Vehicle definitions
    VEHICLES = [
        {"name": "Car",     "icon": "🚗", "factor": 1.00, "avg_kmh": 40},
        {"name": "Bike",    "icon": "🏍️", "factor": 1.15, "avg_kmh": 45},
        {"name": "Auto",    "icon": "🛺", "factor": 0.85, "avg_kmh": 30},
        {"name": "Bus",     "icon": "🚌", "factor": 0.65, "avg_kmh": 25},
        {"name": "Train",   "icon": "🚆", "factor": 1.80, "avg_kmh": 80},
        {"name": "Walking", "icon": "🚶", "factor": None, "avg_kmh": 5},
    ]

    route_colors = ["#00e5ff", "#00e676", "#ff9100"]

    routes_result = []
    for i, rt in enumerate(osrm_routes[:3]):
        distance_km   = round(rt['distance'] / 1000, 2)
        free_flow_min = rt['duration'] / 60  # OSRM free-flow duration

        # ── Determine speed & volume ──────────────────────────────────────────
        if tomtom_flow and tomtom_flow['current_speed'] > 0:
            # REAL data from TomTom
            # Use average of available samples for this route
            speeds = [f['current_speed'] for f in [tomtom_flow, flow_src, flow_dst] if f and f['current_speed'] > 0]
            ff_speeds = [f['free_flow_speed'] for f in [tomtom_flow, flow_src, flow_dst] if f and f['free_flow_speed'] > 0]
            avg_current  = sum(speeds) / len(speeds)
            avg_freeflow = sum(ff_speeds) / len(ff_speeds) if ff_speeds else avg_current
            speed_kmh    = round(avg_current, 1)
            congested_min = round((distance_km / speed_kmh) * 60, 1) if speed_kmh > 0 else free_flow_min
            traffic_volume, congestion_level = flow_to_volume_and_level(avg_current, avg_freeflow, distance_km)
            data_source = "TomTom Live"
        else:
            # Fallback: time-of-day estimate (clearly labelled)
            congestion_factor = 1.6 if is_rush else (0.7 if is_night else 1.1)
            congested_min = round(free_flow_min * congestion_factor, 1)
            speed_kmh     = round((distance_km / congested_min) * 60, 1) if congested_min > 0 else 40
            # Realistic volume based on road type + time (NOT distance-multiplied)
            base_vol = 3500 if is_rush else (800 if is_night else 2000)
            # Add variance per route alternative
            traffic_volume = max(200, min(base_vol + (i * -300), 7000))
            if traffic_volume < 2000:   congestion_level = "Low"
            elif traffic_volume < 4000: congestion_level = "Moderate"
            elif traffic_volume < 5500: congestion_level = "High"
            else:                       congestion_level = "Severe"
            data_source = "Estimated (TomTom key missing)"

        # Per-vehicle ETAs
        vehicle_etas = []
        for v in VEHICLES:
            if v["name"] == "Train":
                # Train: fixed avg speed, not affected by road traffic
                t_min = round((distance_km / v["avg_kmh"]) * 60, 1)
                spd   = v["avg_kmh"]
            elif v["name"] == "Walking":
                t_min = round((distance_km / v["avg_kmh"]) * 60, 1)
                spd   = v["avg_kmh"]
            else:
                t_min = round(congested_min / v["factor"], 1)
                spd   = round((distance_km / t_min) * 60, 1) if t_min > 0 else v["avg_kmh"]
            hrs = f"{int(t_min//60)}h {int(t_min%60)}m" if t_min >= 60 else f"{round(t_min)}m"
            vehicle_etas.append({
                "name": v["name"], "icon": v["icon"],
                "duration_min": t_min, "duration_str": hrs, "speed_kmh": spd
            })

        # Extract geometry coordinates as [[lat,lon], ...]
        coords = rt['geometry']['coordinates']  # [[lon,lat], ...]
        geometry = [[c[1], c[0]] for c in coords]  # flip to [lat,lon] for Leaflet

        routes_result.append({
            "route_number": i + 1,
            "label": "Fastest Route" if i == 0 else f"Alternative Route {i}",
            "is_best": i == 0,
            "color": route_colors[i % len(route_colors)],
            "distance_km": distance_km,
            "free_flow_min": round(free_flow_min, 1),
            "congested_min": round(congested_min, 1),
            "speed_kmh": speed_kmh,
            "traffic_volume": traffic_volume,
            "congestion_level": congestion_level,
            "data_source": data_source,
            "vehicle_etas": vehicle_etas,
            "geometry": geometry
        })

    # Use best route values for DB storage
    best = routes_result[0]
    distance_km      = best["distance_km"]
    traffic_volume   = best["traffic_volume"]
    speed_kmh        = best["speed_kmh"]
    congestion_level = best["congestion_level"]
    actual_duration_min = best["congested_min"]
    free_flow_duration_min = best["free_flow_min"]

    result = {
        "source": source, "destination": destination, "state": state,
        "distance_km": distance_km,
        "free_flow_duration_min": free_flow_duration_min,
        "estimated_duration_min": actual_duration_min,
        "speed_kmh": speed_kmh,
        "traffic_volume": traffic_volume,
        "congestion_level": congestion_level,
        "data_source": routes_result[0].get("data_source", "Unknown"),
        "hour": hour, "day_of_week": day,
        "timestamp": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        "src_lat": src_lat, "src_lon": src_lon,
        "dst_lat": dst_lat, "dst_lon": dst_lon,
        "routes": routes_result
    }

    # Store in DB: live_traffic + traffic_history + user_activity
    # Also push to Kafka to maintain event-driven pipeline
    try:
        from confluent_kafka import Producer as KafkaProducer
        kp = KafkaProducer({'bootstrap.servers': 'localhost:9092'})
        kp.produce('traffic_updates', value=json.dumps({
            'route_id': f"USR{abs(hash(source+destination)) % 99999:05d}",
            'source': source, 'destination': destination,
            'distance_km': distance_km, 'traffic_volume': traffic_volume,
            'speed_kmh': speed_kmh, 'weather': 'N/A', 'temp': 0.0,
            'rain_1h': 0.0, 'congestion_level': congestion_level
        }).encode())
        kp.flush()
    except Exception:
        pass  # Kafka optional - fall through to direct DB write
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id FROM users WHERE username=%s", (session['username'],))
        user = cursor.fetchone()
        route_id = f"USR{abs(hash(source+destination)) % 99999:05d}"

        # Upsert live_traffic
        cursor.execute("""
            INSERT INTO live_traffic (route_id, source, destination, distance_km, traffic_volume,
                speed_kmh, weather, temp, rain_1h, congestion_level, updated_at)
            VALUES (%s,%s,%s,%s,%s,%s,'N/A',0,0,%s,NOW())
            ON DUPLICATE KEY UPDATE
                traffic_volume=VALUES(traffic_volume), speed_kmh=VALUES(speed_kmh),
                congestion_level=VALUES(congestion_level), updated_at=NOW()
        """, (route_id, source, destination, distance_km, traffic_volume, speed_kmh, congestion_level))

        # Append to history
        cursor.execute("""
            INSERT INTO traffic_history (route_id, source, destination, traffic_volume, speed_kmh,
                congestion_level, hour, day_of_week, recorded_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,NOW())
        """, (route_id, source, destination, traffic_volume, speed_kmh, congestion_level, hour, day))

        # Store user activity
        cursor.execute("""
            INSERT INTO user_activity (user_id, source, destination, state, distance_km,
                traffic_volume, congestion_level, fetched_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,NOW())
        """, (user['id'], source, destination, state, distance_km, traffic_volume, congestion_level))

        conn.commit()
    except Exception as e:
        pass  # Don't fail the response if DB write fails
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

    return jsonify(result)

@app.route('/api/multi_route', methods=['POST'])
def multi_route():
    """
    Returns multiple route alternatives with travel time per vehicle type.
    Uses OSRM alternatives=true for different paths.
    """
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    import requests as req_lib
    data = request.get_json()
    source      = data.get('source', '').strip()
    destination = data.get('destination', '').strip()
    state       = data.get('state', '').strip()
    district    = data.get('district', '').strip()
    if not source or not destination:
        return jsonify({"error": "Source and destination required"}), 400

    # Vehicle speed factors relative to car speed
    VEHICLES = {
        "Car":      {"factor": 1.0,  "icon": "🚗", "avg_speed_kmh": 40},
        "Bike":     {"factor": 1.15, "icon": "🏍️", "avg_speed_kmh": 45},
        "Auto":     {"factor": 0.85, "icon": "🛺", "avg_speed_kmh": 30},
        "Bus":      {"factor": 0.70, "icon": "🚌", "avg_speed_kmh": 25},
        "Walking":  {"factor": 0.15, "icon": "🚶", "avg_speed_kmh": 5},
    }

    def geocode(place, st):
        headers = {"User-Agent": "TrafficPredictorApp/1.0"}
        queries = []
        if district:
            queries.append(f"{place}, {district} district, {st}, India")
            queries.append(f"{place}, {district}, {st}, India")
        queries.append(f"{place}, {st}, India")
        queries.append(f"{place}, India")
        for q in queries:
            try:
                r = req_lib.get("https://nominatim.openstreetmap.org/search",
                    params={"q": q, "format": "json", "limit": 10, "countrycodes": "in", "addressdetails": 1},
                    headers=headers, timeout=8)
                results = r.json()
                if not results: continue
                def score(res):
                    display = res.get('display_name', '').lower()
                    first_word = display.split(',')[0].strip()
                    has_dist = district.lower() in display if district else False
                    return (first_word == place.lower()) * 10 + has_dist * 4 + (st.lower() in display) * 2 + float(res.get('importance', 0))
                best = max(results, key=score)
                return float(best['lat']), float(best['lon'])
            except Exception:
                pass
        return None, None

    src_lat, src_lon = geocode(source, state)
    dst_lat, dst_lon = geocode(destination, state)
    if not src_lat or not dst_lat:
        return jsonify({"error": f"Could not locate '{source}' or '{destination}'."}), 400

    # Get up to 3 alternative routes from OSRM
    try:
        r = req_lib.get(
            f"http://router.project-osrm.org/route/v1/driving/{src_lon},{src_lat};{dst_lon},{dst_lat}",
            params={"alternatives": "true", "overview": "false"},
            timeout=12
        )
        od = r.json()
        if od.get('code') != 'Ok':
            return jsonify({"error": "Could not find routes between these locations."}), 400
        osrm_routes = od['routes']
    except Exception as e:
        return jsonify({"error": f"Routing error: {str(e)}"}), 500

    # Traffic congestion factor based on time of day
    hour = datetime.now().hour
    day  = datetime.now().weekday()
    is_rush  = (7 <= hour <= 10 or 17 <= hour <= 20) and day < 5
    is_night = hour >= 22 or hour <= 5
    traffic_factor = 1.6 if is_rush else (0.7 if is_night else 1.1)
    congestion_level = "High" if is_rush else ("Low" if is_night else "Moderate")

    routes_result = []
    for i, rt in enumerate(osrm_routes):
        distance_km       = round(rt['distance'] / 1000, 2)
        free_flow_min     = rt['duration'] / 60
        congested_min     = free_flow_min * traffic_factor

        # Calculate ETA per vehicle
        vehicle_etas = {}
        for vname, vdata in VEHICLES.items():
            if vname == "Walking":
                # Walking uses fixed 5 km/h regardless of traffic
                walk_min = round((distance_km / 5) * 60, 1)
                vehicle_etas[vname] = {
                    "icon": vdata["icon"],
                    "duration_min": walk_min,
                    "speed_kmh": 5
                }
            else:
                adj_min  = round(congested_min / vdata["factor"], 1)
                spd      = round((distance_km / adj_min) * 60, 1) if adj_min > 0 else vdata["avg_speed_kmh"]
                vehicle_etas[vname] = {
                    "icon": vdata["icon"],
                    "duration_min": adj_min,
                    "speed_kmh": spd
                }

        traffic_volume = max(500, min(int(distance_km * (280 if is_rush else 60 if is_night else 150)), 7000))

        routes_result.append({
            "route_number": i + 1,
            "label": f"Route {i + 1}" if i > 0 else "Fastest Route",
            "is_best": i == 0,
            "distance_km": distance_km,
            "free_flow_min": round(free_flow_min, 1),
            "congested_min": round(congested_min, 1),
            "traffic_volume": traffic_volume,
            "congestion_level": congestion_level,
            "vehicle_etas": vehicle_etas
        })

    return jsonify({
        "source": source,
        "destination": destination,
        "state": state,
        "hour": hour,
        "congestion_context": "Rush Hour" if is_rush else ("Night" if is_night else "Normal"),
        "routes": routes_result
    })

@app.route('/api/predict_route_traffic', methods=['POST'])
def predict_route_traffic():
    """Fetch FRESH TomTom data + train RF with rich features + predict."""
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    import requests as req_lib, os as _os, math as _math, datetime as _dt
    data = request.get_json()
    source      = data.get('source', '').strip()
    destination = data.get('destination', '').strip()
    state       = data.get('state', '').strip()
    district    = data.get('district', '').strip()
    if not source or not destination:
        return jsonify({"error": "Source and destination required"}), 400
    TOMTOM_KEY = _os.environ.get('TOMTOM_API_KEY', '')
    # Step 1: Geocode
    def geocode(place, st):
        headers = {"User-Agent": "TrafficPredictorApp/1.0"}
        queries = []
        if district:
            queries.append(f"{place}, {district} district, {st}, India")
            queries.append(f"{place}, {district}, {st}, India")
        queries.append(f"{place}, {st}, India")
        queries.append(f"{place}, India")
        for q in queries:
            try:
                r = req_lib.get("https://nominatim.openstreetmap.org/search",
                    params={"q": q, "format": "json", "limit": 10, "countrycodes": "in", "addressdetails": 1},
                    headers=headers, timeout=8)
                results = r.json()
                if not results: continue
                def score(res):
                    display = res.get('display_name', '').lower()
                    first_word = display.split(',')[0].strip()
                    has_dist = district.lower() in display if district else False
                    return (first_word == place.lower()) * 10 + has_dist * 4 + (st.lower() in display) * 2 + float(res.get('importance', 0))
                best = max(results, key=score)
                return float(best['lat']), float(best['lon'])
            except Exception:
                pass
        return None, None
    src_lat, src_lon = geocode(source, state)
    dst_lat, dst_lon = geocode(destination, state)
    # Step 2: Fetch fresh TomTom data
    fresh_current = None
    data_source   = "DB cache"
    if src_lat and dst_lat and TOMTOM_KEY:
        mid_lat = (src_lat + dst_lat) / 2
        mid_lon = (src_lon + dst_lon) / 2
        def get_flow(lat, lon):
            try:
                url = (f"https://api.tomtom.com/traffic/services/4/flowSegmentData"
                       f"/absolute/10/json?point={lat},{lon}&unit=KMPH&key={TOMTOM_KEY}")
                resp = req_lib.get(url, timeout=8)
                if resp.status_code == 200:
                    seg = resp.json().get('flowSegmentData', {})
                    return seg.get('currentSpeed', 0), seg.get('freeFlowSpeed', 1)
            except Exception:
                pass
            return None, None
        flows = []
        for lat, lon in [(mid_lat, mid_lon), (src_lat, src_lon), (dst_lat, dst_lon)]:
            cs, ff = get_flow(lat, lon)
            if cs and cs > 0:
                flows.append((cs, ff))
        if flows:
            avg_cs = sum(f[0] for f in flows) / len(flows)
            avg_ff = sum(f[1] for f in flows) / len(flows)
            ratio  = avg_cs / avg_ff if avg_ff > 0 else 1.0
            if ratio >= 0.85:   vol, level = int(800  + (1-ratio)*4000),    "Low"
            elif ratio >= 0.60: vol, level = int(2000 + (0.85-ratio)*8000), "Moderate"
            elif ratio >= 0.35: vol, level = int(4000 + (0.60-ratio)*10000),"High"
            else:               vol, level = int(5500 + (0.35-ratio)*6000), "Severe"
            vol = max(200, min(vol, 7000))
            fresh_current = {"traffic_volume": vol, "speed_kmh": round(avg_cs, 1), "congestion_level": level}
            data_source = "TomTom Live"
            # Persist to DB
            try:
                conn2 = get_db_connection(); cur2 = conn2.cursor()
                now2  = datetime.now()
                route_id = f"USR{abs(hash(source+destination)) % 99999:05d}"
                try:
                    osrm_r = req_lib.get(
                        f"http://router.project-osrm.org/route/v1/driving/{src_lon},{src_lat};{dst_lon},{dst_lat}",
                        params={"overview":"false"}, timeout=8)
                    dist_km = round(osrm_r.json()['routes'][0]['distance'] / 1000, 2)
                except Exception:
                    dist_km = 0
                cur2.execute("""
                    INSERT INTO live_traffic (route_id,source,destination,distance_km,
                        traffic_volume,speed_kmh,weather,temp,rain_1h,congestion_level,updated_at)
                    VALUES (%s,%s,%s,%s,%s,%s,'N/A',0,0,%s,NOW())
                    ON DUPLICATE KEY UPDATE
                        traffic_volume=VALUES(traffic_volume),speed_kmh=VALUES(speed_kmh),
                        congestion_level=VALUES(congestion_level),updated_at=NOW()
                """, (route_id, source, destination, dist_km, vol, round(avg_cs,1), level))
                cur2.execute("""
                    INSERT INTO traffic_history (route_id,source,destination,traffic_volume,
                        speed_kmh,congestion_level,hour,day_of_week,recorded_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                """, (route_id, source, destination, vol, round(avg_cs,1), level, now2.hour, now2.weekday()))
                conn2.commit(); cur2.close(); conn2.close()
            except Exception:
                pass
    # Step 3: Get history from DB
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT traffic_volume, speed_kmh, hour, day_of_week,
                   MINUTE(recorded_at) as minute_of_hour
            FROM traffic_history
            WHERE LOWER(source)=LOWER(%s) AND LOWER(destination)=LOWER(%s)
            ORDER BY recorded_at DESC LIMIT 500
        """, (source, destination))
        history = cursor.fetchall()
        if not fresh_current:
            cursor.execute("""
                SELECT traffic_volume, speed_kmh, congestion_level
                FROM live_traffic
                WHERE LOWER(source)=LOWER(%s) AND LOWER(destination)=LOWER(%s)
                LIMIT 1
            """, (source, destination))
            current = cursor.fetchone()
        else:
            current = fresh_current
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()
    if not current:
        return jsonify({"error": "No data for this route. Please fetch live traffic first."}), 404
    now = datetime.now()
    # Step 4: Time-pattern fallback
    def time_pattern_estimate(minutes_ahead):
        future  = now + _dt.timedelta(minutes=minutes_ahead)
        h, d    = future.hour, future.weekday()
        is_rush  = (7 <= h <= 10 or 17 <= h <= 20) and d < 5
        is_night = h >= 22 or h <= 5
        base   = current['traffic_volume']
        factor = 1.35 if is_rush else (0.55 if is_night else 1.0)
        decay  = 1.0 - (minutes_ahead / 1200)
        vol = max(200, min(int(base * factor * decay), 7000))
        spd = max(5, round(current['speed_kmh'] * (1 / factor), 1))
        level = "Low" if vol < 2000 else "Moderate" if vol < 4000 else "High" if vol < 5500 else "Severe"
        return {"volume": vol, "speed": spd, "level": level, "method": "time-pattern"}
    if len(history) < 15:
        return jsonify({
            "source": source, "destination": destination,
            "data_source": data_source,
            "current": {"volume": current['traffic_volume'], "speed": current['speed_kmh'], "level": current['congestion_level']},
            "predictions": {"30min": time_pattern_estimate(30), "1hour": time_pattern_estimate(60), "2hours": time_pattern_estimate(120)},
            "data_points": len(history),
            "note": f"Only {len(history)} data points ({data_source}). Using time-of-day patterns."
        })
    # Step 5: Train RF with rich time features
    df = pd.DataFrame(history)
    df['hour']           = df['hour'].fillna(now.hour)
    df['day_of_week']    = df['day_of_week'].fillna(now.weekday())
    df['minute_of_hour'] = df['minute_of_hour'].fillna(0)
    df['is_rush']        = df['hour'].apply(lambda h: 1 if (7<=h<=10 or 17<=h<=20) else 0)
    df['is_night']       = df['hour'].apply(lambda h: 1 if (h>=22 or h<=5) else 0)
    df['is_weekend']     = df['day_of_week'].apply(lambda d: 1 if d >= 5 else 0)
    df['hour_sin']       = df['hour'].apply(lambda h: _math.sin(2*_math.pi*h/24))
    df['hour_cos']       = df['hour'].apply(lambda h: _math.cos(2*_math.pi*h/24))
    FEATURES = ['hour','day_of_week','minute_of_hour','is_rush','is_night','is_weekend','hour_sin','hour_cos']
    X     = df[FEATURES].fillna(0)
    y_vol = df['traffic_volume'].fillna(df['traffic_volume'].mean())
    y_spd = df['speed_kmh'].fillna(30)
    rf_vol = RandomForestRegressor(n_estimators=150, random_state=42, min_samples_leaf=2)
    rf_vol.fit(X, y_vol)
    rf_spd = RandomForestRegressor(n_estimators=150, random_state=42, min_samples_leaf=2)
    rf_spd.fit(X, y_spd)
    def ml_predict(minutes_ahead):
        future = now + _dt.timedelta(minutes=minutes_ahead)
        h, d   = future.hour, future.weekday()
        row = pd.DataFrame([{
            'hour': h, 'day_of_week': d, 'minute_of_hour': future.minute,
            'is_rush':    1 if (7<=h<=10 or 17<=h<=20) else 0,
            'is_night':   1 if (h>=22 or h<=5) else 0,
            'is_weekend': 1 if d >= 5 else 0,
            'hour_sin':   _math.sin(2*_math.pi*h/24),
            'hour_cos':   _math.cos(2*_math.pi*h/24),
        }])
        vol = max(200, min(int(rf_vol.predict(row)[0]), 7000))
        spd = max(5, round(float(rf_spd.predict(row)[0]), 1))
        level = "Low" if vol < 2000 else "Moderate" if vol < 4000 else "High" if vol < 5500 else "Severe"
        return {"volume": vol, "speed": spd, "level": level, "method": "RandomForest"}
    return jsonify({
        "source": source, "destination": destination,
        "data_source": data_source,
        "current": {"volume": current['traffic_volume'], "speed": current['speed_kmh'], "level": current['congestion_level']},
        "predictions": {"30min": ml_predict(30), "1hour": ml_predict(60), "2hours": ml_predict(120)},
        "data_points": len(history),
        "note": f"RandomForest trained on {len(history)} data points — {data_source}."
    })


@app.route('/api/user_activity')
def get_user_activity():
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id FROM users WHERE username=%s", (session['username'],))
        user = cursor.fetchone()
        cursor.execute("""
            SELECT source, destination, state, distance_km, traffic_volume,
                   congestion_level, fetched_at
            FROM user_activity WHERE user_id=%s
            ORDER BY fetched_at DESC LIMIT 20
        """, (user['id'],))
        rows = cursor.fetchall()
        for r in rows:
            if r.get('fetched_at'):
                r['fetched_at'] = r['fetched_at'].strftime('%d %b %Y %H:%M')
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/live_traffic')
def api_live_traffic():
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT * FROM live_traffic
            WHERE updated_at >= NOW() - INTERVAL 10 MINUTE
            ORDER BY congestion_level DESC
        """)
        rows = cursor.fetchall()
        for r in rows:
            if r.get('updated_at'):
                r['updated_at'] = r['updated_at'].strftime('%H:%M:%S')
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/route_live_status', methods=['POST'])
def route_live_status():
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    data = request.get_json()
    source      = data.get('source', '').strip()
    destination = data.get('destination', '').strip()
    if not source or not destination:
        return jsonify({"error": "Source and destination required"}), 400
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("""
            SELECT source, destination, distance_km, traffic_volume,
                   speed_kmh, congestion_level, updated_at
            FROM live_traffic
            WHERE LOWER(source)=LOWER(%s) AND LOWER(destination)=LOWER(%s)
            LIMIT 1
        """, (source, destination))
        row = cursor.fetchone()
        if not row:
            return jsonify({"error": "No live data yet for this route"}), 404
        if row.get('updated_at'):
            row['updated_at'] = row['updated_at'].strftime('%Y-%m-%d %H:%M:%S')
        return jsonify(row)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/my_reminder_routes')
def my_reminder_routes():
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id FROM users WHERE username=%s", (session['username'],))
        user = cursor.fetchone()
        if not user:
            return jsonify([])
        cursor.execute("""
            SELECT r.id, r.source, r.destination, r.notify_on,
                   lt.traffic_volume, lt.speed_kmh, lt.congestion_level,
                   lt.distance_km, lt.updated_at
            FROM reminders r
            LEFT JOIN live_traffic lt
                ON LOWER(lt.source)=LOWER(r.source)
                AND LOWER(lt.destination)=LOWER(r.destination)
            WHERE r.user_id=%s AND r.is_active=1
            ORDER BY r.created_at DESC
        """, (user['id'],))
        rows = cursor.fetchall()
        for r in rows:
            if r.get('updated_at'):
                r['updated_at'] = r['updated_at'].strftime('%H:%M:%S')
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/reminders', methods=['GET'])
def get_reminders():
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id FROM users WHERE username=%s", (session['username'],))
        user = cursor.fetchone()
        cursor.execute("""
            SELECT id, source, destination, notify_on, is_active, created_at
            FROM reminders WHERE user_id=%s ORDER BY created_at DESC
        """, (user['id'],))
        reminders = cursor.fetchall()
        for r in reminders:
            if r.get('created_at'):
                r['created_at'] = r['created_at'].strftime('%Y-%m-%d %H:%M')
        return jsonify(reminders)
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/reminders', methods=['POST'])
def add_reminder():
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    data = request.get_json()
    source      = data.get('source', '').strip()
    destination = data.get('destination', '').strip()
    notify_on   = data.get('notify_on', 'any')
    if not source or not destination:
        return jsonify({"error": "Source and destination required"}), 400
    if notify_on not in ['low', 'heavy', 'any']:
        return jsonify({"error": "Invalid notify_on value"}), 400
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id FROM users WHERE username=%s", (session['username'],))
        user = cursor.fetchone()
        cursor.execute("""
            INSERT INTO reminders (user_id, source, destination, notify_on)
            VALUES (%s, %s, %s, %s)
        """, (user['id'], source, destination, notify_on))
        conn.commit()
        return jsonify({"success": True, "message": "Reminder set successfully!"})
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/reminders/<int:reminder_id>', methods=['DELETE'])
def delete_reminder(reminder_id):
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id FROM users WHERE username=%s", (session['username'],))
        user = cursor.fetchone()
        cursor.execute("DELETE FROM reminders WHERE id=%s AND user_id=%s", (reminder_id, user['id']))
        conn.commit()
        return jsonify({"success": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/api/reminders/<int:reminder_id>/toggle', methods=['POST'])
def toggle_reminder(reminder_id):
    if 'username' not in session:
        return jsonify({"error": "Unauthorized"}), 401
    try:
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id FROM users WHERE username=%s", (session['username'],))
        user = cursor.fetchone()
        cursor.execute("UPDATE reminders SET is_active = NOT is_active WHERE id=%s AND user_id=%s",
                       (reminder_id, user['id']))
        conn.commit()
        return jsonify({"success": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals() and conn.is_connected(): conn.close()

@app.route('/forgot_password', methods=['GET', 'POST'])
def forgot_password():
    if request.method == 'POST':
        email = request.form.get('email', '').strip()
        try:
            conn = get_db_connection()
            cursor = conn.cursor(dictionary=True)
            cursor.execute("SELECT * FROM users WHERE email=%s", (email,))
            user = cursor.fetchone()
        finally:
            if 'cursor' in locals(): cursor.close()
            if 'conn' in locals() and conn.is_connected(): conn.close()
        if user:
            token = serializer.dumps(email, salt='password-reset')
            reset_url = url_for('reset_password', token=token, _external=True)
            try:
                msg = Message(subject="Reset Your Traffic Predictor Password", recipients=[email])
                msg.html = f"""
                <div style="font-family:Arial,sans-serif;max-width:500px;margin:auto;background:#0a0e17;color:white;padding:30px;border-radius:12px;border:1px solid #00e5ff;">
                    <h2 style="color:#00e5ff;">Password Reset Request</h2>
                    <p>Hi <strong>{user['username']}</strong>,</p>
                    <p>Click the button below to reset your password. This link expires in <strong>30 minutes</strong>.</p>
                    <a href="{reset_url}" style="display:inline-block;margin:20px 0;padding:12px 28px;background:linear-gradient(90deg,#00e5ff,#1e88e5);color:white;text-decoration:none;border-radius:30px;font-weight:bold;">Reset Password</a>
                    <p style="color:#aaa;font-size:0.85rem;">If you didn't request this, ignore this email.</p>
                </div>"""
                mail.send(msg)
            except Exception as e:
                return render_template('login.html', error=f"Failed to send email: {str(e)}")
        return render_template('login.html', success_msg="If that email is registered, a reset link has been sent.")
    return render_template('forgot_password.html')

@app.route('/reset_password/<token>', methods=['GET', 'POST'])
def reset_password(token):
    try:
        email = serializer.loads(token, salt='password-reset', max_age=1800)
    except SignatureExpired:
        return render_template('login.html', error="Reset link has expired. Please request a new one.")
    except BadSignature:
        return render_template('login.html', error="Invalid reset link.")
    if request.method == 'POST':
        password = request.form.get('password')
        confirm  = request.form.get('confirm_password')
        if password != confirm:
            return render_template('reset_password.html', token=token, error="Passwords do not match.")
        if len(password) < 8 or not re.search(r"[A-Z]", password) or not re.search(r"[a-z]", password) \
                or not re.search(r"[0-9]", password) or not re.search(r"[@$!%*?&#]", password):
            return render_template('reset_password.html', token=token, error="Password does not meet requirements.")
        try:
            conn = get_db_connection()
            cursor = conn.cursor()
            cursor.execute("UPDATE users SET password=%s WHERE email=%s",
                           (generate_password_hash(password), email))
            conn.commit()
        finally:
            if 'cursor' in locals(): cursor.close()
            if 'conn' in locals() and conn.is_connected(): conn.close()
        return render_template('login.html', success=True, registered_username="Password updated! Please log in.")
    return render_template('reset_password.html', token=token)


if __name__ == '__main__':
    app.run(debug=True)
