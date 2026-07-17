"""
Kafka Consumer - Stores traffic data, sends email alerts for reminders,
AND continuously fetches live data for routes with active reminders using OSRM.
Run: python kafka/traffic_consumer.py
"""
import json, sys, os, smtplib, time, threading, requests
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import datetime, timedelta
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env'))
from confluent_kafka import Consumer, KafkaError
import mysql.connector

KAFKA_TOPIC  = 'traffic_updates'
KAFKA_BROKER = 'localhost:9092'
NOTIFY_COOLDOWN_MINUTES = 30   # cooldown for 'low' and 'heavy' reminders
NOTIFY_COOLDOWN_ANY_SEC = 90   # cooldown for 'any' reminders — matches fetch interval
REMINDER_FETCH_INTERVAL = 90   # fetch reminder routes every 90 seconds

DB_CONFIG = {
    'host': 'localhost', 'user': 'root',
    'password': 'password', 'database': 'traffic_db'
}
MAIL_EMAIL    = os.environ.get('MAIL_EMAIL')
MAIL_PASSWORD = os.environ.get('MAIL_PASSWORD')

def get_conn():
    return mysql.connector.connect(**DB_CONFIG)

def upsert_traffic(data):
    conn = get_conn()
    cursor = conn.cursor()
    now = datetime.now()
    cursor.execute("""
        INSERT INTO live_traffic (route_id, source, destination, distance_km, traffic_volume,
            speed_kmh, weather, temp, rain_1h, congestion_level, updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON DUPLICATE KEY UPDATE
            traffic_volume=VALUES(traffic_volume), speed_kmh=VALUES(speed_kmh),
            weather=VALUES(weather), temp=VALUES(temp), rain_1h=VALUES(rain_1h),
            congestion_level=VALUES(congestion_level), updated_at=VALUES(updated_at)
    """, (data['route_id'], data['source'], data['destination'], data['distance_km'],
          data['traffic_volume'], data['speed_kmh'],
          data.get('weather','N/A'), data.get('temp',0.0), data.get('rain_1h',0.0),
          data['congestion_level'], now))
    cursor.execute("""
        INSERT INTO traffic_history (route_id, source, destination, traffic_volume, speed_kmh,
            congestion_level, hour, day_of_week, recorded_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """, (data['route_id'], data['source'], data['destination'],
          data['traffic_volume'], data['speed_kmh'], data['congestion_level'],
          now.hour, now.weekday(), now))
    conn.commit()
    cursor.close()
    conn.close()

def send_email(to_email, subject, html_body):
    if not MAIL_EMAIL or not MAIL_PASSWORD or 'your_gmail' in (MAIL_EMAIL or ''):
        return False
    try:
        msg = MIMEMultipart('alternative')
        msg['Subject'] = subject
        msg['From']    = MAIL_EMAIL
        msg['To']      = to_email
        msg.attach(MIMEText(html_body, 'html'))
        with smtplib.SMTP('smtp.gmail.com', 587) as server:
            server.starttls()
            server.login(MAIL_EMAIL, MAIL_PASSWORD)
            server.sendmail(MAIL_EMAIL, to_email, msg.as_string())
        return True
    except Exception as e:
        print(f"[Consumer] Email error: {e}")
        return False

def check_and_notify(data):
    conn = get_conn()
    cursor = conn.cursor(dictionary=True)
    cursor.execute("""
        SELECT r.id, r.notify_on, r.last_notified, u.email, u.username
        FROM reminders r JOIN users u ON r.user_id = u.id
        WHERE LOWER(r.source)=LOWER(%s) AND LOWER(r.destination)=LOWER(%s) AND r.is_active=1
    """, (data['source'], data['destination']))
    reminders = cursor.fetchall()
    vol   = data['traffic_volume']
    level = data['congestion_level']
    src   = data['source']
    dst   = data['destination']
    spd   = data.get('speed_kmh', 0)
    dist  = data.get('distance_km', 0)

    # Color map per congestion level
    LEVEL_COLORS = {
        "Low":      {"badge": "#00e676", "bg": "rgba(0,230,118,.12)",  "border": "rgba(0,230,118,.5)",  "icon": "🟢"},
        "Moderate": {"badge": "#ffea00", "bg": "rgba(255,234,0,.12)",  "border": "rgba(255,234,0,.5)",  "icon": "🟡"},
        "High":     {"badge": "#ff9100", "bg": "rgba(255,145,0,.12)",  "border": "rgba(255,145,0,.5)",  "icon": "🟠"},
        "Severe":   {"badge": "#ff5252", "bg": "rgba(255,82,82,.12)",  "border": "rgba(255,82,82,.5)",  "icon": "🔴"},
    }
    colors = LEVEL_COLORS.get(level, LEVEL_COLORS["Moderate"])

    for rem in reminders:
        now = datetime.now()

        # Per-type cooldown logic
        if rem['last_notified']:
            if rem['notify_on'] == 'any':
                # 'any' uses 90s cooldown so user gets notified every fetch cycle
                cooldown_sec = NOTIFY_COOLDOWN_ANY_SEC
                if now < rem['last_notified'] + timedelta(seconds=cooldown_sec):
                    continue
            else:
                # 'low' and 'heavy' use 30-minute cooldown to avoid spam
                if now < rem['last_notified'] + timedelta(minutes=NOTIFY_COOLDOWN_MINUTES):
                    continue

        should_notify = False
        subject       = ""

        if rem['notify_on'] == 'low' and vol < 2000:
            should_notify = True
            subject = f"🟢 Low Traffic Alert: {src} → {dst}"
        elif rem['notify_on'] == 'heavy' and vol >= 4000:
            should_notify = True
            subject = f"{colors['icon']} {level} Traffic Alert: {src} → {dst}"
        elif rem['notify_on'] == 'any':
            should_notify = True
            subject = f"{colors['icon']} Traffic Update [{level}]: {src} → {dst}"

        if not should_notify or not rem['email']:
            continue

        # Determine ETA estimate
        eta_min = round((dist / spd) * 60, 0) if spd > 0 and dist > 0 else None
        eta_str = f"{int(eta_min)} min" if eta_min else "N/A"

        # Progress bar width for congestion (0-100%)
        bar_pct = min(100, int((vol / 7000) * 100))

        html = f"""<!DOCTYPE html>
<html>
<head><meta charset="UTF-8"></head>
<body style="margin:0;padding:0;background:#0d1117;font-family:'Segoe UI',Arial,sans-serif;">
<div style="max-width:540px;margin:30px auto;background:#0a0e17;border-radius:18px;overflow:hidden;border:1px solid {colors['border']};box-shadow:0 8px 32px rgba(0,0,0,.6);">

  <!-- Header -->
  <div style="background:linear-gradient(135deg,#0d1b2a,#0a0e17);padding:28px 30px 20px;border-bottom:1px solid rgba(255,255,255,.06);">
    <div style="display:flex;align-items:center;gap:12px;margin-bottom:6px;">
      <span style="font-size:1.6rem;">🚦</span>
      <span style="color:#00e5ff;font-size:1.2rem;font-weight:700;letter-spacing:.5px;">Traffic Predictor</span>
    </div>
    <div style="color:{colors['badge']};font-size:1.5rem;font-weight:800;margin-top:4px;">{colors['icon']} {level} Traffic</div>
    <div style="color:#aaa;font-size:.85rem;margin-top:4px;">{src} &rarr; {dst}</div>
  </div>

  <!-- Body -->
  <div style="padding:24px 30px;">
    <p style="color:#ccc;font-size:.9rem;margin:0 0 20px;">Hi <strong style="color:#fff;">{rem['username']}</strong>, here is your live traffic update:</p>

    <!-- Route card -->
    <div style="background:{colors['bg']};border:1px solid {colors['border']};border-radius:14px;padding:20px;margin-bottom:20px;">
      <div style="font-size:1.1rem;font-weight:700;color:#fff;margin-bottom:14px;">{src} &rarr; {dst}</div>

      <!-- Status badge -->
      <div style="margin-bottom:14px;">
        <span style="background:{colors['badge']};color:#000;font-weight:800;font-size:.85rem;padding:5px 16px;border-radius:20px;display:inline-block;">{level.upper()}</span>
      </div>

      <!-- Stats table -->
      <table style="width:100%;border-collapse:collapse;font-size:.88rem;">
        <tr style="border-bottom:1px solid rgba(255,255,255,.06);">
          <td style="padding:9px 0;color:#888;width:40%;">🚗 Speed</td>
          <td style="padding:9px 0;color:#fff;font-weight:600;">{spd} km/h</td>
        </tr>
        <tr style="border-bottom:1px solid rgba(255,255,255,.06);">
          <td style="padding:9px 0;color:#888;">📊 Volume</td>
          <td style="padding:9px 0;color:#fff;font-weight:600;">{vol} vehicles/hr</td>
        </tr>
        <tr style="border-bottom:1px solid rgba(255,255,255,.06);">
          <td style="padding:9px 0;color:#888;">📍 Distance</td>
          <td style="padding:9px 0;color:#fff;font-weight:600;">{dist} km</td>
        </tr>
        <tr style="border-bottom:1px solid rgba(255,255,255,.06);">
          <td style="padding:9px 0;color:#888;">⏱ Est. Travel</td>
          <td style="padding:9px 0;color:#fff;font-weight:600;">{eta_str}</td>
        </tr>
        <tr>
          <td style="padding:9px 0;color:#888;">🕐 Time</td>
          <td style="padding:9px 0;color:#fff;font-weight:600;">{now.strftime('%d %b %Y, %H:%M')}</td>
        </tr>
      </table>

      <!-- Congestion bar -->
      <div style="margin-top:16px;">
        <div style="display:flex;justify-content:space-between;font-size:.72rem;color:#666;margin-bottom:5px;">
          <span>Congestion Level</span><span>{bar_pct}%</span>
        </div>
        <div style="background:rgba(255,255,255,.08);border-radius:6px;height:8px;overflow:hidden;">
          <div style="width:{bar_pct}%;height:100%;background:{colors['badge']};border-radius:6px;transition:width .3s;"></div>
        </div>
        <div style="display:flex;justify-content:space-between;font-size:.68rem;color:#444;margin-top:4px;">
          <span style="color:#00e676;">Low</span><span style="color:#ffea00;">Moderate</span><span style="color:#ff9100;">High</span><span style="color:#ff5252;">Severe</span>
        </div>
      </div>
    </div>

    <!-- Advice -->
    <div style="background:rgba(255,255,255,.03);border-radius:10px;padding:14px 16px;margin-bottom:20px;font-size:.82rem;color:#aaa;border-left:3px solid {colors['badge']};">
      {'🟢 <strong style="color:#00e676;">Good time to travel!</strong> Traffic is light on this route.' if level == 'Low' else
       '🟡 <strong style="color:#ffea00;">Moderate traffic.</strong> Expect some delays. Plan accordingly.' if level == 'Moderate' else
       '🟠 <strong style="color:#ff9100;">Heavy traffic ahead.</strong> Consider alternate routes or delay your trip.' if level == 'High' else
       '🔴 <strong style="color:#ff5252;">Severe congestion!</strong> Strongly recommend avoiding this route right now.'}
    </div>

    <p style="color:#444;font-size:.75rem;text-align:center;margin:0;">
      You are receiving this because you set a reminder on <strong style="color:#555;">Traffic Predictor</strong>.<br>
      Manage your reminders in your dashboard to pause or delete alerts.
    </p>
  </div>

  <!-- Footer -->
  <div style="background:rgba(0,0,0,.3);padding:14px 30px;text-align:center;border-top:1px solid rgba(255,255,255,.05);">
    <span style="color:#00e5ff;font-size:.8rem;font-weight:600;">🚦 Traffic Predictor</span>
    <span style="color:#333;font-size:.75rem;margin-left:10px;">Real-time traffic monitoring</span>
  </div>
</div>
</body>
</html>"""

        if send_email(rem['email'], subject, html):
            cursor.execute("UPDATE reminders SET last_notified=%s WHERE id=%s", (now, rem['id']))
            conn.commit()
            print(f"[Consumer] Email sent to {rem['email']} | {level} on {src}->{dst}")
    cursor.close()
    conn.close()

def geocode(place, state="India"):
    headers = {"User-Agent": "TrafficPredictorApp/1.0"}
    queries = [f"{place}, {state}, India", f"{place}, India"]
    for q in queries:
        try:
            r = requests.get("https://nominatim.openstreetmap.org/search",
                params={"q": q, "format": "json", "limit": 10, "countrycodes": "in", "addressdetails": 1},
                headers=headers, timeout=8)
            results = r.json()
            if not results:
                continue
            def score(res):
                display = res.get('display_name', '').lower()
                first_word = display.split(',')[0].strip()
                return (first_word == place.lower()) * 10 + (place.lower() in display) * 3 + (state.lower() in display) * 2 + float(res.get('importance', 0))
            best = max(results, key=score)
            return float(best['lat']), float(best['lon'])
        except Exception:
            pass
    return None, None

TOMTOM_API_KEY = os.environ.get('TOMTOM_API_KEY', '')

def get_tomtom_flow(lat, lon):
    """Fetch real traffic speed from TomTom Flow API."""
    if not TOMTOM_API_KEY:
        return None, None
    try:
        url = (f"https://api.tomtom.com/traffic/services/4/flowSegmentData"
               f"/absolute/10/json?point={lat},{lon}&unit=KMPH&key={TOMTOM_API_KEY}")
        resp = requests.get(url, timeout=8)
        if resp.status_code == 200:
            seg = resp.json().get('flowSegmentData', {})
            return seg.get('currentSpeed', 0), seg.get('freeFlowSpeed', 1)
    except Exception:
        pass
    return None, None

def tomtom_to_volume_level(current_speed, free_flow_speed):
    """Convert TomTom speed ratio to traffic volume and congestion level."""
    ratio = current_speed / free_flow_speed if free_flow_speed > 0 else 1.0
    if ratio >= 0.85:   vol, level = int(800  + (1-ratio)*4000),    "Low"
    elif ratio >= 0.60: vol, level = int(2000 + (0.85-ratio)*8000), "Moderate"
    elif ratio >= 0.35: vol, level = int(4000 + (0.60-ratio)*10000),"High"
    else:               vol, level = int(5500 + (0.35-ratio)*6000), "Severe"
    return max(200, min(vol, 7000)), level

def fetch_reminder_routes():
    """Continuously fetch REAL live traffic (TomTom) for all active reminder routes."""
    while True:
        try:
            conn = get_conn()
            cursor = conn.cursor(dictionary=True)
            cursor.execute("SELECT DISTINCT r.source, r.destination FROM reminders r WHERE r.is_active=1")
            routes = cursor.fetchall()
            cursor.close()
            conn.close()

            for route in routes:
                src, dst = route['source'], route['destination']
                try:
                    src_lat, src_lon = geocode(src)
                    dst_lat, dst_lon = geocode(dst)
                    if not src_lat or not dst_lat:
                        print(f"[Reminder] Could not geocode {src} or {dst}")
                        continue

                    # Get OSRM route for distance
                    osrm = requests.get(
                        f"http://router.project-osrm.org/route/v1/driving/{src_lon},{src_lat};{dst_lon},{dst_lat}",
                        params={"overview": "false"}, timeout=10)
                    od = osrm.json()
                    if od.get('code') != 'Ok':
                        continue
                    distance_km   = round(od['routes'][0]['distance'] / 1000, 2)
                    free_flow_min = od['routes'][0]['duration'] / 60

                    # ── TomTom real traffic ──────────────────────────────────
                    mid_lat = (src_lat + dst_lat) / 2
                    mid_lon = (src_lon + dst_lon) / 2

                    flows = []
                    for lat, lon in [(mid_lat, mid_lon), (src_lat, src_lon), (dst_lat, dst_lon)]:
                        cs, ff = get_tomtom_flow(lat, lon)
                        if cs and cs > 0:
                            flows.append((cs, ff))
                        time.sleep(0.3)  # rate limit TomTom

                    if flows:
                        avg_cs = sum(f[0] for f in flows) / len(flows)
                        avg_ff = sum(f[1] for f in flows) / len(flows)
                        traffic_volume, level = tomtom_to_volume_level(avg_cs, avg_ff)
                        speed_kmh = round(avg_cs, 1)
                        data_src  = "TomTom"
                    else:
                        # Fallback: time-of-day estimate
                        hour = datetime.now().hour
                        day  = datetime.now().weekday()
                        is_rush  = (7 <= hour <= 10 or 17 <= hour <= 20) and day < 5
                        is_night = hour >= 22 or hour <= 5
                        factor   = 1.6 if is_rush else (0.7 if is_night else 1.1)
                        actual_min = free_flow_min * factor
                        speed_kmh  = round((distance_km / actual_min) * 60, 1) if actual_min > 0 else 40
                        base_vol   = 3500 if is_rush else (800 if is_night else 2000)
                        traffic_volume = max(200, min(base_vol, 7000))
                        level    = "Low" if traffic_volume < 2000 else "Moderate" if traffic_volume < 4000 else "High" if traffic_volume < 5500 else "Severe"
                        data_src = "Estimated"

                    route_id = f"REM{abs(hash(src+dst)) % 99999:05d}"
                    data = {
                        'route_id': route_id, 'source': src, 'destination': dst,
                        'distance_km': distance_km, 'traffic_volume': traffic_volume,
                        'speed_kmh': speed_kmh, 'weather': 'N/A', 'temp': 0.0,
                        'rain_1h': 0.0, 'congestion_level': level
                    }
                    upsert_traffic(data)
                    check_and_notify(data)
                    print(f"[Reminder] {src} -> {dst} | {level} | {traffic_volume} vol | {speed_kmh} km/h | {data_src}")
                    time.sleep(1)

                except Exception as e:
                    print(f"[Reminder] Error for {src}->{dst}: {e}")

        except Exception as e:
            print(f"[Reminder] DB error: {e}")

        time.sleep(REMINDER_FETCH_INTERVAL)

def main():
    # Start reminder fetcher in background thread
    t = threading.Thread(target=fetch_reminder_routes, daemon=True)
    t.start()
    print(f"[Consumer] Reminder fetcher started (every {REMINDER_FETCH_INTERVAL}s)")

    # Kafka consumer for producer-pushed data
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'traffic_consumer_group',
        'auto.offset.reset': 'latest'
    })
    consumer.subscribe([KAFKA_TOPIC])
    print(f"[Consumer] Listening on Kafka topic '{KAFKA_TOPIC}'...\n")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None: continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF: continue
                print(f"[Consumer] Kafka error: {msg.error()}")
                continue
            data = json.loads(msg.value().decode('utf-8'))
            upsert_traffic(data)
            check_and_notify(data)
            print(f"[Consumer] Kafka: {data['route_id']} | {data['congestion_level']} | {data['traffic_volume']} vol")
    except KeyboardInterrupt:
        print("\n[Consumer] Stopped.")
    finally:
        consumer.close()

if __name__ == '__main__':
    main()
