import os
import io
import re
import csv
import json
import time
import random
import base64
import sqlite3
import threading
import urllib.parse
from datetime import datetime
from collections import deque
import requests
from dotenv import load_dotenv
from flask import Flask, request, jsonify, send_from_directory, Response
from flask_cors import CORS
import paho.mqtt.client as mqtt

# Muat variabel rahasia dari file .env
load_dotenv()

# ==============================================================================
# HELPER SNAPSHOT ESP32-CAM (MODE FOTO ASLI TANPA FILTER)
# ==============================================================================
def enhance_esp32_snapshot(raw_bytes: bytes) -> bytes:
    # Bypass: kembalikan foto asli langsung dari ESP32-CAM tanpa filter
    return raw_bytes

# ==============================================================================
# KONFIGURASI BROKER HIVEMQ, DATABASE, TARIF PLN, CALLMEBOT & IP KAMERA
# ==============================================================================
MQTT_BROKER = os.environ.get("MQTT_BROKER", "broker.hivemq.com")
MQTT_PORT = int(os.environ.get("MQTT_PORT", 1883))
TOPIC_SENSOR = "smartfarming/smkn4/sensor"
TOPIC_RELAY = "smartfarming/smkn4/relay"
TOPIC_CAM_CMD = "smartfarming/smkn4/cam_cmd"
TOPIC_TUNNEL_URL = "agrisense/config/tunnel_url"

DB_FILE = "agrisense.db"
DB_SAVE_INTERVAL = 10
last_db_save_time = 0

TARIF_PLN_PER_KWH = 1444.70
CONFIG_FILE = "cam_config.json"
TARGET_CONFIG_FILE = "target_config.json"

# Folder penyimpanan foto utama & arsip foto per jam
STATIC_DIR = "static"
HOURLY_SNAP_DIR = os.path.join(STATIC_DIR, "history_esp32")
os.makedirs(STATIC_DIR, exist_ok=True)
os.makedirs(HOURLY_SNAP_DIR, exist_ok=True)

# Mengambil API Key dari .env atau Environment Variables
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
WA_PHONE = os.environ.get("WA_PHONE", "").strip()
WA_API_KEY = os.environ.get("WA_API_KEY", "").strip()

# Interval CallMeBot (15 menit = 900 detik) & Interval Auto-Snapshot ESP32 (1 jam = 3600 detik)
WA_REGULAR_INTERVAL = 900
HOURLY_SNAP_INTERVAL = 3600
MAX_SNAPSHOT_AGE_DAYS = 14  # Hapus otomatis arsip foto > 14 hari agar memori Termux aman

last_wa_regular_time = time.time()
last_hourly_snap_time = 0
latest_hourly_snapshot_file = "-"
has_received_real_sensor = False
mqtt_connected = False
server_start_time = time.time()

# Pelacak waktu terakhir upload foto masuk dari sekolah (ESP32 & HP)
LAST_UPLOAD_TS = {"esp32": 0.0, "hp": 0.0}

wa_alert_lock = threading.Lock()
db_lock = threading.Lock()

DEFAULT_CAM_CONFIG = {
    "esp32_ip": "192.168.1.105",
    "hp_ip": "192.168.0.101:8080"
}

PHASE_TARGETS = {
    1: {"name": "Minggu 1 - Adaptasi Bibit", "min_ppm": 400, "max_ppm": 550, "min_ph": 5.5, "max_ph": 6.5},
    2: {"name": "Minggu 2-3 - Vegetatif Aktif", "min_ppm": 560, "max_ppm": 750, "min_ph": 5.5, "max_ph": 6.5},
    3: {"name": "Minggu 4-5 - Panen / Dewasa", "min_ppm": 700, "max_ppm": 840, "min_ph": 5.5, "max_ph": 6.5}
}

def load_target_config():
    if os.path.exists(TARGET_CONFIG_FILE):
        try:
            with open(TARGET_CONFIG_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
                for k, v in saved.items():
                    idx = int(k)
                    if idx in PHASE_TARGETS and isinstance(v, dict):
                        PHASE_TARGETS[idx].update(v)
        except Exception as e:
            print(f"[TARGET CONFIG LOAD ERROR] {e}")

def save_target_config():
    try:
        with open(TARGET_CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(PHASE_TARGETS, f, indent=2)
    except Exception as e:
        print(f"[TARGET CONFIG SAVE ERROR] {e}")

load_target_config()

# Kapasitas wadah 23cm x 33cm x 20cm = 15.180 cm3 (Kapasitas Efektif 15.0 Liter)
TANK_MAX_LITERS = 15.0

# ==============================================================================
# HELPER EVALUASI STATUS & PERINGATAN PARAMETER
# ==============================================================================
def evaluate_system_warnings():
    tds = int(sensor_data.get("tds_ec", 0))
    ph = float(sensor_data.get("ph_level", 7.0))
    w_temp = float(sensor_data.get("water_temp", 0.0))
    t_air = float(sensor_data.get("temperature", 0.0))
    w_liters = float(sensor_data.get("water_liters", 0.0))
    w_pct = int(sensor_data.get("water_percent", 0))
    phase = int(sensor_data.get("phase", 2))
    target = PHASE_TARGETS.get(phase, PHASE_TARGETS[2])

    min_ppm = int(target.get("min_ppm", 560))
    max_ppm = int(target.get("max_ppm", 750))
    min_ph = float(target.get("min_ph", 5.5))
    max_ph = float(target.get("max_ph", 6.5))

    warnings = []
    if 0 < w_pct <= 20:
        warnings.append(f"Air tandon menipis ({w_liters:.1f}/15.0 L - {w_pct}%)")
    if tds > 0 and tds < min_ppm:
        warnings.append(f"TDS rendah ({tds} PPM < {min_ppm} PPM)")
    elif tds > max_ppm:
        warnings.append(f"TDS tinggi ({tds} PPM > {max_ppm} PPM)")
    if ph < min_ph:
        warnings.append(f"pH terlalu asam ({ph:.1f} < {min_ph:.1f})")
    elif ph > max_ph:
        warnings.append(f"pH terlalu basa ({ph:.1f} > {max_ph:.1f})")
    if w_temp > 26.0:
        warnings.append(f"Suhu air tinggi ({w_temp:.1f}°C)")
    if t_air > 32.0:
        warnings.append(f"Suhu udara panas ({t_air:.1f}°C)")

    return warnings

# ==============================================================================
# MODUL DATABASE PERMANEN (SQLITE)
# ==============================================================================
def init_db():
    with db_lock:
        conn = sqlite3.connect(DB_FILE)
        cursor = conn.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS telemetry_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                phase_name TEXT DEFAULT 'Minggu 2-3 - Vegetatif Aktif',
                temperature REAL,
                humidity INTEGER,
                water_temp REAL,
                water_liters REAL DEFAULT 0.0,
                water_percent INTEGER DEFAULT 0,
                tds_ec INTEGER,
                ph_level REAL,
                voltage REAL,
                current REAL,
                power REAL,
                energy REAL,
                cost_rp INTEGER,
                status_alert TEXT DEFAULT 'NORMAL',
                snapshot_esp32 TEXT DEFAULT '-'
            )
        ''')
        cursor.execute("PRAGMA table_info(telemetry_logs)")
        existing_cols = [row[1] for row in cursor.fetchall()]

        alter_columns = [
            ("phase_name", "TEXT DEFAULT 'Minggu 2-3 - Vegetatif Aktif'"),
            ("water_liters", "REAL DEFAULT 0.0"),
            ("water_percent", "INTEGER DEFAULT 0"),
            ("status_alert", "TEXT DEFAULT 'NORMAL'"),
            ("snapshot_esp32", "TEXT DEFAULT '-'")
        ]
        for col_name, col_def in alter_columns:
            if col_name not in existing_cols:
                cursor.execute(f"ALTER TABLE telemetry_logs ADD COLUMN {col_name} {col_def}")

        conn.commit()
        conn.close()

def save_telemetry_to_db(force=False, snapshot_path="-"):
    global last_db_save_time
    now = time.time()
    if not force and (now - last_db_save_time < DB_SAVE_INTERVAL):
        return
    last_db_save_time = now

    ts_full = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    phase = int(sensor_data.get("phase", 2))
    phase_name = PHASE_TARGETS.get(phase, PHASE_TARGETS[2])["name"]
    warnings = evaluate_system_warnings()
    status_str = "NORMAL" if not warnings else "PERINGATAN: " + "; ".join(warnings)

    with db_lock:
        try:
            conn = sqlite3.connect(DB_FILE)
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO telemetry_logs (
                    timestamp, phase_name, temperature, humidity, water_temp,
                    water_liters, water_percent, tds_ec, ph_level,
                    voltage, current, power, energy, cost_rp,
                    status_alert, snapshot_esp32
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                ts_full,
                phase_name,
                round(float(sensor_data["temperature"]), 1),
                int(sensor_data["humidity"]),
                round(float(sensor_data["water_temp"]), 1),
                round(float(sensor_data["water_liters"]), 1),
                int(sensor_data["water_percent"]),
                int(sensor_data["tds_ec"]),
                round(float(sensor_data["ph_level"]), 2),
                round(float(sensor_data["voltage"]), 1),
                round(float(sensor_data["current"]), 2),
                round(float(sensor_data["power"]), 1),
                round(float(sensor_data["energy"]), 4),
                int(sensor_data["cost_rp"]),
                status_str,
                snapshot_path
            ))
            conn.commit()
            conn.close()
        except Exception as e:
            print(f"[DB ERROR] {e}")

def load_recent_history_from_db(limit=60):
    rows_out = []
    with db_lock:
        try:
            conn = sqlite3.connect(DB_FILE)
            cursor = conn.cursor()
            cursor.execute('''
                SELECT timestamp, temperature, humidity, water_temp,
                       tds_ec, ph_level, voltage, current, power, energy, cost_rp,
                       water_liters, water_percent, snapshot_esp32
                FROM telemetry_logs
                ORDER BY id DESC LIMIT ?
            ''', (limit,))
            rows = cursor.fetchall()
            conn.close()
            for r in reversed(rows):
                short_time = r[0].split(" ")[1] if " " in r[0] else r[0]
                rows_out.append({
                    "time": short_time,
                    "temperature": r[1],
                    "humidity": r[2],
                    "water_temp": r[3],
                    "tds_ec": r[4],
                    "ph_level": r[5],
                    "voltage": r[6],
                    "current": r[7],
                    "power": r[8],
                    "energy": r[9],
                    "cost_rp": r[10],
                    "water_liters": r[11] if r[11] is not None else 0.0,
                    "water_percent": r[12] if r[12] is not None else 0,
                    "snapshot_esp32": r[13] if r[13] else "-"
                })
        except Exception as e:
            print(f"[DB LOAD ERROR] {e}")
    return rows_out

def get_db_row_count():
    with db_lock:
        try:
            conn = sqlite3.connect(DB_FILE)
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM telemetry_logs")
            total = cursor.fetchone()[0]
            conn.close()
            return total
        except Exception:
            return 0

init_db()

def load_cam_config():
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                return {**DEFAULT_CAM_CONFIG, **data}
        except Exception:
            pass
    return DEFAULT_CAM_CONFIG.copy()

def save_cam_config(cfg):
    with open(CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2)

cam_config = load_cam_config()

def get_cam_urls():
    esp_raw = cam_config["esp32_ip"].strip().replace("http://", "").replace("/shot.jpg", "").rstrip("/")
    hp_raw  = cam_config["hp_ip"].strip().replace("http://", "").replace("/shot.jpg", "").rstrip("/")
    return f"http://{esp_raw}/shot.jpg", f"http://{hp_raw}/shot.jpg"

app = Flask(__name__, static_folder=STATIC_DIR)
CORS(app)

telemetry_history = deque(load_recent_history_from_db(60), maxlen=60)
event_logs = deque(maxlen=40)
demo_mode = False

def add_event_log(message, level="info"):
    ts = datetime.now().strftime("%H:%M:%S")
    event_logs.appendleft({"time": ts, "msg": message, "level": level})

add_event_log(f"Server AGRI-SENSE aktif (SQLite siap - {len(telemetry_history)} riwayat dimuat).", "info")

sensor_data = {
    "temperature": 0.0,
    "humidity": 0,
    "water_temp": 0.0,
    "tds_ec": 0,
    "ph_level": 7.0,
    "water_liters": 0.0,
    "water_percent": 0,
    "tank_max_liters": TANK_MAX_LITERS,
    "voltage": 0.0,
    "current": 0.0,
    "power": 0.0,
    "energy": 0.0,
    "cost_rp": 0,
    "phase": 2,
    "demo_mode": False,
    "pumps": {
        "main": True,
        "nut_a": False,
        "nut_b": False,
        "ph_up": False,
        "ph_down": False,
        "aux_1": False,
        "aux_2": False,
        "aux_3": False,
        "auto_dosing": False,
        "check_ph": False,
        "mixer": False
    }
}

def record_history_point(save_db=True):
    ts = datetime.now().strftime("%H:%M:%S")
    telemetry_history.append({
        "time": ts,
        "temperature": sensor_data["temperature"],
        "humidity": sensor_data["humidity"],
        "water_temp": sensor_data["water_temp"],
        "tds_ec": sensor_data["tds_ec"],
        "ph_level": sensor_data["ph_level"],
        "water_liters": sensor_data["water_liters"],
        "water_percent": sensor_data["water_percent"],
        "voltage": sensor_data["voltage"],
        "current": sensor_data["current"],
        "power": sensor_data["power"],
        "energy": sensor_data["energy"],
        "cost_rp": sensor_data["cost_rp"]
    })
    if save_db:
        save_telemetry_to_db()

# ==============================================================================
# MQTT & SINKRONISASI URL CLOUDFLARE TUNNEL OTOMATIS (SEKOLAH <-> RUMAH)
# ==============================================================================
latest_published_tunnel_url = ""

def on_connect(client, userdata, flags, rc):
    global mqtt_connected
    if rc == 0:
        mqtt_connected = True
        add_event_log("Terhubung ke broker MQTT HiveMQ.", "good")
        client.subscribe(TOPIC_SENSOR)
        if latest_published_tunnel_url:
            client.publish(TOPIC_TUNNEL_URL, latest_published_tunnel_url, qos=1, retain=True)
    else:
        mqtt_connected = False

def on_disconnect(client, userdata, rc):
    global mqtt_connected
    mqtt_connected = False

def on_message(client, userdata, msg):
    global sensor_data, has_received_real_sensor
    if demo_mode:
        return
    try:
        payload = json.loads(msg.payload.decode('utf-8'))
        if "pumps" in payload and isinstance(payload["pumps"], dict):
            sensor_data["pumps"].update(payload.pop("pumps"))
        sensor_data.update(payload)
        sensor_data["tank_max_liters"] = TANK_MAX_LITERS
        has_received_real_sensor = True
        energy_kwh = float(sensor_data.get("energy", 0.0))
        sensor_data["cost_rp"] = round(energy_kwh * TARIF_PLN_PER_KWH)
        sensor_data["demo_mode"] = False
        record_history_point(save_db=True)
    except Exception as e:
        print(f"[MQTT ERROR] {e}")

mqtt_client = mqtt.Client()
mqtt_client.on_connect = on_connect
mqtt_client.on_disconnect = on_disconnect
mqtt_client.on_message = on_message

try:
    mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
    mqtt_client.loop_start()
except Exception as e:
    print(f"[MQTT ERROR] {e}")

def sync_tunnel_url_loop():
    global latest_published_tunnel_url
    permanent_url = ""
    while True:
        try:
            if latest_published_tunnel_url != permanent_url and mqtt_client.is_connected():
                latest_published_tunnel_url = permanent_url
                mqtt_client.publish(TOPIC_TUNNEL_URL, permanent_url, qos=1, retain=True)
                add_event_log(f"URL Tunnel dikirim ke ESP32-CAM: {permanent_url}", "good")
                print(f"[TUNNEL SYNC] URL dikirim ke ESP32-CAM: {permanent_url}")
        except Exception as e:
            print(f"[TUNNEL SYNC ERROR] {e}")
        time.sleep(10)

threading.Thread(target=sync_tunnel_url_loop, daemon=True).start()

# ==============================================================================
# HELPER REMOTE SNAPSHOT LINTAS WIFI & PEMBERSIH ARSIP OTOMATIS
# ==============================================================================
def cleanup_old_snapshots():
    cutoff = time.time() - (MAX_SNAPSHOT_AGE_DAYS * 86400)
    try:
        for fname in os.listdir(HOURLY_SNAP_DIR):
            fpath = os.path.join(HOURLY_SNAP_DIR, fname)
            if os.path.isfile(fpath) and os.path.getmtime(fpath) < cutoff:
                os.remove(fpath)
    except Exception as e:
        print(f"[CLEANUP ERROR] {e}")

def request_remote_snapshot(cam_type="esp32", is_hourly=False, wait_timeout=25.0):
    prev_ts = LAST_UPLOAD_TS.get(cam_type, 0.0)
    tunnel_base = os.getenv("PUBLIC_TUNNEL_URL", "").rstrip("/")
    cmd_payload = {
        "cmd": "snap_hourly" if is_hourly else "snap_now",
        "cam": cam_type,
        "hourly": 1 if is_hourly else 0,
        "tunnel_url": tunnel_base,
        "ts": int(time.time())
    }

    try:
        mqtt_client.publish(TOPIC_CAM_CMD, json.dumps(cmd_payload), qos=1)
    except Exception as e:
        print(f"[CAM CMD ERR] {e}")

    deadline = time.time() + wait_timeout
    while time.time() < deadline:
        if LAST_UPLOAD_TS.get(cam_type, 0.0) > prev_ts:
            return True
        time.sleep(0.25)
    return False

# ==============================================================================
# AUTO-SNAPSHOT ESP32-CAM SETIAP 1 JAM & PENCATATAN KE DATABASE / CSV
# ==============================================================================
def capture_and_archive_esp32_hourly():
    global latest_hourly_snapshot_file
    cleanup_old_snapshots()
    url_esp, _ = get_cam_urls()
    ts_file = datetime.now().strftime("%Y%m%d_%H%M%S")
    archive_filename = f"esp32_{ts_file}.jpg"
    archive_rel_path = f"/static/history_esp32/{archive_filename}"
    archive_full_path = os.path.join(HOURLY_SNAP_DIR, archive_filename)
    live_full_path = os.path.join(STATIC_DIR, "cam_esp32.jpg")

    # 1. Coba tarik lokal jika satu jaringan Wi-Fi
    try:
        res = requests.get(f"{url_esp}?t={int(time.time() * 1000)}", timeout=3)
        if res.status_code == 200 and len(res.content) > 100:
            raw_bytes = enhance_esp32_snapshot(res.content)
            with open(archive_full_path, "wb") as f_out:
                f_out.write(raw_bytes)
            with open(live_full_path, "wb") as f_out:
                f_out.write(raw_bytes)
            latest_hourly_snapshot_file = archive_rel_path
            save_telemetry_to_db(force=True, snapshot_path=archive_rel_path)
            add_event_log(f"Auto-Snapshot 1 Jam ESP32-CAM tersimpan ({archive_filename}).", "good")
            return True, archive_rel_path
    except Exception:
        pass

    # 2. Jika beda Wi-Fi (Sekolah <-> Rumah), picu upload lewat MQTT + Tunnel
    ok = request_remote_snapshot("esp32", is_hourly=True, wait_timeout=25.0)
    if ok:
        return True, latest_hourly_snapshot_file

    save_telemetry_to_db(force=True, snapshot_path="KAMERA_OFFLINE")
    add_event_log("Auto-Snapshot 1 Jam: ESP32-CAM belum merespons, log tetap dicatat ke CSV.", "warn")
    return False, "KAMERA_OFFLINE"

def hourly_esp32_snapshot_loop():
    global last_hourly_snap_time
    time.sleep(15)
    while True:
        try:
            now = time.time()
            if (now - last_hourly_snap_time) >= HOURLY_SNAP_INTERVAL:
                last_hourly_snap_time = now
                capture_and_archive_esp32_hourly()
        except Exception as e:
            print(f"[HOURLY SNAP ERROR] {e}")
        time.sleep(10)

threading.Thread(target=hourly_esp32_snapshot_loop, daemon=True).start()

@app.route('/api/upload-snapshot', methods=['POST'])
def upload_snapshot():
    cam_type = (request.args.get("cam") or request.form.get("cam") or "esp32").strip().lower()
    if cam_type not in ("esp32", "hp"):
        cam_type = "esp32"
    is_hourly = str(request.args.get("hourly") or request.form.get("hourly") or "0") == "1"

    img_bytes = request.get_data(cache=False, as_text=False)
    if (not img_bytes or len(img_bytes) < 200) and "image" in request.files:
        img_bytes = request.files["image"].read()
    if (not img_bytes or len(img_bytes) < 200) and "file" in request.files:
        img_bytes = request.files["file"].read()

    if not img_bytes or len(img_bytes) < 200:
        return jsonify({"error": f"Data gambar kosong ({len(img_bytes) if img_bytes else 0} bytes)"}), 400

    if cam_type == "esp32":
        img_bytes = enhance_esp32_snapshot(img_bytes)

    filename = f"cam_{cam_type}.jpg"
    save_path = os.path.join(STATIC_DIR, filename)
    with open(save_path, "wb") as f:
        f.write(img_bytes)

    LAST_UPLOAD_TS[cam_type] = time.time()
    return jsonify({
        "status": "success",
        "cam": cam_type,
        "bytes": len(img_bytes),
        "hourly": is_hourly,
        "image_url": f"/static/{filename}?v={int(time.time() * 1000)}"
    }), 200

@app.route('/api/snapshot-history', methods=['GET'])
def get_snapshot_history():
    """Daftar 24 arsip foto terakhir untuk galeri histori dashboard."""
    items = []
    try:
        files = sorted(os.listdir(HOURLY_SNAP_DIR), reverse=True)[:24]
        for fname in files:
            if fname.lower().endswith(('.jpg', '.jpeg', '.png')):
                fpath = os.path.join(HOURLY_SNAP_DIR, fname)
                ts_str = datetime.fromtimestamp(os.path.getmtime(fpath)).strftime("%d/%m/%Y %H:%M")
                items.append({
                    "filename": fname,
                    "timestamp": ts_str,
                    "url": f"/static/history_esp32/{fname}"
                })
    except Exception as e:
        return jsonify({"status": "error", "error": str(e)}), 500
    return jsonify({"status": "success", "snapshots": items}), 200

# ==============================================================================
# MODUL WHATSAPP CALLMEBOT (FORMAT RAPI, JUDUL BOLD & PERINGATAN DI ATAS)
# ==============================================================================
def build_whatsapp_report_text(is_manual_test=False):
    tds = int(sensor_data.get("tds_ec", 0))
    ph = float(sensor_data.get("ph_level", 7.0))
    w_temp = float(sensor_data.get("water_temp", 0.0))
    t_air = float(sensor_data.get("temperature", 0.0))
    hum = int(sensor_data.get("humidity", 0))
    w_liters = float(sensor_data.get("water_liters", 0.0))
    w_pct = int(sensor_data.get("water_percent", 0))
    volt = float(sensor_data.get("voltage", 0.0))
    curr = float(sensor_data.get("current", 0.0))
    power = float(sensor_data.get("power", 0.0))
    energy = float(sensor_data.get("energy", 0.0))
    biaya_rp = round(energy * TARIF_PLN_PER_KWH)

    phase = int(sensor_data.get("phase", 2))
    target = PHASE_TARGETS.get(phase, PHASE_TARGETS[2])
    waktu_str = datetime.now().strftime("%d/%m/%Y %H:%M WIB")

    warnings = evaluate_system_warnings()
    if warnings:
        peringatan_line = f"*PERINGATAN: {', '.join(warnings).upper()}*"
    else:
        peringatan_line = "*STATUS AMAN: SEMUA PARAMETER DALAM BATAS IDEAL*"

    judul = "*Laporan 15 Menit Agri-Sense*" if not is_manual_test else "*Laporan 15 Menit Agri-Sense (Tes Manual)*"

    lines = [
        judul,
        peringatan_line,
        "",
        f"Waktu: {waktu_str}",
        f"Fase Tanam: {target['name']} ({target['min_ppm']}-{target['max_ppm']} PPM | pH {target.get('min_ph', 5.5)}-{target.get('max_ph', 6.5)})",
        "",
        "*Data Nutrisi & Tandon*",
        f"• Air Tandon: {w_liters:.1f} / 15.0 L ({w_pct}%)",
        f"• Pekat Nutrisi (TDS): {tds} PPM",
        f"• Keasaman Larutan (pH): {ph:.1f}",
        f"• Suhu Larutan Air: {w_temp:.1f}°C",
        "",
        "*Data Lingkungan & Listrik*",
        f"• Suhu & Kelembapan Udara: {t_air:.1f}°C / {hum}%",
        f"• Tegangan & Arus: {volt:.1f} V / {curr:.2f} A",
        f"• Daya Aktif: {power:.1f} W ({energy:.3f} kWh)",
        f"• Estimasi Biaya PLN: Rp {biaya_rp:,}"
    ]
    return "\n".join(lines)

def send_callmebot_message(text_msg):
    phone = str(WA_PHONE).strip().replace("+", "").replace(" ", "")
    apikey = str(WA_API_KEY).strip()

    if not phone or not apikey or apikey == "123456" or phone == "6281234567890":
        err = "WA_PHONE atau WA_API_KEY CallMeBot belum diisi di .env!"
        add_event_log(err, "warn")
        return False, err

    try:
        encoded_msg = urllib.parse.quote(text_msg, safe="")
        url = f"https://api.callmebot.com/whatsapp.php?phone={phone}&text={encoded_msg}&apikey={apikey}"
        res = requests.get(url, timeout=15)
        body = res.text.strip()
        if res.status_code == 200 and ("queued" in body.lower() or "sent" in body.lower() or "success" in body.lower()):
            add_event_log("Laporan 15 menit WhatsApp CallMeBot terkirim.", "good")
            return True, body
        add_event_log(f"CallMeBot menolak pesan: {body[:80]}", "warn")
        return False, f"HTTP {res.status_code}: {body}"
    except Exception as e:
        add_event_log(f"Gagal terhubung ke CallMeBot: {e}", "warn")
        return False, str(e)

def evaluate_and_dispatch_callmebot():
    global last_wa_regular_time
    with wa_alert_lock:
        now = time.time()
        if not has_received_real_sensor and not demo_mode:
            return
        if (now - last_wa_regular_time) < WA_REGULAR_INTERVAL:
            return

        last_wa_regular_time = now
        msg = build_whatsapp_report_text(is_manual_test=False)
        threading.Thread(target=send_callmebot_message, args=(msg,), daemon=True).start()

def callmebot_scheduler_loop():
    time.sleep(10)
    while True:
        try:
            evaluate_and_dispatch_callmebot()
        except Exception as e:
            print(f"[SCHEDULER ERROR] {e}")
        time.sleep(5)

threading.Thread(target=callmebot_scheduler_loop, daemon=True).start()

@app.route('/api/send-wa', methods=['POST', 'GET'])
def trigger_manual_wa():
    msg = build_whatsapp_report_text(is_manual_test=True)
    ok, info = send_callmebot_message(msg)
    if ok:
        return jsonify({"status": "success", "message": info}), 200
    return jsonify({"status": "error", "message": info}), 400

# ==============================================================================
# SIMULASI / DEMO MODE
# ==============================================================================
def demo_simulation_loop():
    global sensor_data
    sim_energy = 0.042
    sim_tds = 640
    sim_ph = 6.0
    sim_liters = 12.6
    while True:
        time.sleep(2.5)
        if not demo_mode:
            continue
        p = sensor_data["pumps"]
        phase = int(sensor_data.get("phase", 2))
        target_min = PHASE_TARGETS[phase]["min_ppm"]

        if p.get("nut_a") or p.get("nut_b"):
            sim_tds = min(900, sim_tds + 18)
        else:
            sim_tds = max(420, sim_tds - random.choice([0, 1, 2]))

        if p.get("ph_up"):
            sim_ph = min(7.5, round(sim_ph + 0.1, 1))
        elif p.get("ph_down"):
            sim_ph = max(4.8, round(sim_ph - 0.1, 1))

        if p.get("auto_dosing") and sim_tds < target_min:
            sim_tds += 25
            add_event_log(f"[SIMULASI AUTO-DOSING] TDS ({sim_tds} PPM) < target ({target_min} PPM).", "warn")

        sim_liters = max(3.0, round(sim_liters - random.choice([0.0, 0.0, 0.1]), 1))
        sim_pct = int(round((sim_liters / TANK_MAX_LITERS) * 100))

        active_extra_pumps = sum([1 for k in ["nut_a", "nut_b", "ph_up", "ph_down", "aux_1", "aux_2", "aux_3", "mixer"] if p.get(k)])
        sim_power = (12.4 if p.get("main") else 2.1) + (active_extra_pumps * 3.2)
        sim_voltage = round(random.uniform(219.5, 222.4), 1)
        sim_current = round(sim_power / sim_voltage, 2)
        sim_energy = round(sim_energy + (sim_power * 2.5 / 3600000.0), 4)

        sensor_data.update({
            "temperature": round(random.uniform(25.0, 27.0), 1),
            "humidity": random.randint(65, 72),
            "water_temp": round(random.uniform(22.4, 23.8), 1),
            "tds_ec": int(sim_tds),
            "ph_level": round(sim_ph, 1),
            "water_liters": sim_liters,
            "water_percent": sim_pct,
            "tank_max_liters": TANK_MAX_LITERS,
            "voltage": sim_voltage,
            "current": sim_current,
            "power": round(sim_power, 1),
            "energy": sim_energy,
            "cost_rp": round(sim_energy * TARIF_PLN_PER_KWH),
            "demo_mode": True
        })
        record_history_point(save_db=False)

threading.Thread(target=demo_simulation_loop, daemon=True).start()

# ==============================================================================
# KONFIGURASI KAMERA, RENTANG TARGET PPM/PH, STATUS SISTEM & EKSPOR CSV
# ==============================================================================
@app.route('/api/system-status', methods=['GET'])
def get_system_status():
    """Endpoint kesehatan sistem & hitung mundur otomatisasi untuk panel profesional."""
    now = time.time()
    next_wa_sec = max(0, int(WA_REGULAR_INTERVAL - (now - last_wa_regular_time)))
    next_snap_sec = max(0, int(HOURLY_SNAP_INTERVAL - (now - last_hourly_snap_time))) if last_hourly_snap_time > 0 else 15
    return jsonify({
        "status": "online",
        "uptime_seconds": int(now - server_start_time),
        "mqtt_connected": mqtt_connected,
        "gemini_configured": bool(GEMINI_API_KEY and GEMINI_API_KEY.startswith(("AIza", "AQ."))),
        "wa_configured": bool(WA_PHONE and WA_API_KEY),
        "tunnel_url": latest_published_tunnel_url or "-",
        "db_total_records": get_db_row_count(),
        "next_wa_report_seconds": next_wa_sec,
        "next_hourly_snap_seconds": next_snap_sec,
        "active_warnings": evaluate_system_warnings()
    }), 200

@app.route('/api/cam-config', methods=['GET', 'POST'])
def handle_cam_config():
    global cam_config
    if request.method == 'POST':
        data = request.get_json() or {}
        if 'esp32_ip' in data and data['esp32_ip'].strip():
            cam_config['esp32_ip'] = data['esp32_ip'].strip()
        if 'hp_ip' in data and data['hp_ip'].strip():
            cam_config['hp_ip'] = data['hp_ip'].strip()
        save_cam_config(cam_config)
        add_event_log(f"IP Kamera diperbarui (ESP32: {cam_config['esp32_ip']} | HP: {cam_config['hp_ip']}).", "info")
        return jsonify({"status": "success", "config": cam_config}), 200
    return jsonify(cam_config), 200

@app.route('/api/cam/register', methods=['POST'])
def register_esp32_cam():
    global cam_config
    data = request.get_json(silent=True) or {}
    new_ip = str(data.get('ip', '')).strip()
    if new_ip and cam_config.get('esp32_ip') != new_ip:
        cam_config['esp32_ip'] = new_ip
        save_cam_config(cam_config)
        add_event_log(f"ESP32-CAM OV3660 terhubung otomatis di IP {new_ip}.", "good")
    return jsonify({"status": "registered", "esp32_ip": cam_config['esp32_ip']}), 200

@app.route('/api/demo-mode', methods=['POST'])
def toggle_demo_mode():
    global demo_mode
    data = request.get_json() or {}
    demo_mode = bool(data.get('enabled', False))
    sensor_data["demo_mode"] = demo_mode
    if demo_mode:
        add_event_log("MODE SIMULASI / DEMO DIAKTIFKAN.", "warn")
    else:
        add_event_log("Mode Simulasi dimatikan.", "info")
    return jsonify({"status": "success", "demo_mode": demo_mode}), 200

@app.route('/api/target-range', methods=['GET', 'POST'])
def handle_target_range():
    if request.method == 'POST':
        data = request.get_json() or {}
        phase = int(data.get('phase', sensor_data.get('phase', 2)))
        if phase not in PHASE_TARGETS:
            phase = 2
        if 'min_ppm' in data and str(data['min_ppm']).strip() != "":
            PHASE_TARGETS[phase]['min_ppm'] = int(data['min_ppm'])
        if 'max_ppm' in data and str(data['max_ppm']).strip() != "":
            PHASE_TARGETS[phase]['max_ppm'] = int(data['max_ppm'])
        if 'min_ph' in data and str(data['min_ph']).strip() != "":
            PHASE_TARGETS[phase]['min_ph'] = round(float(data['min_ph']), 2)
        if 'max_ph' in data and str(data['max_ph']).strip() != "":
            PHASE_TARGETS[phase]['max_ph'] = round(float(data['max_ph']), 2)

        save_target_config()
        payload = json.dumps({
            "pump": "set_target",
            "phase": phase,
            "min_ppm": PHASE_TARGETS[phase]['min_ppm'],
            "max_ppm": PHASE_TARGETS[phase]['max_ppm'],
            "min_ph": PHASE_TARGETS[phase]['min_ph'],
            "max_ph": PHASE_TARGETS[phase]['max_ph']
        })
        mqtt_client.publish(TOPIC_RELAY, payload, qos=1, retain=True)
        add_event_log(
            f"Target Fase {phase} diperbarui: {PHASE_TARGETS[phase]['min_ppm']}-{PHASE_TARGETS[phase]['max_ppm']} PPM | pH {PHASE_TARGETS[phase]['min_ph']}-{PHASE_TARGETS[phase]['max_ph']}.",
            "good"
        )
        return jsonify({
            "status": "success",
            "phase": phase,
            "target": PHASE_TARGETS[phase],
            "phases": PHASE_TARGETS
        }), 200

    return jsonify({
        "current_phase": sensor_data.get("phase", 2),
        "phases": PHASE_TARGETS
    }), 200

@app.route('/api/growth-phase', methods=['POST'])
def set_growth_phase():
    data = request.get_json() or {}
    phase = int(data.get('phase', 2))
    if phase not in PHASE_TARGETS:
        phase = 2
    sensor_data["phase"] = phase
    info = PHASE_TARGETS[phase]
    payload = json.dumps({
        "pump": "set_phase",
        "phase": phase,
        "min_ppm": info["min_ppm"],
        "max_ppm": info["max_ppm"],
        "min_ph": info.get("min_ph", 5.5),
        "max_ph": info.get("max_ph", 6.5)
    })
    mqtt_client.publish(TOPIC_RELAY, payload, qos=1, retain=True)
    add_event_log(f"Fase Selada diubah ke {info['name']} ({info['min_ppm']}-{info['max_ppm']} PPM).", "good")
    return jsonify({"status": "success", "phase": phase, "target": info}), 200

@app.route('/api/telemetry', methods=['GET'])
def get_telemetry():
    sensor_data["esp32_cam_last_ts"] = LAST_UPLOAD_TS.get("esp32", 0.0)
    sensor_data["esp32_cam_has_photo"] = os.path.exists(os.path.join(STATIC_DIR, "cam_esp32.jpg"))
    current_phase = int(sensor_data.get("phase", 2))
    return jsonify({
        **sensor_data,
        "current_target": PHASE_TARGETS.get(current_phase, PHASE_TARGETS[2]),
        "phases": PHASE_TARGETS,
        "latest_hourly_snapshot": latest_hourly_snapshot_file,
        "active_warnings": evaluate_system_warnings(),
        "mqtt_connected": mqtt_connected,
        "history": list(telemetry_history),
        "logs": list(event_logs)
    }), 200

@app.route('/api/db-history', methods=['GET'])
def get_db_history():
    limit = int(request.args.get('limit', 500))
    return jsonify({"status": "success", "data": load_recent_history_from_db(limit)}), 200

@app.route('/api/export-csv', methods=['GET'])
def export_csv():
    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output, delimiter=',', quoting=csv.QUOTE_MINIMAL)

    writer.writerow([
        "No",
        "Tanggal & Waktu",
        "Fase Pertumbuhan",
        "Status Sistem",
        "Suhu Udara (°C)",
        "Kelembapan (%)",
        "Suhu Air (°C)",
        "Volume Air (L / 15L)",
        "Level Air (%)",
        "Nutrisi TDS (PPM)",
        "pH Larutan",
        "Tegangan (V)",
        "Arus (A)",
        "Daya Aktif (W)",
        "Energi (kWh)",
        "Estimasi Biaya PLN (Rp)",
        "Arsip Foto ESP32-CAM (Per 1 Jam)"
    ])

    with db_lock:
        conn = sqlite3.connect(DB_FILE)
        cursor = conn.cursor()
        cursor.execute('''
            SELECT id, timestamp, phase_name, status_alert,
                   temperature, humidity, water_temp,
                   water_liters, water_percent, tds_ec, ph_level,
                   voltage, current, power, energy, cost_rp,
                   snapshot_esp32
            FROM telemetry_logs ORDER BY id ASC
        ''')
        db_rows = cursor.fetchall()
        conn.close()

    for idx, r in enumerate(db_rows, start=1):
        writer.writerow([
            idx,
            r[1],
            r[2] or "-",
            r[3] or "NORMAL",
            f"{(r[4] or 0):.1f}",
            int(r[5] or 0),
            f"{(r[6] or 0):.1f}",
            f"{(r[7] or 0):.1f}",
            int(r[8] or 0),
            int(r[9] or 0),
            f"{(r[10] or 7.0):.2f}",
            f"{(r[11] or 0):.1f}",
            f"{(r[12] or 0):.2f}",
            f"{(r[13] or 0):.1f}",
            f"{(r[14] or 0):.4f}",
            int(r[15] or 0),
            r[16] if r[16] else "-"
        ])

    filename = f"Laporan_AgriSense_Selada_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    add_event_log(f"Seluruh rekaman database ({len(db_rows)} baris) diekspor ke CSV.", "good")
    return Response(
        output.getvalue(),
        mimetype="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )

PUMP_LABELS = {
    "main": "CH 1 - Pompa 1 (Sirkulasi Atas 24J)",
    "nut_a": "CH 2 - Pompa 2 (Nutrisi A)",
    "nut_b": "CH 3 - Pompa 3 (Nutrisi B)",
    "ph_up": "CH 4 - Pompa 4 (pH Up)",
    "ph_down": "CH 5 - Pompa 5 (pH Down PCB)",
    "aux_1": "CH 6 - Lampu",
    "aux_2": "CH 7 - Relay Cadangan 2",
    "aux_3": "CH 8 - Relay Cadangan 3",
    "auto_dosing": "Mode Auto-Dosing Pompa 2-5",
    "check_ph": "Servo Pencelup Probe pH (5 dtk)",
    "mixer": "Servo 180 Pengaduk Air (GPIO 13)"
}

@app.route('/api/pump-control', methods=['POST'])
def control_pump():
    data = request.get_json()
    if data and 'pump' in data and 'state' in data:
        pump_name = data['pump']
        target_state = bool(data['state'])
        duration = int(data.get('duration', 15))

        if 'pumps' in sensor_data and pump_name in sensor_data['pumps']:
            sensor_data['pumps'][pump_name] = target_state

        label = PUMP_LABELS.get(pump_name, pump_name)
        if pump_name == "mixer":
            status_str = f"MENGADUK ({duration} dtk)" if target_state else "DIHENTIKAN (90°)"
        else:
            status_str = "AKTIF (ON)" if target_state else "NONAKTIF (OFF)"
        add_event_log(f"{label} -> {status_str}", "good" if target_state else "info")

        if pump_name == "check_ph" and target_state and demo_mode:
            def finish_sim_ph():
                time.sleep(5)
                sensor_data["pumps"]["check_ph"] = False
                add_event_log(f"[SIMULASI SERVO pH] Pengukuran selesai (pH = {sensor_data['ph_level']}).", "good")
            threading.Thread(target=finish_sim_ph, daemon=True).start()

        if pump_name == "mixer" and target_state and demo_mode:
            def finish_sim_mixer():
                time.sleep(duration)
                sensor_data["pumps"]["mixer"] = False
                add_event_log("[SIMULASI SERVO MIXER] Pengadukan larutan selesai.", "good")
            threading.Thread(target=finish_sim_mixer, daemon=True).start()

        payload_dict = {"pump": pump_name, "state": target_state}
        if pump_name == "mixer":
            payload_dict["duration"] = duration
        mqtt_client.publish(TOPIC_RELAY, json.dumps(payload_dict), qos=1)
        return jsonify({"status": "success", "pump": pump_name, "state": target_state}), 200
    return jsonify({"status": "error"}), 400

@app.route('/api/get-snapshot', methods=['GET'])
def get_snapshot():
    cam_type = request.args.get('cam', 'esp32').lower()
    filename = f"cam_{cam_type}.jpg"
    img_path = os.path.join(STATIC_DIR, filename)

    # Kamera HP bersifat On-Demand (tidak standby terus-menerus),
    # langsung tampilkan foto terakhir dari /api/ask-camera jika sudah ada.
    if cam_type == 'hp':
        if os.path.exists(img_path):
            ts_file = datetime.fromtimestamp(os.path.getmtime(img_path)).strftime("%H:%M:%S")
            return jsonify({
                "status": "success",
                "cam": "hp",
                "timestamp": ts_file,
                "image_url": f"/static/{filename}?v={int(time.time() * 1000)}"
            }), 200
        return jsonify({
            "status": "standby",
            "cam": "hp",
            "message": "Kamera HP mode On-Demand (siap digunakan saat tombol Scan & Tanya AI ditekan)."
        }), 200

    # Alur untuk Kamera 1 (ESP32-CAM)
    url_esp, _ = get_cam_urls()

    # 1. Coba tarik lokal dulu (timeout singkat 2 detik agar tidak lambat jika beda Wi-Fi)
    try:
        res = requests.get(f"{url_esp}?t={int(time.time() * 1000)}", timeout=2)
        if res.status_code == 200 and len(res.content) > 100:
            raw_bytes = enhance_esp32_snapshot(res.content)
            with open(img_path, "wb") as f_out:
                f_out.write(raw_bytes)
            ts_now = datetime.now().strftime("%H:%M:%S")
            return jsonify({
                "status": "success",
                "cam": cam_type,
                "timestamp": ts_now,
                "image_url": f"/static/{filename}?v={int(time.time() * 1000)}"
            }), 200
    except Exception:
        pass

    # 2. Lintas Wi-Fi (Sekolah <-> Rumah): Kirim perintah via MQTT & tunggu upload ke Tunnel
    ok = request_remote_snapshot(cam_type, is_hourly=False, wait_timeout=25.0)
    if ok and os.path.exists(img_path):
        ts_now = datetime.now().strftime("%H:%M:%S")
        return jsonify({
            "status": "success",
            "cam": cam_type,
            "timestamp": ts_now,
            "image_url": f"/static/{filename}?v={int(time.time() * 1000)}"
        }), 200

    return jsonify({"error": f"Kamera {cam_type.upper()} di sekolah belum merespons"}), 504

# ==============================================================================
# MODUL DOKTER TANAMAN GEMINI AI & SCAN KAMERA HP ON-DEMAND
# ==============================================================================
def generate_local_expert_report(user_question=None, captured_cameras=None):
    captured_cameras = captured_cameras or []
    temp_air = float(sensor_data.get("temperature", 0.0))
    hum_air = int(sensor_data.get("humidity", 0))
    temp_water = float(sensor_data.get("water_temp", 0.0))
    w_liters = float(sensor_data.get("water_liters", 0.0))
    w_pct = int(sensor_data.get("water_percent", 0))
    tds = int(sensor_data.get("tds_ec", 0))
    ph = float(sensor_data.get("ph_level", 7.0))
    volt = float(sensor_data.get("voltage", 0.0))
    curr = float(sensor_data.get("current", 0.0))
    power = float(sensor_data.get("power", 0.0))
    energy = float(sensor_data.get("energy", 0.0))
    biaya_rp = round(energy * TARIF_PLN_PER_KWH)

    phase = int(sensor_data.get("phase", 2))
    phase_info = PHASE_TARGETS.get(phase, PHASE_TARGETS[2])
    min_ppm, max_ppm = phase_info["min_ppm"], phase_info["max_ppm"]
    min_ph, max_ph = phase_info.get("min_ph", 5.5), phase_info.get("max_ph", 6.5)

    target_mid = (min_ppm + max_ppm) / 2.0
    deficit_ppm = max(0.0, target_mid - tds) if tds > 0 else target_mid
    est_ab_ml = round((deficit_ppm / 100.0) * w_liters, 1) if w_liters > 0 else 0.0

    if tds == 0:
        tds_eval = "Sensor TDS terbaca 0 PPM (pastikan probe tercelup di tandon nutrisi)."
    elif tds < min_ppm:
        tds_eval = f"TDS {tds} PPM di bawah target {phase_info['name']} ({min_ppm}-{max_ppm} PPM). Untuk air terisi {w_liters}/15.0 L, tambahkan ±{est_ab_ml} mL pekatan A & B."
    elif tds > max_ppm:
        tds_eval = f"TDS {tds} PPM melebihi batas fase ini ({max_ppm} PPM)."
    else:
        tds_eval = f"TDS {tds} PPM optimal untuk {phase_info['name']} ({min_ppm}-{max_ppm} PPM)."

    if min_ph <= ph <= max_ph:
        ph_eval = f"pH larutan {ph} ideal (target {min_ph}-{max_ph})."
    elif ph < min_ph:
        ph_eval = f"pH larutan {ph} terlalu asam (< {min_ph})."
    else:
        ph_eval = f"pH larutan {ph} terlalu basa (> {max_ph})."

    suhu_eval = (
        f"Suhu air {temp_water} C ideal (18-25 C)."
        if 18.0 <= temp_water <= 25.0
        else f"Suhu air {temp_water} C di luar rentang ideal (18-25 C)."
    )

    if captured_cameras:
        cam_names = ", ".join([c["label"] for c in captured_cameras])
        visual_line = f"• Dokumentasi Visual: Berhasil mengambil gambar terbaru dari {cam_names} (ditampilkan di atas)."
    else:
        visual_line = "• Dokumentasi Visual: Kamera ESP32-CAM dan HP sedang offline/tidak terjangkau."

    if user_question:
        return (
            f"EVALUASI KONDISI KEBUN SELADA HIJAU (MODE ANALISIS LOKAL)\n"
            f"• Menjawab: {user_question}\n"
            f"{visual_line}\n"
            f"• Kapasitas Air Tandon (23x33x20 cm): Terisi {w_liters}/15.0 Liter ({w_pct}%).\n"
            f"• Nutrisi & pH: {tds_eval} {ph_eval}\n"
            f"• Mikroklimat: Suhu udara {temp_air} C, kelembapan {hum_air}%, {suhu_eval}\n"
            f"• Kelistrikan PZEM-004T: {volt} V | {curr} A | {power} W | Total {energy:.3f} kWh (Rp {biaya_rp:,})."
        )

    return (
        f"1. KONDISI SELADA HIJAU & KAPASITAS AIR TANDON\n"
        f"{visual_line}\n"
        f"• Volume Wadah (23x33x20 cm): Terisi {w_liters}/15.0 Liter ({w_pct}%).\n"
        f"• Mikroklimat: Suhu udara {temp_air} C, kelembapan {hum_air}%. {suhu_eval}\n\n"
        f"2. EVALUASI NUTRISI & FASE TANAM ({phase_info['name'].upper()})\n"
        f"• {tds_eval}\n"
        f"• {ph_eval}\n\n"
        f"3. AUDIT DAYA & BIAYA LISTRIK (PZEM-004T)\n"
        f"• Beban saat ini {power} W ({volt} V / {curr} A), total {energy:.3f} kWh (Rp {biaya_rp:,}).\n\n"
        f"4. REKOMENDASI TINDAKAN\n"
        f"• Jaga Pompa 1 tetap menyala, gunakan Mode Auto-Dosing atau Servo Pengaduk 15 detik bila menambahkan nutrisi."
    )

def call_gemini_api(parts_payload):
    if not GEMINI_API_KEY or not GEMINI_API_KEY.startswith(("AIza", "AQ.")):
        err_msg = "GEMINI_API_KEY di .env belum diisi kunci valid (AIzaSy...)."
        add_event_log(err_msg, "warn")
        return None, err_msg

    model_priority_list = [
        "gemini-3-flash-preview",
        "gemini-flash-latest",
        "gemini-3.8-flash",
        "gemini-flash-lite-latest"
    ]
    payload = {
        "contents": [{"parts": parts_payload}],
        "generationConfig": {
            "temperature": 0.3,
            "maxOutputTokens": 4096
        }
    }
    headers = {'Content-Type': 'application/json', 'x-goog-api-key': GEMINI_API_KEY}
    last_error = "Server Gemini sedang sibuk."

    for model_name in model_priority_list:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={GEMINI_API_KEY}"
        try:
            res = requests.post(url, headers=headers, json=payload, timeout=(10, 45))
            res_json = res.json()
            if res.status_code == 200 and 'candidates' in res_json:
                return res_json['candidates'][0]['content']['parts'][0]['text'], None
            err_msg = res_json.get('error', {}).get('message', f"HTTP {res.status_code}")
            last_error = f"[{model_name}] {err_msg}"
            print(f"[GEMINI WARN] {last_error}")
        except Exception as e:
            last_error = f"[{model_name}] {e}"
            print(f"[GEMINI WARN] {last_error}")

    add_event_log(f"Gemini API gagal: {last_error[:85]}", "warn")
    return None, last_error

def capture_both_cameras():
    images_b64 = []
    captured_cameras = []
    url_esp, url_hp = get_cam_urls()

    cam_sources = [
        ("esp32", "Kamera 1 (ESP32-CAM OV3660)", url_esp, "cam_esp32.jpg"),
        ("hp",    "Kamera 2 (Kamera HP)",        url_hp,  "cam_hp.jpg")
    ]

    for cam_id, label, cam_url, fname in cam_sources:
        fpath = os.path.join(STATIC_DIR, fname)
        got_fresh = False
        try:
            res_cam = requests.get(f"{cam_url}?t={int(time.time() * 1000)}", timeout=2)
            if res_cam.status_code == 200 and len(res_cam.content) > 100:
                img_out = enhance_esp32_snapshot(res_cam.content) if cam_id == "esp32" else res_cam.content
                with open(fpath, "wb") as f_out:
                    f_out.write(img_out)
                got_fresh = True
        except Exception:
            if request_remote_snapshot(cam_id, is_hourly=False, wait_timeout=25.0):
                got_fresh = True
            elif os.path.exists(fpath) and (time.time() - os.path.getmtime(fpath) < 7200):
                got_fresh = True

        if got_fresh and os.path.exists(fpath):
            try:
                with open(fpath, "rb") as f_in:
                    raw_bytes = f_in.read()
                captured_cameras.append({
                    "cam": cam_id,
                    "label": label,
                    "url": f"/static/{fname}?v={int(time.time() * 1000)}"
                })
                images_b64.append(base64.b64encode(raw_bytes).decode('utf-8'))
            except Exception:
                pass
    return images_b64, captured_cameras

@app.route('/api/ask-camera', methods=['POST'])
def ask_camera_ai():
    """Endpoint Scan & Tanya AI via Kamera HP (On-Demand untuk pengguna awam)."""
    if 'image' not in request.files:
        return jsonify({"status": "error", "reply": "Foto belum diambil. Silakan buka kamera terlebih dahulu."}), 400

    img_file = request.files['image']
    user_question = request.form.get('question', '').strip()
    if not user_question:
        user_question = "Tolong periksa kondisi tanaman atau bagian kebun pada foto ini dengan bahasa yang mudah dipahami orang awam, lalu berikan saran perawatannya."

    img_bytes = img_file.read()
    if len(img_bytes) < 200:
        return jsonify({"status": "error", "reply": "File foto rusak atau kosong."}), 400

    # Simpan foto terbaru ke static/cam_hp.jpg agar juga muncul di panel Kamera 2
    hp_path = os.path.join(STATIC_DIR, "cam_hp.jpg")
    with open(hp_path, "wb") as f_out:
        f_out.write(img_bytes)
    LAST_UPLOAD_TS["hp"] = time.time()

    img_b64 = base64.b64encode(img_bytes).decode('utf-8')
    mime_type = img_file.mimetype or "image/jpeg"
    phase_info = PHASE_TARGETS.get(int(sensor_data.get("phase", 2)), PHASE_TARGETS[2])

    prompt = f"""
    Anda adalah Dokter Tanaman Selada Hijau Agri-Sense yang ramah dan membantu pengguna awam memeriksa kebun hidroponik melalui kamera HP.
    Pertanyaan Pengguna: {user_question}
    Konteks Sensor Kebun Saat Ini:
- Fase: {phase_info['name']} (Target: {phase_info['min_ppm']}-{phase_info['max_ppm']} PPM | pH {phase_info.get('min_ph', 5.5)}-{phase_info.get('max_ph', 6.5)})
- Air Terisi: {sensor_data['water_liters']}/15.0 Liter ({sensor_data['water_percent']}%)
- TDS: {sensor_data['tds_ec']} PPM | pH: {sensor_data['ph_level']} | Suhu Air: {sensor_data['water_temp']} C | Suhu Udara: {sensor_data['temperature']} C

    Jelaskan hasil pengamatan foto dengan bahasa Indonesia yang sederhana untuk orang awam, langsung ke penyebab dan langkah praktis yang perlu dilakukan.
    Dilarang menggunakan tanda *, #, atau ---. Gunakan huruf KAPITAL untuk judul dan tanda titik bulat (•) untuk daftar.
    """

    parts_payload = [
        {"text": prompt},
        {"inline_data": {"mime_type": mime_type, "data": img_b64}}
    ]

    ai_reply, err = call_gemini_api(parts_payload)
    img_url = f"/static/cam_hp.jpg?v={int(time.time() * 1000)}"
    if ai_reply:
        add_event_log("Diagnosa foto kamera HP selesai oleh Gemini AI.", "good")
        push_shared_ai_history(user_question or "📷 Foto Kamera HP", ai_reply, title="Diagnosa Foto Kamera HP", img_url=img_url)
        return jsonify({
            "status": "ok",
            "reply": ai_reply,
            "image_url": img_url
        }), 200

    fallback_reply = generate_local_expert_report(
        user_question=user_question,
        captured_cameras=[{"label": "Kamera HP (On-Demand)"}]
    )
    return jsonify({
        "status": "fallback",
        "reply": f"{fallback_reply}\n\n• Catatan AI Cloud: {err}",
        "image_url": img_url
    }), 200


shared_ai_history = deque(maxlen=3)

def push_shared_ai_history(q_text, a_text, title="Diagnosa AI", photos_html="", img_url=""):
    shared_ai_history.append({
        "id": int(time.time() * 1000),
        "question": q_text,
        "answer": a_text,
        "title": title,
        "photos_html": photos_html,
        "image_url": img_url,
        "time": time.strftime("%H:%M")
    })

@app.route("/api/ai-history", methods=["GET"])
def api_get_ai_history():
    return jsonify({"history": list(shared_ai_history)}), 200

ai_audit_state = {"status": "idle", "result": None}

@app.route("/api/analyze-status", methods=["GET"])
def api_analyze_status():
    return jsonify(ai_audit_state), 200

def _run_analyze_plant_worker():
    global ai_audit_state
    try:
        images_to_ai, captured_cameras = capture_both_cameras()
        captured_urls = [c["url"] for c in captured_cameras]

        p = sensor_data.get("pumps", {})
        phase_info = PHASE_TARGETS.get(int(sensor_data.get("phase", 2)), PHASE_TARGETS[2])
        biaya_rp = round(float(sensor_data.get("energy", 0.0)) * TARIF_PLN_PER_KWH)
        cam_note = (
            f"Disertai {len(captured_cameras)} foto langsung dari kamera kebun ({', '.join([c['label'] for c in captured_cameras])})."
            if images_to_ai else
            "Kamera sedang offline, analisis berdasarkan data sensor."
        )

        prompt = f"""
        Anda adalah Dokter Tanaman Presisi & Auditor Energi Agri-Sense. Analisis kondisi kebun hidroponik Selada Hijau ini ({cam_note}):
        Fase: {phase_info["name"]} (Target: {phase_info["min_ppm"]}-{phase_info["max_ppm"]} PPM | pH {phase_info.get("min_ph", 5.5)}-{phase_info.get("max_ph", 6.5)})
        Air Terisi (Wadah 23x33x20 cm): {sensor_data["water_liters"]}/15.0 Liter ({sensor_data["water_percent"]}%)
        Suhu Udara: {sensor_data["temperature"]} C | Kelembapan: {sensor_data["humidity"]} % | Suhu Air: {sensor_data["water_temp"]} C
        TDS: {sensor_data["tds_ec"]} PPM | pH: {sensor_data["ph_level"]}
        Listrik: {sensor_data["voltage"]} V, {sensor_data["current"]} A, {sensor_data["power"]} W, {sensor_data["energy"]} kWh (Biaya: Rp {biaya_rp:,})
        Pompa 1={"ON" if p.get("main") else "OFF"}, Auto-Dosing={"AKTIF" if p.get("auto_dosing") else "MANUAL"}

        Sertakan saran takaran nutrisi/pH yang disesuaikan dengan volume air terisi ({sensor_data["water_liters"]}/15.0 Liter).
        Dilarang menggunakan tanda *, #, atau ---. Gunakan huruf KAPITAL untuk judul dan tanda titik bulat (•) untuk daftar.
        """

        parts_payload = [{"text": prompt}]
        for img_b64 in images_to_ai:
            parts_payload.append({"inline_data": {"mime_type": "image/jpeg", "data": img_b64}})

        ai_text, _ = call_gemini_api(parts_payload)
        if ai_text:
            add_event_log("Diagnosa lengkap AI & audit energi selesai dijalankan.", "good")
            push_shared_ai_history("✨ Audit Kebun Sekarang", ai_text, title="Hasil Diagnosa Selada Hijau & Audit Biaya Listrik", img_url=(captured_urls[0] if captured_urls else ""))
            ai_audit_state = {
                "status": "done",
                "result": {
                    "analysis": ai_text,
                    "captured_urls": captured_urls,
                    "captured_cameras": captured_cameras
                }
            }
            return

        add_event_log("Gemini Cloud sibuk — menggunakan Analisis Pakar Lokal.", "warn")
        ai_audit_state = {
            "status": "done",
            "result": {
                "analysis": generate_local_expert_report(captured_cameras=captured_cameras),
                "captured_urls": captured_urls,
                "captured_cameras": captured_cameras
            }
        }
    except Exception as e:
        ai_audit_state = {"status": "error", "error": str(e)}

@app.route('/api/analyze-plant', methods=['GET'])
def analyze_plant():
    global ai_audit_state
    if ai_audit_state.get("status") != "processing":
        ai_audit_state = {"status": "processing", "result": None}
        threading.Thread(target=_run_analyze_plant_worker, daemon=True).start()
    return jsonify({"status": "processing"}), 202

@app.route('/api/chat-plant', methods=['POST'])
def chat_plant():
    try:
        data = request.get_json()
        user_message = data.get('message', '').strip()
        if not user_message:
            return jsonify({"error": "Pesan kosong"}), 400

        lower_msg = user_message.lower()
        wants_photo = ("foto" in lower_msg) or ("gambar" in lower_msg) or ("kamera" in lower_msg)
        images_to_ai = []
        captured_cameras = []
        if wants_photo:
            images_to_ai, captured_cameras = capture_both_cameras()
        captured_urls = [c["url"] for c in captured_cameras]

        phase_info = PHASE_TARGETS.get(int(sensor_data.get("phase", 2)), PHASE_TARGETS[2])
        biaya_rp = round(float(sensor_data.get('energy', 0.0)) * TARIF_PLN_PER_KWH)
        visual_status = (
            f"Dilampirkan {len(images_to_ai)} foto kamera terbaru kebun untuk diperiksa warna daun, kesegaran, dan hama."
            if images_to_ai else
            ("Pengguna meminta foto, tetapi kamera sedang offline saat ini." if wants_photo else "Pertanyaan teks tanpa lampiran foto.")
        )

        system_context = f"""
        Anda adalah Dokter Tanaman Selada Hijau Agri-Sense.
        Status Kamera: {visual_status}
        Fase: {phase_info['name']} ({phase_info['min_ppm']}-{phase_info['max_ppm']} PPM | pH {phase_info.get('min_ph', 5.5)}-{phase_info.get('max_ph', 6.5)})
        Air Terisi: {sensor_data['water_liters']}/15.0 Liter ({sensor_data['water_percent']}%)
        Suhu Udara: {sensor_data['temperature']} C | Lembap: {sensor_data['humidity']}% | Suhu Air: {sensor_data['water_temp']} C
        TDS: {sensor_data['tds_ec']} PPM | pH: {sensor_data['ph_level']} | Daya: {sensor_data['power']} W (Biaya: Rp {biaya_rp:,})
        Dilarang memakai tanda *, #, atau ---. Gunakan tanda titik bulat (•).
        Pertanyaan: {user_message}
        """

        parts_payload = [{"text": system_context}]
        for img_b64 in images_to_ai:
            parts_payload.append({"inline_data": {"mime_type": "image/jpeg", "data": img_b64}})

        ai_reply, _ = call_gemini_api(parts_payload)
        if ai_reply:
            return jsonify({
                "reply": ai_reply,
                "photo_attached": len(images_to_ai) > 0,
                "captured_urls": captured_urls,
                "captured_cameras": captured_cameras
            }), 200

        return jsonify({
            "reply": generate_local_expert_report(user_question=user_message, captured_cameras=captured_cameras),
            "photo_attached": len(images_to_ai) > 0,
            "captured_urls": captured_urls,
            "captured_cameras": captured_cameras
        }), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/')
def serve_index():
    return send_from_directory('.', 'index.html')


if __name__ == '__main__':
    port = int(os.environ.get("PORT", 5000))
    app.run(host='0.0.0.0', port=port, debug=False, use_reloader=False)