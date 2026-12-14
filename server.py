import os
import ssl
import json
import asyncio
import threading
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import paho.mqtt.client as mqtt
import gspread
from google.oauth2.service_account import Credentials

# --- Cấu hình từ biến môi trường Render ---
MQTT_BROKER = os.getenv("MQTT_BROKER", "e10169f1.ala.asia-southeast1.emqxsl.com")
MQTT_PORT = int(os.getenv("MQTT_PORT", 8883))
MQTT_USER = os.getenv("MQTT_USER", "ESP32")
MQTT_PASS = os.getenv("MQTT_PASS", "ESP32")

SHEET_ID = os.getenv("SHEET_ID", "1cQ3dMu1DRha_Vf1TQoA0_2_5e32SzxPigtwRzg7Wx_k")
GOOGLE_CREDS_JSON = os.getenv("GOOGLE_CREDS_JSON", "")

TOPIC_TELEMETRY = "iot/telemetry"
TOPIC_CONTROL = "iot/control"

VN_TZ = timezone(timedelta(hours=7))

latest_state = {"s1": 0.0, "s2": 0, "a1": 0, "fw": "1.0", "updated_at": "--"}
last_logged_state = None  # Lưu mốc dữ liệu lần cuối đã ghi vào Google Sheet
ws_clients: list[WebSocket] = []
main_loop = None
worksheet = None
sheet_lock = threading.Lock()

def init_gsheet():
    global worksheet, last_logged_state, latest_state
    if not GOOGLE_CREDS_JSON:
        print("[Warning] Chưa cấu hình GOOGLE_CREDS_JSON")
        return
    try:
        creds_dict = json.loads(GOOGLE_CREDS_JSON)
        scopes = [
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive"
        ]
        creds = Credentials.from_service_account_info(creds_dict, scopes=scopes)
        gc = gspread.authorize(creds)
        worksheet = gc.open_by_key(SHEET_ID).worksheet("sensor_logs")

        # Lấy dòng cuối cùng trong Sheet làm mốc so sánh khi server khởi động lại
        records = worksheet.get_all_values()
        if len(records) > 1 and len(records[-1]) >= 5:
            last_row = records[-1]
            last_s1 = float(str(last_row[0]).replace(",", "."))
            last_s2 = int(last_row[1])
            last_a1 = int(last_row[2])
            last_logged_state = {"s1": last_s1, "s2": last_s2, "a1": last_a1}
            latest_state.update({
                "s1": last_s1,
                "s2": last_s2,
                "a1": last_a1,
                "fw": last_row[3],
                "updated_at": last_row[4][5:]  # Định dạng MM-DD HH:MM:SS
            })
        print("[Google Sheets] Kết nối thành công!")
    except Exception as e:
        print("[Google Sheets Init Error]", e)

def append_to_sheet(row: list):
    if not worksheet:
        return
    try:
        with sheet_lock:
            worksheet.append_row(row, value_input_option="USER_ENTERED")
    except Exception as e:
        print("[GSheet Write Error]", e)

async def broadcast_ws(message: dict):
    dead_clients = []
    text = json.dumps(message)
    for ws in ws_clients:
        try:
            await ws.send_text(text)
        except Exception:
            dead_clients.append(ws)
    for ws in dead_clients:
        if ws in ws_clients:
            ws_clients.remove(ws)

# --- Cấu hình MQTT TLS cho EMQX Cloud ---
try:
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
except AttributeError:
    mqtt_client = mqtt.Client()

mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)
mqtt_client.tls_set(cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT)

def on_connect(client, userdata, flags, rc, *args):
    print(f"[EMQX Cloud] Connected (rc={rc})")
    client.subscribe(TOPIC_TELEMETRY)

def on_message(client, userdata, msg):
    global latest_state, last_logged_state
    try:
        data = json.loads(msg.payload.decode("utf-8"))
        now = datetime.now(VN_TZ)
        new_s1 = round(float(data.get("s1", 0.0)), 1)
        new_s2 = int(data.get("s2", 0))
        new_a1 = int(data.get("a1", latest_state["a1"]))

        latest_state = {
            "s1": new_s1,
            "s2": new_s2,
            "a1": new_a1,
            "fw": str(data.get("fw", "1.0")),
            "updated_at": now.strftime("%m-%d %H:%M:%S")
        }

        # Luôn đẩy xuống WebSocket để cập nhật trạng thái Live trên các thẻ
        if main_loop:
            asyncio.run_coroutine_threadsafe(
                broadcast_ws({"type": "telemetry", "data": latest_state}),
                main_loop
            )

        # Chỉ ghi vào Google Sheet khi s1, s2 hoặc a1 có sự thay đổi
        has_changed = (
            last_logged_state is None
            or new_s1 != last_logged_state["s1"]
            or new_s2 != last_logged_state["s2"]
            or new_a1 != last_logged_state["a1"]
        )

        if has_changed:
            last_logged_state = {"s1": new_s1, "s2": new_s2, "a1": new_a1}
            row = [
                new_s1,
                new_s2,
                new_a1,
                latest_state["fw"],
                now.strftime("%Y-%m-%d %H:%M:%S")
            ]
            threading.Thread(target=append_to_sheet, args=(row,), daemon=True).start()
    except Exception as e:
        print("[MQTT Parse Error]", e)

mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message

@asynccontextmanager
async def lifespan(app: FastAPI):
    global main_loop
    main_loop = asyncio.get_running_loop()
    init_gsheet()
    mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
    mqtt_client.loop_start()
    yield
    mqtt_client.loop_stop()
    mqtt_client.disconnect()

app = FastAPI(lifespan=lifespan)

class ControlCmd(BaseModel):
    device: str  # "a1"
    state: int   # 1 hoặc 0

@app.get("/", response_class=HTMLResponse)
async def serve_dashboard():
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()

@app.get("/api/history")
async def get_history():
    history = []
    if worksheet:
        try:
            with sheet_lock:
                records = worksheet.get_all_values()
            # Lấy toàn bộ dữ liệu từ dòng đầu tiên đến dòng cuối cùng (bỏ hàng tiêu đề 0)
            data_rows = records[1:] if len(records) > 1 else []
            for r in data_rows:
                if len(r) >= 5:
                    history.append({
                        "s1": float(str(r[0]).replace(",", ".")),
                        "s2": int(r[1]),
                        "a1": int(r[2]),
                        "fw": r[3],
                        "time": r[4][5:]  # Hiển thị MM-DD HH:MM:SS từ đầu tới cuối
                    })
        except Exception as e:
            print("[GSheet Read Error]", e)
    return {"latest": latest_state, "history": history, "server_ip": MQTT_BROKER}

@app.post("/api/control")
async def control_actuator(cmd: ControlCmd):
    dev = cmd.device.lower()
    st = 1 if cmd.state else 0
    latest_state[dev] = st
    payload = json.dumps({dev: st}, separators=(",", ":"))
    mqtt_client.publish(TOPIC_CONTROL, payload)
    await broadcast_ws({"type": "telemetry", "data": latest_state})
    return {"status": "ok", "sent": payload}

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    ws_clients.append(ws)
    await ws.send_text(json.dumps({"type": "telemetry", "data": latest_state}))
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        if ws in ws_clients:
            ws_clients.remove(ws)

if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)