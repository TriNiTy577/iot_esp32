import os
import ssl
import json
import asyncio
import threading
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, UploadFile, File, Request
from fastapi.responses import HTMLResponse, FileResponse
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
TOPIC_OTA = "iot/ota"

FIRMWARE_DIR = "firmware"
os.makedirs(FIRMWARE_DIR, exist_ok=True)
VN_TZ = timezone(timedelta(hours=7))

latest_state = {"s1": 0.0, "s2": 0, "a1": 0, "fw": "1.0", "updated_at": "--"}
ws_clients: list[WebSocket] = []
main_loop = None
worksheet = None
sheet_lock = threading.Lock()

def init_gsheet():
    global worksheet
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
    global latest_state
    try:
        data = json.loads(msg.payload.decode("utf-8"))
        now = datetime.now(VN_TZ)
        latest_state = {
            "s1": float(data.get("s1", 0.0)),
            "s2": int(data.get("s2", 0)),
            "a1": int(data.get("a1", latest_state["a1"])),
            "fw": str(data.get("fw", "1.0")),
            "updated_at": now.strftime("%H:%M:%S")
        }

        if main_loop:
            asyncio.run_coroutine_threadsafe(
                broadcast_ws({"type": "telemetry", "data": latest_state}),
                main_loop
            )

        row = [
            latest_state["s1"],
            latest_state["s2"],
            latest_state["a1"],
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
async def get_history(limit: int = 25):
    history = []
    if worksheet:
        try:
            with sheet_lock:
                records = worksheet.get_all_values()
            data_rows = records[1:][-limit:] if len(records) > 1 else []
            for r in data_rows:
                if len(r) >= 5:
                    history.append({
                        "s1": float(r[0]),
                        "s2": int(r[1]),
                        "a1": int(r[2]),
                        "fw": r[3],
                        "time": r[4][-8:]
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

@app.post("/api/ota/upload")
async def upload_ota_firmware(request: Request, file: UploadFile = File(...)):
    save_path = os.path.join(FIRMWARE_DIR, "firmware.bin")
    content = await file.read()
    with open(save_path, "wb") as f:
        f.write(content)

    base_url = str(request.base_url).rstrip("/").replace("http://", "https://")
    ota_url = f"{base_url}/firmware/firmware.bin"
    payload = json.dumps({"url": ota_url}, separators=(",", ":"))
    mqtt_client.publish(TOPIC_OTA, payload)
    return {"status": "ok", "ota_url": ota_url, "size_bytes": len(content)}

@app.get("/firmware/{filename}")
async def download_firmware(filename: str):
    path = os.path.join(FIRMWARE_DIR, filename)
    return FileResponse(path, media_type="application/octet-stream", filename=filename)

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