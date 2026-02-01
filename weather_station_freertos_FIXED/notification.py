import time
import json
import threading
import paho.mqtt.client as mqtt

# ==============================
# MQTT CONFIG (MATCHES ESP32)
# ==============================

BROKER = "54.152.201.16"
PORT = 1883
USERNAME = "campnode1"
PASSWORD = "camp11#"

SUBSCRIBE_TOPIC = "test"
FAULT_TOPIC = "fault"

CLIENT_ID = "device_watchdog"

# ==============================
# TIMING CONFIG
# ==============================

EXPECTED_INTERVAL = 5          # seconds
TIMEOUT_SECONDS = 600          # 10 minutes
CHECK_INTERVAL = 5             # seconds

# ==============================
# STATE
# ==============================

last_message_time = time.time()
fault_sent = False


# ==============================
# MQTT CALLBACKS
# ==============================

def on_connect(client, userdata, flags, rc):
    print("[MQTT] Connected with code:", rc)
    client.subscribe(SUBSCRIBE_TOPIC)
    print(f"[MQTT] Subscribed to {SUBSCRIBE_TOPIC}")


def on_message(client, userdata, msg):
    global last_message_time, fault_sent

    try:
        payload = msg.payload.decode()
        data = json.loads(payload)

        last_message_time = time.time()
        fault_sent = False  # reset fault

        print(f"[DATA] Received dID={data.get('dID')} | Wind={data.get('windSpeed')}")

    except Exception as e:
        print("[ERROR] Invalid payload:", e)


# ==============================
# WATCHDOG THREAD
# ==============================

def watchdog_loop(client):
    global fault_sent

    while True:
        now = time.time()
        delta = now - last_message_time

        if delta > TIMEOUT_SECONDS and not fault_sent:
            fault_msg = {
                "device": "campnode1",
                "fault": "DEVICE_DISCONNECTED",
                "last_seen_sec": int(delta)
            }

            client.publish(FAULT_TOPIC, json.dumps(fault_msg))
            print("🚨 DEVICE DISCONNECTED — ALERT SENT")

            fault_sent = True

        time.sleep(CHECK_INTERVAL)


# ==============================
# MAIN
# ==============================

def main():
    client = mqtt.Client(CLIENT_ID)
    client.username_pw_set(USERNAME, PASSWORD)

    client.on_connect = on_connect
    client.on_message = on_message

    print("[SYSTEM] Connecting to MQTT...")
    client.connect(BROKER, PORT, keepalive=60)

    # Start MQTT network loop
    client.loop_start()

    # Start watchdog
    threading.Thread(target=watchdog_loop, args=(client,), daemon=True).start()

    print("[SYSTEM] Watchdog running...")

    # Keep alive
    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()
