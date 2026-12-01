import os
import sys
import json
import time
import logging
import paho.mqtt.client as mqtt

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [GATEWAY-%(name)s]: %(message)s"
)
logger = logging.getLogger("Main")

USER_ID = os.getenv("USER_ID", "user1")
LOCAL_MQTT_HOST = os.getenv("LOCAL_MQTT_HOST", "localhost")
LOCAL_MQTT_PORT = int(os.getenv("LOCAL_MQTT_PORT", "1883"))
CLOUD_MQTT_HOST = os.getenv("CLOUD_MQTT_HOST", "localhost")
CLOUD_MQTT_PORT = int(os.getenv("CLOUD_MQTT_PORT", "1884"))

logger.info(f"Starting Gateway for User: '{USER_ID}'")
logger.info(f"Local MQTT: {LOCAL_MQTT_HOST}:{LOCAL_MQTT_PORT}")
logger.info(f"Cloud MQTT: {CLOUD_MQTT_HOST}:{CLOUD_MQTT_PORT}")

# Helper for paho-mqtt backwards compatibility
def create_mqtt_client(client_id):
    try:
        # Paho MQTT v2+
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=client_id)
    except AttributeError:
        # Paho MQTT v1
        return mqtt.Client(client_id=client_id)

client_local = create_mqtt_client(f"gateway_local_{USER_ID}")
client_cloud = create_mqtt_client(f"gateway_cloud_{USER_ID}")

# ----------------- Local MQTT Handlers (Edge -> Cloud) -----------------
def on_local_connect(client, userdata, flags, rc):
    if rc == 0:
        logger.info("Connected to Local MQTT Broker successfully.")
        # Subscribe to all sensor readings and local settings
        client.subscribe("+/temperature")
        client.subscribe("+/presence")
        client.subscribe("settings")
        client.subscribe(f"homes/{USER_ID}/settings")
        logger.info("Subscribed to local topics: +/temperature, +/presence, settings")
    else:
        logger.error(f"Failed to connect to Local MQTT Broker, rc={rc}")

def on_local_message(client, userdata, message):
    topic = message.topic
    payload = message.payload.decode("utf-8")
    
    try:
        # Forward temperature readings: <room>/temperature -> homes/<user>/readings/<room>
        if "/temperature" in topic:
            room = topic.split("/")[0]
            cloud_topic = f"homes/{USER_ID}/readings/{room}"
            client_cloud.publish(cloud_topic, payload)
            logger.debug(f"[UPLINK TEMP] {topic} -> {cloud_topic}: {payload}")
            
        elif "/presence" in topic:
            room = topic.split("/")[0]
            cloud_topic = f"homes/{USER_ID}/presence/{room}"
            client_cloud.publish(cloud_topic, payload)
            logger.debug(f"[UPLINK PRESENCE] {topic} -> {cloud_topic}: {payload}")
            
        elif topic in ["settings", f"homes/{USER_ID}/settings"]:
            cloud_topic = f"homes/{USER_ID}/settings"
            client_cloud.publish(cloud_topic, payload)
            logger.info(f"[UPLINK SETTINGS] Forwarded settings to {cloud_topic}: {payload}")
            
    except Exception as e:
        logger.error(f"Error forwarding local message on topic '{topic}': {e}")

# ----------------- Cloud MQTT Handlers (Cloud -> Edge) -----------------
def on_cloud_connect(client, userdata, flags, rc):
    if rc == 0:
        logger.info("Connected to Cloud MQTT Broker successfully.")
        # Subscribe to commands and alerts for this home
        cmd_topic = f"homes/{USER_ID}/commands/+"
        alert_topic = f"homes/{USER_ID}/alerts/#"
        client.subscribe(cmd_topic)
        client.subscribe(alert_topic)
        logger.info(f"Subscribed to cloud topics: {cmd_topic}, {alert_topic}")
    else:
        logger.error(f"Failed to connect to Cloud MQTT Broker, rc={rc}")

def on_cloud_message(client, userdata, message):
    topic = message.topic
    payload = message.payload.decode("utf-8")
    
    try:
        # Commands from cloud: homes/<user>/commands/<room> -> <room>/heatpump
        if f"homes/{USER_ID}/commands/" in topic:
            room = topic.split("/")[-1]
            local_topic = f"{room}/heatpump"
            
            # Ensure format expected by sensor: {"status": 0|1}
            try:
                cmd_data = json.loads(payload)
                status_val = int(cmd_data.get("status", 0))
                sensor_payload = json.dumps({"status": status_val})
            except Exception:
                sensor_payload = payload
                
            client_local.publish(local_topic, sensor_payload)
            logger.info(f"[DOWNLINK ACTUATION] {topic} -> {local_topic}: {sensor_payload}")
            
        elif f"homes/{USER_ID}/alerts" in topic:
            logger.warning(f"[DOWNLINK ALERT] Received alert from cloud: {payload}")
            client_local.publish("alerts", payload)
            
    except Exception as e:
        logger.error(f"Error handling cloud message on topic '{topic}': {e}")

def main():
    client_local.on_connect = on_local_connect
    client_local.on_message = on_local_message
    
    client_cloud.on_connect = on_cloud_connect
    client_cloud.on_message = on_cloud_message
    
    # Connect with retries
    connected_local = False
    while not connected_local:
        try:
            logger.info(f"Connecting to Local MQTT at {LOCAL_MQTT_HOST}:{LOCAL_MQTT_PORT}...")
            client_local.connect(LOCAL_MQTT_HOST, LOCAL_MQTT_PORT, 60)
            client_local.loop_start()
            connected_local = True
        except Exception as e:
            logger.warning(f"Could not connect to local MQTT: {e}. Retrying in 3s...")
            time.sleep(3)
            
    connected_cloud = False
    while not connected_cloud:
        try:
            logger.info(f"Connecting to Cloud MQTT at {CLOUD_MQTT_HOST}:{CLOUD_MQTT_PORT}...")
            client_cloud.connect(CLOUD_MQTT_HOST, CLOUD_MQTT_PORT, 60)
            client_cloud.loop_start()
            connected_cloud = True
        except Exception as e:
            logger.warning(f"Could not connect to cloud MQTT: {e}. Retrying in 3s...")
            time.sleep(3)
            
    logger.info("Gateway is running and routing messages. Press Ctrl+C to exit.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Gateway shutting down...")
    finally:
        client_local.loop_stop()
        client_cloud.loop_stop()
        client_local.disconnect()
        client_cloud.disconnect()
        logger.info("Gateway stopped.")

if __name__ == "__main__":
    main()
