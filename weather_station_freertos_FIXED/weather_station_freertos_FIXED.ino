
#include <WiFi.h>
#include <PubSubClient.h>
#include <Arduino.h>
#include <Wire.h>
#include <ArduinoJson.h>
#include "SparkFun_Weather_Meter_Kit_Arduino_Library.h"
#include "SparkFunBME280.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"
#include "freertos/event_groups.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "nvs_flash.h"
#include "esp_netif.h"

// ==============================================================================
// CONFIGURATION & PINS
// ==============================================================================

const char* ssid = "Skyus-A274";
const char* password = "c3181951";

const char* mqttServer = "54.152.201.16";
const int mqttPort = 1883;
const char* mqttUser = "campnode1";
const char* mqttPassword = "camp11#";

const int windDirectionPin = 35;
const int windSpeedPin = D0;
const int rainfallPin = 27;

String trackID = "1";
String position = "mid";
String distance = "660";

// ==============================================================================
// WIND SPEED CALIBRATION
// ==============================================================================

const float WIND_CORRECTION_FACTOR = 1.00;
const int WIND_SAMPLES = 8;
const int SAMPLE_DELAY = 200;

// ==============================================================================
// GLOBAL OBJECTS
// ==============================================================================

BME280 mySensor;
WiFiClient espClient;
PubSubClient client(espClient);
SFEWeatherMeterKit weatherMeterKit(windDirectionPin, windSpeedPin, rainfallPin);

// ==============================================================================
// FREERTOS SYNCHRONIZATION PRIMITIVES
// ==============================================================================

// Event group bits for connection states
#define WIFI_CONNECTED_BIT    BIT0
#define MQTT_CONNECTED_BIT    BIT1
#define IP_OBTAINED_BIT       BIT2

EventGroupHandle_t connectionEventGroup;

// Queues for inter-task communication
QueueHandle_t sensorDataQueue;
QueueHandle_t mqttPublishQueue;

// Semaphores
SemaphoreHandle_t wifiMutex;
SemaphoreHandle_t mqttMutex;
SemaphoreHandle_t configMutex;  // For trackID, position, distance updates

// Task handles
TaskHandle_t wifiTaskHandle = NULL;
TaskHandle_t mqttTaskHandle = NULL;
TaskHandle_t sensorTaskHandle = NULL;
TaskHandle_t publishTaskHandle = NULL;

// ==============================================================================
// DATA STRUCTURES FOR QUEUES
// ==============================================================================

typedef struct {
  int dataID;
  float windSpeed;
  float rainfall;
  float windDirection;
  float pressure;
  float temperature;
  float altitude;
  float humidity;
  uint64_t timestamp;
} SensorData_t;

typedef struct {
  char payload[512];
  char topic[64];
} MQTTPublish_t;

// ==============================================================================
// CONFIGURATION VARIABLES
// ==============================================================================

volatile bool restartRequested = false;
volatile bool bmeFault = false;
volatile bool windFault = false;
volatile int dataID = 0;

// ==============================================================================
// FREERTOS CALLBACKS
// ==============================================================================

/**
 * WiFi Event Handler
 * Manages WiFi events and updates event group accordingly
 */
static void wifiEventHandler(void* arg, esp_event_base_t event_base,
                             int32_t event_id, void* event_data) {
  
  if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
    Serial.println("[WiFi] Starting WiFi connection...");
    esp_wifi_connect();
    
  } else if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_CONNECTED) {
    Serial.println("[WiFi] Connected to WiFi network");
    xEventGroupSetBits(connectionEventGroup, WIFI_CONNECTED_BIT);
    
  } else if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_DISCONNECTED) {
    Serial.println("[WiFi] Disconnected from WiFi");
    xEventGroupClearBits(connectionEventGroup, WIFI_CONNECTED_BIT | IP_OBTAINED_BIT);
    xEventGroupClearBits(connectionEventGroup, MQTT_CONNECTED_BIT);
    
    // Schedule reconnection
    esp_wifi_connect();
    
  } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
    ip_event_got_ip_t* event = (ip_event_got_ip_t*) event_data;
    Serial.print("[WiFi] Got IP address: ");
    Serial.println(ip4addr_ntoa((const ip4_addr_t*)&event->ip_info.ip));
    xEventGroupSetBits(connectionEventGroup, IP_OBTAINED_BIT);
  }
}

/**
 * MQTT Callback - Processes incoming messages
 */
void mqttCallback(char* topic, byte* payload, unsigned int length) {
  Serial.print("[MQTT] Message arrived on topic: ");
  Serial.println(topic);

  String message;
  for (unsigned int i = 0; i < length; i++) {
    message += (char)payload[i];
  }

  StaticJsonDocument<200> doc;
  DeserializationError error = deserializeJson(doc, message);
  
  if (error) {
    Serial.println("[MQTT] Failed to parse incoming message");
    return;
  }

  // Use mutex to safely update shared configuration
  if (xSemaphoreTake(configMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
    if (doc.containsKey("trackID")) {
      trackID = doc["trackID"].as<String>();
      Serial.print("[Config] Updated trackID: ");
      Serial.println(trackID);
    }
    if (doc.containsKey("position")) {
      position = doc["position"].as<String>();
      Serial.print("[Config] Updated position: ");
      Serial.println(position);
    }
    if (doc.containsKey("distance")) {
      distance = doc["distance"].as<String>();
      Serial.print("[Config] Updated distance: ");
      Serial.println(distance);
    }

    // Remote restart command
    if (doc.containsKey("restart") && doc["restart"] == 1) {
      Serial.println("[System] Remote restart command received");
      restartRequested = true;
    }

    xSemaphoreGive(configMutex);
  }
}

// ==============================================================================
// UTILITY FUNCTIONS
// ==============================================================================

/**
 * Send fault message via MQTT
 */
void sendFaultMessage(const char* faultMessage) {
  if (client.connected()) {
    StaticJsonDocument<200> doc;
    doc["device"] = "campnode1";
    doc["fault"] = faultMessage;

    char buffer[256];
    serializeJson(doc, buffer);
    
    if (xSemaphoreTake(mqttMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
      client.publish("fault", buffer);
      xSemaphoreGive(mqttMutex);
      
      Serial.print("[FAULT] ");
      Serial.println(buffer);
    }
  }
}

/**
 * Initialize WiFi with event loop
 */
void initializeWiFi(void) {
  // Initialize NVS for WiFi storage
  esp_err_t ret = nvs_flash_init();
  if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
    ESP_ERROR_CHECK(nvs_flash_erase());
    ret = nvs_flash_init();
  }
  ESP_ERROR_CHECK(ret);

  // Create default event loop
  ESP_ERROR_CHECK(esp_event_loop_create_default());

  // Initialize network interface
  ESP_ERROR_CHECK(esp_netif_init());
  esp_netif_create_default_wifi_sta();

  // Configure and start WiFi
  wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
  ESP_ERROR_CHECK(esp_wifi_init(&cfg));

  // Register event handlers
  ESP_ERROR_CHECK(esp_event_handler_instance_register(
      WIFI_EVENT, ESP_EVENT_ANY_ID, &wifiEventHandler, NULL, NULL));
  ESP_ERROR_CHECK(esp_event_handler_instance_register(
      IP_EVENT, IP_EVENT_STA_GOT_IP, &wifiEventHandler, NULL, NULL));

  // Set WiFi mode and config
  wifi_config_t wifi_config = {};
  strcpy((char*)wifi_config.sta.ssid, ssid);
  strcpy((char*)wifi_config.sta.password, password);
  wifi_config.sta.threshold.authmode = WIFI_AUTH_WPA2_PSK;
  wifi_config.sta.pmf_cfg.capable = true;
  wifi_config.sta.pmf_cfg.required = false;

  ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
  ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
  ESP_ERROR_CHECK(esp_wifi_start());

  Serial.println("[WiFi] WiFi initialization complete");
}

/**
 * Connect MQTT with timeout
 */
boolean connectMQTT(int maxAttempts = 5) {
  int attempts = 0;
  
  while (!client.connected() && attempts < maxAttempts) {
    Serial.print("[MQTT] Connecting attempt ");
    Serial.print(attempts + 1);
    Serial.println("...");

    if (client.connect("ESP32Client1", mqttUser, mqttPassword)) {
      Serial.println("[MQTT] Connected to broker successfully");
      client.subscribe("track");
      client.subscribe("control");
      xEventGroupSetBits(connectionEventGroup, MQTT_CONNECTED_BIT);
      return true;
    } else {
      Serial.print("[MQTT] Connection failed, state: ");
      Serial.println(client.state());
      attempts++;
      if (attempts < maxAttempts) {
        vTaskDelay(pdMS_TO_TICKS(2000));
      }
    }
  }
  
  xEventGroupClearBits(connectionEventGroup, MQTT_CONNECTED_BIT);
  return false;
}

// ==============================================================================
// FREERTOS TASKS
// ==============================================================================

/**
 * TASK 1: WiFi Monitor Task
 * Monitors WiFi connection and triggers reconnection if needed
 * Priority: High, Core: 0
 * CRITICAL: Feeds watchdog timer regularly
 */
void wifiMonitorTask(void *pvParameters) {
  const TickType_t checkInterval = pdMS_TO_TICKS(5000);  // Check every 5 seconds
  const int maxRetries = 3;
  int reconnectAttempts = 0;
  uint32_t lastReconnectTime = 0;

  Serial.println("[Task] WiFi Monitor Task started");

  while (1) {
    // CRITICAL: Reset watchdog timer at the start of loop
    vTaskDelay(pdMS_TO_TICKS(50));  // Feed watchdog (must be <5 second gap)
    
    // Wait for any network event or timeout (non-blocking)
    EventBits_t bits = xEventGroupWaitBits(
        connectionEventGroup,
        WIFI_CONNECTED_BIT | IP_OBTAINED_BIT,
        pdFALSE,
        pdFALSE,
        checkInterval);

    // If we have WiFi and IP, reset reconnect counter
    if ((bits & WIFI_CONNECTED_BIT) && (bits & IP_OBTAINED_BIT)) {
      reconnectAttempts = 0;
      lastReconnectTime = millis();
    } else if (millis() - lastReconnectTime > 5000 && reconnectAttempts < maxRetries) {
      // Try to reconnect (rate-limited to every 5 seconds)
      Serial.println("[WiFi] WiFi not stable, attempting reconnection...");
      esp_wifi_connect();
      reconnectAttempts++;
      lastReconnectTime = millis();
    } else if (reconnectAttempts >= maxRetries) {
      Serial.println("[WiFi] Max reconnection attempts reached, waiting...");
      vTaskDelay(pdMS_TO_TICKS(2000));
      reconnectAttempts = 0;
      lastReconnectTime = millis();
    }

    // Check restart flag
    if (restartRequested) {
      Serial.println("[System] Initiating restart...");
      vTaskDelay(pdMS_TO_TICKS(500));
      ESP.restart();
    }
  }

  vTaskDelete(NULL);
}

/**
 * TASK 2: MQTT Manager Task
 * Manages MQTT connection and message processing
 * Priority: High, Core: 1
 */
void mqttManagerTask(void *pvParameters) {
  const TickType_t checkInterval = pdMS_TO_TICKS(5000);  // Check every 5 seconds
  bool wasConnected = false;

  Serial.println("[Task] MQTT Manager Task started");

  while (1) {
    // Feed watchdog
    vTaskDelay(pdMS_TO_TICKS(50));
    
    EventBits_t bits = xEventGroupWaitBits(
        connectionEventGroup,
        IP_OBTAINED_BIT,
        pdFALSE,
        pdTRUE,
        checkInterval);

    // Only proceed if we have IP address
    if ((bits & IP_OBTAINED_BIT) == 0) {
      if (wasConnected) {
        Serial.println("[MQTT] IP lost, clearing connection flag");
        wasConnected = false;
        xEventGroupClearBits(connectionEventGroup, MQTT_CONNECTED_BIT);
      }
      continue;
    }

    // Ensure server is set
    client.setServer(mqttServer, mqttPort);
    client.setCallback(mqttCallback);
    client.setKeepAlive(90);  // Important: prevents connection timeout
    client.setSocketTimeout(5);

    if (xSemaphoreTake(mqttMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
      // Try to connect if not connected
      if (!client.connected()) {
        Serial.println("[MQTT] Not connected, attempting connection...");
        if (connectMQTT(3)) {
          wasConnected = true;
          Serial.println("[MQTT] Successfully connected");
        }
      } else {
        // Process incoming messages and maintain connection
        wasConnected = true;
        client.loop();
      }

      xSemaphoreGive(mqttMutex);
    }

    // Check restart flag
    if (restartRequested) {
      Serial.println("[System] Initiating restart from MQTT task...");
      if (xSemaphoreTake(mqttMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        client.disconnect();
        xSemaphoreGive(mqttMutex);
      }
      vTaskDelay(pdMS_TO_TICKS(500));
      ESP.restart();
    }

    vTaskDelay(pdMS_TO_TICKS(500));
  }

  vTaskDelete(NULL);
}

/**
 * TASK 3: Sensor Reading Task
 * Collects weather data from sensors and queues for publishing
 * Priority: Medium, Core: 1
 */
void sensorReadingTask(void *pvParameters) {
  const TickType_t readInterval = pdMS_TO_TICKS(1500);  // Read every 1.5 seconds
  
  Serial.println("[Task] Sensor Reading Task started");

  while (1) {
    // Feed watchdog at start of loop
    vTaskDelay(pdMS_TO_TICKS(10));
    
    // ---------------------------------------------------------------------------
    // WIND SPEED (Calibrated & Averaged)
    // ---------------------------------------------------------------------------
    float windSum = 0;
    for (int i = 0; i < WIND_SAMPLES; i++) {
      windSum += weatherMeterKit.getWindSpeed();
      vTaskDelay(pdMS_TO_TICKS(SAMPLE_DELAY / portTICK_PERIOD_MS));
    }
    float windKphRaw = windSum / WIND_SAMPLES;
    float windKph = windKphRaw * WIND_CORRECTION_FACTOR;

    // Fault detection for wind speed
    if (windKphRaw < 0 || windKphRaw > 200) {
      if (!windFault) {
        Serial.println("[Sensor] Wind speed out of range!");
        sendFaultMessage("WIND_SPEED_OUT_OF_RANGE");
        windFault = true;
      }
    } else {
      windFault = false;
    }

    // ---------------------------------------------------------------------------
    // BME280 SENSOR CHECK
    // ---------------------------------------------------------------------------
    if (bmeFault) {
      Serial.println("[Sensor] BME280 is faulted, skipping BME readings");
      vTaskDelay(readInterval);
      continue;
    }

    // ---------------------------------------------------------------------------
    // PREPARE SENSOR DATA
    // ---------------------------------------------------------------------------
    SensorData_t sensorData;
    sensorData.dataID = ++dataID;
    sensorData.windSpeed = windKph;
    sensorData.rainfall = weatherMeterKit.getTotalRainfall();
    sensorData.windDirection = weatherMeterKit.getWindDirection();
    sensorData.pressure = mySensor.readFloatPressure();
    sensorData.temperature = mySensor.readTempF();
    sensorData.altitude = mySensor.readFloatAltitudeFeet();
    sensorData.humidity = mySensor.readFloatHumidity();
    sensorData.timestamp = millis();

    // Send to publish queue
    if (xQueueSend(sensorDataQueue, &sensorData, pdMS_TO_TICKS(100)) != pdTRUE) {
      Serial.println("[Sensor] Queue full, dropping data");
    }

    // Print to serial for debugging
    Serial.print("[Data] Wind: ");
    Serial.print(sensorData.windSpeed, 2);
    Serial.print(" kph, Dir: ");
    Serial.print(sensorData.windDirection, 1);
    Serial.print("°, Rain: ");
    Serial.print(sensorData.rainfall, 1);
    Serial.print(" mm, Temp: ");
    Serial.print(sensorData.temperature, 2);
    Serial.print("°F, Humidity: ");
    Serial.print(sensorData.humidity, 0);
    Serial.println("%");

    vTaskDelay(readInterval);
  }

  vTaskDelete(NULL);
}

/**
 * TASK 4: MQTT Publisher Task
 * Publishes queued sensor data to MQTT broker
 * Priority: Medium, Core: 0
 */
void mqttPublisherTask(void *pvParameters) {
  SensorData_t sensorData;
  const TickType_t queueWaitTime = pdMS_TO_TICKS(2000);

  Serial.println("[Task] MQTT Publisher Task started");

  while (1) {
    // Feed watchdog
    vTaskDelay(pdMS_TO_TICKS(50));
    
    // Wait for sensor data in queue
    if (xQueueReceive(sensorDataQueue, &sensorData, queueWaitTime) == pdTRUE) {
      
      // Check if MQTT is connected
      EventBits_t bits = xEventGroupWaitBits(
          connectionEventGroup,
          MQTT_CONNECTED_BIT,
          pdFALSE,
          pdTRUE,
          pdMS_TO_TICKS(100));

      if ((bits & MQTT_CONNECTED_BIT) == 0) {
        Serial.println("[Publish] MQTT not connected, data discarded");
        continue;
      }

      // Build JSON payload
      StaticJsonDocument<400> doc;
      doc["dID"] = sensorData.dataID;
      doc["windSpeed"] = sensorData.windSpeed;
      doc["rain"] = sensorData.rainfall;
      doc["windDir"] = sensorData.windDirection;
      doc["pressure"] = sensorData.pressure;
      doc["temp"] = sensorData.temperature;
      doc["Alti"] = sensorData.altitude;
      doc["humidity"] = sensorData.humidity;
      
      // Use mutex for safe config read
      if (xSemaphoreTake(configMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        doc["trackID"] = trackID;
        doc["position"] = position;
        doc["distance"] = distance;
        xSemaphoreGive(configMutex);
      }

      char jsonBuffer[512];
      serializeJson(doc, jsonBuffer);

      // Publish with MQTT mutex
      if (xSemaphoreTake(mqttMutex, pdMS_TO_TICKS(200)) == pdTRUE) {
        if (client.connected()) {
          if (client.publish("test", jsonBuffer)) {
            Serial.print("[Publish] Successfully published dID: ");
            Serial.println(sensorData.dataID);
          } else {
            Serial.println("[Publish] Publish failed!");
          }
        } else {
          Serial.println("[Publish] MQTT not connected!");
        }
        xSemaphoreGive(mqttMutex);
      }
    }
  }

  vTaskDelete(NULL);
}

// ==============================================================================
// ARDUINO SETUP & LOOP
// ==============================================================================

void setup() {
  Serial.begin(115200);
  delay(1000);
  
  Serial.println("\n\n");
  Serial.println("================================================================================");
  Serial.println("ESP32 Weather Station - FreeRTOS Implementation v2.0");
  Serial.println("================================================================================");

  // Initialize I2C for BME280
  Wire.begin();

  // Initialize weather meter kit
  Serial.println(F("[Setup] Initializing Weather Meter Kit..."));
  
  #ifdef SFE_WMK_PLAFTORM_UNKNOWN
    weatherMeterKit.setADCResolutionBits(10);
    Serial.println(F("[Setup] Unknown platform - set ADC to 10 bits"));
  #endif

  // Set vane calibration values
  SFEWeatherMeterKitCalibrationParams calibrationParams = weatherMeterKit.getCalibrationParams();
  calibrationParams.vaneADCValues[WMK_ANGLE_0_0] = 3870;
  calibrationParams.vaneADCValues[WMK_ANGLE_22_5] = 3216;
  calibrationParams.vaneADCValues[WMK_ANGLE_45_0] = 3515;
  calibrationParams.vaneADCValues[WMK_ANGLE_67_5] = 3278;
  calibrationParams.vaneADCValues[WMK_ANGLE_90_0] = 3025;
  calibrationParams.vaneADCValues[WMK_ANGLE_112_5] = 1470;
  calibrationParams.vaneADCValues[WMK_ANGLE_135_0] = 1700;
  calibrationParams.vaneADCValues[WMK_ANGLE_157_5] = 170;
  calibrationParams.vaneADCValues[WMK_ANGLE_180_0] = 205;
  calibrationParams.vaneADCValues[WMK_ANGLE_202_5] = 96;
  calibrationParams.vaneADCValues[WMK_ANGLE_225_0] = 575;
  calibrationParams.vaneADCValues[WMK_ANGLE_247_5] = 336;
  calibrationParams.vaneADCValues[WMK_ANGLE_270_0] = 980;
  calibrationParams.vaneADCValues[WMK_ANGLE_292_5] = 815;
  calibrationParams.vaneADCValues[WMK_ANGLE_315_0] = 2384;
  calibrationParams.vaneADCValues[WMK_ANGLE_337_5] = 2260;
  weatherMeterKit.setCalibrationParams(calibrationParams);
  weatherMeterKit.begin();

  // Initialize BME280
  if (mySensor.beginI2C() == false) {
    Serial.println("[Setup] ERROR: BME280 sensor not detected!");
    sendFaultMessage("BME280_NOT_DETECTED");
    bmeFault = true;
  } else {
    Serial.println("[Setup] BME280 initialized successfully");
  }

  // Initialize FreeRTOS primitives
  connectionEventGroup = xEventGroupCreate();
  sensorDataQueue = xQueueCreate(10, sizeof(SensorData_t));
  mqttPublishQueue = xQueueCreate(5, sizeof(MQTTPublish_t));
  
  wifiMutex = xSemaphoreCreateMutex();
  mqttMutex = xSemaphoreCreateMutex();
  configMutex = xSemaphoreCreateMutex();

  if (!connectionEventGroup || !sensorDataQueue || !wifiMutex || !mqttMutex || !configMutex) {
    Serial.println("[Setup] ERROR: Failed to create FreeRTOS primitives!");
    while (1) {
      delay(1000);
    }
  }

  // Initialize WiFi with event loop
  Serial.println("[Setup] Initializing WiFi...");
  initializeWiFi();

  Serial.println("[Setup] Creating FreeRTOS tasks...");

  // Create tasks with specific core assignment for better performance
  // WiFi Monitor Task on Core 0
  xTaskCreatePinnedToCore(
      wifiMonitorTask,
      "WiFiMonitor",
      4096,
      NULL,
      5,  // High priority
      &wifiTaskHandle,
      0   // Core 0
  );

  // MQTT Manager Task on Core 1
  xTaskCreatePinnedToCore(
      mqttManagerTask,
      "MQTTManager",
      4096,
      NULL,
      4,  // High priority
      &mqttTaskHandle,
      1   // Core 1
  );

  // Sensor Reading Task on Core 1
  xTaskCreatePinnedToCore(
      sensorReadingTask,
      "SensorReader",
      4096,
      NULL,
      3,  // Medium priority
      &sensorTaskHandle,
      1   // Core 1
  );

  // MQTT Publisher Task on Core 0
  xTaskCreatePinnedToCore(
      mqttPublisherTask,
      "MQTTPublisher",
      4096,
      NULL,
      3,  // Medium priority
      &publishTaskHandle,
      0   // Core 0
  );

  Serial.println("[Setup] All tasks created successfully");
  Serial.println("================================================================================");
  Serial.println("[System] Ready - Waiting for WiFi connection...");
  Serial.println("================================================================================\n");
}

/**
 * Arduino loop is disabled in FreeRTOS mode
 * All functionality handled by FreeRTOS tasks
 */
void loop() {
  // FreeRTOS scheduler is now in control
  // This function should not be called
  vTaskDelete(NULL);
}