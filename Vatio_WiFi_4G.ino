#include <ModbusMaster.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <WiFiManager.h>
#include <HardwareSerial.h>
#include <SoftwareSerial.h>
#include <Arduino.h>

//#include <ESPAsyncWebServer.h>
//
//AsyncWebServer server(80);
// Define the ModbusMaster instance
ModbusMaster node;
WiFiManager wifiManager;

HardwareSerial mySerial(1);

//SoftwareSerial mySerial;  // Using Serial1
//EspSoftwareSerial::UART mySerial;

const int RESET_PIN = 14;
const int POWER_KEY_PIN = 12;
const int RX_PIN = 26;  // EC200 TX to ESP32 RX
const int TX_PIN = 25;  // EC200 RX to ESP32 TX
#define Import_kWh_Value_*N1 0

#define Export_kWh_Value_*N1 1

#define Net_Kwh 2

#define Total_Kwh 3

#define Total_Kvah 4

#define Import_Kvarh 5

#define Export_Kvarh 6

#define Lead_Kvarh 7

#define Lag_Kvarh 8

#define Sys_Kvarh 9

#define Voltage_L1-N_Value 10

#define V_L1-N_Unit 11

#define Voltage_L2-N_Value 12

#define V_L2-N_Unit 13

#define Voltage_L3-N_Value 14

#define V_L3-N_Unit 15

#define AVG_VLN_Value 16

#define AVG_VLN_Unit 17

#define Voltage_L12_Value 18

#define V_L12_Unit 19

#define Voltage_L23_Value 20

#define V_L23_Unit 21

#define Voltage_L31_Value 22

#define V_L31_Unit 23

#define AVG_VLL_Value 24

#define AVG_VLL_Unit 25

#define Current_L1_Value 26

#define Current_L1_Unit 27

#define Current_L2_Value 28

#define Current_L2_Unit 29

#define Current_L3_Value 30

#define Current_L3_Unit 31

#define AVG_Current_Value 32

#define AVG_Current_Unit 33

#define Neutral_Current_Value 34

#define Neutral_Current_Unit 35

#define VI_Angle_Line_1 36

#define VI_Angle_Line_2 37

#define VI_Angle_Line_3 38

#define Line_1_Power_Factor 39

#define Line_2_Power_Factor 40

#define Line_3_Power_Factor 41

#define System_PF 42

#define Average_PF 43

#define System_Frequency 44

#define Line_1_kW_Value 45

#define Line_1_kW_Unit 46

#define Line_2_kW_Value 47

#define Line_2_kW_Unit 48

#define Line_3_kW_Value 49

#define Line_3_kW_Unit 50

#define Total_kW 51

#define Total_kW_Unit 52

#define Line_1_kVA_Value 53

#define Line_1_kVA_Unit 54

#define Line_2_kVA_Value 55

#define Line_2_kVA_Unit 56

#define Line_3_kVA_Value 57

#define Line_3_kVA_Unit 58

#define Total_kVA_Value 59

#define Total_kVA_Unit 60

#define Line_1_kVAr_Value 61

#define Line_1_kVAr_Unit 62

#define Line_2_kVAr_Value 63

#define Line_2_kVAr_Unit 64

#define Line_3_kVAr_Value 65

#define Line_3_kVAr_Unit 66

#define Total_kVAr_Value 67

#define Total_kVAr_Unit 68

#define Line1_Voltage_THD_Percent 69

#define Line2_Voltage_THD_Percent 70

#define Line3_Voltage_THD_Percent 71

#define Line1_Current_THD_Percent 72

#define Line2_Current_THD_Percent 73

#define Line3_Current_THD_Percent 74

#define H3_Magnitude_VL1 75

#define H3_Magnitude_VL12 76

#define H3_Magnitude_VL3 77

#define H3_Magnitude_IL1 78

#define H3_Magnitude_IL2 79

#define H3_Magnitude_IL3 80


//const int index[80] = {};
// DE/RE pin for RS485 control
const int DE_RE_PIN = 19;

uint16_t registerAddress = 0;
//uint16_t registerValue[762] = {0};
uint16_t registerValue[142] = {0};
uint16_t registerValueLarge[40] = {0};
float readableValue[71] = {0};
double readableValueLarge[10] = {0};
// Default WiFi credentials
const char* defaultSsid = "ENARXI";
const char* defaultPassword = "Enarxi12345@";
const char* mqtt_server = "test.enarxi.com";

// Pin for the push button
const int switchPin = 4;
// Variable to hold the timestamp when the switch is turned on
unsigned long switchOnTime = 0;

// Flag to indicate if the switch is currently on
bool switchIsOn = false;

 bool wifiConfigOpened = false;
// Number of attempts to connect to the default WiFi network
const int maxConnectionAttempts = 3;
int connectionAttempts = 0;
WiFiClient espClient;
PubSubClient client(espClient);

// Forward declaration of RS485 transmit control functions
void preTransmission();
void postTransmission();


bool sendATCommand(const char* command, const char* expectedResponse, unsigned long timeout = 10000) {  // Increased timeout
  mySerial.println(command);
  Serial.print("Sending: "); Serial.println(command);  // Log command
  String readData = "";
  unsigned long startTime = millis();
  
  while (millis() - startTime < timeout) {
    while (mySerial.available()) {
      char c = mySerial.read();
      readData += c;
      if (readData.indexOf(expectedResponse) != -1) {
        Serial.print("Received: "); Serial.println(readData);  // Detailed response log
        return true;
      }
    }
  }
  Serial.println("Error: Timeout or no expected response");
  Serial.print("Last received data: "); Serial.println(readData);  // Log last received data
  return false;
}

void reconnect() {
  while (!client.connected()) {
    Serial.print("Attempting MQTT connection...");
    if (client.connect("ESP32Client")) {
      Serial.println("connected");
    } else {
      Serial.print("failed, rc=");
      Serial.print(client.state());
      Serial.println(" try again in 5 seconds");
      delay(5000);
    }
  }
}
void sendDat(){
  String jsonData = "";
  for (int i = 0; i < 81; i++) {
    if(i < 10){
      if(i==0){
        jsonData += "[" + String(i) + " : "+String(readableValueLarge[i]);
        }
       else{
         jsonData +=", "+ String(i) + " : " +String(readableValueLarge[i]);
        }}
    else{
       jsonData += ", "+ String(i) + " : "+String(readableValue[i-10]);
      }
    }
//    if (i < 761) {
//      jsonData += ",";
//    }
  
  jsonData += " ]";
  Serial.println(jsonData);
  if (!client.connected()) {
    reconnect();
  }
  client.publish("Meter_Reading", jsonData.c_str());
}

float readableData(int startIndex){

  if (startIndex%2!=0 || startIndex>=(sizeof(registerValue)/sizeof(float)-1)){
    return -1;
  }
  int lsb = registerValue[startIndex];
  int msb = registerValue[startIndex+1];
  // Combine MSB and LSB into a single 32-bit unsigned integer
  uint32_t combinedValue = (((uint32_t)msb) << 16) | ((uint32_t)lsb);
  // Convert 32-bit unsigned integer to float
  float result;
  memcpy(&result, &combinedValue, sizeof(result));
  readableValue[startIndex]=result;
  Serial.println( readableValue[startIndex]);
  return result;
  
}

double readableDataLarge(int startIndex) {
    if (startIndex % 2 != 0 || startIndex >= (sizeof(registerValueLarge) / sizeof(int) - 3)) {
        return -1;
    }
    int las1 = registerValueLarge[startIndex];
    int las2 = registerValueLarge[startIndex + 1];
    int msb1 = registerValueLarge[startIndex + 2];
    int msb2 = registerValueLarge[startIndex + 3];
    // Combine MSB and LSB into a single 64-bit unsigned integer
    uint64_t combinedValue = (((uint64_t)msb2) << 48) | (((uint64_t)msb1) << 32) | (((uint64_t)las2) << 16) | ((uint64_t)las1);
    // Convert 64-bit unsigned integer to double
    double result;
    memcpy(&result, &combinedValue, sizeof(result));
    readableValueLarge[startIndex]=result;
    Serial.println( readableValueLarge[startIndex]);
    return result;
}
void startCustomAP() {
    // Start the configuration portal with a custom SSID
//    wifiManager.setConfigPortalBlocking(false);
    if (!wifiManager.startConfigPortal("CustomAPName")) {
        Serial.println("Failed to start configuration portal, restarting...");
        delay(3000);
        ESP.restart();
        delay(5000);
    }
}
void setup() {
  // Initialize the DE/RE pin
  pinMode(DE_RE_PIN, OUTPUT);
  digitalWrite(DE_RE_PIN, LOW); // Initially set to receive mode
  // Initialize the push button pin as input
    pinMode(switchPin, INPUT);
 Serial.println("Started");
    

    WiFi.begin(defaultSsid, defaultPassword);
 

//  setup_wifi();
  client.setServer(mqtt_server, 1883);
  client.setBufferSize(2048);
  Serial.begin(115200);
  
  // Initialize Serial1 for communication
  Serial2.begin(38400, SERIAL_8N1, 16, 17); // RX, TX
  
  // Set Modbus node ID
  node.begin(1, Serial2);
  
  // Set the transmission control functions
  node.preTransmission(preTransmission);
  node.postTransmission(postTransmission);
  Serial.println("Started");
  // Initialize Serial for debugging output
   mySerial.begin(115200, SERIAL_8N1, RX_PIN, TX_PIN);

  // Change baud rate to 9600
  //mySerial.begin(115200, EspSoftwareSerial::SWSERIAL_8N1, RX_PIN, TX_PIN, false, 95, 11);
  pinMode(RESET_PIN, OUTPUT);
  pinMode(POWER_KEY_PIN, OUTPUT);
  
  digitalWrite(RESET_PIN, LOW);
  digitalWrite(POWER_KEY_PIN, LOW);
  delay(1000);
  
  togglePowerKey();
  
  digitalWrite(RESET_PIN, HIGH);
  delay(200);
  digitalWrite(RESET_PIN, LOW);
  delay(10000);
  
  // Initialize the modem, check network status, and setup MQTT
  setupModem();
  
  if (sendATCommand("AT+IPR=9600", "OK")) {
    Serial.println("Baud rate changed to 9600 successfully.");
    mySerial.end();  // Stop the current Serial communication
    mySerial.begin(9600, SERIAL_8N1, RX_PIN, TX_PIN);  // Restart with the new baud rate
  } else {
    Serial.println("Failed to change baud rate.");
  }
  setupModem();
  
//  mySerial.println("AT+IPR=9600");  // Command to change the baud rate to 9600 bps
//  delay(1000);
  
  checkNetworkStatus();
  delay(10000);
  setupMQTT();
  delay(10000);

  
}

void loop() {

  if (!client.connected()) {
    reconnect();
  }
 if (digitalRead(switchPin) == LOW) {
        Serial.println("Button pressed, starting custom AP...");
        wifiManager.autoConnect("AutoConnectAP", "password");
    }
//bool currentSwitchState = digitalRead(switchPin);
//
//  // Check if the switch state has changed
//  if (currentSwitchState != switchIsOn) {
//    // If the switch is turned on
//    if (currentSwitchState == HIGH) {
//      switchOnTime = millis(); // Record the timestamp when the switch is turned on
//    } else {
//      // If the switch is turned off, calculate the duration it was on
//      unsigned long switchDuration = millis() - switchOnTime;
//      Serial.print("Switch on time: ");
//      Serial.print(switchDuration);
//      Serial.println(" ms");
//      if (switchDuration > 4000) {
//        // Call your function here
//         wifiManager.autoConnect("AutoConnectAP", "password");
//      }
//    }
//
//    // Update the switch state
//    switchIsOn = currentSwitchState;
//  }
  
  uint8_t result = node.readHoldingRegisters(registerAddress, 1);
  Serial.println("START");
  if (result == node.ku8MBSuccess) {
    if(registerAddress<40){
       registerValueLarge[registerAddress] = node.getResponseBuffer(0);
       Serial.println(registerAddress);
       Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValueLarge[registerAddress]));
        registerAddress = registerAddress + 1;
      }
      else if(registerAddress>=60 and registerAddress<=189){
    registerValue[registerAddress-60] = node.getResponseBuffer(0);
           Serial.println(registerAddress);

    Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60]));
    
    registerAddress = registerAddress + 1; // Example address
      }  
      else if(registerAddress==322){
    registerValue[registerAddress-132-60] = node.getResponseBuffer(0);
     registerValue[(registerAddress+1)-60-132] = node.getResponseBuffer(0);
            Serial.println(registerAddress);

    Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132]));
           Serial.println(registerAddress);

     Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132+1]));
    registerAddress = registerAddress + 2; // Example address
      } else if(registerAddress==384){
    registerValue[registerAddress-132-60-62+2] = node.getResponseBuffer(0);
     registerValue[(registerAddress+1)-60-132-62+2] = node.getResponseBuffer(0);
            Serial.println(registerAddress);

    Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-62-132+2]));
           Serial.println(registerAddress);

    Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-62-132+1+2]));
    registerAddress = registerAddress + 2; // Example address
      }
       else if(registerAddress==446){
    registerValue[registerAddress-132-60-62-62+4] = node.getResponseBuffer(0);
     registerValue[(registerAddress+1)-60-132-62-62+4] = node.getResponseBuffer(0);
            Serial.println(registerAddress);

    Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132-62-62+4]));
           Serial.println(registerAddress);

     Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132-62-62+1+4]));
    
    registerAddress = registerAddress + 2; // Example address
      }
      else if(registerAddress==508){
    registerValue[registerAddress-132-60-62-62-62+6] = node.getResponseBuffer(0);
     registerValue[(registerAddress+1)-60-132-62-62-62+6] = node.getResponseBuffer(0);
            Serial.println(registerAddress);

    Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132-62-62-62+6]));
           Serial.println(registerAddress);

     Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132-62-62+1-62+6]));
    
    registerAddress = registerAddress + 2; // Example address
      }
         else if(registerAddress==570){
    registerValue[registerAddress-132-60-62-62-62-62+8] = node.getResponseBuffer(0);
     registerValue[(registerAddress+1)-60-132-62-62-62-62+8] = node.getResponseBuffer(0);
            Serial.println(registerAddress);

    Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132-62-62-62-62+8]));
           Serial.println(registerAddress);

     Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132-62-62+1-62-62+8]));
    
    registerAddress = registerAddress + 2; // Example address
      }
        else if(registerAddress==632){
              registerValue[registerAddress-132-60-62-62-62-62-62+10] = node.getResponseBuffer(0);
              registerValue[(registerAddress+1)-60-132-62-62-62-62-62+10] = node.getResponseBuffer(0);
              Serial.println(registerAddress);
              Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132-62-62-62-62-62+10]));
              Serial.println(registerAddress);
              Serial.println("registerValue["+String(registerAddress)+"] : "+String(registerValue[registerAddress-60-132-62-62+1-62-62-62+10]));
              registerAddress = registerAddress + 2; // Example address
      }
        else{
        node.getResponseBuffer(0);
        registerAddress = registerAddress + 1;
        }
  if(registerAddress >= 635){

      Serial.println("PRINT");
      for(int i=0;i<182;i++){
      if(i<40){
        readableDataLarge(i);
        i=i+3;
      }
      else{
       readableData(i-40);
       i=i+1;
      }
      }
      Serial.println("Reading Finished and Saved");
      if (WiFi.isConnected()){
        sendDat();}else{
        publishMQTT();}
        registerAddress = 0;
    }
    
  }
    
   else {
    Serial.print("Error reading register, code: ");
    Serial.println(result);
    return;
  }
  Serial.println("END");
    delay(100); 
}


void togglePowerKey() {
  digitalWrite(POWER_KEY_PIN, HIGH);
  delay(1500);
  digitalWrite(POWER_KEY_PIN, LOW);
  delay(1500);
  digitalWrite(POWER_KEY_PIN, HIGH);
}

void setupModem() {
  sendATCommand("AT", "OK");
  sendATCommand("ATE0", "OK");  // Turn off echo
  sendATCommand("AT+CGDCONT=1,\"IP\",\"M2MISAFE\"", "OK");
}

void checkNetworkStatus() {
  if (sendATCommand("AT+CREG?", "+CREG: 0,1") || sendATCommand("AT+CREG?", "+CREG: 0,5")) {
    Serial.println("Network registered!");
    checkSignalStrength();
  } else {
    Serial.println("Network not registered!");
  }
}

void checkSignalStrength() {
  mySerial.println("AT+CSQ");
  String response = "";
  unsigned long startTime = millis();
  
  while (millis() - startTime < 5000) {
    while (mySerial.available()) {
      char c = mySerial.read();
      response += c;
    }

    if (response.indexOf("+CSQ:") != -1) {
      Serial.print("Signal Strength Response: ");
      Serial.println(response);
      return;
    }
  }
  Serial.println("Failed to get signal strength.");
}

void setupMQTT() {
  // Open network for MQTT
  sendATCommand("AT+QMTOPEN=0,\"test.enarxi.com\",1883", "+QMTOPEN: 0,0");
  // Connect the client to the MQTT server
  sendATCommand("AT+QMTCONN=0,\"NEWDEV_01\"", "+QMTCONN: 0,0");
  // Publish a message
}

void publishMQTT(){
  
  String jsonData = "";
  for (int i = 0; i < 81; i++) {
    if(i < 10){
      if(i==0){
        jsonData += "[" + String(i) + " : "+String(readableValueLarge[i]);
        }
       else{
         jsonData +=", "+ String(i) + " : " +String(readableValueLarge[i]);
        }}
    else{
       jsonData += ", "+ String(i) + " : "+String(readableValue[i-10]);
      }
    }
  jsonData += " ]";
  Serial.println(jsonData);
  int lengthofData = jsonData.length();
  String command = "AT+QMTPUBEX=0,0,0,0,\"test/Meter_Reading\"," + String(lengthofData);
  sendATCommand(command.c_str(), ">");
    delay(1000);
    mySerial.println(jsonData);
  //  mySerial.println("Hello MQTT!");
    delay(5000);
    Serial.println("Message published");
}



bool checkMQTTConnection() {
    mySerial.println("AT+QMTSTAT=0");  // Query MQTT connection status for client 0
    String response = "";
    unsigned long startTime = millis();
    bool isConnected = false;

    while (millis() - startTime < 5000) {  // 5 seconds timeout
        while (mySerial.available()) {
            char c = mySerial.read();
            response += c;
        }

        // Check if the response contains "+QMTSTAT: 0,0"
        // "+QMTSTAT: <client_id>,0" means the client is connected
        // Other codes indicate various disconnection reasons
        if (response.indexOf("+QMTSTAT: 0,0") != -1) {
            isConnected = true;
            break;
        }

        // If there's an error or different status code, consider not connected
        if (response.indexOf("ERROR") != -1 || response.indexOf("+QMTSTAT:") != -1) {
            break;
        }
    }

    Serial.print("MQTT Connection Status: ");
    if (isConnected) {
        Serial.println("Connected");
    } else {
        Serial.println("Not Connected or Error");
    }

    return isConnected;
}
void preTransmission() {
  digitalWrite(DE_RE_PIN, LOW); // Set to transmit mode
}

void postTransmission() {
  digitalWrite(DE_RE_PIN, HIGH); // Set to receive mode
}
