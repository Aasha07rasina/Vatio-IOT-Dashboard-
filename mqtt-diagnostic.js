/**
 * VATIO MQTT Diagnostic Script
 * ────────────────────────────
 * This script connects to the MQTT broker and listens for ANY message
 * on ALL topics for 120 seconds. It will print every single message
 * it receives, including the topic and payload.
 *
 * Usage:  node mqtt-diagnostic.js
 *
 * From .env:  MQTT_HOST = test.enarxi.com, MQTT_PORT = 1883
 * From .ino:  Wi-Fi publishes to "Meter_Reading"
 *             4G   publishes to "test/Meter_Reading"
 */

const mqtt = require('mqtt');

const BROKER = 'mqtt://test.enarxi.com:1883';
const LISTEN_SECONDS = 120;
const TARGET_TOPICS = ['Meter_Reading', 'test/Meter_Reading'];

console.log('═══════════════════════════════════════════════════');
console.log('  VATIO MQTT Diagnostic');
console.log('  Broker : ' + BROKER);
console.log('  Time   : ' + new Date().toLocaleString());
console.log('═══════════════════════════════════════════════════\n');

// ──── Step 1: Connect ────────────────────────────────────────
console.log('[1/3] Connecting to broker...');
const client = mqtt.connect(BROKER, {
  clientId: 'vatio_diag_' + Math.floor(Math.random() * 9999),
  connectTimeout: 10000,
  reconnectPeriod: 0,   // do not auto-reconnect; surface errors clearly
});

client.on('connect', () => {
  console.log('[1/3] ✅ Connected successfully!\n');

  // ──── Step 2: Subscribe to wildcard ────────────────────────
  console.log('[2/3] Subscribing to ALL topics (#)...');
  client.subscribe('#', { qos: 0 }, (err) => {
    if (err) {
      console.error('[2/3] ❌ Subscribe failed:', err.message);
      process.exit(1);
    }
    console.log('[2/3] ✅ Subscribed to # (wildcard)\n');
    console.log('[3/3] Listening for ' + LISTEN_SECONDS + ' seconds...');
    console.log('       (If the hardware is ON, messages should appear below)\n');
    console.log('───────────────────────────────────────────────────');
  });
});

// ──── Step 3: Listen for messages ────────────────────────────
let messageCount = 0;
let hardwareCount = 0;

client.on('message', (topic, message) => {
  messageCount++;
  const payload = message.toString();
  const isHardware = TARGET_TOPICS.includes(topic);

  if (isHardware) {
    hardwareCount++;
    console.log(`\n🔴 HARDWARE MESSAGE #${hardwareCount}`);
  } else {
    console.log(`\n📨 Message #${messageCount}`);
  }

  console.log(`   Topic  : ${topic}`);
  console.log(`   Length : ${payload.length} bytes`);
  console.log(`   Payload: ${payload.substring(0, 200)}${payload.length > 200 ? '...' : ''}`);
  console.log(`   Time   : ${new Date().toLocaleTimeString()}`);
});

// ──── Error handling ─────────────────────────────────────────
client.on('error', (err) => {
  console.error('\n❌ MQTT Error:', err.message);
});

client.on('offline', () => {
  console.error('\n⚠️  Client went offline');
});

client.on('close', () => {
  console.log('\n🔌 Connection closed');
});

// ──── Timeout & Summary ──────────────────────────────────────
setTimeout(() => {
  console.log('\n═══════════════════════════════════════════════════');
  console.log('  DIAGNOSTIC SUMMARY');
  console.log('═══════════════════════════════════════════════════');
  console.log(`  Total messages received  : ${messageCount}`);
  console.log(`  Hardware messages        : ${hardwareCount}`);
  console.log(`  (Meter_Reading / test/Meter_Reading)`);

  if (messageCount === 0) {
    console.log('\n  ❌ RESULT: NO messages at all on this broker.');
    console.log('     → The hardware might be sending to a DIFFERENT broker');
    console.log('     → Or the broker requires authentication we are missing');
    console.log('     → Or the device is offline / not completing Modbus reads');
  } else if (hardwareCount === 0) {
    console.log('\n  ⚠️  RESULT: Other messages exist, but NOTHING from hardware.');
    console.log('     → The hardware is publishing on a DIFFERENT TOPIC');
    console.log('     → Check the topics above to see what topic the data is on');
  } else {
    console.log('\n  ✅ RESULT: Hardware data IS reaching the broker!');
    console.log('     → The issue is in the backend ingestion or WebSocket pipeline');
  }

  console.log('═══════════════════════════════════════════════════');
  client.end();
}, LISTEN_SECONDS * 1000);
