const mqtt = require('mqtt');
const client = mqtt.connect('mqtt://test.enarxi.com:1883', { clientId: 'vatio_debugger_' + Math.floor(Math.random()*1000) });

client.on('connect', () => {
  console.log('Connected to MQTT broker. Subscribing to wildcard #...');
  client.subscribe('#', (err) => {
    if (err) {
      console.error('Subscription error:', err);
    } else {
      console.log('Successfully subscribed! Catching all data on test.enarxi.com...');
    }
  });
});

client.on('message', (topic, message) => {
  console.log(`\n[MQTT RECEIVED] Topic: ${topic}`);
  console.log(`[PAYLOAD] ${message.toString()}`);
});
