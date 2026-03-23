const mqtt = require('mqtt');
const client = mqtt.connect('mqtt://test.enarxi.com:1883', {
  clientId: 'vatio_full_payload_' + Math.floor(Math.random() * 9999),
});

client.on('connect', () => {
  client.subscribe('vatio/NEWDEV_01/rs485');
  console.log('Subscribed. Waiting for one full message...');
});

client.on('message', (topic, message) => {
  console.log('Topic:', topic);
  console.log('Full payload:');
  console.log(message.toString());
  try {
    const json = JSON.parse(message.toString());
    console.log('\nParsed keys:', Object.keys(json));
    console.log('Parsed JSON:', JSON.stringify(json, null, 2));
  } catch (e) {
    console.log('Not JSON');
  }
  client.end();
});
