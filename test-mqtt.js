const mqtt = require('mqtt');
const client = mqtt.connect('mqtt://test.enarxi.com:1883', { clientId: 'vatio_test_publisher_' + Math.floor(Math.random()*1000) });

client.on('connect', () => {
  console.log('Connected. Publishing test message continually...');
  setInterval(() => {
    // Randomize slightly so we can see the graph move
    const voltage = 240.5 + (Math.random() * 2 - 1);
    const power = 2950.0 + (Math.random() * 100 - 50);
    const payload = `0: 12345.6, 16: ${voltage}, 32: 12.3, 51: ${power}, 44: 50.0`;
    client.publish('Meter_Reading', `[${payload}]`, (err) => {
      if (err) console.error(err);
      else console.log('Published to Meter_Reading:', payload);
    });
  }, 2000);
});
