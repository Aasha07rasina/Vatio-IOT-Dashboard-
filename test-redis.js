const Redis = require('ioredis');
const redis = new Redis({host: '127.0.0.1'});

async function check() {
  const latest = await redis.get('vatio:latest:NEWDEV_01');
  console.log('Latest NEWDEV_01:', latest);
  
  const stream = await redis.xrevrange('vatio:telemetry:stream', '+', '-', 'COUNT', 5);
  console.log('Stream latest 5:', JSON.stringify(stream, null, 2));

  process.exit(0);
}
check().catch(console.error);
