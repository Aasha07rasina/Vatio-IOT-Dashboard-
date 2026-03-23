const Redis = require('ioredis');
const redis = new Redis({ host: '127.0.0.1' });

async function check() {
  const stream = await redis.xrevrange('vatio:telemetry:stream', '+', '-', 'COUNT', 10);
  console.dir(stream, { depth: null });
  process.exit(0);
}
check().catch(console.error);
