'use strict';

const config = require('./config');
const { createApp } = require('./app');

async function main() {
  const instance = await createApp();
  const server = instance.app.listen(config.port, () => {
    console.log('==========================================================');
    console.log('  Smart Inventory Management System (Redis NoSQL)');
    console.log(`  URL:          http://localhost:${config.port}`);
    console.log(`  Redis Engine: ${instance.mode.toUpperCase()} (${instance.endpoint})`);
    console.log('==========================================================');
  });

  const shutdown = async (signal) => {
    console.log(`\n[Server] Received ${signal}, shutting down cleanly...`);
    server.close(async () => {
      await instance.close();
      process.exit(0);
    });
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error('[Server] Fatal startup error:', err);
  process.exit(1);
});
