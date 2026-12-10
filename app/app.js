const app = express();

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', register.contentType);
  res.end(await register.metrics());
});

const server = app.listen(PORT, () => {
  console.log(`Metrics available at http://localhost:${PORT}/metrics`);
});

// ---------- Start / stop ----------
runConsumer().catch((error) => {
  console.error('Consumer failed:', error);
  process.exit(1);
});

const shutdown = async () => {
  await consumer.disconnect();
  server.close(() => process.exit(0));
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);