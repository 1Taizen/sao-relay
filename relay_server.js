import { createRelayServer } from "./src/server.js";

const { server, config, shutdown } = createRelayServer();

server.listen(config.port, () => {
  const addr = server.address();
  const actualPort = typeof addr === "object" && addr ? addr.port : config.port;
  console.log(`[SAO Relay] WebSocket Room Server v2 listening on port ${actualPort}`);
});

for (const signal of ["SIGTERM", "SIGINT"]) {
  process.once(signal, async () => {
    await shutdown(signal);
    process.exit(0);
  });
}
