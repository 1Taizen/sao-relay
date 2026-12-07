import { createRelayServer } from "./src/server.js";

const { server, config } = createRelayServer();

server.listen(config.port, () => {
  const addr = server.address();
  const actualPort = typeof addr === "object" && addr ? addr.port : config.port;
  console.log(`[SAO Relay] WebSocket Room Server v2 listening on port ${actualPort}`);
});
