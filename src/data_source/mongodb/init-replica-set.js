const host = process.env.MONGO_REPLICA_ADVERTISED_HOST;
if (!host) {
  throw new Error("Set MONGO_REPLICA_ADVERTISED_HOST to a host reachable by Compose and Kubernetes clients");
}

const memberHost = `${host}:27017`;
let config;
try {
  config = rs.conf();
} catch (error) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: memberHost }] });
  config = null;
}

if (config && config.members.length === 1 && config.members[0].host !== memberHost) {
  config.members[0].host = memberHost;
  rs.reconfig(config, { force: true });
}

const deadline = Date.now() + 60000;
while (!db.hello().isWritablePrimary && Date.now() < deadline) {
  sleep(1000);
}
if (!db.hello().isWritablePrimary) {
  throw new Error("MongoDB replica set did not elect a primary within 60 seconds");
}
