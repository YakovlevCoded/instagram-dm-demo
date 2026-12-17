import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { type AddressInfo, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import kafkaJS from "kafkajs";

async function port() {
  const socket = createServer();
  socket.listen(0, "127.0.0.1");
  await once(socket, "listening");
  const n = (socket.address() as AddressInfo).port;
  socket.close();
  return `127.0.0.1:${n}`;
}

export async function kraft() {
  const home = process.env.KAFKA_HOME;
  if (!home) throw Error("Set KAFKA_HOME to an extracted Apache Kafka 4.1.2 distribution");
  const root = mkdtempSync(join(tmpdir(), "pricing-kraft-"));
  const env = {
    PATH: process.env.PATH,
    JAVA_HOME: process.env.JAVA_HOME,
    LOG_DIR: join(root, "logs"),
    KAFKA_HEAP_OPTS: "-Xms256m -Xmx512m",
  };
  const options = { env, cwd: root };
  let server: ChildProcess | undefined;
  async function close() {
    if (server?.pid && server.exitCode === null && server.signalCode === null) {
      const exited = once(server, "exit");
      server.kill("SIGTERM");
      const timer = setTimeout(() => server?.kill("SIGKILL"), 12000);
      await exited.finally(() => clearTimeout(timer));
    }
    rmSync(root, { recursive: true, force: true });
  }
  try {
    const broker = await port();
    const controller = await port();
    if (broker === controller) throw Error("Port collision");
    const conf = join(root, "server.properties");
    const cluster = randomBytes(16).toString("base64url");
    writeFileSync(
      conf,
      [
        "process.roles=broker,controller",
        "node.id=1",
        `controller.quorum.bootstrap.servers=${controller}`,
        `listeners=PLAINTEXT://${broker},CONTROLLER://${controller}`,
        `advertised.listeners=PLAINTEXT://${broker}`,
        "controller.listener.names=CONTROLLER",
        "listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        `log.dirs=${join(root, "data")}`,
        "offsets.topic.replication.factor=1",
        "offsets.topic.num.partitions=2",
        "group.initial.rebalance.delay.ms=250",
        "auto.create.topics.enable=false",
        "transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1",
        "log.retention.hours=1",
      ].join("\n"),
    );
    execFileSync(
      resolve(home, "bin/kafka-storage.sh"),
      ["format", "--standalone", "-t", cluster, "-c", conf],
      { ...options, stdio: "ignore", timeout: 30000 },
    );
    const child = spawn(resolve(home, "bin/kafka-server-start.sh"), [conf], {
      ...options,
      stdio: ["ignore", "pipe", "pipe"],
    });
    server = child;
    child.stderr.resume();
    await new Promise<void>((ok, fail) => {
      const timer = setTimeout(() => fail(Error("KRaft startup timeout")), 35000);
      const stop = () => {
        clearTimeout(timer);
        fail(Error("KRaft failed to start"));
      };
      child.once("error", stop);
      child.once("exit", stop);
      let tail = "";
      child.stdout.on("data", (chunk) => {
        tail = (tail + chunk.toString()).slice(-4096);
        if (tail.includes("Kafka Server started")) {
          clearTimeout(timer);
          child.stdout.removeAllListeners("data");
          child.stdout.resume();
          child.off("exit", stop);
          ok();
        }
      });
    });
    const kafka = new kafkaJS.Kafka({
      brokers: [broker],
      clientId: "pricing-local",
      logLevel: kafkaJS.logLevel.NOTHING,
      retry: { retries: 4 },
    });
    const admin = kafka.admin();
    try {
      await admin.connect();
      const meta = await admin.describeCluster();
      if (
        meta.clusterId !== cluster ||
        meta.brokers.length !== 1 ||
        `${meta.brokers[0].host}:${meta.brokers[0].port}` !== broker
      )
        throw Error("Unowned broker");
    } finally {
      await admin.disconnect();
    }
    return { kafka, close };
  } catch (e) {
    await close();
    throw e;
  }
}
