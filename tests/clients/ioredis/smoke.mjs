// Checks that ioredis works against vapor: `npm ci && node smoke.mjs`, with VAPOR_ADDR=host:port.
//
// The server should hold nothing anyone wants: this empties database 0, and sets and clears a
// password. Any failure throws, and the process exits non-zero.

import { createHash, randomBytes } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import Redis from "ioredis";

const [HOST, PORT] = (() => {
  const addr = process.env.VAPOR_ADDR ?? "127.0.0.1:6379";
  const at = addr.lastIndexOf(":");
  return [addr.slice(0, at), Number(addr.slice(at + 1))];
})();
const PASSWORD = "smoke-test-password";
const BIG = 32 << 20;

/** A client that connects now and never retries, so a failure shows at once. */
async function connect(options = {}) {
  const r = client(options);
  // A failed handshake also emits "error"; the rejected connect() is what's checked.
  r.on("error", () => {});
  await r.connect();
  return r;
}

function client(options) {
  return new Redis({
    host: HOST,
    port: PORT,
    lazyConnect: true,
    retryStrategy: () => null,
    maxRetriesPerRequest: 0,
    enableOfflineQueue: false,
    ...options,
  });
}

/** Connects a client that should fail to connect, with an error matching `pattern`. ioredis
 * emits a refused AUTH as an "error" event and may reject connect() with "Connection is
 * closed." instead, so either counts. */
async function refused(options, pattern, what) {
  const r = client(options);
  const errors = [];
  r.on("error", (error) => errors.push(String(error.message)));
  try {
    await r.connect();
    await r.ping();
  } catch (error) {
    errors.push(String(error.message));
  }
  r.disconnect();
  check(errors.length > 0, `${what} worked`);
  check(errors.some((message) => pattern.test(message)), `${what}: ${errors.join("; ")}`);
}

function check(condition, message) {
  if (!condition) {
    throw new Error(`check failed: ${message}`);
  }
}

function step(name) {
  console.log(`ioredis: ${name}`);
}

const sha256 = (buffer) => createHash("sha256").update(buffer).digest("hex");

async function rejects(promise, pattern, what) {
  try {
    await promise;
  } catch (error) {
    check(pattern.test(String(error.message)), `${what}: ${error.message}`);
    return;
  }
  throw new Error(`${what} worked`);
}

async function handshake() {
  step("handshake in RESP2 and RESP3");
  for (const protocol of [2, 3]) {
    const r = await connect({ protocol });
    check((await r.ping()) === "PONG", `PING over RESP${protocol}`);
    const info = await r.client("INFO");
    check(info.includes(`resp=${protocol}`), `CLIENT INFO says RESP${protocol}: ${info}`);
    check(info.includes("lib-name=ioredis"), `ioredis named itself: ${info}`);
    r.disconnect();
  }

  step("handshake with a password, without one, and with a wrong one");
  const admin = await connect();
  await admin.config("SET", "requirepass", PASSWORD);
  try {
    for (const protocol of [2, 3]) {
      const r = await connect({ protocol, password: PASSWORD });
      check((await r.ping()) === "PONG", `PING with the password over RESP${protocol}`);
      r.disconnect();

      // RESP2 connects and is refused at the first command; RESP3 is refused at HELLO.
      await refused({ protocol }, /NOAUTH/, `PING without the password over RESP${protocol}`);

      await refused(
        { protocol, password: "wrong" },
        /WRONGPASS/,
        `a wrong password over RESP${protocol}`,
      );
    }
  } finally {
    // The connection that set the password stays authenticated, as in Redis.
    await admin.config("SET", "requirepass", "");
    admin.disconnect();
  }
}

async function strings(r) {
  step("SET and GET");
  check((await r.set("smoke:s", "hello")) === "OK", "SET");
  check((await r.get("smoke:s")) === "hello", "GET");
  check((await r.get("smoke:missing")) === null, "GET of a missing key");

  step("binary-safe values");
  const everyByte = Buffer.from(Array.from({ length: 1024 }, (_, i) => i % 256));
  const binKey = Buffer.from([0x73, 0x00, 0x62, 0xff]);
  await r.set(binKey, everyByte);
  check(everyByte.equals(await r.getBuffer(binKey)), "every byte value round trips");
  check((await r.strlen(binKey)) === everyByte.length, "STRLEN");

  step(`a value of ${BIG >> 20} MiB, whole`);
  const big = randomBytes(BIG);
  const digest = sha256(big);
  await r.set("smoke:big", big);
  const got = await r.getBuffer("smoke:big");
  check(got.length === BIG && sha256(got) === digest, "the big value's hash");

  step("upload with APPEND and download with GETRANGE, in parts");
  const part = 1 << 20;
  await r.del("smoke:upload");
  for (let offset = 0; offset < BIG; offset += part) {
    await r.append("smoke:upload", big.subarray(offset, offset + part));
    if (offset === 0) {
      // An abandoned upload cleans itself up.
      await r.expire("smoke:upload", 300);
    }
  }
  await r.rename("smoke:upload", "smoke:uploaded");
  const ttl = await r.ttl("smoke:uploaded");
  check(ttl > 0 && ttl <= 300, "RENAME carries the expiry over");
  check((await r.strlen("smoke:uploaded")) === BIG, "the uploaded length");
  const hash = createHash("sha256");
  for (let offset = 0; offset < BIG; offset += part) {
    hash.update(await r.getrangeBuffer("smoke:uploaded", offset, offset + part - 1));
  }
  check(hash.digest("hex") === digest, "the downloaded parts' hash");
  check((await r.getrange("smoke:s", 1, 3)) === "ell", "GETRANGE");
  await r.del("smoke:big", "smoke:uploaded");
}

async function expiry(r) {
  step("expiry");
  await r.set("smoke:ex", "v", "EX", 100);
  let ttl = await r.ttl("smoke:ex");
  check(ttl > 90 && ttl <= 100, "SET EX and TTL");
  await r.set("smoke:px", "v", "PX", 100000);
  const pttl = await r.pttl("smoke:px");
  check(pttl > 90000 && pttl <= 100000, "SET PX and PTTL");
  await r.set("smoke:short", "v", "PX", 100);
  await sleep(300);
  check((await r.get("smoke:short")) === null, "a key is gone after its time");
  check((await r.exists("smoke:short")) === 0, "EXISTS of an expired key");
  await r.set("smoke:persist", "v");
  check((await r.ttl("smoke:persist")) === -1, "TTL of a key without an expiry");
  check((await r.expire("smoke:persist", 50)) === 1, "EXPIRE");
  ttl = await r.ttl("smoke:persist");
  check(ttl > 40 && ttl <= 50, "TTL after EXPIRE");
  check((await r.persist("smoke:persist")) === 1, "PERSIST");
  check((await r.ttl("smoke:persist")) === -1, "TTL after PERSIST");
  check((await r.ttl("smoke:missing")) === -2, "TTL of a missing key");
}

async function keys(r) {
  step("pipelines");
  const pipeline = r.pipeline();
  for (let i = 0; i < 1000; i++) pipeline.set(`smoke:p:${i}`, i);
  for (let i = 0; i < 1000; i++) pipeline.get(`smoke:p:${i}`);
  const replies = await pipeline.exec();
  check(
    replies.every(([error]) => error === null),
    "no errors in the pipeline",
  );
  check(
    replies.slice(0, 1000).every(([, reply]) => reply === "OK"),
    "SETs in a pipeline",
  );
  check(
    replies.slice(1000).every(([, reply], i) => reply === String(i)),
    "GETs in a pipeline",
  );

  // All of it is handed to the socket before any reply is looked at: 43 MB of commands, with
  // 41 MB of replies behind them, several times what the sockets hold between them.
  step("a pipeline far longer than the sockets hold");
  const count = 40_000;
  const long = r.pipeline();
  const value = (i) => String(i).padStart(1000, "0");
  for (let i = 0; i < count; i++) {
    long.set(`smoke:long:${i % 1000}`, value(i));
    long.get(`smoke:long:${i % 1000}`);
  }
  const answers = await long.exec();
  check(answers.length === 2 * count, `a reply to every command: ${answers.length}`);
  check(
    answers.every(([error]) => error === null),
    "no errors in the long pipeline",
  );
  check(
    answers.every(([, reply], i) => reply === (i % 2 === 0 ? "OK" : value((i - 1) / 2))),
    "each SET's OK and each GET's value, in order",
  );
  const longKeys = Array.from({ length: 1000 }, (_, i) => `smoke:long:${i}`);
  check((await r.unlink(...longKeys)) === 1000, "UNLINK");

  step("MSET and MGET");
  check((await r.mset({ "smoke:m1": "a", "smoke:m2": "b" })) === "OK", "MSET");
  const values = await r.mget("smoke:m1", "smoke:missing", "smoke:m2");
  check(JSON.stringify(values) === JSON.stringify(["a", null, "b"]), "MGET");

  step("SCAN through the client's stream");
  const found = new Set();
  for await (const batch of r.scanStream({ match: "smoke:p:*", count: 50 })) {
    for (const key of batch) found.add(key);
  }
  check(found.size === 1000, `scanStream found every key: ${found.size}`);
  for (let i = 0; i < 1000; i++) check(found.has(`smoke:p:${i}`), `scanStream found smoke:p:${i}`);

  step("DEL, UNLINK and EXISTS");
  check((await r.exists("smoke:m1", "smoke:m2", "smoke:missing")) === 2, "EXISTS");
  check((await r.del("smoke:m1", "smoke:missing")) === 1, "DEL");
  const doomed = Array.from({ length: 1000 }, (_, i) => `smoke:p:${i}`);
  check((await r.unlink("smoke:m2", ...doomed)) === 1001, "UNLINK");
  check((await r.exists("smoke:m1", "smoke:m2", "smoke:p:0")) === 0, "EXISTS after deleting");
}

async function transactions(r) {
  step("MULTI and EXEC");
  const replies = await r.multi().set("smoke:t", 1).incr("smoke:t").get("smoke:t").exec();
  check(
    JSON.stringify(replies) === JSON.stringify([[null, "OK"], [null, 2], [null, "2"]]),
    `a transaction's replies: ${JSON.stringify(replies)}`,
  );

  step("a command refused inside MULTI fails the transaction");
  await rejects(
    r.multi().set("smoke:t", 5).call("NOSUCHCOMMAND").exec(),
    /EXECABORT/,
    "EXEC of a transaction with an unknown command",
  );
  check((await r.get("smoke:t")) === "2", "nothing ran");

  step("an optimistic WATCH retry loop");
  const other = await connect();
  await r.set("smoke:counter", 0);
  let attempts = 0;
  for (;;) {
    await r.watch("smoke:counter");
    const value = Number(await r.get("smoke:counter"));
    attempts += 1;
    if (attempts === 1) {
      // Another client changes the key between WATCH and EXEC.
      await other.incr("smoke:counter");
    }
    const result = await r.multi().set("smoke:counter", value + 10).exec();
    if (result !== null) break;
  }
  check(attempts === 2, `one retry, then success: ${attempts} attempts`);
  check((await r.get("smoke:counter")) === "11", "the retried transaction saw the other change");
  other.disconnect();
}

async function escapeHatch(r) {
  step("any command through call");
  check((await r.call("ECHO", "raw")) === "raw", "ECHO");
  await r.set("smoke:n", 12345);
  check((await r.call("OBJECT", "ENCODING", "smoke:n")) === "int", "OBJECT ENCODING");
  await rejects(r.call("NOSUCHCOMMAND", "a"), /^ERR unknown command 'NOSUCHCOMMAND'/, "an unknown command");
}

async function main() {
  const { version } = (await import("ioredis/package.json", { with: { type: "json" } })).default;
  step(`ioredis ${version} against ${HOST}:${PORT}`);
  await handshake();
  for (const protocol of [2, 3]) {
    step(`commands over RESP${protocol}`);
    const r = await connect({ protocol });
    await r.flushdb();
    await strings(r);
    await expiry(r);
    await keys(r);
    await transactions(r);
    await escapeHatch(r);
    await r.flushdb();
    r.disconnect();
  }
  step("all passed");
}

main().catch((error) => {
  console.error(`ioredis: FAILED: ${error.stack ?? error}`);
  process.exit(1);
});
