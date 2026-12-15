"""Checks that redis-py works against vapor: python smoke.py, with VAPOR_ADDR=host:port.

The server should hold nothing anyone wants: this empties database 0, and sets and clears a
password. Any failure raises, and the process exits non-zero.
"""

import hashlib
import os
import random
import sys
import time

import redis
from redis.exceptions import AuthenticationError, ResponseError, WatchError

HOST, _, PORT = os.environ.get("VAPOR_ADDR", "127.0.0.1:6379").rpartition(":")
PORT = int(PORT)
PASSWORD = "smoke-test-password"
BIG = 32 << 20


def connect(**kwargs) -> redis.Redis:
    return redis.Redis(host=HOST, port=PORT, socket_timeout=30, **kwargs)


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def step(name):
    print(f"redis-py: {name}", flush=True)


def handshake():
    step("handshake in RESP2 and RESP3")
    for protocol in (2, 3):
        r = connect(protocol=protocol)
        check(r.ping() is True, f"PING over RESP{protocol}")
        info = r.execute_command("CLIENT", "INFO")
        if isinstance(info, bytes):
            info = info.decode()
        check(f"resp={protocol}" in info, f"CLIENT INFO says RESP{protocol}: {info}")
        check("lib-name=redis-py" in info, f"redis-py named itself: {info}")
        r.close()

    step("handshake with a password, without one, and with a wrong one")
    admin = connect()
    admin.config_set("requirepass", PASSWORD)
    try:
        for protocol in (2, 3):
            r = connect(protocol=protocol, password=PASSWORD)
            check(r.ping() is True, f"PING with the password over RESP{protocol}")
            r.close()

            r = connect(protocol=protocol)
            try:
                r.ping()
                raise AssertionError(f"PING without the password over RESP{protocol} worked")
            except AuthenticationError as error:
                # RESP2 fails at the first command; RESP3 already at HELLO.
                message = str(error)
                check(
                    "Authentication required" in message or "HELLO must be called" in message,
                    f"NOAUTH: {error}",
                )
            r.close()

            r = connect(protocol=protocol, password="wrong")
            try:
                r.ping()
                raise AssertionError(f"a wrong password over RESP{protocol} worked")
            except AuthenticationError as error:
                check("invalid username-password pair" in str(error), f"WRONGPASS: {error}")
            r.close()
    finally:
        # The connection that set the password stays authenticated, as in Redis.
        admin.config_set("requirepass", "")
        admin.close()


def strings(r: redis.Redis):
    step("SET and GET")
    check(r.set("smoke:s", "hello") is True, "SET")
    check(r.get("smoke:s") == b"hello", "GET")
    check(r.get("smoke:missing") is None, "GET of a missing key")

    step("binary-safe values")
    every_byte = bytes(range(256)) * 4
    r.set(b"smoke:\x00bin\xff", every_byte)
    check(r.get(b"smoke:\x00bin\xff") == every_byte, "every byte value round trips")
    check(r.strlen(b"smoke:\x00bin\xff") == len(every_byte), "STRLEN")

    step(f"a value of {BIG >> 20} MiB, whole")
    big = random.Random(1).randbytes(BIG)
    digest = hashlib.sha256(big).hexdigest()
    r.set("smoke:big", big)
    got = r.get("smoke:big")
    check(len(got) == BIG and hashlib.sha256(got).hexdigest() == digest, "the big value's hash")

    step("upload with APPEND and download with GETRANGE, in parts")
    part = 1 << 20
    r.delete("smoke:upload")
    for offset in range(0, BIG, part):
        r.append("smoke:upload", big[offset : offset + part])
        if offset == 0:
            # An abandoned upload cleans itself up.
            r.expire("smoke:upload", 300)
    r.rename("smoke:upload", "smoke:uploaded")
    check(0 < r.ttl("smoke:uploaded") <= 300, "RENAME carries the expiry over")
    check(r.strlen("smoke:uploaded") == BIG, "the uploaded length")
    hasher = hashlib.sha256()
    for offset in range(0, BIG, part):
        hasher.update(r.getrange("smoke:uploaded", offset, offset + part - 1))
    check(hasher.hexdigest() == digest, "the downloaded parts' hash")
    check(r.getrange("smoke:s", 1, 3) == b"ell", "GETRANGE")
    r.delete("smoke:big", "smoke:uploaded")


def expiry(r: redis.Redis):
    step("expiry")
    r.set("smoke:ex", "v", ex=100)
    check(90 < r.ttl("smoke:ex") <= 100, "SET EX and TTL")
    r.set("smoke:px", "v", px=100_000)
    check(90_000 < r.pttl("smoke:px") <= 100_000, "SET PX and PTTL")
    r.set("smoke:short", "v", px=100)
    time.sleep(0.3)
    check(r.get("smoke:short") is None, "a key is gone after its time")
    check(r.exists("smoke:short") == 0, "EXISTS of an expired key")
    r.set("smoke:persist", "v")
    check(r.ttl("smoke:persist") == -1, "TTL of a key without an expiry")
    check(r.expire("smoke:persist", 50) is True, "EXPIRE")
    check(40 < r.ttl("smoke:persist") <= 50, "TTL after EXPIRE")
    check(r.persist("smoke:persist") is True, "PERSIST")
    check(r.ttl("smoke:persist") == -1, "TTL after PERSIST")
    check(r.ttl("smoke:missing") == -2, "TTL of a missing key")


def keys(r: redis.Redis):
    step("pipelines")
    pipe = r.pipeline(transaction=False)
    for i in range(1000):
        pipe.set(f"smoke:p:{i}", i)
    for i in range(1000):
        pipe.get(f"smoke:p:{i}")
    replies = pipe.execute()
    check(replies[:1000] == [True] * 1000, "SETs in a pipeline")
    check(replies[1000:] == [str(i).encode() for i in range(1000)], "GETs in a pipeline")

    # redis-py writes a whole pipeline before it reads the first reply: 43 MB of commands
    # here, with 41 MB of replies behind them. That's several times what the sockets hold
    # between them even at their largest, which the 32 MiB value may have made them. The
    # server has to go on reading with its replies unread, or neither side would ever finish.
    step("a pipeline far longer than the sockets hold")
    pipe = r.pipeline(transaction=False)
    count = 40_000
    for i in range(count):
        pipe.set(f"smoke:long:{i % 1000}", f"{i:01000d}")
        pipe.get(f"smoke:long:{i % 1000}")
    replies = pipe.execute()
    check(len(replies) == 2 * count, f"a reply to every command: {len(replies)}")
    check(replies[0::2] == [True] * count, "SETs in a long pipeline")
    check(
        replies[1::2] == [f"{i:01000d}".encode() for i in range(count)],
        "GETs in a long pipeline, each with the value set just before it",
    )
    check(r.unlink(*[f"smoke:long:{i}" for i in range(1000)]) == 1000, "UNLINK")

    step("MSET and MGET")
    check(r.mset({"smoke:m1": "a", "smoke:m2": "b"}) is True, "MSET")
    check(r.mget("smoke:m1", "smoke:missing", "smoke:m2") == [b"a", None, b"b"], "MGET")

    step("SCAN through the client's iterator")
    found = set(r.scan_iter(match="smoke:p:*", count=50))
    check(found == {f"smoke:p:{i}".encode() for i in range(1000)}, "scan_iter found every key")

    step("DEL, UNLINK and EXISTS")
    check(r.exists("smoke:m1", "smoke:m2", "smoke:missing") == 2, "EXISTS")
    check(r.delete("smoke:m1", "smoke:missing") == 1, "DEL")
    check(r.unlink("smoke:m2", *[f"smoke:p:{i}" for i in range(1000)]) == 1001, "UNLINK")
    check(r.exists("smoke:m1", "smoke:m2", "smoke:p:0") == 0, "EXISTS after deleting")


def transactions(r: redis.Redis):
    step("MULTI and EXEC")
    pipe = r.pipeline(transaction=True)
    pipe.set("smoke:t", 1).incr("smoke:t").get("smoke:t")
    check(pipe.execute() == [True, 2, b"2"], "a transaction's replies")

    step("a command refused inside MULTI fails the transaction")
    pipe = r.pipeline(transaction=True)
    pipe.set("smoke:t", 5).execute_command("NOSUCHCOMMAND")
    try:
        pipe.execute()
        raise AssertionError("EXEC of a transaction with an unknown command worked")
    except ResponseError as error:
        check("unknown command" in str(error), f"the queued command's error: {error}")
    check(r.get("smoke:t") == b"2", "nothing ran")

    step("an optimistic WATCH retry loop")
    other = connect()
    r.set("smoke:counter", 0)
    attempts = 0
    with r.pipeline() as pipe:
        while True:
            try:
                pipe.watch("smoke:counter")
                value = int(pipe.get("smoke:counter"))
                attempts += 1
                if attempts == 1:
                    # Another client changes the key between WATCH and EXEC.
                    other.incr("smoke:counter")
                pipe.multi()
                pipe.set("smoke:counter", value + 10)
                pipe.execute()
                break
            except WatchError:
                continue
    check(attempts == 2, f"one retry, then success: {attempts} attempts")
    check(r.get("smoke:counter") == b"11", "the retried transaction saw the other change")
    other.close()


def escape_hatch(r: redis.Redis):
    step("any command through execute_command")
    check(r.execute_command("ECHO", "raw") == b"raw", "ECHO")
    r.set("smoke:n", 12345)
    check(r.execute_command("OBJECT", "ENCODING", "smoke:n") == b"int", "OBJECT ENCODING")
    try:
        r.execute_command("NOSUCHCOMMAND", "a")
        raise AssertionError("an unknown command worked")
    except ResponseError as error:
        check(str(error).startswith("unknown command 'NOSUCHCOMMAND'"), f"error: {error}")


def main():
    step(f"redis-py {redis.__version__} against {HOST}:{PORT}")
    handshake()
    for protocol in (2, 3):
        step(f"commands over RESP{protocol}")
        r = connect(protocol=protocol)
        r.flushdb()
        strings(r)
        expiry(r)
        keys(r)
        transactions(r)
        escape_hatch(r)
        r.flushdb()
        r.close()
    step("all passed")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"redis-py: FAILED: {type(error).__name__}: {error}", file=sys.stderr)
        raise
