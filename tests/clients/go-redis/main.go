// Checks that go-redis works against vapor: `go run .`, with VAPOR_ADDR=host:port.
//
// The server should hold nothing anyone wants: this empties database 0, and sets and clears a
// password. Any failure exits non-zero.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	password = "smoke-test-password"
	big      = 32 << 20
)

var (
	ctx  = context.Background()
	addr = envOr("VAPOR_ADDR", "127.0.0.1:6379")
)

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func connect(protocol int, pass string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         addr,
		Protocol:     protocol,
		Password:     pass,
		MaxRetries:   -1,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
	})
}

func check(ok bool, format string, args ...any) {
	if !ok {
		panic(fmt.Sprintf("check failed: "+format, args...))
	}
}

// must fails on an error and returns the value otherwise.
func must[T any](value T, err error) T {
	if err != nil {
		panic(fmt.Sprintf("unexpected error: %v", err))
	}
	return value
}

func step(name string) {
	fmt.Printf("go-redis: %s\n", name)
}

func handshake() {
	step("handshake in RESP2 and RESP3")
	for _, protocol := range []int{2, 3} {
		r := connect(protocol, "")
		check(must(r.Ping(ctx).Result()) == "PONG", "PING over RESP%d", protocol)
		info := must(r.Do(ctx, "CLIENT", "INFO").Text())
		check(strings.Contains(info, fmt.Sprintf("resp=%d", protocol)), "CLIENT INFO says RESP%d: %s", protocol, info)
		check(strings.Contains(info, "lib-name=go-redis"), "go-redis named itself: %s", info)
		r.Close()
	}

	step("handshake with a password, without one, and with a wrong one")
	admin := connect(2, "")
	must(admin.ConfigSet(ctx, "requirepass", password).Result())
	defer func() {
		// The connection that set the password stays authenticated, as in Redis.
		must(admin.ConfigSet(ctx, "requirepass", "").Result())
		admin.Close()
	}()
	for _, protocol := range []int{2, 3} {
		r := connect(protocol, password)
		check(must(r.Ping(ctx).Result()) == "PONG", "PING with the password over RESP%d", protocol)
		r.Close()

		// RESP2 is refused at the first command, RESP3 already at HELLO.
		r = connect(protocol, "")
		err := r.Ping(ctx).Err()
		check(err != nil && (strings.Contains(err.Error(), "NOAUTH")),
			"PING without the password over RESP%d: %v", protocol, err)
		r.Close()

		r = connect(protocol, "wrong")
		err = r.Ping(ctx).Err()
		check(err != nil && strings.Contains(err.Error(), "WRONGPASS"),
			"a wrong password over RESP%d: %v", protocol, err)
		r.Close()
	}
}

func stringsAndValues(r *redis.Client) {
	step("SET and GET")
	check(must(r.Set(ctx, "smoke:s", "hello", 0).Result()) == "OK", "SET")
	check(must(r.Get(ctx, "smoke:s").Result()) == "hello", "GET")
	check(errors.Is(r.Get(ctx, "smoke:missing").Err(), redis.Nil), "GET of a missing key")

	step("binary-safe values")
	everyByte := make([]byte, 1024)
	for i := range everyByte {
		everyByte[i] = byte(i)
	}
	binKey := "s\x00b\xff"
	must(r.Set(ctx, binKey, everyByte, 0).Result())
	check(bytes.Equal(must(r.Get(ctx, binKey).Bytes()), everyByte), "every byte value round trips")
	check(must(r.StrLen(ctx, binKey).Result()) == int64(len(everyByte)), "STRLEN")

	step(fmt.Sprintf("a value of %d MiB, whole", big>>20))
	value := make([]byte, big)
	rand.New(rand.NewSource(1)).Read(value)
	digest := sha256.Sum256(value)
	must(r.Set(ctx, "smoke:big", value, 0).Result())
	got := must(r.Get(ctx, "smoke:big").Bytes())
	check(len(got) == big && sha256.Sum256(got) == digest, "the big value's hash")

	step("upload with APPEND and download with GETRANGE, in parts")
	const part = 1 << 20
	must(r.Del(ctx, "smoke:upload").Result())
	for offset := 0; offset < big; offset += part {
		must(r.Append(ctx, "smoke:upload", string(value[offset:offset+part])).Result())
		if offset == 0 {
			// An abandoned upload cleans itself up.
			must(r.Expire(ctx, "smoke:upload", 300*time.Second).Result())
		}
	}
	must(r.Rename(ctx, "smoke:upload", "smoke:uploaded").Result())
	ttl := must(r.TTL(ctx, "smoke:uploaded").Result())
	check(ttl > 0 && ttl <= 300*time.Second, "RENAME carries the expiry over: %v", ttl)
	check(must(r.StrLen(ctx, "smoke:uploaded").Result()) == big, "the uploaded length")
	hash := sha256.New()
	for offset := 0; offset < big; offset += part {
		hash.Write(must(r.GetRange(ctx, "smoke:uploaded", int64(offset), int64(offset+part-1)).Bytes()))
	}
	check(bytes.Equal(hash.Sum(nil), digest[:]), "the downloaded parts' hash")
	check(must(r.GetRange(ctx, "smoke:s", 1, 3).Result()) == "ell", "GETRANGE")
	must(r.Del(ctx, "smoke:big", "smoke:uploaded").Result())
}

func expiry(r *redis.Client) {
	step("expiry")
	must(r.Set(ctx, "smoke:ex", "v", 100*time.Second).Result())
	ttl := must(r.TTL(ctx, "smoke:ex").Result())
	check(ttl > 90*time.Second && ttl <= 100*time.Second, "SET EX and TTL: %v", ttl)
	must(r.Set(ctx, "smoke:px", "v", 100500*time.Millisecond).Result())
	pttl := must(r.PTTL(ctx, "smoke:px").Result())
	check(pttl > 90*time.Second && pttl <= 100500*time.Millisecond, "SET PX and PTTL: %v", pttl)
	must(r.Set(ctx, "smoke:short", "v", 100*time.Millisecond).Result())
	time.Sleep(300 * time.Millisecond)
	check(errors.Is(r.Get(ctx, "smoke:short").Err(), redis.Nil), "a key is gone after its time")
	check(must(r.Exists(ctx, "smoke:short").Result()) == 0, "EXISTS of an expired key")
	must(r.Set(ctx, "smoke:persist", "v", 0).Result())
	check(must(r.TTL(ctx, "smoke:persist").Result()) == -1, "TTL of a key without an expiry")
	check(must(r.Expire(ctx, "smoke:persist", 50*time.Second).Result()), "EXPIRE")
	ttl = must(r.TTL(ctx, "smoke:persist").Result())
	check(ttl > 40*time.Second && ttl <= 50*time.Second, "TTL after EXPIRE: %v", ttl)
	check(must(r.Persist(ctx, "smoke:persist").Result()), "PERSIST")
	check(must(r.TTL(ctx, "smoke:persist").Result()) == -1, "TTL after PERSIST")
	check(must(r.TTL(ctx, "smoke:missing").Result()) == -2, "TTL of a missing key")
}

func keys(r *redis.Client) {
	step("pipelines")
	pipe := r.Pipeline()
	sets := make([]*redis.StatusCmd, 1000)
	gets := make([]*redis.StringCmd, 1000)
	for i := range sets {
		sets[i] = pipe.Set(ctx, fmt.Sprintf("smoke:p:%d", i), i, 0)
	}
	for i := range gets {
		gets[i] = pipe.Get(ctx, fmt.Sprintf("smoke:p:%d", i))
	}
	must(pipe.Exec(ctx))
	for i := range sets {
		check(sets[i].Val() == "OK", "SET %d in a pipeline", i)
		check(gets[i].Val() == fmt.Sprint(i), "GET %d in a pipeline", i)
	}

	// go-redis writes a whole pipeline before it reads the first reply: 43 MB of commands
	// here, with 41 MB of replies behind them. That's several times what the sockets hold
	// between them even at their largest, which the 32 MiB value may have made them. The
	// server has to go on reading with its replies unread, or the write would never finish.
	step("a pipeline far longer than the sockets hold")
	const count = 40_000
	long := r.Pipeline()
	longSets := make([]*redis.StatusCmd, count)
	longGets := make([]*redis.StringCmd, count)
	for i := range longSets {
		key := fmt.Sprintf("smoke:long:%d", i%1000)
		longSets[i] = long.Set(ctx, key, fmt.Sprintf("%01000d", i), 0)
		longGets[i] = long.Get(ctx, key)
	}
	must(long.Exec(ctx))
	for i := range longSets {
		check(longSets[i].Val() == "OK", "SET %d in a long pipeline", i)
		check(longGets[i].Val() == fmt.Sprintf("%01000d", i), "GET %d in a long pipeline", i)
	}
	longKeys := make([]string, 1000)
	for i := range longKeys {
		longKeys[i] = fmt.Sprintf("smoke:long:%d", i)
	}
	check(must(r.Unlink(ctx, longKeys...).Result()) == 1000, "UNLINK of the long pipeline's keys")

	step("MSET and MGET")
	check(must(r.MSet(ctx, "smoke:m1", "a", "smoke:m2", "b").Result()) == "OK", "MSET")
	values := must(r.MGet(ctx, "smoke:m1", "smoke:missing", "smoke:m2").Result())
	check(fmt.Sprint(values) == "[a <nil> b]", "MGET: %v", values)

	step("SCAN through the client's iterator")
	found := map[string]bool{}
	iter := r.Scan(ctx, 0, "smoke:p:*", 50).Iterator()
	for iter.Next(ctx) {
		found[iter.Val()] = true
	}
	must(0, iter.Err())
	check(len(found) == 1000, "the iterator found every key: %d", len(found))
	for i := 0; i < 1000; i++ {
		check(found[fmt.Sprintf("smoke:p:%d", i)], "the iterator found smoke:p:%d", i)
	}

	step("DEL, UNLINK and EXISTS")
	check(must(r.Exists(ctx, "smoke:m1", "smoke:m2", "smoke:missing").Result()) == 2, "EXISTS")
	check(must(r.Del(ctx, "smoke:m1", "smoke:missing").Result()) == 1, "DEL")
	doomed := []string{"smoke:m2"}
	for i := 0; i < 1000; i++ {
		doomed = append(doomed, fmt.Sprintf("smoke:p:%d", i))
	}
	check(must(r.Unlink(ctx, doomed...).Result()) == 1001, "UNLINK")
	check(must(r.Exists(ctx, "smoke:m1", "smoke:m2", "smoke:p:0").Result()) == 0, "EXISTS after deleting")
}

func transactions(r *redis.Client) {
	step("MULTI and EXEC")
	var incr *redis.IntCmd
	var get *redis.StringCmd
	must(r.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Set(ctx, "smoke:t", 1, 0)
		incr = pipe.Incr(ctx, "smoke:t")
		get = pipe.Get(ctx, "smoke:t")
		return nil
	}))
	check(incr.Val() == 2 && get.Val() == "2", "a transaction's replies: %v %v", incr.Val(), get.Val())

	step("a command refused inside MULTI fails the transaction")
	_, err := r.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Set(ctx, "smoke:t", 5, 0)
		pipe.Do(ctx, "NOSUCHCOMMAND")
		return nil
	})
	check(err != nil && strings.Contains(err.Error(), "EXECABORT"), "EXEC of a transaction with an unknown command: %v", err)
	check(must(r.Get(ctx, "smoke:t").Result()) == "2", "nothing ran")

	step("an optimistic WATCH retry loop")
	other := connect(2, "")
	defer other.Close()
	must(r.Set(ctx, "smoke:counter", 0, 0).Result())
	attempts := 0
	for {
		err := r.Watch(ctx, func(tx *redis.Tx) error {
			value := must(tx.Get(ctx, "smoke:counter").Int())
			attempts++
			if attempts == 1 {
				// Another client changes the key between WATCH and EXEC.
				must(other.Incr(ctx, "smoke:counter").Result())
			}
			_, err := tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				pipe.Set(ctx, "smoke:counter", value+10, 0)
				return nil
			})
			return err
		}, "smoke:counter")
		if errors.Is(err, redis.TxFailedErr) {
			continue
		}
		must(0, err)
		break
	}
	check(attempts == 2, "one retry, then success: %d attempts", attempts)
	check(must(r.Get(ctx, "smoke:counter").Result()) == "11", "the retried transaction saw the other change")
}

func escapeHatch(r *redis.Client) {
	step("any command through Do")
	check(must(r.Do(ctx, "ECHO", "raw").Text()) == "raw", "ECHO")
	must(r.Set(ctx, "smoke:n", 12345, 0).Result())
	check(must(r.Do(ctx, "OBJECT", "ENCODING", "smoke:n").Text()) == "int", "OBJECT ENCODING")
	err := r.Do(ctx, "NOSUCHCOMMAND", "a").Err()
	check(err != nil && strings.HasPrefix(err.Error(), "ERR unknown command 'NOSUCHCOMMAND'"), "an unknown command: %v", err)
}

func main() {
	defer func() {
		if failure := recover(); failure != nil {
			fmt.Fprintf(os.Stderr, "go-redis: FAILED: %v\n", failure)
			os.Exit(1)
		}
	}()
	step(fmt.Sprintf("go-redis %s against %s", redis.Version(), addr))
	handshake()
	for _, protocol := range []int{2, 3} {
		step(fmt.Sprintf("commands over RESP%d", protocol))
		r := connect(protocol, "")
		must(r.FlushDB(ctx).Result())
		stringsAndValues(r)
		expiry(r)
		keys(r)
		transactions(r)
		escapeHatch(r)
		must(r.FlushDB(ctx).Result())
		r.Close()
	}
	step("all passed")
}
