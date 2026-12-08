#!/usr/bin/env python3
"""
Mini Redis verification. Starts its own server (fresh temp dir, so your real
mini-redis.aof is never touched) and checks the claims on your resume.

Prereqs: JDK 21+, `mvn compile` already run, port 6379 free (stop any running server).
Usage:
    python mini_redis_checks.py --project-dir "C:\\path\\to\\Mini-Redis-main" --connections 1000
    python mini_redis_checks.py --project-dir "C:\\path\\to\\Mini-Redis-main" --connections 10000
"""
import argparse, os, shutil, socket, statistics, subprocess, sys, tempfile, threading, time

HOST, PORT = "127.0.0.1", 6379
results = []


def record(name, ok, detail):
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}", flush=True)


def info(name, detail):
    results.append((name, None, detail))
    print(f"[INFO] {name}: {detail}", flush=True)


# ---------- minimal RESP client ----------
def encode(*parts):
    out = [f"*{len(parts)}\r\n".encode()]
    for p in parts:
        b = str(p).encode()
        out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(out)


def read_reply(f):
    line = f.readline()
    if not line:
        raise ConnectionError("server closed connection")
    kind, rest = line[:1], line[1:].strip()
    if kind == b"+":
        return rest.decode()
    if kind == b"-":
        return ("ERR", rest.decode())
    if kind == b":":
        return int(rest)
    if kind == b"$":
        n = int(rest)
        if n == -1:
            return None
        data = f.read(n + 2)
        return data[:-2].decode()
    if kind == b"*":
        n = int(rest)
        return [read_reply(f) for _ in range(n)]
    raise ValueError(f"bad reply: {line!r}")


class Client:
    def __init__(self, timeout=10):
        self.sock = socket.create_connection((HOST, PORT), timeout=timeout)
        self.f = self.sock.makefile("rb")

    def cmd(self, *parts):
        self.sock.sendall(encode(*parts))
        return read_reply(self.f)

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


# ---------- server lifecycle ----------
def port_open():
    try:
        socket.create_connection((HOST, PORT), timeout=0.5).close()
        return True
    except OSError:
        return False


class Server:
    def __init__(self, classes_dir, workdir):
        self.classes_dir, self.workdir, self.proc = classes_dir, workdir, None

    def start(self):
        log = open(os.path.join(self.workdir, "server.log"), "ab")
        self.proc = subprocess.Popen(
            ["java", "-cp", self.classes_dir, "com.miniredis.Main"],
            cwd=self.workdir, stdout=log, stderr=log,
        )
        for _ in range(100):
            if port_open():
                return
            time.sleep(0.1)
        raise RuntimeError("server did not start; see " + os.path.join(self.workdir, "server.log"))

    def kill(self):  # hard kill = simulated crash
        if self.proc:
            self.proc.kill()
            self.proc.wait()
            self.proc = None
        time.sleep(0.5)


# ---------- checks ----------
def check_commands():
    c = Client()
    ok = (
        c.cmd("SET", "a", "1") == "OK"
        and c.cmd("GET", "a") == "1"
        and c.cmd("INCR", "a") == 2
        and c.cmd("EXISTS", "a") == 1
        and c.cmd("DEL", "a") == 1
        and c.cmd("GET", "a") is None
        and c.cmd("RPUSH", "l", "x", "y", "z") == 3
        and c.cmd("LPUSH", "l", "w") == 4
        and c.cmd("LRANGE", "l", 0, -1) == ["w", "x", "y", "z"]
        and c.cmd("LPOP", "l") == "w"
        and c.cmd("RPOP", "l") == "z"
        and c.cmd("SET", "t", "v") == "OK"
        and c.cmd("EXPIRE", "t", 100) == 1
        and 0 <= c.cmd("TTL", "t") <= 100
        and c.cmd("TTL", "nokey") == -2
    )
    c.close()
    record("12 commands behave like Redis", ok, "SET GET DEL EXISTS INCR EXPIRE TTL LPUSH RPUSH LPOP RPOP LRANGE")


def check_fragmented_frame():
    c = Client()
    frame = encode("SET", "frag", "value")
    for i in range(len(frame)):
        c.sock.sendall(frame[i:i + 1])
        time.sleep(0.002)
    ok = read_reply(c.f) == "OK" and c.cmd("GET", "frag") == "value"
    c.close()
    record("byte-at-a-time frame over real socket", ok, "SET sent 1 byte per send()")


def check_pipelining():
    c = Client()
    c.sock.sendall(encode("SET", "p", "1") + encode("INCR", "p") + encode("GET", "p"))
    got = [read_reply(c.f) for _ in range(3)]
    c.close()
    record("pipelined commands in one write", got == ["OK", 2, "2"], str(got))


def check_restart(classes_dir):
    wd = tempfile.mkdtemp(prefix="mr_restart_")
    srv = Server(classes_dir, wd)
    try:
        srv.start()
        c = Client()
        c.cmd("SET", "durable", "hello")
        c.cmd("RPUSH", "mylist", "a", "b")
        c.cmd("SET", "ttlkey", "v", "EX", 40)
        time.sleep(15)
        before = c.cmd("TTL", "ttlkey")
        c.close()
        srv.kill()
        srv.start()
        c = Client()
        got = c.cmd("GET", "durable")
        lst = c.cmd("LRANGE", "mylist", 0, -1)
        after = c.cmd("TTL", "ttlkey")
        c.close()
        record("AOF recovers keys and lists after hard kill", got == "hello" and lst == ["a", "b"], f"GET={got} LRANGE={lst}")
        reset = after >= 38
        record(
            "TTL survives restart with remaining time",
            not reset,
            f"TTL before kill={before}s, after restart={after}s "
            + ("(TTL was RESET to full value: relative EXPIRE replayed)" if reset else ""),
        )
    finally:
        srv.kill()
        shutil.rmtree(wd, ignore_errors=True)


def check_fsync_stall(classes_dir):
    wd = tempfile.mkdtemp(prefix="mr_fsync_")
    srv = Server(classes_dir, wd)
    try:
        srv.start()
        probe = Client()

        def sample(n, gap=0.01):
            lat = []
            for _ in range(n):
                t = time.perf_counter()
                probe.cmd("GET", "nokey")
                lat.append((time.perf_counter() - t) * 1000)
                time.sleep(gap)
            return lat

        idle = sample(100)
        stop = threading.Event()

        def writer():
            w = Client(timeout=60)
            i = 0
            while not stop.is_set():
                batch = b"".join(encode("SET", f"k{i + j}", "v") for j in range(200))
                w.sock.sendall(batch)
                for _ in range(200):
                    read_reply(w.f)
                i += 200
            w.close()

        th = threading.Thread(target=writer)
        th.start()
        time.sleep(0.5)
        busy = sample(100)
        stop.set()
        th.join()
        probe.close()
        p = lambda xs, q: sorted(xs)[min(len(xs) - 1, int(len(xs) * q))]
        info(
            "GET latency from a second client",
            f"idle p50={p(idle, .5):.2f}ms max={max(idle):.2f}ms | "
            f"while another client writes: p50={p(busy, .5):.2f}ms p99={p(busy, .99):.2f}ms max={max(busy):.2f}ms",
        )
    finally:
        srv.kill()
        shutil.rmtree(wd, ignore_errors=True)


def check_connections(classes_dir, n):
    wd = tempfile.mkdtemp(prefix="mr_conn_")
    srv = Server(classes_dir, wd)
    socks = []
    try:
        srv.start()
        t0 = time.perf_counter()
        failed = 0
        for _ in range(n):
            try:
                s = socket.create_connection((HOST, PORT), timeout=10)
                socks.append(s)
            except OSError:
                failed += 1
        connect_s = time.perf_counter() - t0
        record(
            f"{n} sockets opened and HELD open simultaneously",
            failed == 0,
            f"connected={len(socks)} failed={failed} in {connect_s:.2f}s ({len(socks) / connect_s:.0f}/s)",
        )
        ok = 0
        t1 = time.perf_counter()
        for s in socks:
            try:
                s.settimeout(10)
                s.sendall(encode("EXISTS", "k"))
                if s.recv(64).startswith(b":"):
                    ok += 1
            except OSError:
                pass
        record(
            f"all {len(socks)} held connections answered a command",
            ok == len(socks),
            f"answered={ok}/{len(socks)} in {time.perf_counter() - t1:.2f}s",
        )
    finally:
        for s in socks:
            try:
                s.close()
            except OSError:
                pass
        srv.kill()
        shutil.rmtree(wd, ignore_errors=True)


def bulk_set(c, pairs, extra=(), batch=500):
    for i in range(0, len(pairs), batch):
        chunk = pairs[i:i + batch]
        c.sock.sendall(b"".join(encode("SET", k, v, *extra) for k, v in chunk))
        for _ in chunk:
            read_reply(c.f)


MAX_KEYS = 10_000  # Main.java MAX_KEYS


def check_expiry_basic(classes_dir):
    wd = tempfile.mkdtemp(prefix="mr_ttl_")
    srv = Server(classes_dir, wd)
    try:
        srv.start()
        c = Client()
        c.cmd("SET", "temp", "v", "EX", 2)
        before = c.cmd("GET", "temp")
        time.sleep(3)
        after = c.cmd("GET", "temp")
        ttl = c.cmd("TTL", "temp")
        c.close()
        record("key disappears after TTL (lazy expiry on read)", before == "v" and after is None and ttl == -2,
               f"before={before} after={after} TTL={ttl}")
    finally:
        srv.kill()
        shutil.rmtree(wd, ignore_errors=True)


def check_lru(classes_dir):
    wd = tempfile.mkdtemp(prefix="mr_lru_")
    srv = Server(classes_dir, wd)
    try:
        srv.start()
        c = Client(timeout=60)
        bulk_set(c, [(f"k{i}", "v") for i in range(MAX_KEYS)])
        c.cmd("GET", "k0")  # touch k0 -> now most recently used
        bulk_set(c, [("new1", "v"), ("new2", "v")])  # must evict the 2 least recently used: k1, k2
        gone = c.cmd("EXISTS", "k1") == 0 and c.cmd("EXISTS", "k2") == 0
        kept = c.cmd("GET", "k0") == "v" and c.cmd("GET", "k3") == "v" and c.cmd("GET", "new2") == "v"
        c.close()
        record("LRU evicts least-recently-used, keeps touched key", gone and kept,
               f"k1,k2 evicted={gone}; k0 (touched), k3, new2 kept={kept}")
    finally:
        srv.kill()
        shutil.rmtree(wd, ignore_errors=True)


def check_active_expiry(classes_dir):
    """Reads would trigger lazy expiry and hide the sweeper, so observe it through capacity:
    fill the store to MAX_KEYS with the last 10 keys having a 1s TTL, never touch them, wait,
    then add 10 new keys. Sweeper worked => expired slots were freed => nothing evicted => p0 survives."""
    wd = tempfile.mkdtemp(prefix="mr_active_")
    srv = Server(classes_dir, wd)
    try:
        srv.start()
        c = Client(timeout=60)
        bulk_set(c, [(f"p{i}", "v") for i in range(MAX_KEYS - 10)])
        bulk_set(c, [(f"t{i}", "v") for i in range(10)], extra=("EX", 1))
        time.sleep(10)
        bulk_set(c, [(f"n{i}", "v") for i in range(10)])
        survived = c.cmd("EXISTS", "p0") == 1
        c.close()
        record("active expiry frees unread expired keys (no eviction of p0)", survived,
               "p0 survived" if survived else "p0 was evicted: expired keys still held slots, sweeper did not remove them")
    finally:
        srv.kill()
        shutil.rmtree(wd, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project-dir", default=".")
    ap.add_argument("--connections", type=int, default=1000)
    ap.add_argument("--skip", default="", help="comma list: restart,fsync,conn,ttl,lru,active")
    args = ap.parse_args()
    classes = os.path.abspath(os.path.join(args.project_dir, "target", "classes"))
    if not os.path.isdir(classes):
        sys.exit(f"{classes} not found. Run `mvn compile` inside the project first.")
    if port_open():
        sys.exit("Port 6379 is already in use. Stop any running Mini Redis / Redis first.")
    skip = set(args.skip.split(","))

    wd = tempfile.mkdtemp(prefix="mr_basic_")
    srv = Server(classes, wd)
    try:
        srv.start()
        check_commands()
        check_fragmented_frame()
        check_pipelining()
    finally:
        srv.kill()
        shutil.rmtree(wd, ignore_errors=True)
    if "ttl" not in skip:
        check_expiry_basic(classes)
    if "lru" not in skip:
        check_lru(classes)
    if "active" not in skip:
        check_active_expiry(classes)
    if "restart" not in skip:
        check_restart(classes)
    if "fsync" not in skip:
        check_fsync_stall(classes)
    if "conn" not in skip:
        check_connections(classes, args.connections)

    failed = [r for r in results if r[1] is False]
    print(f"\n{len([r for r in results if r[1]])} passed, {len(failed)} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
