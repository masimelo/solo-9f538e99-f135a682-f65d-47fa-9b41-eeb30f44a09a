"""End-to-end tests for release promotion and the fixed /releases/stable URL.

Runs the real stack like e2e_test.py: a source-built redis-server, one
app.web process and two app.worker processes, plus in-process unit checks of
the promotion state machine.

Scenarios:
  P1  happy path: passed artifact -> promote -> stable URL bytes/digest/version
  P2  failed artifact cannot be promoted; stable untouched
  P3  missing original / unwritable release dir / mid-copy source change ->
      abort, current stable never changes, no temp fragment left
  P4  same-version concurrent promotions: exactly one wins, loser gets a
      conflict and its late copy can never overwrite the winner
  P5  version reuse is rejected forever; a newer version switches stable
  P6  a download already in flight keeps serving the OLD bytes after a switch
  P7  crash mid-copy (temp fragment) and between copy and registration
      (unregistered file): restart sweep serves only the last confirmed
      stable version
  P8  full restart preserves the stable release; upload/queue/id-download
      still work afterwards
  P9  page exposes stable info and release history

Run: .venv/bin/python tests/promotion_test.py
"""
from __future__ import annotations

import hashlib
import http.client
import io
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
RUNTIME = ROOT / "tests" / "runtime-promote"
REDIS_BIN = os.environ.get("REDIS_BIN",
                           "/tmp/redis-build/redis-7.4.2/src/redis-server")
PYTHON = str(ROOT / ".venv" / "bin" / "python")
PORT = 6402
WEB_PORT = 8102
BASE = f"http://127.0.0.1:{WEB_PORT}"

PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, str, str]] = []


def record(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, PASS if ok else FAIL, detail))
    print(f"[{PASS if ok else FAIL}] {name} {detail}")


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def wait_tcp(host: str, port: int, timeout: float) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return True
        except OSError:
            time.sleep(0.3)
    return False


def wait_url(path: str, timeout: float = 25.0, expect: int = 200) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if requests.get(BASE + path, timeout=2).status_code == expect:
                return True
        except requests.RequestException:
            pass
        time.sleep(0.4)
    return False


def sql(sql_text: str, args=()):
    import sqlite3
    conn = sqlite3.connect(RUNTIME / "data" / "app.db")
    conn.row_factory = sqlite3.Row
    rows = [dict(r) for r in conn.execute(sql_text, args)]
    conn.close()
    return rows


def artifact_row(aid: str) -> dict:
    rows = sql("SELECT * FROM artifacts WHERE id=?", (aid,))
    return rows[0] if rows else {}


def wait_status(aid: str, wanted: set[str], timeout: float = 30.0) -> dict:
    deadline = time.time() + timeout
    row = {}
    while time.time() < deadline:
        row = artifact_row(aid)
        if row and row["status"] in wanted:
            return row
        time.sleep(0.4)
    return row


def upload(content: bytes, expected: str, filename: str = "bin.dat"):
    files = {"file": (filename, io.BytesIO(content), "application/octet-stream")}
    return requests.post(f"{BASE}/upload", data={"expected_sha256": expected},
                         files=files, timeout=15, allow_redirects=False)


def upload_passed(content: bytes, name: str = "bin.dat") -> tuple[str, str]:
    digest = sha256_bytes(content)
    r = upload(content, digest, name)
    assert r.status_code == 302, r.status_code
    aid = sql("SELECT id FROM artifacts ORDER BY created_at DESC LIMIT 1")[0]["id"]
    row = wait_status(aid, {"passed", "failed"}, 30)
    assert row["status"] == "passed", row
    return aid, digest


def promote(aid: str, version: str, follow: bool = True) -> requests.Response:
    return requests.post(f"{BASE}/artifacts/{aid}/promote",
                         data={"version": version}, timeout=30,
                         allow_redirects=follow)


def start_redis() -> subprocess.Popen:
    (RUNTIME / "redis").mkdir(parents=True, exist_ok=True)
    log = open(RUNTIME / "redis.log", "ab", buffering=0)
    p = subprocess.Popen(
        [REDIS_BIN, "--port", str(PORT), "--dir", str(RUNTIME / "redis"),
         "--appendonly", "yes", "--appendfsync", "everysec",
         "--save", "", "--daemonize", "no"],
        stdout=log, stderr=subprocess.STDOUT)
    if not wait_tcp("127.0.0.1", PORT, 15):
        raise RuntimeError("redis did not start")
    return p


def base_env() -> dict:
    env = os.environ.copy()
    env.update({
        "REDIS_HOST": "127.0.0.1",
        "REDIS_PORT": str(PORT),
        "DATA_DIR": str(RUNTIME / "data"),
        "PORT": str(WEB_PORT),
        "CLAIM_MIN_IDLE_MS": "2000",
        "PROCESSING_STALE_SECONDS": "6",
        "DISPATCH_INTERVAL_SECONDS": "1",
        "READ_FAIL_MAX_BACKOFF": "1",
        "LOG_LEVEL": "INFO",
    })
    return env


def start_service(module: str, logname: str, env_extra: dict | None = None,
                  wait_health: bool = True) -> subprocess.Popen:
    env = base_env()
    if env_extra:
        env.update(env_extra)
    log = open(RUNTIME / logname, "ab", buffering=0)
    p = subprocess.Popen([PYTHON, "-m", module], cwd=str(ROOT), env=env,
                         stdout=log, stderr=subprocess.STDOUT)
    if wait_health and module == "app.web":
        if not wait_url("/healthz", 25):
            raise RuntimeError("web never came up")
    return p


def stop(p: subprocess.Popen, name: str, sig: int = signal.SIGTERM) -> None:
    if p.poll() is not None:
        return
    p.send_signal(sig)
    try:
        p.wait(timeout=10)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait(timeout=5)
    print(f"  stopped {name} (rc={p.returncode})")


def cleanup_leftovers() -> None:
    me = os.getpid()
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit() or int(proc.name) == me:
            continue
        try:
            raw = (proc / "cmdline").read_bytes().decode(
                "utf-8", "replace").replace("\x00", " ")
        except (OSError, PermissionError):
            continue
        if "app.web" in raw or "app.worker" in raw:
            try:
                os.kill(int(proc.name), signal.SIGKILL)
            except OSError:
                pass
    subprocess.run(["pkill", "-9", "-f", f"redis-server.*{PORT}"],
                   capture_output=True)
    # pkill above is async-ish; give the kernel a moment to release ports.
    deadline = time.time() + 8
    while time.time() < deadline:
        if not wait_tcp("127.0.0.1", PORT, 0.5) and not wait_tcp(
                "127.0.0.1", WEB_PORT, 0.5):
            return
        time.sleep(0.3)
    raise RuntimeError("test ports still occupied after cleanup")


def release_files() -> list[str]:
    rdir = RUNTIME / "data" / "releases"
    return sorted(p.name for p in rdir.iterdir()) if rdir.exists() else []


# --------------------------------------------------------------------------- #
# In-process unit checks of the promotion state machine
# --------------------------------------------------------------------------- #
def unit_tests() -> None:
    print("== unit: promotion preconditions and failure atomicity ==")
    unit_dir = RUNTIME / "unit"
    if unit_dir.exists():
        shutil.rmtree(unit_dir)
    (unit_dir / "artifacts").mkdir(parents=True)
    (unit_dir / "releases").mkdir(parents=True)
    env = {
        "DATA_DIR": str(unit_dir),
        "STORAGE_DIR": str(unit_dir / "artifacts"),
        "RELEASE_DIR": str(unit_dir / "releases"),
        "DB_PATH": str(unit_dir / "app.db"),
    }
    old_env = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    try:
        import importlib
        from app import config as cfg
        from app import db as dbm
        from app import promotion as prom
        importlib.reload(cfg)
        importlib.reload(dbm)
        importlib.reload(prom)
        dbm.init_db()

        def make_artifact(content: bytes, name: str) -> tuple[str, str]:
            digest = sha256_bytes(content)
            aid = uuid.uuid4().hex
            path = cfg.STORAGE_DIR / aid
            path.write_bytes(content)
            now = time.time()
            dbm.get_conn().execute(
                "INSERT INTO artifacts (id, original_name, stored_path,"
                " expected_sha256, actual_sha256, status, created_at,"
                " updated_at) VALUES (?,?,?,?,?,?,?,?)",
                (aid, name, str(path), digest, digest, dbm.ST_PASSED,
                 now, now))
            return aid, digest

        aid_a, dig_a = make_artifact(b"release-A-content", "a.bin")
        aid_b, dig_b = make_artifact(b"release-B-content-different", "b.bin")

        # U1 happy path + stable pointer
        rel = prom.promote(aid_a, "1.0.0")
        stable = dbm.get_stable()
        ok = (rel["version"] == "1.0.0" and stable["sha256"] == dig_a
              and (cfg.RELEASE_DIR / dig_a).is_file())
        record("U1 promote registers release and moves stable pointer", ok,
               f"version={rel['version']}")

        # U2 same version concurrently -> UNIQUE backstop, one winner
        try:
            prom.promote(aid_b, "1.0.0")
            conflict = False
        except prom.PromotionError:
            conflict = True
        rows = sql_from(cfg.DB_PATH,
                        "SELECT COUNT(*) c FROM releases WHERE version='1.0.0'")
        ok = conflict and rows[0]["c"] == 1 and dbm.get_stable()["sha256"] == dig_a
        record("U2 same-version race loser rejected, winner stays stable", ok)

        # U3 missing original
        gone = cfg.STORAGE_DIR / aid_b
        gone.unlink()
        try:
            prom.promote(aid_b, "2.0.0")
            rejected = False
        except prom.PromotionError:
            rejected = True
        ok = rejected and dbm.get_stable()["version"] == "1.0.0"
        record("U3 missing original aborts without changing stable", ok)

        # U4 write failure: read-only release directory
        os.chmod(cfg.RELEASE_DIR, 0o555)
        try:
            prom.promote(aid_a, "1.0.1")
            write_fail = False
        except prom.PromotionError:
            write_fail = True
        os.chmod(cfg.RELEASE_DIR, 0o755)
        leftovers = [p.name for p in cfg.RELEASE_DIR.iterdir()
                     if p.name.startswith(".tmp-")]
        ok = write_fail and not leftovers and dbm.get_stable()["version"] == "1.0.0"
        record("U4 copy/write failure aborts, no temp fragment, stable kept",
               ok, f"leftovers={leftovers}")

        # U5 source changes during copy: simulate by mutating the source right
        # before the copy digest is computed.
        aid_c, dig_c = make_artifact(b"original-bytes-C", "c.bin")
        real_hash = prom.checksums.sha256_file
        mutated = {"done": False}

        def fake_hash(path):
            if not mutated["done"] and Path(path).name.startswith(".tmp-"):
                (cfg.STORAGE_DIR / aid_c).write_bytes(b"tampered-bytes-C!!!")
                mutated["done"] = True
            return real_hash(path)

        prom.checksums.sha256_file = fake_hash
        try:
            try:
                prom.promote(aid_c, "3.0.0")
                changed = False
            except prom.PromotionError:
                changed = True
        finally:
            prom.checksums.sha256_file = real_hash
        leftovers = [p.name for p in cfg.RELEASE_DIR.iterdir()
                     if p.name.startswith(".tmp-")]
        ok = changed and not leftovers and dbm.get_stable()["version"] == "1.0.0"
        record("U5 source changed mid-copy is detected and rejected", ok)

        # U6 startup sweep removes temp fragments and unregistered files.
        # U5's rejected promotion also left an unregistered file behind (its
        # target was published before the transaction failed), so count the
        # pre-sweep contents and assert precisely what the sweep removed.
        (cfg.RELEASE_DIR / ".tmp-abandoned").write_bytes(b"half")
        (cfg.RELEASE_DIR / ("deadbeef" * 8)).write_bytes(b"unregistered")
        before = sorted(p.name for p in cfg.RELEASE_DIR.iterdir())
        n_unregistered_before = sum(
            1 for n in before
            if not n.startswith(".tmp-")
            and n not in {r["release_path"].rsplit("/", 1)[-1]
                          for r in dbm.get_conn().execute(
                              "SELECT release_path FROM releases")})
        swept = prom.sweep_unconfirmed()
        remaining = sorted(p.name for p in cfg.RELEASE_DIR.iterdir())
        ok = (".tmp-abandoned" in before and ("deadbeef" * 8) in before
              and swept["temp_fragments"] == 1
              and swept["unregistered_files"] == n_unregistered_before
              and remaining == [dig_a])
        record("U6 restart sweep keeps only committed release files", ok,
               f"swept={swept} remaining={remaining}")
    finally:
        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        # Drop the reloaded unit-config modules so later subprocess state and
        # any subsequent imports use the real environment again.
        for name in ("app.promotion", "app.db", "app.config"):
            sys.modules.pop(name, None)


def sql_from(db_path: Path, text: str):
    import sqlite3
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    rows = [dict(r) for r in conn.execute(text)]
    conn.close()
    return rows


# --------------------------------------------------------------------------- #
def main() -> int:
    cleanup_leftovers()
    if RUNTIME.exists():
        shutil.rmtree(RUNTIME)
    (RUNTIME / "data").mkdir(parents=True)

    unit_tests()

    print("== starting full stack (redis + web + 2 workers) ==")
    redis_p = start_redis()
    web_p = start_service("app.web", "web.log")
    w1 = start_service("app.worker", "w1.log",
                       env_extra={"WORKER_NAME": "w1"}, wait_health=False)
    w2 = start_service("app.worker", "w2.log",
                       env_extra={"WORKER_NAME": "w2"}, wait_health=False)

    print("== P1 happy path promotion ==")
    c1 = b"stable release one " + uuid.uuid4().bytes
    aid1, h1 = upload_passed(c1, "one.bin")
    r = promote(aid1, "1.0.0")
    stable_rows = sql("SELECT * FROM stable_pointer")
    rel_rows = sql("SELECT * FROM releases WHERE version='1.0.0'")
    dl = requests.get(f"{BASE}/releases/stable", timeout=10)
    ok = (r.status_code == 200 and "已晋级" in r.text
          and len(stable_rows) == 1 and len(rel_rows) == 1
          and dl.status_code == 200 and dl.content == c1
          and dl.headers.get("X-SHA256") == h1
          and dl.headers.get("X-Release-Version") == "1.0.0"
          and (RUNTIME / "data" / "releases" / h1).is_file())
    record("P1 promote -> stable URL serves identical bytes, digest, version",
           ok, f"dl={dl.status_code} ver={dl.headers.get('X-Release-Version')}")

    print("== P1b original upload + per-ID download still work ==")
    dl_id = requests.get(f"{BASE}/artifacts/{aid1}/download", timeout=10)
    record("P1b per-ID download of the source artifact still available",
           dl_id.status_code == 200 and dl_id.content == c1
           and dl_id.headers.get("X-SHA256") == h1,
           f"dl={dl_id.status_code}")

    print("== P2 failed artifact cannot be promoted ==")
    bad = b"will fail"
    upload(bad, "00" * 32, "bad.bin")
    aid_bad = sql("SELECT id FROM artifacts ORDER BY created_at DESC LIMIT 1")[0]["id"]
    wait_status(aid_bad, {"failed"}, 20)
    r2 = promote(aid_bad, "9.9.9")
    stable_now = sql("SELECT r.version v FROM stable_pointer p "
                     "JOIN releases r ON r.id=p.release_id")[0]["v"]
    record("P2 promoting a failed artifact is rejected, stable unchanged",
           r2.status_code == 200 and "passed" in r2.text
           and stable_now == "1.0.0", f"stable={stable_now}")

    print("== P3 missing original aborts and keeps stable ==")
    c3 = b"orphan source case " + uuid.uuid4().bytes
    aid3, h3 = upload_passed(c3, "orphan.bin")
    # The stored path comes from the DB row (config layout may differ).
    Path(artifact_row(aid3)["stored_path"]).unlink()
    r3 = promote(aid3, "1.0.1")
    stable_now = sql("SELECT r.version v FROM stable_pointer p "
                     "JOIN releases r ON r.id=p.release_id")[0]["v"]
    tmps = [n for n in release_files() if n.startswith(".tmp-")]
    record("P3 missing original: promotion refused, no temp, stable kept",
           "原件缺失" in r3.text and stable_now == "1.0.0" and not tmps,
           f"stable={stable_now} tmps={tmps}")

    print("== P4 concurrent same-version promotions, one winner ==")
    stop(web_p, "web")
    web_p = start_service("app.web", "web-slow.log",
                          env_extra={"PROMOTE_COPY_DELAY_MS": "400"})
    ca = b"concurrent-A " + uuid.uuid4().bytes
    cb = b"concurrent-B-different-bytes " + uuid.uuid4().bytes
    aid_a, ha = upload_passed(ca, "a.bin")
    aid_b, hb = upload_passed(cb, "b.bin")
    responses: dict[str, requests.Response] = {}

    def do_promote(key: str, aid: str) -> None:
        responses[key] = promote(aid, "4.0.0", follow=True)

    t_a = threading.Thread(target=do_promote, args=("A", aid_a))
    t_b = threading.Thread(target=do_promote, args=("B", aid_b))
    t_a.start(); time.sleep(0.15); t_b.start()
    t_a.join(timeout=40); t_b.join(timeout=40)
    winners = sql("SELECT * FROM releases WHERE version='4.0.0'")
    winner_aid = winners[0]["artifact_id"] if winners else None
    winner_bytes = ca if winner_aid == aid_a else cb
    winner_digest = ha if winner_aid == aid_a else hb
    pages = " ".join(r.text for r in responses.values())
    dl4 = requests.get(f"{BASE}/releases/stable", timeout=10)
    ok = (len(winners) == 1
          and "已晋级" in pages and "只有一份生效" in pages
          and dl4.content == winner_bytes
          and dl4.headers.get("X-SHA256") == winner_digest
          and dl4.headers.get("X-Release-Version") == "4.0.0")
    record("P4 same-version concurrent promote: exactly one winner, stable correct",
           ok, f"winner_artifact={winner_aid}")

    print("== P5 late loser cannot overwrite; version reuse rejected ==")
    loser_aid = aid_b if winner_aid == aid_a else aid_a
    r5dup = promote(winner_aid, "4.0.0")  # same version again
    r5new = promote(loser_aid, "5.0.0")   # loser promoted under a new version
    dl5 = requests.get(f"{BASE}/releases/stable", timeout=10)
    loser_bytes = cb if loser_aid == aid_b else ca
    rel4 = sql("SELECT COUNT(*) c FROM releases WHERE version='4.0.0'")[0]["c"]
    ok = ("已存在" in r5dup.text and rel4 == 1
          and "已晋级" in r5new.text and dl5.content == loser_bytes
          and dl5.headers.get("X-Release-Version") == "5.0.0")
    record("P5 reused version rejected; new version switches stable atomically",
           ok, f"stable_ver={dl5.headers.get('X-Release-Version')}")
    # Both immutable release files must still exist side by side.
    ok_files = all((RUNTIME / "data" / "releases" / d).is_file()
                   for d in (ha, hb, h1))
    record("P5b old release copies remain immutable on disk", ok_files,
           f"files={release_files()}")

    print("== P6 in-flight download keeps OLD bytes across a switch ==")
    big = b"z" * (1500 * 1024) + uuid.uuid4().bytes
    aid_old, h_old = upload_passed(big, "big-old.bin")
    promote(aid_old, "6.0.0")
    conn = http.client.HTTPConnection("127.0.0.1", WEB_PORT, timeout=20)
    conn.connect()
    sock = conn.sock
    sock.sendall(b"GET /releases/stable HTTP/1.1\r\nHost: x\r\n"
                 b"Connection: close\r\n\r\n")
    head = b""
    while b"\r\n\r\n" not in head:
        head += sock.recv(4096)
    # Read only part of the body before the switch.
    partial = sock.recv(65536)
    c_new = b"new-version-bytes " + uuid.uuid4().bytes
    aid_new, h_new = upload_passed(c_new, "new.bin")
    promote(aid_new, "7.0.0")
    dl7 = requests.get(f"{BASE}/releases/stable", timeout=10)
    # Drain the response that started before the switch.
    rest = b""
    while True:
        chunk = sock.recv(65536)
        if not chunk:
            break
        rest += chunk
    conn.close()
    header_block, _, _ = head.partition(b"\r\n\r\n")
    old_body = partial + rest
    old_ver = next((line.split(b":", 1)[1].strip().decode()
                    for line in header_block.split(b"\r\n")
                    if line.lower().startswith(b"x-release-version:")), "")
    old_sha = next((line.split(b":", 1)[1].strip().decode()
                    for line in header_block.split(b"\r\n")
                    if line.lower().startswith(b"x-sha256:")), "")
    ok = (old_ver == "6.0.0" and old_sha == h_old and old_body == big
          and dl7.content == c_new
          and dl7.headers.get("X-Release-Version") == "7.0.0")
    record("P6 download started pre-switch completes with old bytes+digest; "
           "new call gets new version", ok,
           f"old_ver={old_ver} old_len={len(old_body)} new_ver=7.0.0")

    print("== P7 crash recovery: mid-copy and pre-commit ==")
    def crash_restart(stage: str) -> None:
        nonlocal web_p
        stop(web_p, "web")
        web_p = start_service(
            "app.web", f"web-crash-{stage}.log",
            env_extra={"PROMOTE_CRASH_STAGE": stage})
        target_aid, _ = upload_passed(b"crash " + stage.encode() + b" "
                                      + uuid.uuid4().bytes, f"{stage}.bin")
        try:
            promote(target_aid, f"crash-{stage}")
        except requests.RequestException:
            pass  # the web process exits while handling the request
        deadline = time.time() + 10
        while web_p.poll() is None and time.time() < deadline:
            time.sleep(0.2)
        assert web_p.poll() is not None, "web should have crashed"

    stable_before = sql("SELECT r.version v FROM stable_pointer p "
                        "JOIN releases r ON r.id=p.release_id")[0]["v"]
    crash_restart("copy")
    frags = [n for n in release_files() if n.startswith(".tmp-")]
    record("P7a crash mid-copy leaves a temp fragment behind",
           bool(frags), f"fragments={frags}")
    # Restart normally: the sweep must remove the fragment, stable unchanged.
    web_p = start_service("app.web", "web-recover1.log")
    time.sleep(1)
    frags_after = [n for n in release_files() if n.startswith(".tmp-")]
    stable_after = sql("SELECT r.version v FROM stable_pointer p "
                       "JOIN releases r ON r.id=p.release_id")[0]["v"]
    dlr = requests.get(f"{BASE}/releases/stable", timeout=10)
    record("P7b restart serves only last confirmed stable, temp swept away",
           not frags_after and stable_after == stable_before == "7.0.0"
           and dlr.headers.get("X-Release-Version") == "7.0.0",
           f"stable={stable_after}")

    crash_restart("commit")
    unregistered = [n for n in release_files()
                    if not n.startswith(".tmp-")
                    and not sql("SELECT 1 FROM releases WHERE sha256=?", (n,))]
    record("P7c crash between copy and registration leaves unregistered file",
           bool(unregistered), f"files={unregistered}")
    web_p = start_service("app.web", "web-recover2.log")
    time.sleep(1)
    remaining = release_files()
    stable_after2 = sql("SELECT r.version v FROM stable_pointer p "
                        "JOIN releases r ON r.id=p.release_id")[0]["v"]
    registered_digests = {r["sha256"] for r in sql("SELECT sha256 FROM releases")}
    ok = (stable_after2 == "7.0.0"
          and all(n in registered_digests for n in remaining
                  if not n.startswith(".tmp-")))
    record("P7d restart removes unregistered half-copy, confirmed stable intact",
           ok, f"stable={stable_after2} files={len(remaining)}")

    print("== P8 full restart preserves stable; queue path still works ==")
    stop(w1, "w1"); stop(w2, "w2"); stop(web_p, "web"); stop(redis_p, "redis")
    time.sleep(1)
    redis_p = start_redis()
    web_p = start_service("app.web", "web-restart.log")
    w1 = start_service("app.worker", "w1b.log",
                       env_extra={"WORKER_NAME": "w1"}, wait_health=False)
    w2 = start_service("app.worker", "w2b.log",
                       env_extra={"WORKER_NAME": "w2"}, wait_health=False)
    dl8 = requests.get(f"{BASE}/releases/stable", timeout=10)
    ok_restart = (dl8.status_code == 200
                  and dl8.headers.get("X-Release-Version") == "7.0.0"
                  and dl8.content == c_new)
    # A brand new upload must still flow through the queue and become passed.
    c8 = b"post-restart upload " + uuid.uuid4().bytes
    aid8, h8 = upload_passed(c8, "post.bin")
    dl8b = requests.get(f"{BASE}/artifacts/{aid8}/download", timeout=10)
    record("P8 restart keeps stable bytes/version; upload+queue+ID download live",
           ok_restart and dl8b.status_code == 200 and dl8b.content == c8
           and dl8b.headers.get("X-SHA256") == h8,
           f"stable={dl8.headers.get('X-Release-Version')}")

    print("== P9 page shows stable panel and release history ==")
    page = requests.get(BASE, timeout=10).text
    versions = {r["version"] for r in sql("SELECT version FROM releases")}
    ok = ("/releases/stable" in page and "7.0.0" in page
          and all(v in page for v in versions)
          and 'action="' in page and "/promote" in page)
    record("P9 page exposes stable info, history and promote forms", ok,
           f"versions={sorted(versions)}")

    stop(w1, "w1"); stop(w2, "w2"); stop(web_p, "web"); stop(redis_p, "redis")

    print("\n================ SUMMARY ================")
    n_fail = 0
    for name, ok, detail in results:
        print(f"{ok:4} {name}  {detail}")
        if ok == FAIL:
            n_fail += 1
    print(f"\n{len(results) - n_fail}/{len(results)} checks passed")
    return 1 if n_fail else 0


if __name__ == "__main__":
    sys.exit(main())
