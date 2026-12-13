import base64, concurrent.futures, fnmatch, gzip, json, os, subprocess, sys, time
import requests
from huggingface_hub import HfApi, hf_hub_url
from huggingface_hub.hf_api import RepoFile

CHUNK = 16 * 1024 * 1024
MAX_RUNTIME = 320 * 60
START = time.monotonic()
ORDER = ("runnable-first", "mid-tier", "heavy")


def expired():
    return (time.monotonic() - START) >= MAX_RUNTIME


def match_any(path, pats):
    base = os.path.basename(path)
    return any(fnmatch.fnmatch(path, p) or fnmatch.fnmatch(base, p) for p in pats)


def fmt(n):
    if n is None:
        return "?"
    s = float(n)
    for u in ("B", "KiB", "MiB", "GiB", "TiB"):
        if s < 1024 or u == "TiB":
            return f"{s:.2f} {u}"
        s /= 1024
    return f"{n} B"


def join_dest(base, rel):
    rel = rel.lstrip("/")
    return f"{base}{rel}" if base.endswith(":") else f"{base.rstrip('/')}/{rel}"


def remote_sizes(dest):
    r = subprocess.run(["rclone", "lsjson", "-R", "--files-only", dest], capture_output=True, text=True)
    if r.returncode != 0 or not r.stdout.strip():
        return {}
    try:
        return {x["Path"]: int(x.get("Size", -1)) for x in json.loads(r.stdout) if not x.get("IsDir") and "Path" in x}
    except Exception:
        return {}


def stream_file(idx, total, tag, entry, repo_id, repo_type, rev, dest, token, tps):
    if expired():
        return "timebox"
    url = hf_hub_url(repo_id=repo_id, filename=entry.path, repo_type=repo_type, revision=rev)
    target = join_dest(dest, entry.path)
    headers = {"Accept-Encoding": "identity"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    cmd = [
        "rclone", "rcat", target,
        "--dropbox-chunk-size", "148M",
        "--dropbox-pacer-min-sleep", "100ms",
        "--tpslimit", str(tps), "--tpslimit-burst", str(tps),
        "--retries", "12", "--low-level-retries", "30", "--log-level", "CRITICAL",
    ]
    err = "err"
    for attempt in range(1, 5):
        t0 = last = time.monotonic()
        sent = 0
        try:
            with requests.get(url, headers=headers, stream=True, timeout=(30, 300)) as resp:
                if resp.status_code in (401, 403):
                    print(f"[{tag}] {idx}/{total} gated-skip ({resp.status_code})", flush=True)
                    return "gated"
                resp.raise_for_status()
                cl = resp.headers.get("Content-Length")
                size = entry.size if entry.size is not None else (int(cl) if cl and cl.isdigit() else None)
                proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                done = False
                try:
                    for chunk in resp.iter_content(chunk_size=CHUNK):
                        if not chunk:
                            continue
                        proc.stdin.write(chunk)
                        sent += len(chunk)
                        now = time.monotonic()
                        if now - last >= 45:
                            spd = sent / max(now - t0, 0.001) / (1024 * 1024)
                            pct = f" ({sent / size * 100:.1f}%)" if size else ""
                            print(f"[{tag}] {idx}/{total} {fmt(sent)}{pct} @ {spd:.1f} MiB/s", flush=True)
                            last = now
                    if size is not None and sent != size:
                        raise RuntimeError("truncated")
                    done = True
                except Exception:
                    proc.kill()
                    proc.wait()
                    raise
                finally:
                    if done and proc.stdin and not proc.stdin.closed:
                        try:
                            proc.stdin.close()
                        except BrokenPipeError:
                            pass
                if proc.wait() != 0:
                    raise RuntimeError("rclone-fail")
            spd = sent / max(time.monotonic() - t0, 0.001) / (1024 * 1024)
            print(f"[{tag}] {idx}/{total} ok ({fmt(sent)}, {spd:.1f} MiB/s)", flush=True)
            return "ok"
        except Exception as e:
            err = type(e).__name__
            if attempt < 4:
                time.sleep(15 * (2 ** (attempt - 1)))
    print(f"[{tag}] {idx}/{total} fail ({err})", flush=True)
    return "fail"


def sync_item(api, tag, item, base_path, workers, token, dry_run, shard, shards):
    if expired():
        return 0, True
    tps = max(2, 6 // workers)
    repo_id = item["repo_id"]
    repo_type = item.get("repo_type", "model")
    rev = item.get("revision", "main")
    dest = join_dest(base_path, item["dest_subpath"])
    inc = [p.strip() for p in (item.get("include_patterns") or "").split(",") if p.strip()]
    exc = [p.strip() for p in (item.get("exclude_patterns") or "").split(",") if p.strip()]
    try:
        tree = api.list_repo_tree(repo_id=repo_id, revision=rev, repo_type=repo_type, recursive=True)
    except Exception as e:
        print(f"[{tag}] skip ({type(e).__name__})", flush=True)
        return 0, False
    files = sorted((x for x in tree if isinstance(x, RepoFile)), key=lambda f: f.path)
    if inc:
        files = [f for f in files if match_any(f.path, inc)]
    if exc:
        files = [f for f in files if not match_any(f.path, exc)]
    if not files:
        return 0, False
    existing = remote_sizes(dest)
    missing = [f for f in files if not (existing.get(f.path) is not None and (f.size is None or existing[f.path] == f.size))]
    if not missing:
        return 0, False
    # File-level sharding: distribute missing files across all runners so giant models saturate bandwidth
    queue = [f for j, f in enumerate(missing) if j % shards == shard]
    if not queue:
        return 0, False
    print(f"[{tag}] mine={len(queue)}/{len(missing)} ({fmt(sum(f.size or 0 for f in queue))})", flush=True)
    if dry_run:
        return 0, False
    hit_box, fails = False, 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futs = [pool.submit(stream_file, i + 1, len(queue), tag, f, repo_id, repo_type, rev, dest, token, tps) for i, f in enumerate(queue)]
        for fut in concurrent.futures.as_completed(futs):
            st = fut.result()
            if st == "timebox":
                hit_box = True
            elif st == "fail":
                fails += 1
    return (1 if fails else 0), hit_box


def main():
    raw_b64 = (os.environ.get("MANIFEST_GZ_B64") or "").strip()
    if not raw_b64:
        print("missing manifest", flush=True)
        return 1
    cfg = json.loads(gzip.decompress(base64.b64decode(raw_b64)).decode("utf-8"))
    base = cfg["dropbox_base_path"].rstrip("/")
    items = cfg["models"]
    token = (os.environ.get("HF_TOKEN") or "").strip() or None
    mode = (os.environ.get("SYNC_MODE") or "all-ordered").strip()
    workers = max(1, min(4, int(os.environ.get("MAX_WORKERS", "3"))))
    dry_run = os.environ.get("DRY_RUN", "false").strip().lower() == "true"
    shard = int(os.environ.get("SHARD_INDEX", "0"))
    shards = max(1, int(os.environ.get("TOTAL_SHARDS", "12")))
    api = HfApi(token=token)
    phases = list(ORDER) if mode == "all-ordered" else [mode]
    print(f"shard {shard + 1}/{shards} mode={mode} workers={workers}", flush=True)
    rc = 0
    for p_idx, phase in enumerate(phases, 1):
        p_items = [m for m in items if m.get("batch") == phase]
        print(f"phase {p_idx}/{len(phases)}: scanning {len(p_items)} items", flush=True)
        for i, item in enumerate(p_items):
            res, hit = sync_item(api, f"S{shard}-P{p_idx}-I{i:02d}", item, base, workers, token, dry_run, shard, shards)
            if res:
                rc = res
            if hit or expired():
                print("timebox reached, stopping cleanly", flush=True)
                return 0
    print("shard done", flush=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())