#!/usr/bin/env python3
"""Watch GPU availability across Slurm clusters and send each job to the best fit.

  clusters.py status                     free GPUs, queue depth, balances
  clusters.py plan   jobs/x.sh           rank the pools that could run a job
  clusters.py submit jobs/x.sh [-- args] sync code, submit to the best pool
  clusters.py jobs                       state of everything submitted from here
  clusters.py watch [ID ...]             block until those jobs finish
  clusters.py logs ID [-n 80]            tail a job's output
  clusters.py fetch ID                   copy a job's results/ back here
  clusters.py cancel ID                  cancel a job this tool submitted

A job is a bash script with one header line describing what it needs:
  #NEEDS gpus=1 hours=0.5 sm=90 vram=24 cpus=8 mem=48 arch=any

Clusters are described in .clusters/sites.toml, looked up from the current
folder upwards, then in ~/.config/cluster-monitor/. It only uses SSH control
sockets that are already logged in. It never opens a new login, so a site whose
session has expired is skipped, not retried.
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import re
import shlex
import subprocess
import sys
import time
import tomllib
from pathlib import Path

UNUSABLE = re.compile(r"down|drain|drng|fail|maint|resv|boot|comp|plnd|\*|@")
FINAL = re.compile(r"COMPLETED|FAILED|CANCELLED|TIMEOUT|OUT_OF_ME|NODE_FAIL|PREEMPTED|BOOT_FAIL|DEADLINE")
NEVER_SYNC = [".git", "__pycache__", ".clusters", ".env*", "*.pem", "*.key", "/results"]

CFG, SITES = {}, {}
PROJECT = LEDGER = None


def load_config():
    global CFG, SITES, PROJECT, LEDGER
    here = Path.cwd()
    home = Path.home() / ".config" / "cluster-monitor" / "sites.toml"
    local = [d / ".clusters" / "sites.toml" for d in (here, *here.parents)]
    named = os.environ.get("CLUSTERS_CONFIG")
    path = next((p for p in ([Path(named)] if named else [*local, home]) if p.is_file()), None)
    if not path:
        sys.exit("No sites.toml found. Copy assets/sites.example.toml to .clusters/sites.toml and edit it.")
    path = path.resolve()
    CFG = tomllib.loads(path.read_text())
    SITES = {n: s for n, s in CFG["site"].items() if s.get("enabled", True)}
    PROJECT = path.parent.parent if path.parent.name == ".clusters" else here
    LEDGER = path.parent / "jobs.jsonl"


class SiteError(Exception):
    pass


def ssh_opts(site):
    sock = Path(site.get("socket", "~/.ssh/cm-{host}_22").format(host=site["host"])).expanduser()
    return ["-o", "BatchMode=yes", "-o", "ControlMaster=no", "-S", str(sock)]


def ssh(name, script, timeout=90):
    site = CFG["site"][name]
    opts = ssh_opts(site)
    alive = subprocess.run(["ssh", *opts, "-O", "check", site["host"]], capture_output=True)
    if alive.returncode:
        raise SiteError("session expired, log in again")
    try:
        r = subprocess.run(["ssh", *opts, site["host"], "bash -l -s"], input=script,
                           capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise SiteError(f"no answer in {timeout} s")
    return r.stdout, r.stderr, r.returncode


def each_site(fn, names):
    """Run fn(name) on all sites at once; return {name: result or SiteError}."""
    def guarded(n):
        try:
            return fn(n)
        except SiteError as e:
            return e
    names = list(names)
    with cf.ThreadPoolExecutor(max(1, len(names))) as ex:
        return dict(zip(names, ex.map(guarded, names)))


def parse_need(path):
    m = re.search(r"^#NEEDS\s+(.*)$", Path(path).read_text(), re.M)
    if not m:
        sys.exit(f"{path}: missing '#NEEDS ...' header")
    need = dict(gpus="0", hours="1", cpus="4", mem="16", vram="0", sm="any", arch="any", site="any")
    given = dict(kv.split("=", 1) for kv in m[1].split())
    if unknown := set(given) - set(need):
        sys.exit(f"{path}: unknown #NEEDS keys {sorted(unknown)}")
    need |= given
    for k in ("gpus", "cpus", "mem", "vram"):
        need[k] = int(need[k])
    need["hours"] = float(need["hours"])
    return need


def fits(pool, site, need):
    def ok(want, have):
        return want == "any" or str(have) in want.split(",")
    if need["gpus"] == 0:
        return pool["gpu"] == "none" and ok(need["arch"], site["arch"])
    return (pool["gpu"] != "none" and ok(need["arch"], site["arch"]) and ok(need["sm"], pool["sm"])
            and pool["vram"] >= need["vram"] and pool["per_node"] >= need["gpus"]
            and pool["max_hours"] >= need["hours"])


def sbatch_flags(pool, need):
    mins = max(1, round(need["hours"] * 60))
    flags = [f"--account={pool['account']}", f"--partition={pool['partition']}", "--nodes=1",
             "--ntasks=1", f"--cpus-per-task={need['cpus']}", f"--mem={need['mem']}G", f"--time={mins}"]
    if need["gpus"]:
        flags.append(pool["gres"].format(n=need["gpus"]))
    return flags


def charge(pool, need):
    """Allocation hours this job costs if it runs to its time limit."""
    units = need["gpus"] or need["cpus"]
    return pool.get("rate", 0) * units * need["hours"]


def parse_balances(text):
    """Read 'account  hours ...' lines, ignoring anything else."""
    return {m[1]: float(m[2]) for m in re.finditer(r"^(\S+)[ \t]+(-?\d+(?:\.\d+)?)\b", text, re.M)}


def balances(name):
    site = CFG["site"][name]
    if not site.get("balance_cmd"):
        return {}
    ours = {p["account"] for p in site["pool"].values()}
    return {a: h for a, h in parse_balances(ssh(name, site["balance_cmd"])[0]).items() if a in ours}


def judge(site, pools, need, out, bal):
    """Turn one site's `sbatch --test-only` answers into ranked rows."""
    now = dt.datetime.fromisoformat(re.search(r"@@now (\S+)", out)[1])
    rows = []
    for key, body in re.findall(r"@@pool (\S+)\n(.*?)(?=@@pool|\Z)", out, re.S):
        p, cost = pools[key], charge(pools[key], need)
        row = dict(pool=key, cost=cost, wait=None, why="")
        m = re.search(r"to start at (\d\S+)", body)
        left = bal.get(p["account"])
        if not m:
            row["why"] = (body.strip().splitlines() or ["no estimate"])[-1][:110]
        elif site.get("balance_cmd") and p.get("rate") and left is None:
            row["why"] = "could not read the balance"
        elif left is not None and left - cost < p.get("reserve", 0):
            row["why"] = f"would leave {left - cost:.0f} h, under the {p.get('reserve', 0)} h reserve"
        else:
            row["wait"] = max(0.0, (dt.datetime.fromisoformat(m[1]) - now).total_seconds() / 3600)
            row["score"] = (row["wait"] + CFG.get("cost_weight", 0) * cost
                            - site.get("prefer_hours", 0) - p.get("prefer_hours", 0))
        rows.append(row)
    return rows


def count_gpus(sinfo, gpu):
    """(unallocated, total) GPUs of one type from `sinfo -N` node lines."""
    total = free = 0
    seen = set()   # a node in two partitions is listed twice
    for f in map(str.split, sinfo.splitlines()):
        have = re.search(rf"gpu:{re.escape(gpu)}:(\d+)", f[1]) if len(f) == 4 else None
        if not have or f[0] in seen:
            continue
        seen.add(f[0])
        total += int(have[1])
        if not UNUSABLE.search(f[3]):
            used = re.search(rf"gpu:{re.escape(gpu)}:(\d+)", f[2])
            free += int(have[1]) - (int(used[1]) if used else 0)
    return free, total


def rank(need):
    def probe(name):
        site = SITES[name]
        pools = {k: p for k, p in site["pool"].items() if fits(p, site, need)}
        if need["site"] not in ("any", name) or not pools:
            return []
        script = "echo @@now $(date +%FT%T)\n" + "".join(
            f"echo @@pool {k}\nsbatch --test-only {shlex.join(sbatch_flags(p, need))} --wrap=true 2>&1\n"
            for k, p in pools.items())
        out, _, _ = ssh(name, script)
        return [dict(r, site=name) for r in judge(site, pools, need, out, balances(name))]
    good, bad = [], []
    for name, res in each_site(probe, SITES).items():
        if isinstance(res, SiteError):
            bad.append(dict(site=name, pool="-", why=str(res)))
        else:
            for r in res:
                (good if r["wait"] is not None else bad).append(r)
    return sorted(good, key=lambda r: r["score"]), bad


def show_rank(good, bad):
    for i, r in enumerate(good):
        print(f"{'->' if i == 0 else '  '} {r['site']:8} {r['pool']:14} starts in ~{r['wait']:5.1f} h   costs up to {r['cost']:.1f} h")
    for r in bad:
        print(f" x {r['site']:8} {r['pool']:14} {r['why']}")


def ledger():
    return [json.loads(line) for line in LEDGER.read_text().splitlines()] if LEDGER.exists() else []


def find(job_id):
    for j in ledger():
        if j["id"] == job_id:
            return j
    sys.exit(f"{job_id} was not submitted by this tool")


def cmd_status(_):
    def probe(name):
        pools = SITES[name]["pool"]
        parts = sorted({p["partition"] for p in pools.values()})
        script = "".join(
            f"echo @@part {q}\nsinfo -h -N -p {q} -O 'NodeHost:40,Gres:90,GresUsed:90,StateCompact:14'\n"
            f"echo @@pending $(squeue -h -t PD -p {q} -o %i | wc -l)\n" for q in parts)
        out, _, _ = ssh(name, script)
        return out, balances(name)
    for name, res in each_site(probe, SITES).items():
        if isinstance(res, SiteError):
            print(f"{name}: {res}")
            continue
        out, bal = res
        print(f"{name}" + "".join(f"   {a}: {b:.0f} h left" for a, b in bal.items()))
        body = dict(re.findall(r"@@part (\S+)\n(.*?)(?=@@part|\Z)", out, re.S))
        for key, p in SITES[name]["pool"].items():
            text = body[p["partition"]]
            pending = re.search(r"@@pending (\d+)", text)[1]
            if p["gpu"] == "none":
                print(f"  {key:14} CPU only{'':23} {pending:>5} jobs waiting")
                continue
            free, total = count_gpus(text, p["gpu"])
            print(f"  {key:14} {free:4} of {total:4} GPUs unallocated {pending:>5} jobs waiting")


def cmd_plan(a):
    show_rank(*rank(parse_need(a.script)))


def cmd_submit(a):
    script = Path(a.script).resolve()
    if not script.is_relative_to(PROJECT):
        sys.exit(f"{script} must be inside {PROJECT}, the folder that gets synced")
    rel = script.relative_to(PROJECT)
    need = parse_need(script)
    good, bad = rank(need)
    show_rank(good, bad)
    if not good:
        sys.exit("No pool can take this job right now.")
    best = good[0]
    if best["wait"] > a.max_wait:
        sys.exit(f"Not submitted: the best wait is {best['wait']:.0f} h, over the {a.max_wait:g} h limit. "
                 "Try later, ask for less time, or pass --max-wait.")
    site, pool = SITES[best["site"]], SITES[best["site"]]["pool"][best["pool"]]
    root = site["root"]
    name = script.stem
    run = f"{root}/runs/{name}-{time.strftime('%m%d-%H%M%S')}"
    _, err, rc = ssh(best["site"], f"mkdir -p {root}/code {run}/results")
    if rc:
        sys.exit(f"Could not create {run}: {err.strip()}")
    skip = [f"--exclude={x}" for x in NEVER_SYNC + CFG.get("exclude", [])]
    subprocess.run(["rsync", "-a", *skip, "--filter=:- .gitignore", "-e", shlex.join(["ssh", *ssh_opts(site)]),
                    f"{PROJECT}/", f"{site['host']}:{root}/code/"], check=True)
    env = f"ALL,CM_ROOT={root},CM_CODE={root}/code,CM_RUN={run},CM_SITE={best['site']},CM_POOL={best['pool']}"
    cmd = ["sbatch", "--parsable", f"--job-name={name}", f"--output={run}/log.txt", f"--chdir={run}",
           f"--export={env}", *sbatch_flags(pool, need), f"{root}/code/{rel}", *a.args]
    out, err, rc = ssh(best["site"], shlex.join(cmd))
    m = re.search(r"^(\d+)(;\S+)?$", out, re.M)
    if rc or not m:
        sys.exit(f"sbatch refused the job: {(err or out).strip()}")
    job = dict(id=m[1], name=name, site=best["site"], pool=best["pool"], run=run,
               args=a.args, submitted=time.strftime("%F %T"), max_cost=best["cost"])
    with LEDGER.open("a") as f:
        f.write(json.dumps(job) + "\n")
    print(f"Submitted {m[1]} to {best['site']}/{best['pool']}; output in {run}")


def states(jobs):
    by_site = {}
    for j in jobs:
        by_site.setdefault(j["site"], []).append(j["id"])
    def probe(name):
        out, _, _ = ssh(name, f"sacct -n -P -X -j {','.join(by_site[name])} -o JobID,State,Elapsed,NodeList")
        return {f[0]: f[1:] for f in (line.split("|") for line in out.splitlines()) if len(f) == 4}
    seen = {}
    for name, res in each_site(probe, by_site).items():
        for i in by_site[name]:
            seen[i] = [f"UNKNOWN ({res})", "", ""] if isinstance(res, SiteError) else res.get(i, ["UNKNOWN", "", ""])
    return seen


def cmd_jobs(_):
    js = ledger()
    st = states(js)
    for j in js:
        s = st[j["id"]]
        print(f"{j['id']:>10} {j['name']:22} {j['site']:8} {j['pool']:14} {s[0]:12} {s[1]:>10} {s[2]}")


def cmd_watch(a):
    js = [find(i) for i in a.ids] if a.ids else ledger()
    last = {}
    while js:
        for i, s in states(js).items():
            if last.get(i) != s[0]:
                last[i] = s[0]
                print(f"{time.strftime('%T')} {i} {next(j['name'] for j in js if j['id'] == i)}: {s[0]} {s[1]}", flush=True)
        js = [j for j in js if not FINAL.search(last[j["id"]])]
        if js:
            time.sleep(a.every)


def cmd_logs(a):
    j = find(a.id)
    print(ssh(j["site"], f"tail -n {a.n} {shlex.quote(j['run'])}/log.txt")[0], end="")


def cmd_fetch(a):
    j = find(a.id)
    site = CFG["site"][j["site"]]
    dest = PROJECT / "results" / f"{j['name']}-{j['id']}"
    dest.mkdir(parents=True, exist_ok=True)
    subprocess.run(["rsync", "-a", "-e", shlex.join(["ssh", *ssh_opts(site)]),
                    f"{site['host']}:{j['run']}/results/", f"{dest}/"], check=True)
    print(dest)


def cmd_cancel(a):
    j = find(a.id)
    out, err, rc = ssh(j["site"], f"scancel {j['id']}")
    print(err.strip() or f"Cancelled {j['id']}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status").set_defaults(fn=cmd_status)
    sub.add_parser("jobs").set_defaults(fn=cmd_jobs)
    p = sub.add_parser("plan"); p.add_argument("script"); p.set_defaults(fn=cmd_plan)
    p = sub.add_parser("submit"); p.add_argument("script"); p.add_argument("args", nargs="*"); p.add_argument("--max-wait", type=float, default=24, help="hours; refuse longer waits (default 24)"); p.set_defaults(fn=cmd_submit)
    p = sub.add_parser("watch"); p.add_argument("ids", nargs="*"); p.add_argument("--every", type=int, default=60); p.set_defaults(fn=cmd_watch)
    p = sub.add_parser("logs"); p.add_argument("id"); p.add_argument("-n", type=int, default=80); p.set_defaults(fn=cmd_logs)
    for name, fn in (("fetch", cmd_fetch), ("cancel", cmd_cancel)):
        p = sub.add_parser(name); p.add_argument("id"); p.set_defaults(fn=fn)
    a = ap.parse_args()
    load_config()
    a.fn(a)


if __name__ == "__main__":
    main()
