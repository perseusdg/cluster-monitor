---
name: cluster-monitor
description: Check GPU availability, queue depth and remaining allocation across several Slurm clusters, then submit a job to the one likely to start it soonest. Use when the user wants to run, submit, monitor, fetch or cancel work on Slurm/HPC clusters, asks which cluster has free GPUs, or asks how long a job would wait.
---

# Cluster monitor

One script, `scripts/clusters.py` in this skill's folder. It needs Python 3.11+, `ssh` and `rsync`, nothing else.
Run it from inside the user's project.

## Workflow

1. `clusters.py status` shows unallocated GPUs, jobs waiting and allocation balances.
2. Write a job script with a `#NEEDS` header (below) somewhere inside the project.
3. `clusters.py plan job.sh` ranks the pools that could run it. It submits nothing.
4. `clusters.py submit job.sh -- arg1 arg2` syncs the project and submits to the top pool.
5. Run `clusters.py watch ID` in the background. It returns when the job ends.
6. `clusters.py logs ID`, then `clusters.py fetch ID` to copy the job's `results/` to `results/<name>-<id>/`.

`clusters.py jobs` lists everything submitted from this project. `clusters.py cancel ID` cancels one of them.

## Job scripts

```bash
#!/bin/bash
#NEEDS gpus=1 hours=0.5 vram=24 cpus=8 mem=48
set -euo pipefail
cd "$CM_CODE"                       # the synced project
python train.py --out "$CM_RUN/results"
```

| Key | Meaning | Default |
|---|---|---|
| `gpus` | GPUs on one node; 0 means a CPU pool | 0 |
| `hours` | time limit | 1 |
| `cpus`, `mem` | cores and GB of memory for the job | 4, 16 |
| `vram` | smallest acceptable GPU memory in GB | 0 |
| `sm` | GPU generations, such as `90` or `89,90` | any |
| `arch` | `x86_64` or `aarch64` | any |
| `site` | force one cluster | any |

Jobs get `CM_ROOT` (the site's folder), `CM_CODE`, `CM_RUN`, `CM_SITE` and `CM_POOL`.

## Rules

- Ask for the time the job really needs. Short jobs fit into gaps and reach the short interactive queues.
- Unallocated GPUs are not necessarily available: they may be held for a bigger job. Trust `plan` over `status`.
- `plan` uses Slurm's own start estimate. It assumes running jobs use their whole time limit, so waits are often shorter.
- `submit` refuses if the best wait is over 24 hours. Change it with `--max-wait HOURS` before the script name.
- "job submit limit" usually means the queue allows one job at a time. Wait for the running one, then submit again.
- "session expired" means the user must log in again. Never try to log in for them.
- Balances may be shared with a group. Tell the user before submitting work that costs a noticeable share.
- Do not raise or remove a `reserve` to get a job through. Ask the user.

## First-time setup

If the script reports no `sites.toml`, copy `assets/sites.example.toml` to `.clusters/sites.toml` in the project and
fill it in with the user. `references/config.md` explains each field and which Slurm commands give the values.
Keep `.clusters/` out of version control: it holds usernames and account names.
