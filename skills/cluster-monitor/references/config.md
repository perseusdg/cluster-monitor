# Configuring sites.toml

Lookup order: `$CLUSTERS_CONFIG`, then `.clusters/sites.toml` in the current folder or any parent, then
`~/.config/cluster-monitor/sites.toml`. The folder holding `.clusters/` is what gets synced to a cluster.

## Logging in

The tool reuses a login the user has already made and never opens one. To start a session that stays open:

```bash
ssh -fNM -o ControlPersist=yes -S ~/.ssh/cm-USER@HOST_22 USER@HOST
```

If the user's SSH config already sets a `ControlPath`, put that path in the site's `socket` field.

## Top level

| Field | Meaning |
|---|---|
| `cost_weight` | hours of extra waiting worth accepting to save one allocation hour |
| `exclude` | extra rsync exclude patterns |

Always excluded: `.git`, `__pycache__`, `.clusters`, `.env*`, `*.pem`, `*.key`, top-level `results/`, and anything in `.gitignore`.

## `[site.NAME]`

| Field | Meaning |
|---|---|
| `host` | `user@login.host` |
| `socket` | control socket path; `{host}` is filled in. Default `~/.ssh/cm-{host}_22` |
| `root` | folder on the cluster for synced code and runs; use project or scratch space |
| `arch` | from `uname -m` on a compute node |
| `prefer_hours` | treat this site as if it started this many hours sooner |
| `balance_cmd` | command printing lines of `account  hours-left`, if the site has one |
| `enabled` | `false` to skip the site |

## `[site.NAME.pool.NAME]`

| Field | Where to find it |
|---|---|
| `partition` | `sinfo -s`; a comma list is allowed |
| `account` | `sacctmgr -nP show assoc user=$USER format=account,partition` |
| `gpu` | the type in `sinfo -o "%P %G"`, or `"none"` for a CPU pool |
| `gres` | the flag the site expects; `{n}` is the GPU count |
| `sm` | GPU generation: 80 A100, 86 A40, 89 L40S/RTX 40, 90 H100/H200/GH200, 120 RTX 50 |
| `vram`, `per_node` | GB per GPU, and GPUs one job may use on a node |
| `max_hours` | `MaxTime` in `scontrol show partition NAME` |
| `rate` | allocation hours per GPU-hour (per core-hour for CPU pools), from `TRESBillingWeights` |
| `reserve` | never let a job take the balance below this |
| `prefer_hours` | same as the site field, for one pool |

List short interactive partitions as separate pools with their real `rate` and `max_hours`. They often start far sooner.

## Ranking

    score = estimated wait + cost_weight * allocation hours - prefer_hours

The lowest score wins. The estimate comes from `sbatch --test-only`, which submits nothing.
