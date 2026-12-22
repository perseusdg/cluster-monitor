# cluster-monitor

Shows which of your Slurm clusters has room, and sends each job to the one likely to start it soonest.
It is one Python file with no dependencies, packaged as a skill for Claude Code and Codex. You can also run it by hand.

```
$ clusters.py plan jobs/bench.sh
-> alpha    a100-short     starts in ~  0.8 h   costs up to 1.0 h
   alpha    a100           starts in ~ 31.5 h   costs up to 0.5 h
   beta     h100           starts in ~177.2 h   costs up to 0.0 h
 x gamma    -              session expired, log in again
```

- **Ranks by Slurm's own estimate.** It asks `sbatch --test-only` on every cluster at once, then weighs the wait
  against allocation cost and your preferences.
- **Protects your allocation.** Each pool can have a reserve that no job may dip into.
- **Never logs in.** It reuses SSH control sockets you already opened, so it never triggers a password or 2FA prompt.
- **Only touches its own jobs.** It can only cancel or fetch jobs it submitted.

## Install

Needs Python 3.11+, `ssh` and `rsync` on your machine, and Slurm on the clusters.

**Claude Code**

```bash
claude plugin marketplace add perseusdg/cluster-monitor
claude plugin install cluster-monitor@cluster-monitor
```

**Codex** (this folder also works for Claude Code if you link it into `~/.claude/skills`)

```bash
git clone https://github.com/perseusdg/cluster-monitor ~/.local/share/cluster-monitor
mkdir -p ~/.agents/skills
ln -s ~/.local/share/cluster-monitor/skills/cluster-monitor ~/.agents/skills/cluster-monitor
```

## Set up

1. In your project, copy [sites.example.toml](skills/cluster-monitor/assets/sites.example.toml) to
   `.clusters/sites.toml` and fill in your clusters. The [field guide](skills/cluster-monitor/references/config.md)
   says which Slurm command gives each value.
2. Add `.clusters/` to your `.gitignore`. It holds your usernames and account names.
3. Log in to each cluster once with a session that stays open:
   ```bash
   ssh -fNM -o ControlPersist=yes -S ~/.ssh/cm-USER@HOST_22 USER@HOST
   ```

Then ask your agent to "check which cluster is free and run this", or use the commands in
[SKILL.md](skills/cluster-monitor/SKILL.md).

## Limits

- Slurm's start estimates assume every running job uses its full time limit, so real waits are often shorter.
- One node per job.
- A job is submitted to one cluster and stays there. It is not moved if another frees up first.

## Tests

```bash
python3 -m unittest discover tests
```

They run offline against a fake cluster. MIT licensed.
