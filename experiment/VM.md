# The benchmark VM

Every run that feeds a claim runs on one Azure VM (EXPERIMENT.md §9).

| | |
|---|---|
| Size | `Standard_D4ds_v4`: 4 vCPU (2 cores, Xeon Platinum 8370C), 15 GiB RAM |
| Data disk | the VM's local 147 GB temp disk, ext4, mounted at `/mnt` |
| System | Ubuntu 24.04, kernel 7.0.0-azure |
| Region | koreacentral |
| Cost | about $0.28 per hour running; about $10 per month for the disk and IP while deallocated |

Any Linux machine with a local SSD works, but its numbers stand alone: recalibrate and don't mix them with these.

## Set up once

Needs the Azure CLI, signed in (`az login`), and Bash. **`create.sh` starts billing.**

```bash
cp experiment/vm/vm.env.example experiment/vm/vm.env   # then fill it in
bash experiment/vm/create.sh
```

It creates the VM with no inbound ports open, a private storage container for results, and a role that lets the VM upload results and stop itself, nothing more.

## Run a campaign

Push the code first: the VM checks out the branch or commit from GitHub.

```bash
bash experiment/vm/launch.sh tune 'experiment/bin/phase0 plan --campaign experiment/runs/cal-0a --stages 0a && experiment/bin/phase0 run --campaign experiment/runs/cal-0a --data-root /mnt/mikyu'
```

This starts the VM and runs the command detached, so your machine can disconnect. `campaign.sh` uploads the results every 30 minutes and at the end, then deallocates the VM, whether the command succeeded or failed.

Keep a calibration and the runs that depend on it in **one** command. Each start may land on a different physical host, and the temp disk is wiped.

The pilot (§10) calibrates, picks the disturbed load, then runs S, GA, F and R, in one session of about an hour. `bash -e` stops it at the first failure, including a load check that finds no fitting load:

```bash
bash experiment/vm/launch.sh tune 'P=experiment/bin/phase0; R=experiment/runs; D="--data-root /mnt/mikyu"
$P plan --campaign $R/pilot2-0a --stages 0a
$P run --campaign $R/pilot2-0a $D
$P plan --campaign $R/pilot2-cal --stages 0b,load --noise-reps 5 --null-reps 0 --capacity-from $R/pilot2-0a
$P run --campaign $R/pilot2-cal $D
$P plan --campaign $R/pilot2 --stages grid --capacity-from $R/pilot2-0a --targets-from $R/pilot2-cal --disturbed-from $R/pilot2-cal
$P run --campaign $R/pilot2 $D'
```

The grid (§10) does the same, holds every setting still for the settings map, then runs all 8 arms on steady and step: about 7 hours and $2. Start it no later than 13:00 UTC, or just after 22:00, so the daily shutdown can't cut it short. `run` tries a step's failed runs once more; a map that still lacks a setting doesn't stop the grid, because the analysis uses the nearest one:

```bash
bash experiment/vm/launch.sh tune 'P=experiment/bin/phase0; R=experiment/runs; D="--data-root /mnt/mikyu"
run() { $P run --campaign $R/$1 $D || $P run --campaign $R/$1 $D; }
$P plan --campaign $R/grid1-0a --stages 0a
run grid1-0a
$P plan --campaign $R/grid1-cal --stages 0b,load --noise-reps 5 --null-reps 0 --capacity-from $R/grid1-0a
run grid1-cal
FROM="--capacity-from $R/grid1-0a --targets-from $R/grid1-cal --disturbed-from $R/grid1-cal"
$P plan --campaign $R/grid1-map --stages map $FROM
run grid1-map || true
$P plan --campaign $R/grid1 --stages grid --arms S,N,F,R,GA,GT,LA,LT --conditions steady,step --grid-reps 5 $FROM
run grid1'
```

Check on it, and fetch the results:

```bash
az vm get-instance-view -g mikyu-tune -n mikyu-vm --query "instanceView.statuses[1].displayStatus" -o tsv
az storage blob list --account-name <storage> -c results --auth-mode key --query "[].name" -o tsv
az storage blob download --account-name <storage> -c results --auth-mode key -n <name>.tgz -f <name>.tgz
```

## Costs to watch

- **Check that the status is `VM deallocated` after every campaign.** A VM that is only "stopped" still bills. To stop it by hand: `az vm deallocate -g mikyu-tune -n mikyu-vm`.
- **A daily shutdown at 22:00 UTC is the backstop.** It also kills a campaign that is still running, so start long grids just after it.
- If `launch.sh` prints an error, the campaign may not have started, and nothing will stop the VM for you.

The pilot ran through these scripts: 55 minutes, about $0.25. Its campaign names (`pilot2-*`) are taken, so a rerun needs new ones.
