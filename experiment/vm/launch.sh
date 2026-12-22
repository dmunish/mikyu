#!/bin/bash
# launch.sh <branch or commit> '<command>': starts the VM and runs the command there as a detached campaign that ends by deallocating the VM.
set -euo pipefail
[ $# = 2 ] || { echo "usage: launch.sh <branch or commit> '<command>'" >&2; exit 2; }
cd "$(dirname "$0")"; . ./vm.env
export MSYS_NO_PATHCONV=1 # Git Bash would rewrite /home/tune
az vm start -g "$RG" -n "$VM" -o none
script=$(mktemp); trap 'rm -f "$script"' EXIT
cat > "$script" <<EOF
set -e
export PATH=\$PATH:/snap/bin
command -v go >/dev/null || snap install go --classic
echo $(base64 -w0 < vm.env) | base64 -d | tr -d '\r' > /home/tune/vm.env
echo $(printf %s "$2" | base64 -w0) | base64 -d > /home/tune/command
mkdir -p /mnt/mikyu && chown tune:tune /mnt/mikyu   # the temp disk is wiped by every deallocation
sudo -u tune -H bash -ec '[ -d ~/mikyu ] || git clone -q https://github.com/dmunish/mikyu.git ~/mikyu; cd ~/mikyu; git fetch -q origin; git checkout -qf --detach origin/$1 2>/dev/null || git checkout -qf --detach $1; git log --oneline -1'
systemctl reset-failed campaign 2>/dev/null || true
systemd-run --unit=campaign --uid=tune -E HOME=/home/tune -p StandardOutput=append:/home/tune/campaign.log -p StandardError=append:/home/tune/campaign.log \
  bash -c 'exec bash /home/tune/mikyu/experiment/vm/campaign.sh "\$(cat /home/tune/command)"'
EOF
command -v cygpath >/dev/null && path=$(cygpath -w "$script") || path=$script
az vm run-command invoke -g "$RG" -n "$VM" --command-id RunShellScript --scripts @"$path" --query "value[0].message" -o tsv
echo "launched; if the output above shows an error, stop the VM: az vm deallocate -g $RG -n $VM"
