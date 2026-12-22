#!/bin/bash
# On the VM. upload.sh <name>.tgz stores experiment/runs and the campaign log; upload.sh deallocate stops the VM and its compute billing.
. /home/tune/vm.env
token() { curl -sf -H Metadata:true "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=$1" | python3 -c 'import json,sys;print(json.load(sys.stdin)["access_token"])'; }
if [ "$1" = deallocate ]; then
  curl -sf -X POST -H "Authorization: Bearer $(token https://management.azure.com/)" -H "Content-Length: 0" \
    "https://management.azure.com/subscriptions/$SUBSCRIPTION/resourceGroups/$RG/providers/Microsoft.Compute/virtualMachines/$VM/deallocate?api-version=2024-07-01" && echo "deallocate requested"
  exit
fi
tgz=$(mktemp); trap 'rm -f "$tgz"' EXIT
tar czf "$tgz" --warning=no-file-changed -C /home/tune campaign.log -C /home/tune/mikyu/experiment runs
code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT -H "Authorization: Bearer $(token https://storage.azure.com/)" \
  -H "x-ms-version: 2021-08-06" -H "x-ms-blob-type: BlockBlob" --upload-file "$tgz" "https://$STORAGE.blob.core.windows.net/results/$1")
echo "upload $1: HTTP $code, $(stat -c %s "$tgz") bytes"
[ "$code" = 201 ]
