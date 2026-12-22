#!/bin/bash
# Creates the benchmark VM, its result storage, and the VM's right to upload results and stop itself. Billing starts here.
set -euo pipefail
cd "$(dirname "$0")"; . ./vm.env
az account set --subscription "$SUBSCRIPTION"
az group create -n "$RG" -l "$LOCATION" -o none
az vm create -g "$RG" -n "$VM" -l "$LOCATION" --image Ubuntu2404 --size Standard_D4ds_v4 --admin-username tune \
  --generate-ssh-keys --os-disk-size-gb 30 --storage-sku Premium_LRS --public-ip-sku Standard --nsg-rule NONE -o none
az vm auto-shutdown -g "$RG" -n "$VM" --time 2200 -o none
az storage account create -g "$RG" -n "$STORAGE" -l "$LOCATION" --sku Standard_LRS --kind StorageV2 --min-tls-version TLS1_2 --allow-blob-public-access false -o none
az storage container-rm create -g "$RG" --storage-account "$STORAGE" -n results -o none

scope="/subscriptions/$SUBSCRIPTION/resourceGroups/$RG"
principal=$(az vm identity assign -g "$RG" -n "$VM" --query systemAssignedIdentity -o tsv)
az role assignment create --assignee-object-id "$principal" --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" --scope "$scope/providers/Microsoft.Storage/storageAccounts/$STORAGE/blobServices/default/containers/results" -o none
az role definition create -o none --role-definition "{\"Name\":\"$VM-deallocate\",\"Description\":\"Deallocate the benchmark VM\",\"Actions\":[\"Microsoft.Compute/virtualMachines/deallocate/action\"],\"AssignableScopes\":[\"$scope\"]}"
for _ in 1 2 3 4 5 6; do # a new role definition takes a while to become assignable
  az role assignment create --assignee-object-id "$principal" --assignee-principal-type ServicePrincipal \
    --role "$VM-deallocate" --scope "$scope/providers/Microsoft.Compute/virtualMachines/$VM" -o none && exit 0
  sleep 30
done
echo "the VM cannot stop itself yet: assign the $VM-deallocate role before launching a campaign" >&2; exit 1
