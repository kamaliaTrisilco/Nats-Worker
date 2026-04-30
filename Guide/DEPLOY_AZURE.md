# =============================================
# Azure Deployment Guide - Sabah-Pay NATS Worker
# =============================================

# 1. Login to Azure & Container Registry
az login
az acr login --name universo

# 2. Build and tag Docker image
# Note: Ensure you are in the root directory (u:\Git\Sabah-Pay\NATS-Worker)
docker build -t sabah-pay-worker:latest .
docker tag sabah-pay-worker:latest universo.azurecr.io/sabah-pay-worker:v1

# 3. Push to Azure Container Registry
docker push universo.azurecr.io/sabah-pay-worker:v1

# 4. Create/Update Web App for Containers
# NOTE: Workers don't usually expose a port, but Azure Web Apps expect one.
# We set WEBSITES_PORT=3000 as a placeholder if needed.
az webapp config appsettings set `
  --name sabah-pay-worker `
  --resource-group universo `
  --settings "WEBSITES_PORT=3000" "NODE_ENV=production"

# 5. Update Web App Container Image
az webapp config container set `
  --name sabah-pay-worker `
  --resource-group universo `
  --container-image-name universo.azurecr.io/sabah-pay-worker:v1

# =============================================
# 🟢 Batch Upload Environment Variables
# =============================================
# Save this section as: upload-worker-env.ps1

$envFile = ".env.production" # Point to your real production secrets
$appName = "sabah-pay-worker"
$resourceGroup = "universo"
$batchSize = 50 

$allSettings = @()
Get-Content $envFile -Encoding UTF8 | ForEach-Object {
    if ($_ -match "^([^#][^=]+)=(.*)$") {
        $key = $matches[1].Trim()
        $value = $matches[2].Trim()
        $value = $value -replace '"', '\"'
        $allSettings += "$key=$value"
    }
}

Write-Host "Total settings to upload: $($allSettings.Count)"

for ($i = 0; $i -lt $allSettings.Count; $i += $batchSize) {
    $batch = $allSettings[$i..([Math]::Min($i + $batchSize - 1, $allSettings.Count - 1))]
    az webapp config appsettings set --name $appName --resource-group $resourceGroup --settings $batch --output none
    Write-Host "Uploaded batch $($i/$batchSize + 1)"
}

# =============================================
# Quick Management Commands
# =============================================

# View Logs (Critical for debugging workers)
az webapp log tail --name sabah-pay-worker --resource-group universo

# Restart Worker
az webapp restart --name sabah-pay-worker --resource-group universo

# Check NATS Connectivity (via logs)
# az webapp log tail will show "Connected to NATS at..."
