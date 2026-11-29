<#
.SYNOPSIS
  Lancement automatise de la demo pipeline-rto sur OpenShift Local (CRC).

.DESCRIPTION
  1. Demarre la VM CRC si elle est arretee.
  2. Attend que l'API OpenShift reponde (kubeconfig admin de CRC, aucun mot de passe).
  3. Deploie la pile via start.sh (bash de Git for Windows), simulateur active.
  4. Verifie /healthz de la console, affiche les URL et ouvre la console.

.PARAMETER NoSim
  Ne demarre pas le simulateur (il pourra etre lance depuis la console).
.PARAMETER NoBrowser
  N'ouvre pas le navigateur.
.PARAMETER Clean
  Execute reset.sh --yes avant le deploiement (repart d'une base propre).

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\launch.ps1
#>
[CmdletBinding()]
param(
    [switch]$NoSim,
    [switch]$NoBrowser,
    [switch]$Clean
)

# Les commandes natives (oc, crc) ecrivent sur stderr : on controle $LASTEXITCODE nous-memes.
$ErrorActionPreference = 'Continue'
$Namespace = 'pipeline-rto'
$Root      = $PSScriptRoot

function Step($msg) { Write-Host ""; Write-Host "==> $msg" -ForegroundColor Cyan }
function Info($msg) { Write-Host "    $msg" }
function Fail($msg) { Write-Host ""; Write-Host "ERREUR : $msg" -ForegroundColor Red; exit 1 }

# --- Prerequis ---------------------------------------------------------------
Step 'Verification des prerequis'

$crc = (Get-Command crc -ErrorAction SilentlyContinue).Source
if (-not $crc) { $crc = 'C:\Program Files\Red Hat OpenShift Local\crc.exe' }
if (-not (Test-Path $crc)) { Fail "crc introuvable. Installer OpenShift Local." }

$oc = (Get-Command oc -ErrorAction SilentlyContinue).Source
if (-not $oc) { $oc = Join-Path $env:USERPROFILE '.crc\bin\oc\oc.exe' }
if (-not (Test-Path $oc)) { Fail "oc introuvable (attendu : $oc)." }

$bash = 'C:\Program Files\Git\bin\bash.exe'
if (-not (Test-Path $bash)) {
    $gitCmd = (Get-Command git -ErrorAction SilentlyContinue).Source
    if ($gitCmd) { $bash = Join-Path (Split-Path (Split-Path $gitCmd)) 'bin\bash.exe' }
}
if (-not (Test-Path $bash)) { Fail "bash introuvable. Installer Git for Windows (fournit bash)." }

$kubeconfig = Join-Path $env:USERPROFILE '.crc\machines\crc\kubeconfig'
Info "crc     : $crc"
Info "oc      : $oc"
Info "bash    : $bash"

# --- 1. VM CRC ---------------------------------------------------------------
Step 'Etat de OpenShift Local'
$state = $null
try { $state = (& $crc status -o json 2>$null | ConvertFrom-Json) } catch { }
if (-not $state) { Fail "Impossible de lire l'etat de CRC. Lancer 'crc setup' puis 'crc start' une premiere fois." }

Info "VM : $($state.crcStatus)   OpenShift : $($state.openshiftStatus)"
if ($state.crcStatus -ne 'Running') {
    Step 'Demarrage de CRC (plusieurs minutes)'
    & $crc start
    if ($LASTEXITCODE -ne 0) { Fail "crc start a echoue (code $LASTEXITCODE)." }
}

# --- 2. Acces au cluster -----------------------------------------------------
if (-not (Test-Path $kubeconfig)) { Fail "kubeconfig CRC introuvable : $kubeconfig" }
$env:KUBECONFIG = ($kubeconfig -replace '\\', '/')
$env:PATH       = (Split-Path $oc) + ';' + $env:PATH

Step "Attente de l'API OpenShift (max 15 min)"
$deadline = (Get-Date).AddMinutes(15)
$ready = $false
while ((Get-Date) -lt $deadline) {
    & $oc get --raw /readyz 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Info 'API pas encore prete ...'
    Start-Sleep -Seconds 15
}
if (-not $ready) { Fail "L'API OpenShift ne repond pas apres 15 min. Essayer : crc stop ; crc start" }
Info ("Connecte en tant que : " + (& $oc whoami 2>$null))

# --- 3. Deploiement ----------------------------------------------------------
Set-Location $Root

if ($Clean) {
    Step 'Nettoyage (reset.sh --yes)'
    & $bash ./reset.sh --yes
    if ($LASTEXITCODE -ne 0) { Fail "reset.sh a echoue (code $LASTEXITCODE)." }
}

Step 'Deploiement de la pile (start.sh, environ 8 a 12 min)'
$startArgs = @()
if (-not $NoSim) { $startArgs += '--sim' }
& $bash ./start.sh @startArgs
if ($LASTEXITCODE -ne 0) { Fail "start.sh a echoue (code $LASTEXITCODE). Voir ./status.sh" }

# --- 4. Verification et URL --------------------------------------------------
$consoleHost = (& $oc get route operator-console -n $Namespace -o jsonpath='{.spec.host}' 2>$null)
$flinkHost   = (& $oc get route flink-ui         -n $Namespace -o jsonpath='{.spec.host}' 2>$null)
if (-not $consoleHost) { Fail "Route operator-console introuvable dans le namespace $Namespace." }

$consoleUrl = "https://$consoleHost"
Step 'Verification de la console'
# Certificat de la Route CRC auto-signe : -k uniquement pour ce test local.
$code = (& curl.exe -sk -o NUL -w '%{http_code}' --max-time 15 "$consoleUrl/healthz")
if ($code -eq '200') { Info "GET /healthz -> 200 OK" }
else { Write-Host "    ATTENTION : /healthz a repondu '$code' (la console demarre peut-etre encore)." -ForegroundColor Yellow }

Write-Host ""
Write-Host "============================================================" -ForegroundColor Green
Write-Host " pipeline-rto pret" -ForegroundColor Green
Write-Host "============================================================" -ForegroundColor Green
Write-Host "  Console (URL de test) : $consoleUrl"
Write-Host "  Sante                 : $consoleUrl/healthz"
Write-Host "  Etat JSON             : $consoleUrl/api/state"
Write-Host "  Metriques             : $consoleUrl/metrics"
if ($flinkHost) { Write-Host "  Interface Flink       : https://$flinkHost" }
Write-Host ""
Write-Host "  Statut      : ./status.sh"
Write-Host "  Simulateur  : ./sim.sh start | stop | status"
Write-Host "  Arret propre: ./reset.sh"
Write-Host ""

if (-not $NoBrowser) { Start-Process $consoleUrl }
exit 0
