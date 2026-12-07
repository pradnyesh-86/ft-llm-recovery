# Windows entry point: runs ./run.sh inside WSL (Windows Subsystem for Linux), with the same commands.
#   .\run.ps1 <command>     e.g. .\run.ps1 all
param(
    [Parameter(Position = 0)][string]$Command = "help",
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$Rest = @()
)
$ErrorActionPreference = "Stop"

if (-not (Get-Command wsl.exe -ErrorAction SilentlyContinue)) {
    throw "WSL is required. Install it with 'wsl --install', restart Windows, then run this script again."
}
$distros = (wsl.exe --list --quiet) -replace "`0", "" | Where-Object { $_.Trim() -ne "" }
if (-not $distros) {
    throw "No WSL Linux distribution is installed. Run 'wsl --install -d Ubuntu' first."
}
wsl.exe --cd "$PSScriptRoot" bash ./run.sh $Command @Rest
exit $LASTEXITCODE
