# Single-core throughput benchmark for mini-redis on Windows.
#
# Starts the release server pinned to one CPU (default CPU 0, see -ServerCore) with a
# single-threaded Tokio runtime, then runs examples/bench_client pinned to the
# remaining CPUs so client work does not steal the server's core.
#
# Usage: powershell -File scripts/bench.ps1 [-Server path\to\mini-redis.exe] [-Port 6390] [-ServerArgs "--threads 1"]
param(
    [string]$Server = "target\release\mini-redis.exe",
    [int]$Port = 6390,
    [string]$ServerArgs = "--threads 1",
    [int]$Requests = 200000,
    [int[]]$Pipelines = @(1, 16),
    [int]$Clients = 50,
    [int]$ServerCore = 0,
    [string]$Tests = "ping,set,get",
    # Extra CPUs to keep the client off, e.g. 2 = CPU 1 (the hyperthread
    # sibling of CPU 0 on Intel hybrid parts).
    [int64]$ClientExcludeMask = 0
)
$ErrorActionPreference = "Stop"
$client = "target\release\examples\bench_client.exe"
$cpuCount = [Environment]::ProcessorCount
$serverMask = [int64]1 -shl $ServerCore
$otherCores = ([int64]([math]::Pow(2, $cpuCount) - 1) -bxor $serverMask) -band (-bnot $ClientExcludeMask)

$proc = Start-Process -FilePath $Server -ArgumentList "--bind-address 127.0.0.1:$Port --max-keys 1000000 $ServerArgs" -PassThru -WindowStyle Hidden
try {
    $proc.ProcessorAffinity = [IntPtr]$serverMask
    Start-Sleep -Milliseconds 500
    foreach ($p in $Pipelines) {
        $bench = Start-Process -FilePath $client -ArgumentList "--port $Port -c $Clients -n $Requests -P $p -t $Tests" -PassThru -NoNewWindow -RedirectStandardOutput "bench-out.tmp"
        $bench.ProcessorAffinity = [IntPtr]$otherCores
        $cpuBefore = $proc.TotalProcessorTime
        $wallBefore = Get-Date
        $bench.WaitForExit()
        $proc.Refresh()
        $busy = ($proc.TotalProcessorTime - $cpuBefore).TotalSeconds / ((Get-Date) - $wallBefore).TotalSeconds
        Get-Content "bench-out.tmp"
        "server CPU utilisation during this run: {0:P0} of one core" -f $busy
        Remove-Item "bench-out.tmp"
    }
}
finally {
    Stop-Process -Id $proc.Id -Force
}
