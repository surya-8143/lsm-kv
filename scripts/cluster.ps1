<#
.SYNOPSIS
Runs a three-node LSM-KV cluster on this machine, to try replication and failover.

.DESCRIPTION
Node N serves Redis clients on 127.0.0.1:638N and talks Raft on port 700N. It keeps its data in
data\cluster\nN and logs to cluster-logs\nN.log. Build the jar first:

    .\mvnw.cmd -B -DskipTests package

Commands:

    .\scripts\cluster.ps1 start        start every node that isn't running
    .\scripts\cluster.ps1 start 2      start node 2 alone (after a kill: it catches up)
    .\scripts\cluster.ps1 status       each node's role, term, leader and applied index
    .\scripts\cluster.ps1 kill 2       kill node 2 at once, as a crash would
    .\scripts\cluster.ps1 stop         kill every node

Works in Windows PowerShell 5.1 and PowerShell 7.
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('start', 'status', 'kill', 'stop')]
    [string] $Command,

    [Parameter(Position = 1)]
    [ValidateRange(0, 3)]
    [int] $Id = 0
)

$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
$Logs = Join-Path $Root 'cluster-logs'
$Data = Join-Path (Join-Path $Root 'data') 'cluster'
$Ids = @(1, 2, 3)
$Peers = ($Ids | ForEach-Object { "$_=127.0.0.1:$(7000 + $_)/$(6380 + $_)" }) -join ','

function Get-Jar {
    $target = Join-Path (Join-Path $Root 'core') 'target'
    $jar = Get-ChildItem -Path $target -Filter 'lsm-kv-core-*.jar' -ErrorAction SilentlyContinue |
        Where-Object { $_.Name -notmatch 'sources|javadoc|tests' } | Select-Object -First 1
    if (-not $jar) {
        throw "No jar in core\target. Build it first: .\mvnw.cmd -B -DskipTests package"
    }
    return $jar.FullName
}

function Get-Java {
    if ($env:JAVA_HOME) {
        return Join-Path (Join-Path $env:JAVA_HOME 'bin') 'java.exe'
    }
    return 'java'
}

function Get-NodeProcess([int] $Node) {
    $pidFile = Join-Path $Logs "n$Node.pid"
    if (-not (Test-Path $pidFile)) {
        return $null
    }
    $p = Get-Process -Id ([int] (Get-Content $pidFile)) -ErrorAction SilentlyContinue
    if ($p -and $p.ProcessName -like 'java*') {
        return $p
    }
    return $null
}

function Format-Arg([string] $Value) {
    if ($Value -match '\s') {
        return '"' + $Value + '"'
    }
    return $Value
}

function Start-Node([int] $Node) {
    if (Get-NodeProcess $Node) {
        Write-Host "node $Node is already running"
        return
    }
    $dir = Join-Path $Data "n$Node"
    New-Item -ItemType Directory -Force -Path $Logs, $dir | Out-Null
    $javaArgs = @('-jar', (Get-Jar), 'node', '--id', "$Node", '--peers', $Peers, '--dir', $dir) |
        ForEach-Object { Format-Arg $_ }
    $p = Start-Process -FilePath (Get-Java) -ArgumentList $javaArgs -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput (Join-Path $Logs "n$Node.out") -RedirectStandardError (Join-Path $Logs "n$Node.log")
    Set-Content -Path (Join-Path $Logs "n$Node.pid") -Value $p.Id
    Write-Host "node $Node started (pid $($p.Id)): clients on 127.0.0.1:$(6380 + $Node), log cluster-logs\n$Node.log"
}

function Stop-Node([int] $Node) {
    $p = Get-NodeProcess $Node
    if (-not $p) {
        Write-Host "node $Node is not running"
        return
    }
    Stop-Process -Id $p.Id -Force
    Remove-Item -Path (Join-Path $Logs "n$Node.pid") -ErrorAction SilentlyContinue
    Write-Host "node $Node killed (pid $($p.Id))"
}

# Sends INFO cluster over a plain socket (no redis-cli needed) and parses the reply's fields.
function Get-ClusterInfo([int] $Port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $client.ReceiveTimeout = 1000
        $client.SendTimeout = 1000
        $client.Connect('127.0.0.1', $Port)
        $stream = $client.GetStream()
        $request = [Text.Encoding]::ASCII.GetBytes("*2`r`n`$4`r`nINFO`r`n`$7`r`ncluster`r`n")
        $stream.Write($request, 0, $request.Length)
        $reader = New-Object System.IO.StreamReader($stream, [Text.Encoding]::ASCII)
        $header = $reader.ReadLine()
        if (-not $header -or -not $header.StartsWith('$')) {
            return $null
        }
        $length = [int] $header.Substring(1)
        $buffer = New-Object char[] $length
        $read = 0
        while ($read -lt $length) {
            $n = $reader.Read($buffer, $read, $length - $read)
            if ($n -le 0) { break }
            $read += $n
        }
        $fields = @{}
        foreach ($line in ((-join $buffer) -split "`r`n")) {
            $i = $line.IndexOf(':')
            if ($i -gt 0) {
                $fields[$line.Substring(0, $i)] = $line.Substring($i + 1)
            }
        }
        return $fields
    } catch {
        return $null
    } finally {
        $client.Close()
    }
}

function Show-Status {
    $rows = foreach ($n in $Ids) {
        $p = Get-NodeProcess $n
        $info = $null
        if ($p) {
            $info = Get-ClusterInfo (6380 + $n)
        }
        if ($info) {
            [pscustomobject] @{
                node = $n; pid = $p.Id; client = "127.0.0.1:$(6380 + $n)"; role = $info['role']; term = $info['term']
                leader = $info['leader']; commit = $info['commit_index']; applied = $info['last_applied']
            }
        } else {
            $state = if ($p) { 'not answering' } else { 'down' }
            [pscustomobject] @{
                node = $n; pid = $(if ($p) { $p.Id } else { '' }); client = "127.0.0.1:$(6380 + $n)"; role = $state
                term = ''; leader = ''; commit = ''; applied = ''
            }
        }
    }
    $rows | Format-Table -AutoSize
}

switch ($Command) {
    'start' {
        if ($Id -ne 0) { Start-Node $Id } else { foreach ($n in $Ids) { Start-Node $n } }
    }
    'kill' {
        if ($Id -eq 0) { throw 'kill needs a node id: .\scripts\cluster.ps1 kill 2' }
        Stop-Node $Id
    }
    'stop' {
        foreach ($n in $Ids) { Stop-Node $n }
    }
    'status' {
        Show-Status
    }
}
