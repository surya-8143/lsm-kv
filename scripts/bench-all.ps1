#Requires -Version 7.2
<#
.SYNOPSIS
    Runs the v1.0 benchmark matrix with DbBench and saves the CSVs the charts are drawn from.

.DESCRIPTION
    Four sections, each one DbBench JVM, repeated -Reps times:

      throughput   every store x every workload x 1/4/8 threads, sync none
      sync         overwrite under sync none/periodic/every, 1/4/8 threads (lsm, rocks, bitcask)
      bloom        readmissing and readrandom with 0 and 10 Bloom bits per key (lsm, rocks)
      compaction   lsm with universal compaction (fillrandom, overwrite), for the write-amplification
                   chart; leveled lsm, rocks and bitcask come from the throughput section

    The repetitions are interleaved (rep 1 of every section, then rep 2, ...), so slow drift on a
    laptop (heat, background work) spreads over every configuration instead of landing on one. The
    charts use the median of the repetitions.

    Fills time -Num puts. Read workloads fill -Num keys untimed, reopen, warm up, then time -Reads
    operations. Updates (overwrite, mixed90, mixed50) do the same with -Reads writes, or -SyncOps in
    the sync section, because a fsync per write makes 500k writes take many minutes.

    Headline numbers need AC power and Windows power mode "Best performance"; the script refuses to
    start otherwise unless -AnyPower is given (for pilots). Build the jar first:
        .\mvnw.cmd -B -q -Pbench-jar -pl bench -am package -DskipTests

.EXAMPLE
    .\scripts\bench-all.ps1
    The full matrix, 3 repetitions, into bench-results\v1.0-<timestamp>\.

.EXAMPLE
    .\scripts\bench-all.ps1 -Reps 1 -Num 100000 -Reads 50000 -SyncOps 5000 -AnyPower
    A quick pilot that checks every section end to end.
#>
[CmdletBinding()]
param(
    [int]$Reps = 3,
    [long]$Num = 1000000,
    [long]$Reads = 500000,
    [long]$SyncOps = 50000,
    [ValidateSet('throughput', 'sync', 'bloom', 'compaction')]
    [string[]]$Sections = @('throughput', 'sync', 'bloom', 'compaction'),
    [string]$OutDir = '',
    [string]$DataDir = 'bench-data',
    [string]$Heap = '2g',
    [switch]$AnyPower
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$repo = Split-Path -Parent $PSScriptRoot
$jar = Join-Path $repo 'bench\target\bench.jar'
if (-not (Test-Path $jar)) {
    throw "bench.jar not found. Build it with: .\mvnw.cmd -B -q -Pbench-jar -pl bench -am package -DskipTests"
}
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin\java.exe' } else { 'java' }
if (-not $OutDir) {
    $OutDir = Join-Path $repo ('bench-results\v1.0-' + (Get-Date -Format 'yyyyMMdd-HHmmss'))
}
New-Item -ItemType Directory -Force $OutDir | Out-Null
$data = if ([IO.Path]::IsPathRooted($DataDir)) { $DataDir } else { Join-Path $repo $DataDir }

# Windows 11 power modes are "overlay" schemes on top of the power plan, set separately for AC and battery.
$overlayNames = @{
    'ded574b5-45a0-4f42-8737-46345c09c238' = 'Best performance'
    '00000000-0000-0000-0000-000000000000' = 'Balanced'
    '961cc777-2547-4f9d-8174-7d86181b8a7a' = 'Best power efficiency'
}

function Get-PowerState {
    $battery = Get-CimInstance Win32_Battery -ErrorAction SilentlyContinue | Select-Object -First 1
    # BatteryStatus 1 (discharging), 4 (low) and 5 (critical) mean the laptop runs on battery.
    $onAc = ($null -eq $battery) -or (@(1, 4, 5) -notcontains [int]$battery.BatteryStatus)
    $schemes = Get-ItemProperty 'HKLM:\SYSTEM\CurrentControlSet\Control\Power\User\PowerSchemes' -ErrorAction SilentlyContinue
    $overlay = '00000000-0000-0000-0000-000000000000'
    if ($null -ne $schemes) {
        $name = if ($onAc) { 'ActiveOverlayAcPowerScheme' } else { 'ActiveOverlayDcPowerScheme' }
        if ($schemes.PSObject.Properties.Name -contains $name) { $overlay = [string]$schemes.$name }
    }
    $mode = if ($overlayNames.ContainsKey($overlay)) { $overlayNames[$overlay] } else { "unknown ($overlay)" }
    $charge = if ($null -eq $battery) { 'no battery' } else { "$($battery.EstimatedChargeRemaining)%" }
    [pscustomobject]@{
        OnAc   = $onAc
        Mode   = $mode
        Text   = "$(if ($onAc) { 'AC' } else { 'battery' }) power ($charge), power mode: $mode"
    }
}

$power = Get-PowerState
if (-not ($power.OnAc -and $power.Mode -eq 'Best performance') -and -not $AnyPower) {
    throw "Headline runs need AC power and power mode 'Best performance' (now: $($power.Text)). " +
          "Change it in Settings > System > Power & battery, or pass -AnyPower for a pilot."
}

# Machine and build details, written once; the power state is appended at every repetition.
$envFile = Join-Path $OutDir 'env.txt'
$cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
$os = Get-CimInstance Win32_OperatingSystem
$ramGb = [math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)
$disk = Get-PhysicalDisk | Select-Object -First 1
$javaVersion = (& $java -version 2>&1 | ForEach-Object { "$_" }) -join '; '
$commit = git -C $repo rev-parse --short HEAD
$dirty = if (git -C $repo status --porcelain --untracked-files=no) { ' (uncommitted changes)' } else { '' }
@(
    "started:   $(Get-Date -Format o)"
    "machine:   $($cpu.Name), $($cpu.NumberOfCores) cores / $($cpu.NumberOfLogicalProcessors) threads, $ramGb GB RAM"
    "disk:      $($disk.FriendlyName) ($($disk.BusType) $($disk.MediaType)), data in $data"
    "os:        $($os.Caption) $($os.Version)"
    "java:      $javaVersion"
    "jvm flags: -Xms$Heap -Xmx$Heap"
    "commit:    $commit$dirty"
    "matrix:    reps=$Reps num=$Num reads=$Reads syncOps=$SyncOps sections=$($Sections -join ',')"
) | Set-Content -Encoding utf8 $envFile

$common = @('--num', $Num, '--value-size', 100, '--cache-mb', 64, '--block-size', 4096, '--restart-interval', 16)
$matrix = [ordered]@{
    throughput = @('--store', 'lsm,rocks,bitcask,map',
                   '--workload', 'fillseq,fillrandom,overwrite,readrandom,readmissing,readhot,scan100,mixed90,mixed50',
                   '--threads', '1,4,8', '--sync', 'none', '--bloom-bits', 10, '--reads', $Reads)
    sync       = @('--store', 'lsm,rocks,bitcask', '--workload', 'overwrite', '--threads', '1,4,8',
                   '--sync', 'none,periodic,every', '--bloom-bits', 10, '--reads', $SyncOps)
    bloom      = @('--store', 'lsm,rocks', '--workload', 'readmissing,readrandom', '--threads', 1,
                   '--sync', 'none', '--bloom-bits', '0,10', '--reads', $Reads)
    compaction = @('--store', 'lsm', '--workload', 'fillrandom,overwrite', '--threads', 1, '--sync', 'none',
                   '--bloom-bits', 10, '--compaction', 'universal', '--reads', $Reads)
}

$started = Get-Date
for ($rep = 1; $rep -le $Reps; $rep++) {
    $power = Get-PowerState
    Add-Content -Encoding utf8 $envFile "rep $rep at $(Get-Date -Format o): $($power.Text)"
    if (-not ($power.OnAc -and $power.Mode -eq 'Best performance') -and -not $AnyPower) {
        throw "Power changed before rep ${rep}: $($power.Text). The results so far are in $OutDir."
    }
    foreach ($section in $Sections) {
        $csv = Join-Path $OutDir "$section.csv"
        $log = Join-Path $OutDir "$section.log"
        $flags = @($matrix[$section]) + $common + @('--dir', $data, '--out', $csv)
        Write-Host "[$(Get-Date -Format HH:mm:ss)] rep $rep/$Reps, $section"
        "== rep $rep, $(Get-Date -Format o): $($flags -join ' ')" | Add-Content -Encoding utf8 $log
        & $java "-Xms$Heap" "-Xmx$Heap" -cp $jar io.github.surya_8143.lsmkv.bench.DbBench @flags 2>&1 |
            ForEach-Object { "$_" } | Tee-Object -FilePath $log -Append | Out-Host
        if ($LASTEXITCODE -ne 0) {
            throw "DbBench failed (exit $LASTEXITCODE) in rep $rep, section $section; see $log"
        }
    }
}
$elapsed = (Get-Date) - $started
Add-Content -Encoding utf8 $envFile ("finished:  $(Get-Date -Format o) after {0:hh\:mm\:ss}" -f $elapsed)
Write-Host ("Done in {0:hh\:mm\:ss}. Results: $OutDir" -f $elapsed)
