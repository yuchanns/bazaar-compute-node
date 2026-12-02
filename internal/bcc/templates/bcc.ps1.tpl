$ErrorActionPreference = 'Stop'
$utf8 = [System.Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding = $utf8
$OutputEncoding = $utf8
$env:BCN_AGENT_ID = {{.AgentID}}
$env:BCN_AGENT_MODE = {{.Mode}}
$_bcnDefaultEndpoint = {{.Endpoint}}
$_bcnRawEndpoint = $env:BCN_ENDPOINT
$_bcnEndpoint = if ([string]::IsNullOrEmpty($_bcnRawEndpoint)) { $_bcnDefaultEndpoint } else { $_bcnRawEndpoint }
if ([string]::IsNullOrEmpty($_bcnEndpoint)) {
    [Console]::Error.WriteLine("Error: BCN_ENDPOINT is not set`nCode: LOCAL_ENDPOINT_REQUIRED")
    exit 1
}
$_bcnPipe = $_bcnEndpoint
if ($_bcnPipe.StartsWith('pipe://')) { $_bcnPipe = $_bcnPipe.Substring(7) }
if ($_bcnPipe.StartsWith('\\.\pipe\')) { $_bcnPipe = $_bcnPipe.Substring(9) }
$_bcnWantStdin = ($args.Count -ge 2 -and $args[0] -eq 'message' -and $args[1] -eq 'send')
$_bcnArgs = New-Object System.Collections.ArrayList
foreach ($a in $args) {
    $s = [string]$a
    if ($s -eq '-h' -or $s -eq '--help' -or $s -eq '--send-draft') { $_bcnWantStdin = $false }
    [void]$_bcnArgs.Add([Convert]::ToBase64String($utf8.GetBytes($s)))
}
$_bcnStdinB64 = ''
if ($_bcnWantStdin) {
    $rawStdin = [byte[]]@()
    if ([Console]::IsInputRedirected) {
        $ms = New-Object System.IO.MemoryStream
        [Console]::OpenStandardInput().CopyTo($ms)
        $rawStdin = $ms.ToArray()
    }
    if ($rawStdin.Length -gt 0) {
        $_bcnStdinB64 = [Convert]::ToBase64String($rawStdin)
    } elseif ($MyInvocation.ExpectingInput) {
        $joined = (@($input) | ForEach-Object { [string]$_ }) -join "`n"
        $_bcnStdinB64 = [Convert]::ToBase64String($utf8.GetBytes($joined))
    }
}
$_bcnPayload = @{
    args_b64  = [string[]]$_bcnArgs.ToArray([string])
    cwd       = (Get-Location).Path
    stdin_b64 = $_bcnStdinB64
    env       = @{
        BCN_AGENT_ID           = [string]$env:BCN_AGENT_ID
        BCN_AGENT_MODE         = [string]$env:BCN_AGENT_MODE
        BCN_ACTOR_ID           = [string]$env:BCN_ACTOR_ID
        BCN_RUNTIME_SESSION_ID = [string]$env:BCN_RUNTIME_SESSION_ID
        BCN_COMMAND_CAPABILITY = [string]$env:BCN_COMMAND_CAPABILITY
        BCN_ENDPOINT           = [string]$_bcnRawEndpoint
        TZ                     = [string]$env:TZ
    }
}
$_bcnFrame = @{
    kind    = 'call'
    id      = [Guid]::NewGuid().ToString()
    request = @{
        service = 'bcc'
        method  = 'run'
        args    = @($_bcnPayload)
    }
}
try {
    $pipe = New-Object System.IO.Pipes.NamedPipeClientStream('.', $_bcnPipe, [System.IO.Pipes.PipeDirection]::InOut)
    try {
        $pipe.Connect(5000)
        $jsonLine = ($_bcnFrame | ConvertTo-Json -Compress -Depth 8) + "`n"
        $reqBytes = $utf8.GetBytes($jsonLine)
        $pipe.Write($reqBytes, 0, $reqBytes.Length)
        $pipe.Flush()
        $reader = New-Object System.IO.StreamReader($pipe, $utf8, $false, 65536, $true)
        $line = $reader.ReadLine()
    } finally {
        $pipe.Dispose()
    }
} catch {
    if ([string]::IsNullOrEmpty($_bcnRawEndpoint)) {
        [Console]::Error.WriteLine("Error: BCN_ENDPOINT is not set`nCode: LOCAL_ENDPOINT_REQUIRED")
    } else {
        [Console]::Error.WriteLine("Error: " + $_.Exception.Message)
    }
    exit 1
}
if ([string]::IsNullOrEmpty($line)) {
    [Console]::Error.WriteLine("Error: local command server closed without a response")
    exit 1
}
$reply = $line | ConvertFrom-Json
if ($reply.response.kind -eq 'error') {
    [Console]::Error.WriteLine("Error: " + $reply.response.message)
    exit 1
}
$val = $reply.response.value
if (-not [string]::IsNullOrEmpty($val.stdout_b64)) {
    $bytes = [Convert]::FromBase64String($val.stdout_b64)
    $out = [Console]::OpenStandardOutput()
    $out.Write($bytes, 0, $bytes.Length)
    $out.Flush()
}
if (-not [string]::IsNullOrEmpty($val.stderr_b64)) {
    $bytes = [Convert]::FromBase64String($val.stderr_b64)
    $err = [Console]::OpenStandardError()
    $err.Write($bytes, 0, $bytes.Length)
    $err.Flush()
}
exit ([int]$val.exit_code)
