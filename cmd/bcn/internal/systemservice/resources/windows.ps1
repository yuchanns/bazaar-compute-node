# {{ .ManagedMarker }}
$ErrorActionPreference = 'Stop'

$executable = {{ .Executable }}
$arguments = {{ .Arguments }}
$environmentScript = {{ .EnvironmentScript }}
$logPath = {{ .LogPath }}

try {
    Add-Type -TypeDefinition @'
using System;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

public static class BcnNoWindowSupervisor
{
    public static int RunLoop(string executable, string arguments, string logPath)
    {
        string logDir = Path.GetDirectoryName(logPath);
        if (!string.IsNullOrEmpty(logDir))
        {
            Directory.CreateDirectory(logDir);
        }

        while (true)
        {
            try
            {
                ProcessStartInfo startInfo = new ProcessStartInfo();
                startInfo.FileName = executable;
                startInfo.Arguments = arguments;
                startInfo.UseShellExecute = false;
                startInfo.CreateNoWindow = true;
                startInfo.RedirectStandardInput = true;
                startInfo.RedirectStandardOutput = true;
                startInfo.RedirectStandardError = true;

                using (Process process = new Process())
                using (FileStream logStream = new FileStream(
                    logPath,
                    FileMode.Append,
                    FileAccess.Write,
                    FileShare.ReadWrite | FileShare.Delete
                ))
                {
                    process.StartInfo = startInfo;
                    process.Start();
                    process.StandardInput.Close();

                    object writeLock = new object();
                    WriteLineLocked(logStream, writeLock, "system service supervisor started pid=" + process.Id);

                    Task stdoutTask = CopyToLogAsync(
                        process.StandardOutput.BaseStream,
                        logStream,
                        writeLock
                    );
                    Task stderrTask = CopyToLogAsync(
                        process.StandardError.BaseStream,
                        logStream,
                        writeLock
                    );

                    process.WaitForExit();
                    Task.WaitAll(stdoutTask, stderrTask);
                    WriteLineLocked(logStream, writeLock, "system service supervisor child exited code=" + process.ExitCode);
                }
            }
            catch (Exception ex)
            {
                try
                {
                    AppendLog(logPath, "system service supervisor launch failed: " + ex.Message);
                }
                catch
                {
                }
            }
            Thread.Sleep(1000);
        }
    }

    private static void AppendLog(string logPath, string line)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(line + Environment.NewLine);
        using (FileStream logStream = new FileStream(
            logPath,
            FileMode.Append,
            FileAccess.Write,
            FileShare.ReadWrite | FileShare.Delete
        ))
        {
            logStream.Write(bytes, 0, bytes.Length);
            logStream.Flush();
        }
    }

    private static void WriteLineLocked(Stream destination, object writeLock, string line)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(line + Environment.NewLine);
        lock (writeLock)
        {
            destination.Write(bytes, 0, bytes.Length);
            destination.Flush();
        }
    }

    private static async Task CopyToLogAsync(
        Stream source,
        Stream destination,
        object writeLock
    )
    {
        byte[] buffer = new byte[8192];
        int bytesRead;
        while ((bytesRead = await source.ReadAsync(buffer, 0, buffer.Length)) > 0)
        {
            lock (writeLock)
            {
                destination.Write(buffer, 0, bytesRead);
                destination.Flush();
            }
        }
    }
}
'@
} catch {
    $_ | Out-String | Add-Content -LiteralPath $logPath -Encoding utf8
    exit 1
}

if ($environmentScript -and (Test-Path -LiteralPath $environmentScript)) {
    try {
        . $environmentScript
    } catch {
        $_ | Out-String | Add-Content -LiteralPath $logPath -Encoding utf8
        exit 1
    }
}

$env:BCN_HOME = {{ .HomeDir }}
$env:BCN_SYSTEM_SERVICE = '1'

try {
    $exitCode = [BcnNoWindowSupervisor]::RunLoop($executable, $arguments, $logPath)
} catch {
    $_ | Out-String | Add-Content -LiteralPath $logPath -Encoding utf8
    exit 1
}
exit $exitCode
