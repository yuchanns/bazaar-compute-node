' {{ .ManagedMarker }}
Option Explicit

Dim shell
Dim command
Dim exitCode

Set shell = CreateObject("WScript.Shell")
command = {{ .Command }}
exitCode = shell.Run(command, 0, True)
WScript.Quit exitCode
