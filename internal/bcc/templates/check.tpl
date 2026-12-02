{{if .ReferencedLines}}Referenced messages: {{len .ReferencedLines}}{{range .ReferencedLines}}
{{.}}{{end}}
New messages:{{end}}{{range $i, $line := .MessageLines}}{{if or $i $.ReferencedLines}}
{{end}}{{$line}}{{end}}{{if and (not .ReferencedLines) (not .MessageLines)}}No more new messages.{{end}}
