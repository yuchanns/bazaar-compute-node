Read window: {{.Shown}} returned, seq {{if .MessageLines}}{{.FirstSeq}}-{{.LastSeq}}{{else}}none-none{{end}}, oldest to newest.{{if .ReferencedLines}}
Referenced messages: {{len .ReferencedLines}}{{range .ReferencedLines}}
{{.}}{{end}}
Window messages:{{end}}{{range .MessageLines}}
{{.}}{{end}}
