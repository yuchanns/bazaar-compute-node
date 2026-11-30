Unreviewed synced context for this target: {{.Total}} {{if eq .Total 1}}message{{else}}messages{{end}}.
Your message has been saved as a draft. Review this target's synced context before sending.

Read window: {{.Shown}} returned, seq {{if .MessageLines}}{{.FirstSeq}}-{{.LastSeq}}{{else}}none-none{{end}}, oldest to newest. {{if gt .Total .Shown}}Older unreviewed messages are omitted.{{else}}No older unreviewed messages.{{end}} No newer unreviewed messages.

{{if .ReferencedLines}}Referenced messages: {{len .ReferencedLines}}
{{range .ReferencedLines}}{{.}}
{{end}}Window messages:
{{end}}{{range .MessageLines}}{{.}}
{{end}}
End of window: {{.Shown}}/{{.Total}} shown.

To update the draft, send revised content normally:
  bcc message send --target {{.Target}} <<'BCCMSG'
  revised message
  BCCMSG
To send the current draft unchanged:
  bcc message send --send-draft --target {{.Target}}
You can also choose not to send anything.
