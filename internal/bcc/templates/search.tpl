{{if .Messages}}{{if .Query}}Search results for: "{{.Query}}" ({{.Shown}} result{{if ne .Shown 1}}s{{end}}){{else}}Filtered message results ({{.Shown}} result{{if ne .Shown 1}}s{{end}}){{end}}

{{range .Messages}}<result ref="msg:{{.MessageID}}">
Source: {{.Source}}
Sender: {{.Sender}} ({{.SenderKind}})
Time: {{.Timestamp}}

<preview>
{{range .Parts}}{{if .Matched}}<match>{{.Text}}</match>{{else}}{{.Text}}{{end}}{{end}}
</preview>
</result>

{{end}}If a result may be relevant but its preview is not enough, read the surrounding context for that result before answering.
{{else}}No search results.
{{end}}Search: shown={{.Shown}} offset={{.Offset}} sort={{.Sort}} has_more={{if .HasMore}}true{{else}}false{{end}}{{if .HasNextOffset}} next_offset={{.NextOffset}}{{end}}
