{{if .Name}}@{{.Name}}{{else if .ID}}@{{.ID}}{{end}}{{if and (or .Name .ID) .DisplayName}}({{.DisplayName}}){{end}}
