[target={{.Target}} msg={{.MessageID}} time={{.Timestamp}} type={{.SenderKind}}{{if .ReplyTo}} reply_to={{.ReplyTo}}{{end}}{{if .EditOf}} edit_of={{.EditOf}}{{end}}] {{if .Sender}}{{.Sender}}: {{end}}{{.Body}}{{.AttachmentSuffix}}{{if eq .SystemMessageKind "reminder"}}
({{if .Repeats}}to snooze/update/cancel{{else}}to snooze/cancel{{end}}: bcc reminder --help)
Respond as appropriate. Complete all your work before stopping.
Reply in the channel or create/reply in a thread as appropriate; use each message's `target` and `msg` fields to choose the exact target.{{end}}
