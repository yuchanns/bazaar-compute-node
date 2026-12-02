{{if eq .DeliveryState "sent"}}Message sent to {{.Target}}. Message ID: {{.MessageID}}{{else}}Message queued to {{.Target}}. Message ID: {{.MessageID}}{{end}}
