package messages

import (
	"fmt"
	"testing"
)

func TestDownloadedAttachmentMetadataPersists(t *testing.T) {
	f := newFixture(t)
	f.record(inbound{kind: KindDM, chat: "metadata", id: "1", body: "picture", sender: "human", at: 100}, ReviewApproved)
	f.tx(func(s *Store) error {
		message, _, err := s.GetMessage("provider-metadata-1", Inbound)
		if err != nil {
			return err
		}
		message.MessageID = "metadata-attachment"
		message.ProviderMessageID = ptr("2")
		attachment := Attachment{AttachmentID: ptr("attachment-1"), Name: "image", Kind: "image", State: "downloading"}
		message.Attachments = []Attachment{attachment}
		if _, err := s.SaveMessage(message); err != nil {
			return err
		}
		attachment.Name, attachment.MediaType, attachment.State, attachment.RelativePath = "photo.jpeg", ptr("image/jpeg"), "ready", ptr("attachments/file.jpeg")
		if err := s.UpdateInboundAttachments(message.MessageID, []Attachment{attachment}); err != nil {
			return err
		}
		got, _, err := s.GetMessage(message.MessageID, Inbound)
		if err != nil {
			return err
		}
		if len(got.Attachments) != 1 || got.Attachments[0].Name != "photo.jpeg" || got.Attachments[0].MediaType == nil || *got.Attachments[0].MediaType != "image/jpeg" {
			return fmt.Errorf("download metadata not stored: %+v", got.Attachments)
		}
		return nil
	})
}
