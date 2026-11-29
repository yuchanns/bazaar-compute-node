package bcc

import (
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
)

const (
	MethodInboxCheck     = "inbox.check"
	MethodMessageCheck   = "message.check"
	MethodMessageRead    = "message.read"
	MethodMessageSend    = "message.send"
	MethodMessageSearch  = "message.search"
	MethodThreadUnfollow = "thread.unfollow"
)

type InboxCheckResult struct {
	Targets []conversation.PendingTarget `json:"targets"`
}

type MessageReadParams struct {
	Target          string `json:"target"`
	AroundMessageID string `json:"aroundMessageId,omitempty"`
	Limit           int    `json:"limit,omitempty"`
}

type MessageSendParams struct {
	Target          string   `json:"target"`
	Body            string   `json:"body"`
	ReplyToID       string   `json:"replyToId,omitempty"`
	AttachmentPaths []string `json:"attachmentPaths,omitempty"`
	SendDraft       bool     `json:"sendDraft,omitempty"`
	CreatedAtMs     int64    `json:"createdAtMs,omitempty"`
}

type MessageSendResult struct {
	Text    string                   `json:"text"`
	Outcome conversation.SendOutcome `json:"outcome"`
}

type MessageSearchParams struct {
	Query     string `json:"query,omitempty"`
	Target    string `json:"target,omitempty"`
	Sender    string `json:"sender,omitempty"`
	SenderSet bool   `json:"senderSet,omitempty"`
	AfterMs   *int64 `json:"afterMs,omitempty"`
	BeforeMs  *int64 `json:"beforeMs,omitempty"`
	Sort      string `json:"sort,omitempty"`
	Limit     int    `json:"limit,omitempty"`
	LimitSet  bool   `json:"limitSet,omitempty"`
	Offset    int    `json:"offset,omitempty"`
}

type ThreadUnfollowParams struct {
	Target string `json:"target"`
}
