package bcc

import (
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

// ServiceName is the native service registered as .bcc for core services to install
// workspace launchers, resolve outbound attachments off-worker, and render CLI texts.
const ServiceName = "bcn_bcc"

// Contrib provides the .bcc native service. When endpoint is non-empty, agent
// services install their pure-script bcc shims pointing at it.
func Contrib(endpoint string) *contrib.Contrib {
	return contrib.New("bcc", contrib.WithService(ServiceName, func() runtime.ServiceHandler {
		return &service{endpoint: endpoint}
	}))
}

type service struct {
	endpoint string
	node     *runtime.Node
	handle   uint32
}

func (s *service) Init(actor *runtime.Actor, _ string) error {
	s.node, s.handle = actor.Node(), actor.Handle()
	s.node.Command(actor, "REG", ".bcc")
	return nil
}

func (s *service) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	if msg.Type != runtime.PTypeLua {
		return nil
	}
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) == 0 {
		s.reply(msg.Source, msg.Session, nil, fmt.Errorf("bcc: malformed request"))
		return nil
	}
	op, _ := args[0].(string)
	switch op {
	case "wrapper.install":
		workspace, _ := argAt(args, 1).(string)
		agentID, _ := argAt(args, 2).(string)
		mode, _ := argAt(args, 3).(string)
		if s.endpoint == "" || workspace == "" {
			s.reply(msg.Source, msg.Session, []any{nil, nil, s.endpoint}, nil)
			return nil
		}
		go func(source uint32, session int32) {
			path, err := InstallWrapper(workspace, agentID, mode, s.endpoint)
			dir := ""
			if path != "" {
				dir = filepath.Dir(path)
			}
			s.reply(source, session, []any{path, dir, s.endpoint}, err)
		}(msg.Source, msg.Session)
	case "wrapper.remove":
		workspace, _ := argAt(args, 1).(string)
		if s.endpoint == "" || workspace == "" {
			s.reply(msg.Source, msg.Session, []any{nil}, nil)
			return nil
		}
		go func(source uint32, session int32) {
			err := RemoveWrapper(workspace)
			s.reply(source, session, nil, err)
		}(msg.Source, msg.Session)
	case "attachments.resolve":
		workspace, _ := argAt(args, 1).(string)
		rawPaths := listVal(argAt(args, 2))
		paths := make([]string, len(rawPaths))
		for i, p := range rawPaths {
			paths[i] = strVal(p)
		}
		go func(source uint32, session int32) {
			items, err := ResolveAttachments(workspace, paths)
			if err != nil {
				s.reply(source, session, nil, err)
				return
			}
			out := make([]any, len(items))
			for i, item := range items {
				out[i] = item
			}
			s.reply(source, session, []any{out}, nil)
		}(msg.Source, msg.Session)
	case "attachments.reconcile":
		workspace, _ := argAt(args, 1).(string)
		rawRefs := listVal(argAt(args, 2))
		refs := make([]string, len(rawRefs))
		for i, r := range rawRefs {
			refs[i] = strVal(r)
		}
		go func(source uint32, session int32) {
			err := ReconcileAttachments(workspace, refs)
			s.reply(source, session, nil, err)
		}(msg.Source, msg.Session)
	case "format.freshness_hold":
		hold := mapVal(argAt(args, 1))
		s.reply(msg.Source, msg.Session, []any{FormatFreshnessHold(hold, time.Local)}, nil)
	case "format.send_result":
		state, _ := argAt(args, 1).(string)
		target, _ := argAt(args, 2).(string)
		messageID, _ := argAt(args, 3).(string)
		s.reply(msg.Source, msg.Session, []any{FormatSendResult(state, target, messageID)}, nil)
	case "format.check_message":
		m := mapVal(argAt(args, 1))
		s.reply(msg.Source, msg.Session, []any{FormatCheckMessage(m, time.Local)}, nil)
	default:
		s.reply(msg.Source, msg.Session, nil, fmt.Errorf("bcc: unknown operation %q", op))
	}
	return nil
}

func argAt(args []any, i int) any {
	if i >= len(args) {
		return nil
	}
	return args[i]
}

func (s *service) reply(dest uint32, session int32, out []any, err error) {
	if session == 0 {
		return
	}
	values := append([]any{"ok"}, out...)
	if err != nil {
		var ce *CommandError
		if errors.As(err, &ce) {
			values = []any{"error", ce.Message, ce.Code}
		} else {
			values = []any{"error", err.Error()}
		}
	}
	data, packErr := runtime.PackGoValues(values...)
	if packErr != nil {
		data, _ = runtime.PackGoValues("error", packErr.Error())
	}
	s.node.Send(nil, s.handle, dest, runtime.PTypeResponse|runtime.PTypeTagDontCopy, session, data)
}

func (s *service) Signal(*runtime.Actor, int) {}
func (s *service) Close(*runtime.Actor)       {}
