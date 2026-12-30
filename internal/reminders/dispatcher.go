package reminders

import (
	"context"
	"fmt"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

// DispatcherServiceName is the native service that registers itself as .reminder_dispatch.
const DispatcherServiceName = "bcn_reminder_dispatch"

// Dispatcher delivers due-reminder notifications for (agentID, metadata) to the embedder.
type Dispatcher func(ctx context.Context, agentID string, metadata map[string]string) error

// DispatcherContrib provides the .reminder_dispatch service backed by dispatch.
func DispatcherContrib(dispatch Dispatcher) *contrib.Contrib {
	return contrib.New("reminder_dispatch", contrib.WithService(DispatcherServiceName, func() runtime.ServiceHandler {
		return &dispatcherService{dispatch: dispatch}
	}))
}

type dispatcherService struct {
	dispatch Dispatcher
	node     *runtime.Node
	handle   uint32
	ctx      context.Context
	cancel   context.CancelFunc
}

func (s *dispatcherService) Init(actor *runtime.Actor, _ string) error {
	s.node, s.handle = actor.Node(), actor.Handle()
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.node.Command(actor, "REG", ".reminder_dispatch")
	return nil
}

func (s *dispatcherService) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	if msg.Type != runtime.PTypeLua {
		return nil
	}
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) < 2 || args[0] != "dispatch" {
		s.reply(msg.Source, msg.Session, fmt.Errorf("reminder_dispatch: malformed request"))
		return nil
	}
	agentID, ok := args[1].(string)
	if !ok || agentID == "" {
		s.reply(msg.Source, msg.Session, fmt.Errorf("reminder_dispatch: agent_id must be a non-empty string"))
		return nil
	}
	var metadata map[string]string
	if len(args) > 2 {
		if m, ok := args[2].(map[any]any); ok && len(m) > 0 {
			metadata = make(map[string]string, len(m))
			for k, v := range m {
				metadata[fmt.Sprint(k)] = fmt.Sprint(v)
			}
		}
	}
	go func(source uint32, session int32) {
		s.reply(source, session, s.dispatch(s.ctx, agentID, metadata))
	}(msg.Source, msg.Session)
	return nil
}

func (s *dispatcherService) reply(dest uint32, session int32, err error) {
	if session == 0 {
		return
	}
	values := []any{"ok", true}
	if err != nil {
		values = []any{"error", err.Error()}
	}
	data, packErr := runtime.PackGoValues(values...)
	if packErr != nil {
		data, _ = runtime.PackGoValues("error", packErr.Error())
	}
	s.node.Send(nil, s.handle, dest, runtime.PTypeResponse|runtime.PTypeTagDontCopy, session, data)
}

func (s *dispatcherService) Signal(*runtime.Actor, int) {}

func (s *dispatcherService) Close(*runtime.Actor) {
	if s.cancel != nil {
		s.cancel()
	}
}
