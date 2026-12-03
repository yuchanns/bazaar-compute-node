package plugin

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

type funcPluginHandler struct {
	fn    func(ctx context.Context, cmd string, args []any) ([]any, error)
	close func() error
}

func (f *funcPluginHandler) Call(ctx context.Context, cmd string, args []any) ([]any, error) {
	if f.fn != nil {
		return f.fn(ctx, cmd, args)
	}
	return nil, nil
}

func (f *funcPluginHandler) Close() error {
	if f.close != nil {
		return f.close()
	}
	return nil
}

type noticeSink struct {
	notices chan []any
}

func (s *noticeSink) Init(actor *runtime.Actor, _ string) error {
	actor.Node().Command(actor, "REG", ".sink")
	return nil
}

func (s *noticeSink) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	if msg.Type == runtime.PTypeLua {
		if args, err := runtime.UnpackGoValues(msg.Data); err == nil {
			s.notices <- args
		}
	}
	return nil
}

func (s *noticeSink) Signal(*runtime.Actor, int) {}
func (s *noticeSink) Close(*runtime.Actor)       {}

// Verify Registry.Apply bounds both quitting a hung old instance and starting a
// hung replacement instance, notifying the starter so it can reopen or retry.
func TestApplyHotReloadTimeouts(t *testing.T) {
	origQuit, origStart := applyQuitTimeout, applyStartTimeout
	applyQuitTimeout = 100 * time.Millisecond
	applyStartTimeout = 120 * time.Millisecond
	t.Cleanup(func() {
		applyQuitTimeout = origQuit
		applyStartTimeout = origStart
	})

	for _, mode := range []string{"old_close_hangs", "new_constructor_hangs"} {
		t.Run(mode, func(t *testing.T) {
			unblock := make(chan struct{})
			notices := make(chan []any, 4)
			var newStarts atomic.Int64

			oldPlugin := &Go{Name: "plug", Kind: Harness, Revision: "v1", New: func(context.Context, Instance, Peer) (Handler, error) {
				return &funcPluginHandler{close: func() error {
					if mode == "old_close_hangs" {
						<-unblock
					}
					return nil
				}}, nil
			}}

			sn, err := spacenet.New(
				spacenet.WithContrib(
					Contrib([]Plugin{oldPlugin}, "en", nil),
					contrib.New("sink", contrib.WithService("test_sink", func() runtime.ServiceHandler {
						return &noticeSink{notices: notices}
					})),
				),
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sn.Close() })
			t.Cleanup(func() { close(unblock) })
			if err := sn.Start(); err != nil {
				t.Fatal(err)
			}
			if _, err := sn.Runtime().Launch(ServiceName, ""); err != nil {
				t.Fatal(err)
			}
			sinkHandle, err := sn.Runtime().Launch("test_sink", "")
			if err != nil {
				t.Fatal(err)
			}
			reg, ok := From(sn.Runtime())
			if !ok {
				t.Fatal("plugin registry not registered")
			}

			// Start initial instance with .sink as starter.
			startMsg, err := runtime.PackGoValues("start", "agent/harness:plug:0", "plug", "agent", "/ws")
			if err != nil {
				t.Fatal(err)
			}
			if sn.Runtime().Send(nil, sinkHandle, reg.handle, runtime.PTypeLua, 0, startMsg) < 0 {
				t.Fatal("failed to send start to .plugins")
			}
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if _, ok := reg.instances.Load("agent/harness:plug:0"); ok {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			// Give oldPlugin New a moment to mark up.
			time.Sleep(30 * time.Millisecond)

			newPlugin := &Go{Name: "plug", Kind: Harness, Revision: "v2", New: func(context.Context, Instance, Peer) (Handler, error) {
				newStarts.Add(1)
				if mode == "new_constructor_hangs" {
					<-unblock
					return nil, errors.New("unblocked")
				}
				return &funcPluginHandler{}, nil
			}}
			if err := reg.Apply(t.Context(), []Plugin{newPlugin}); err != nil {
				t.Fatal(err)
			}

			select {
			case notice := <-notices:
				if len(notice) < 3 || notice[0] != "plugin" || notice[1] != "agent/harness:plug:0" {
					t.Fatalf("unexpected notice = %#v", notice)
				}
				if mode == "old_close_hangs" && notice[2] == nil {
					t.Fatalf("expected replacement address after old Close timeout, got nil")
				}
				if mode == "new_constructor_hangs" && notice[2] != nil {
					t.Fatalf("expected nil stop notice after new New timeout, got %v", notice[2])
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("timed out waiting for hot-reload notice in %s (newStarts=%d)", mode, newStarts.Load())
			}
			if newStarts.Load() < 1 {
				t.Fatalf("replacement plugin New was not invoked")
			}
		})
	}
}
