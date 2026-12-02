package agentprompt

import (
	"fmt"
	"time"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// CoreModule is the preload module name required by agent Lua libraries.
const CoreModule = "bcn.agent.core"

// Preload returns a preload loader for bcn.agent.core with pure Go template
// rendering, local calendar helpers, and optional host-supplied notices.
func Preload(notices func() []HostNotice) moelua.GoFunc {
	return func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		module, err := lualib.Namespace(s, map[string]any{
			"render_developer_instructions": moelua.GoFunc1(luaRenderDeveloperInstructions),
			"render_inbox_notice":           moelua.GoFunc1(luaRenderInboxNotice),
			"render_runtime_failed":         moelua.GoFunc1(luaRenderRuntimeFailed),
			"render_approval_no_person":     moelua.GoFunc1(luaRenderApprovalNoPerson),
			"local_day":                     moelua.GoFunc1(luaLocalDay),
			"notices":                       moelua.GoFunc1(luaNotices(notices)),
		})
		if err != nil {
			return nil, err
		}
		return []moelua.Value{module}, nil
	}
}

func luaNotices(fn func() []HostNotice) func(*moelua.State, []moelua.Value) (moelua.Value, error) {
	return func(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
		if fn == nil {
			return moelua.Nil(), nil
		}
		list := fn()
		if len(list) == 0 {
			return moelua.Nil(), nil
		}
		tbl, err := s.TryNewTable(len(list), 0)
		if err != nil {
			return moelua.Nil(), err
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()
		for i, item := range list {
			entry, err := s.TryNewTable(0, 2)
			if err != nil {
				return moelua.Nil(), err
			}
			entryPin := s.Pin(entry.Value())
			kv, err := s.TryString(item.Key)
			if err != nil {
				entryPin.Release()
				return moelua.Nil(), err
			}
			tv, err := s.TryString(item.Text)
			if err != nil {
				entryPin.Release()
				return moelua.Nil(), err
			}
			if err := entry.SetString("key", kv); err != nil {
				entryPin.Release()
				return moelua.Nil(), err
			}
			if err := entry.SetString("text", tv); err != nil {
				entryPin.Release()
				return moelua.Nil(), err
			}
			err = tbl.SetInt(int64(i+1), entry.Value())
			entryPin.Release()
			if err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	}
}

func luaRenderDeveloperInstructions(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	agentName, err := lualib.ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	var botNames []string
	if v := lualib.Arg(args, 1); v.IsTable() {
		tbl := s.TableOf(v)
		for i := int64(1); ; i++ {
			item := tbl.GetInt(i)
			if item.IsNil() {
				break
			}
			if !item.IsString() {
				return moelua.Nil(), fmt.Errorf("bot_names[%d] must be a string", i)
			}
			str, _ := s.ToString(item)
			botNames = append(botNames, str)
		}
	}
	agentID, err := lualib.ArgString(s, args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	workspace, err := lualib.ArgString(s, args, 3)
	if err != nil {
		return moelua.Nil(), err
	}
	mode := "session"
	if v := lualib.Arg(args, 4); !v.IsNil() {
		mode, err = lualib.ArgString(s, args, 4)
		if err != nil {
			return moelua.Nil(), err
		}
	}
	out, err := RenderDeveloperInstructions(DeveloperInstructionInput{
		AgentName: agentName,
		BotNames:  botNames,
		AgentID:   agentID,
		Workspace: workspace,
		Mode:      mode,
	})
	if err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(out)
}

func luaRenderInboxNotice(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	listVal := lualib.Arg(args, 0)
	if !listVal.IsTable() {
		return moelua.Nil(), fmt.Errorf("messages must be a table")
	}
	tbl := s.TableOf(listVal)
	var msgs []NoticeMessage
	for i := int64(1); ; i++ {
		item := tbl.GetInt(i)
		if item.IsNil() {
			break
		}
		if !item.IsTable() {
			return moelua.Nil(), fmt.Errorf("messages[%d] must be a table", i)
		}
		mt := s.TableOf(item)
		m, err := noticeMessageFromLua(s, mt)
		if err != nil {
			return moelua.Nil(), err
		}
		msgs = append(msgs, m)
	}
	total, err := lualib.ArgInt(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	closingOwnLine := lualib.Arg(args, 2).IsTrue()
	var notices []string
	if v := lualib.Arg(args, 3); v.IsTable() {
		nt := s.TableOf(v)
		for i := int64(1); ; i++ {
			item := nt.GetInt(i)
			if item.IsNil() {
				break
			}
			if !item.IsString() {
				return moelua.Nil(), fmt.Errorf("notices[%d] must be a string", i)
			}
			str, _ := s.ToString(item)
			notices = append(notices, str)
		}
	}
	out, err := RenderInboxNotice(msgs, total, closingOwnLine, notices)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(out)
}

func noticeMessageFromLua(s *moelua.State, tbl *moelua.Table) (NoticeMessage, error) {
	getStr := func(key string) string {
		v := tbl.GetString(key)
		if !v.IsString() {
			return ""
		}
		str, _ := s.ToString(v)
		return str
	}
	var seq int64
	if sv := tbl.GetString("seq"); !sv.IsNil() {
		if sv.IsInt() {
			seq = sv.Int()
		} else if sv.IsFloat() {
			seq = int64(sv.Float())
		}
	}
	threaded := false
	if mv := tbl.GetString("metadata"); mv.IsTable() {
		if tv := s.TableOf(mv).GetString("threaded"); tv.IsBool() && tv.IsTrue() {
			threaded = true
		}
	}
	hasSender := false
	senderLabel := ""
	if sv := tbl.GetString("sender"); sv.IsTable() {
		st := s.TableOf(sv)
		for _, field := range []string{"name", "display_name", "id"} {
			if fv := st.GetString(field); fv.IsString() {
				str, _ := s.ToString(fv)
				if str != "" {
					hasSender = true
					senderLabel = str
					break
				}
			}
		}
	}
	return NoticeMessage{
		Target:        getStr("target"),
		Seq:           seq,
		MessageID:     getStr("message_id"),
		TargetKind:    getStr("target_kind"),
		MentionsAgent: tbl.GetString("mentions_agent").IsTrue(),
		Threaded:      threaded,
		HasSender:     hasSender,
		SenderLabel:   senderLabel,
	}, nil
}

func luaRenderRuntimeFailed(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	errText, err := lualib.ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	unknown := lualib.Arg(args, 1).IsTrue()
	out, err := RenderRuntimeFailed(errText, unknown)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(out)
}

func luaRenderApprovalNoPerson(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	out, err := RenderApprovalNoPerson()
	if err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(out)
}

func luaLocalDay(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	ms := time.Now().UnixMilli()
	if v := lualib.Arg(args, 0); !v.IsNil() {
		var err error
		ms, err = lualib.ArgInt(args, 0)
		if err != nil {
			return moelua.Nil(), err
		}
	}
	return s.TryString(LocalDay(ms, time.Local))
}
