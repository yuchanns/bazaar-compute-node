package agentprompt

import (
	"fmt"
	"time"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// CoreModule is the preload module name required by agent Lua libraries.
const CoreModule = "bcn.agent.core"

// Preload loads bcn.agent.core with pure Go template rendering and local calendar helpers.
func Preload(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	module, err := lualib.Namespace(s, map[string]any{
		"render_developer_instructions": moelua.GoFunc1(luaRenderDeveloperInstructions),
		"render_inbox_notice":           moelua.GoFunc1(luaRenderInboxNotice),
		"render_runtime_failed":         moelua.GoFunc1(luaRenderRuntimeFailed),
		"render_approval_no_person":     moelua.GoFunc1(luaRenderApprovalNoPerson),
		"local_day":                     moelua.GoFunc(luaLocalDay),
	})
	if err != nil {
		return nil, err
	}
	return []moelua.Value{module}, nil
}

func luaRenderDeveloperInstructions(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	agentName, err := lualib.ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	var botNames []string
	if v := lualib.Arg(args, 1); v.IsTable() {
		tbl := s.TableOf(v)
		if n := int(tbl.Len()); n > 0 {
			botNames = make([]string, 0, n)
		}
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
	out, err := renderDeveloperInstructionsBytes(DeveloperInstructionInput{
		AgentName: agentName,
		BotNames:  botNames,
		AgentID:   agentID,
		Workspace: workspace,
		Mode:      mode,
	})
	if err != nil {
		return moelua.Nil(), err
	}
	return lualib.NewOwnedString(s, out)
}

func luaRenderInboxNotice(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	listVal := lualib.Arg(args, 0)
	if !listVal.IsTable() {
		return moelua.Nil(), fmt.Errorf("messages must be a table")
	}
	tbl := s.TableOf(listVal)
	var msgs []NoticeMessage
	if n := int(tbl.Len()); n > 0 {
		msgs = make([]NoticeMessage, 0, n)
	}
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
		if n := int(nt.Len()); n > 0 {
			notices = make([]string, 0, n)
		}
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
	out, err := renderInboxNoticeBytes(msgs, total, closingOwnLine, notices)
	if err != nil {
		return moelua.Nil(), err
	}
	return lualib.NewOwnedString(s, out)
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
	getInt := func(key string) (int64, bool) {
		v := tbl.GetString(key)
		if v.IsInt() {
			return v.Int(), true
		}
		if v.IsFloat() {
			return int64(v.Float()), true
		}
		return 0, false
	}
	seq, _ := getInt("seq")
	var receivedAtMs int64
	for _, key := range []string{"received_at_ms", "provider_time_ms", "created_at_ms"} {
		if v, ok := getInt(key); ok {
			receivedAtMs = v
			break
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
		ReceivedAtMs:  receivedAtMs,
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
	return s.NewString(out)
}

func luaRenderApprovalNoPerson(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	out, err := RenderApprovalNoPerson()
	if err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(out)
}

func luaLocalDay(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	ms := time.Now().UnixMilli()
	if v := lualib.Arg(args, 0); !v.IsNil() {
		var err error
		ms, err = lualib.ArgInt(args, 0)
		if err != nil {
			return nil, err
		}
	}
	day, startMs, endMs := LocalDayBounds(ms, time.Local)
	dv, err := s.NewString(day)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{dv, moelua.Int(startMs), moelua.Int(endMs)}, nil
}
