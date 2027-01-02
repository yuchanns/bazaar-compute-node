package conversation

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// segmentBytes keeps a base64-encoded chunk safely under the 1 MiB response limit.
const segmentBytes = 512 * 1024

// Ops returns the read-only conversation query operations registered on .db, bound to
// tables. Each operation returns a single Go-marshaled JSON string so empty lists, null
// fields, and 2-element highlight tuples survive the Lua boundary verbatim.
func Ops(workspacesDir string, tables db.Tables) []db.Op {
	return []db.Op{
		{
			Name: "conversation.page",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				agentID, err := reqString(args, 0, "agent_id")
				if err != nil {
					return nil, err
				}
				review, err := reqString(args, 1, "review")
				if err != nil {
					return nil, err
				}
				offset, err := optInt(args, 2, 0, "offset")
				if err != nil {
					return nil, err
				}
				limit, err := optInt(args, 3, 50, "limit")
				if err != nil {
					return nil, err
				}
				page, err := NewStore(ctx, q, d, tables, agentID).Page(review, offset, limit)
				if err != nil {
					return nil, err
				}
				return marshalResult(page)
			},
		},
		{
			Name: "conversation.sync",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				agentID, err := reqString(args, 0, "agent_id")
				if err != nil {
					return nil, err
				}
				afterMs, err := optInt(args, 1, 0, "after_ms")
				if err != nil {
					return nil, err
				}
				afterThreadID := ""
				if s, err := optString(args, 2, "after_thread_id"); err != nil {
					return nil, err
				} else if s != nil {
					afterThreadID = *s
				}
				limit, err := optInt(args, 3, 200, "limit")
				if err != nil {
					return nil, err
				}
				untilMs, err := optInt(args, 4, 0, "until_ms")
				if err != nil {
					return nil, err
				}
				synced, err := NewStore(ctx, q, d, tables, agentID).Sync(SyncCursor{
					AfterMs:       afterMs,
					AfterThreadID: afterThreadID,
					UntilMs:       untilMs,
				}, limit)
				if err != nil {
					return nil, err
				}
				return marshalResult(synced)
			},
		},
		{
			Name: "conversation.detail",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				agentID, err := reqString(args, 0, "agent_id")
				if err != nil {
					return nil, err
				}
				threadID, err := reqString(args, 1, "thread_id")
				if err != nil {
					return nil, err
				}
				detail, err := NewStore(ctx, q, d, tables, agentID).Detail(threadID)
				if err != nil {
					return nil, err
				}
				return marshalResult(detail)
			},
		},
		{
			Name: "conversation.history",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				agentID, err := reqString(args, 0, "agent_id")
				if err != nil {
					return nil, err
				}
				threadID, err := reqString(args, 1, "thread_id")
				if err != nil {
					return nil, err
				}
				around, err := optString(args, 2, "around")
				if err != nil {
					return nil, err
				}
				limit, err := optInt(args, 3, 50, "limit")
				if err != nil {
					return nil, err
				}
				hist, err := NewStore(ctx, q, d, tables, agentID).History(threadID, around, limit)
				if err != nil {
					return nil, err
				}
				return marshalResult(hist)
			},
		},
		{
			Name: "conversation.timeline",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				agentID, err := reqString(args, 0, "agent_id")
				if err != nil {
					return nil, err
				}
				threadID, err := reqString(args, 1, "thread_id")
				if err != nil {
					return nil, err
				}
				pos, err := optPosition(args, 2)
				if err != nil {
					return nil, err
				}
				side := "around"
				if s, err := optString(args, 3, "side"); err != nil {
					return nil, err
				} else if s != nil {
					side = *s
				}
				limit, err := optInt(args, 4, 50, "limit")
				if err != nil {
					return nil, err
				}
				around, err := optString(args, 5, "around")
				if err != nil {
					return nil, err
				}
				hist, err := NewStore(ctx, q, d, tables, agentID).Timeline(threadID, pos, side, limit, around)
				if err != nil {
					return nil, err
				}
				return marshalResult(hist)
			},
		},
		{
			Name: "conversation.search",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				agentID, err := reqString(args, 0, "agent_id")
				if err != nil {
					return nil, err
				}
				query, err := reqString(args, 1, "query")
				if err != nil {
					return nil, err
				}
				sort, err := reqString(args, 2, "sort")
				if err != nil {
					return nil, err
				}
				threadID, err := optString(args, 3, "thread_id")
				if err != nil {
					return nil, err
				}
				sender, err := optString(args, 4, "sender")
				if err != nil {
					return nil, err
				}
				afterMs, err := optIntPtr(args, 5, "after_ms")
				if err != nil {
					return nil, err
				}
				beforeMs, err := optIntPtr(args, 6, "before_ms")
				if err != nil {
					return nil, err
				}
				offset, err := optInt(args, 7, 0, "offset")
				if err != nil {
					return nil, err
				}
				limit, err := optInt(args, 8, 20, "limit")
				if err != nil {
					return nil, err
				}
				found, err := NewStore(ctx, q, d, tables, agentID).Search(SearchParams{
					Query:    query,
					Sort:     sort,
					ThreadID: threadID,
					Sender:   sender,
					AfterMs:  afterMs,
					BeforeMs: beforeMs,
					Offset:   offset,
					Limit:    limit,
				})
				if err != nil {
					return nil, err
				}
				return marshalResult(found)
			},
		},
		{
			Name: "conversation.attachment",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				agentID, err := reqString(args, 0, "agent_id")
				if err != nil {
					return nil, err
				}
				attachmentID, err := reqString(args, 1, "attachment_id")
				if err != nil {
					return nil, err
				}
				offset, err := optInt(args, 2, 0, "offset")
				if err != nil {
					return nil, err
				}
				if offset < 0 {
					return nil, errors.New("conversation: offset must be non-negative")
				}
				relPath, mediaType, found, err := NewStore(ctx, q, d, tables, agentID).Attachment(attachmentID)
				if err != nil {
					return nil, err
				}
				if !found {
					return nil, fmt.Errorf("attachment is not ready: %s", attachmentID)
				}
				data, size, err := readSegment(workspacesDir, agentID, relPath, offset)
				if err != nil {
					return nil, err
				}
				return marshalResult(Segment{
					MediaType: mediaType,
					SizeBytes: size,
					Data:      base64.StdEncoding.EncodeToString(data),
				})
			},
		},
		{
			Name: "conversation.reminders",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				agentID, err := reqString(args, 0, "agent_id")
				if err != nil {
					return nil, err
				}
				threadID, err := optString(args, 1, "thread_id")
				if err != nil {
					return nil, err
				}
				list, err := NewStore(ctx, q, d, tables, agentID).Reminders(threadID)
				if err != nil {
					return nil, err
				}
				return marshalResult(list)
			},
		},
	}
}

func marshalResult(v any) ([]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return []any{string(raw)}, nil
}

func readSegment(workspacesDir, agentID, relPath string, offset int64) ([]byte, int64, error) {
	if workspacesDir == "" {
		return nil, 0, errors.New("conversation: workspaces directory is not configured")
	}
	if slices.Contains([]string{"", ".", ".."}, agentID) || strings.ContainsAny(agentID, `/\`) {
		return nil, 0, fmt.Errorf("conversation: invalid agent_id %q", agentID)
	}
	if relPath == "" || filepath.IsAbs(relPath) {
		return nil, 0, fmt.Errorf("conversation: invalid attachment path %q", relPath)
	}
	workspace := filepath.Join(workspacesDir, agentID)
	root, err := filepath.EvalSymlinks(workspace)
	if err != nil {
		return nil, 0, err
	}
	candidate := filepath.Join(root, filepath.FromSlash(relPath))
	resolved, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return nil, 0, err
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, 0, fmt.Errorf("conversation: attachment escapes workspace: %s", relPath)
	}
	info, err := os.Lstat(resolved)
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() {
		return nil, 0, fmt.Errorf("conversation: attachment is not a regular file: %s", relPath)
	}
	f, err := os.Open(resolved)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return nil, 0, err
	}
	if !stat.Mode().IsRegular() {
		return nil, 0, fmt.Errorf("conversation: attachment is not a regular file: %s", relPath)
	}
	size := stat.Size()
	if offset >= size {
		return nil, size, nil
	}
	chunk, err := io.ReadAll(io.NewSectionReader(f, offset, segmentBytes))
	if err != nil {
		return nil, 0, err
	}
	return chunk, size, nil
}

func argAt(args []any, i int) any {
	if i >= len(args) {
		return nil
	}
	if args[i] == lualib.NullToken {
		return nil
	}
	return args[i]
}

func reqString(args []any, i int, name string) (string, error) {
	v, ok := argAt(args, i).(string)
	if !ok {
		return "", fmt.Errorf("conversation: %s must be a string", name)
	}
	return v, nil
}

func optString(args []any, i int, name string) (*string, error) {
	raw := argAt(args, i)
	if raw == nil {
		return nil, nil
	}
	v, ok := raw.(string)
	if !ok {
		return nil, fmt.Errorf("conversation: %s must be a string", name)
	}
	return &v, nil
}

func asInt64(raw any, name string) (int64, error) {
	switch v := raw.(type) {
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v || v < math.MinInt64 || v >= math.MaxInt64 {
			return 0, fmt.Errorf("conversation: %s must be an integer", name)
		}
		return int64(v), nil
	default:
		return 0, fmt.Errorf("conversation: %s must be an integer", name)
	}
}

func optInt(args []any, i int, fallback int64, name string) (int64, error) {
	raw := argAt(args, i)
	if raw == nil {
		return fallback, nil
	}
	return asInt64(raw, name)
}

func optIntPtr(args []any, i int, name string) (*int64, error) {
	raw := argAt(args, i)
	if raw == nil {
		return nil, nil
	}
	v, err := asInt64(raw, name)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func optPosition(args []any, i int) (*Position, error) {
	raw := argAt(args, i)
	if raw == nil {
		return nil, nil
	}
	var e0, e1, e2 any
	switch t := raw.(type) {
	case []any:
		if len(t) != 3 {
			return nil, errors.New("conversation: position must have 3 elements")
		}
		e0, e1, e2 = t[0], t[1], t[2]
	case map[any]any:
		if len(t) != 3 {
			return nil, errors.New("conversation: position must have 3 elements")
		}
		var ok1, ok2, ok3 bool
		e0, ok1 = t[int64(1)]
		e1, ok2 = t[int64(2)]
		e2, ok3 = t[int64(3)]
		if !ok1 || !ok2 || !ok3 {
			return nil, errors.New("conversation: position must be a 3-element sequence")
		}
	default:
		return nil, errors.New("conversation: position must be a 3-element sequence")
	}
	atMs, err := asInt64(e0, "position[0]")
	if err != nil {
		return nil, err
	}
	key, ok := e1.(string)
	if !ok {
		return nil, errors.New("conversation: position[1] must be a string")
	}
	editVer := ""
	if !slices.Contains([]any{nil, lualib.NullToken}, e2) {
		s, ok := e2.(string)
		if !ok {
			return nil, errors.New("conversation: position[2] must be a string")
		}
		editVer = s
	}
	return &Position{AtMs: atMs, MessageKey: key, EditVersion: editVer}, nil
}
