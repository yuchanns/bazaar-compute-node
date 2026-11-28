package storage

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
)

// DBScope identifies which logical BCN subsystem is requesting a database connection.
type DBScope string

const (
	DBScopeNode         DBScope = "node"
	DBScopeConversation DBScope = "conversation"
	DBScopeReminder     DBScope = "reminder"
	DBScopeAudit        DBScope = "audit"
	DBScopePlugin       DBScope = "plugin"
)

// ErrRouteRequired may be returned by a dynamic multi-tenant DBSource when a caller
// (such as startup migration, node-level audit logging, or background recovery) invokes
// DB(ctx) without route metadata and no default/control database is configured.
var ErrRouteRequired = errors.New("storage: route metadata required to resolve database")

type routeMetaContextKey struct{}
type dbScopeContextKey struct{}

// CloneMeta returns a deep copy of a JSON-compatible route metadata map so concurrent
// callers and actors never alias mutable maps or slices.
func CloneMeta(meta map[string]any) map[string]any {
	if len(meta) == 0 {
		return nil
	}
	out := make(map[string]any, len(meta))
	for k, v := range meta {
		out[k] = cloneMetaValue(v)
	}
	return out
}

func cloneMetaValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return CloneMeta(x)
	case []any:
		cp := make([]any, len(x))
		for i, item := range x {
			cp[i] = cloneMetaValue(item)
		}
		return cp
	case []string:
		return slices.Clone(x)
	default:
		return v
	}
}

// RouteKeyFromMeta derives a deterministic canonical key from meta (empty when meta is empty).
// Go's encoding/json sorts map keys lexicographically, guaranteeing stable actor and lock keys.
func RouteKeyFromMeta(meta map[string]any) string {
	if len(meta) == 0 {
		return ""
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return ""
	}
	return string(raw)
}

// WithRouteMeta attaches an immutable clone of meta to ctx for downstream DBSource resolution.
func WithRouteMeta(ctx context.Context, meta map[string]any) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(meta) == 0 {
		return ctx
	}
	return context.WithValue(ctx, routeMetaContextKey{}, CloneMeta(meta))
}

// RouteMetaFromContext returns a copy of the route metadata attached to ctx, or nil if absent.
func RouteMetaFromContext(ctx context.Context) map[string]any {
	if ctx == nil {
		return nil
	}
	raw, ok := ctx.Value(routeMetaContextKey{}).(map[string]any)
	if !ok || len(raw) == 0 {
		return nil
	}
	return CloneMeta(raw)
}

// WithDBScope attaches scope to ctx so DBSource implementations can distinguish node-level
// tables (audit/plugin) from conversation-scoped tables (conversation/reminder).
func WithDBScope(ctx context.Context, scope DBScope) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if scope == "" {
		return ctx
	}
	return context.WithValue(ctx, dbScopeContextKey{}, scope)
}

// DBScopeFromContext returns the DBScope attached to ctx (empty if unset).
func DBScopeFromContext(ctx context.Context) DBScope {
	if ctx == nil {
		return ""
	}
	scope, _ := ctx.Value(dbScopeContextKey{}).(DBScope)
	return scope
}
