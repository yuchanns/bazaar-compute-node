package storage

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
)

// DBScope identifies which logical BCN subsystem is requesting a database connection.
type DBScope string

const (
	// DBScopeConversation covers conversation-coupled tables (conversations, messages,
	// message_attachments, reminders, runtime_attempts, and settings), which share
	// SQL joins and transactions and therefore must resolve to the same database.
	DBScopeConversation DBScope = "conversation"
	// DBScopePlugin covers plugin storage tables (plugin_kv, plugin_docs, plugin_doc_indexes).
	DBScopePlugin DBScope = "plugin"
)

// ErrRouteRequired may be returned by a dynamic multi-tenant DBSource when a caller
// (such as background recovery) invokes DB(ctx) without route metadata
// and no default/control database is configured.
var ErrRouteRequired = errors.New("storage: route metadata required to resolve database")

type routeMetaContextKey struct{}
type dbScopeContextKey struct{}

// CloneMeta returns a shallow copy of a string-valued route metadata map, or nil when empty.
func CloneMeta(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	return maps.Clone(meta)
}

// RouteMetaFromAnyMap extracts string key-value routing entries from a Lua/JSON metadata map.
func RouteMetaFromAnyMap(meta map[string]any) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	var out map[string]string
	for k, v := range meta {
		if s, ok := v.(string); ok {
			if out == nil {
				out = make(map[string]string, len(meta))
			}
			out[k] = s
		}
	}
	return out
}

// RouteMetaToAnyMap converts a string route metadata map into a map[string]any for Lua plugin calls.
func RouteMetaToAnyMap(meta map[string]string) map[string]any {
	if len(meta) == 0 {
		return nil
	}
	out := make(map[string]any, len(meta))
	for k, v := range meta {
		out[k] = v
	}
	return out
}

// RouteKeyFromMeta derives a deterministic canonical key from meta (empty when meta is empty).
// Go's encoding/json sorts map keys lexicographically, guaranteeing stable actor and lock keys.
func RouteKeyFromMeta(meta map[string]string) string {
	if len(meta) == 0 {
		return ""
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return ""
	}
	return string(raw)
}

// WithRouteMeta attaches a defensive copy of meta to ctx for downstream DBSource resolution.
func WithRouteMeta(ctx context.Context, meta map[string]string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(meta) == 0 {
		return ctx
	}
	return context.WithValue(ctx, routeMetaContextKey{}, CloneMeta(meta))
}

// RouteMetaFromContext returns a defensive copy of the route metadata attached to ctx, or nil if absent.
func RouteMetaFromContext(ctx context.Context) map[string]string {
	if ctx == nil {
		return nil
	}
	raw, ok := ctx.Value(routeMetaContextKey{}).(map[string]string)
	if !ok || len(raw) == 0 {
		return nil
	}
	return CloneMeta(raw)
}

// WithDBScope attaches scope to ctx so DBSource implementations can distinguish plugin
// tables from conversation-scoped tables.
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
