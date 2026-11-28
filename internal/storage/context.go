package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
)

// DBScope identifies which logical BCN subsystem is requesting a database connection.
type DBScope string

const (
	// DBScopeNode is used for node-level lifecycle operations such as startup schema migration.
	DBScopeNode DBScope = "node"
	// DBScopeConversation covers conversation-coupled tables (conversations, messages,
	// message_attachments, drafts, reminders, runtime_attempts, and settings), which share
	// SQL joins and transactions and therefore must resolve to the same database.
	DBScopeConversation DBScope = "conversation"
	// DBScopeAudit covers the append-only audit_events table.
	DBScopeAudit DBScope = "audit"
	// DBScopePlugin covers plugin storage tables (plugin_kv, plugin_docs, plugin_doc_indexes).
	DBScopePlugin DBScope = "plugin"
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
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case string, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64:
		return x
	case map[string]any:
		return CloneMeta(x)
	case []any:
		if x == nil {
			return []any(nil)
		}
		cp := make([]any, len(x))
		for i, item := range x {
			cp[i] = cloneMetaValue(item)
		}
		return cp
	case []string:
		return slices.Clone(x)
	case []byte:
		return bytes.Clone(x)
	default:
		rv := reflect.ValueOf(v)
		return cloneReflectValue(rv, nil).Interface()
	}
}

type cloneVisitKey struct {
	ptr uintptr
	typ reflect.Type
}

func cloneReflectValue(rv reflect.Value, seen map[cloneVisitKey]reflect.Value) reflect.Value {
	if !rv.IsValid() {
		return rv
	}
	switch rv.Kind() {
	case reflect.Interface:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		cloned := cloneReflectValue(rv.Elem(), seen)
		box := reflect.New(rv.Type()).Elem()
		box.Set(cloned)
		return box

	case reflect.Map:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		if seen == nil {
			seen = make(map[cloneVisitKey]reflect.Value)
		}
		key := cloneVisitKey{ptr: rv.Pointer(), typ: rv.Type()}
		if prev, ok := seen[key]; ok {
			return prev
		}
		cp := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		seen[key] = cp
		iter := rv.MapRange()
		for iter.Next() {
			k := cloneReflectValue(iter.Key(), seen)
			val := cloneReflectValue(iter.Value(), seen)
			cp.SetMapIndex(k, val)
		}
		return cp

	case reflect.Slice:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		if seen == nil {
			seen = make(map[cloneVisitKey]reflect.Value)
		}
		key := cloneVisitKey{ptr: rv.Pointer(), typ: rv.Type()}
		if rv.Len() > 0 {
			if prev, ok := seen[key]; ok {
				return prev
			}
		}
		cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		if rv.Len() > 0 {
			seen[key] = cp
		}
		for i := range rv.Len() {
			cp.Index(i).Set(cloneReflectValue(rv.Index(i), seen))
		}
		return cp

	case reflect.Array:
		cp := reflect.New(rv.Type()).Elem()
		for i := range rv.Len() {
			cp.Index(i).Set(cloneReflectValue(rv.Index(i), seen))
		}
		return cp

	case reflect.Pointer:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		if seen == nil {
			seen = make(map[cloneVisitKey]reflect.Value)
		}
		key := cloneVisitKey{ptr: rv.Pointer(), typ: rv.Type()}
		if prev, ok := seen[key]; ok {
			return prev
		}
		cp := reflect.New(rv.Type().Elem())
		seen[key] = cp
		cp.Elem().Set(cloneReflectValue(rv.Elem(), seen))
		return cp

	case reflect.Struct:
		cp := reflect.New(rv.Type()).Elem()
		cp.Set(rv)
		for i := range rv.NumField() {
			f := cp.Field(i)
			if f.CanSet() {
				f.Set(cloneReflectValue(rv.Field(i), seen))
			}
		}
		return cp

	default:
		return rv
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
