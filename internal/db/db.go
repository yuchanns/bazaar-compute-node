// Package db is the .db service: named storage operations over database/sql,
// independent of the SQL dialect.
package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

// ServiceName is the native service that registers itself as .db.
const ServiceName = "bcn_db"

// Querier is what an operation runs against: a write transaction or a read one.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Dialect adapts SQL written with ? placeholders to the embedder's database.
type Dialect interface {
	Rebind(query string) string
	// Greatest is the largest of exprs, which are never NULL: MAX(a, b) in SQLite,
	// GREATEST(a, b) in PostgreSQL and MySQL.
	Greatest(exprs ...string) string
	// Contains is a case-insensitive substring test of expr against one ? argument.
	Contains(expr string) string
	// CharLength is the length of expr in characters: LENGTH in SQLite and PostgreSQL,
	// CHAR_LENGTH in MySQL. expr may be a ? argument.
	CharLength(expr string) string
	// Search narrows rowKey (a qualified message_id expression) to the rows of the
	// message full-text index whose body holds term, which has three or more
	// characters; it takes one ? argument, the term.
	Search(rowKey string) (predicate string, arg func(term string) any)
}

// TxOptioner is implemented by a Dialect value that chooses the sql.TxOptions
// passed to (*sql.DB).BeginTx for each operation (for example, returning nil for
// database proxies that reject START TRANSACTION READ ONLY or SET TRANSACTION).
// Without it, read operations run with &sql.TxOptions{ReadOnly: true} and writes
// with &sql.TxOptions{ReadOnly: false}.
type TxOptioner interface {
	TxOptions(write bool) *sql.TxOptions
}

// Resolver picks the database for one operation from the channel metadata it carries.
type Resolver interface {
	Resolve(ctx context.Context, metadata map[string]string) (*sql.DB, error)
}

// CodedError is an error carrying an explicit machine code and message across
// the .db reply boundary so Lua callers never inspect error strings.
type CodedError interface {
	error
	ErrorCode() string
	ErrorMessage() string
}

// Op is one named operation, run in its own transaction on the resolved database. The
// writes to one database run sequentially in arrival order, so an operation that reads
// then writes (a new seq, a duplicate check) sees no other write in between, whatever
// the dialect's isolation; reads run concurrently in read-only transactions alongside them.
type Op struct {
	Name  string
	Write bool
	Run   func(ctx context.Context, q Querier, d Dialect, args []any) ([]any, error)
}

type writeReq struct {
	op       Op
	metadata map[string]string
	args     []any
	source   uint32
	session  int32
}

type writeQueue struct {
	pending []writeReq
	head    int
}

type timerKey struct{}

// WithTimeout bounds ctx using the node's timing wheel when one is attached and d > 0.
func WithTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc, error) {
	if d <= 0 {
		return ctx, func() {}, nil
	}
	tm, ok := ctx.Value(timerKey{}).(*runtime.TimerManager)
	if !ok || tm == nil {
		return ctx, func() {}, nil
	}
	return tm.WithTimeout(ctx, d)
}

type service struct {
	resolver Resolver
	dialect  Dialect
	ops      map[string]Op
	node     *runtime.Node
	handle   uint32
	ctx      context.Context
	cancel   context.CancelFunc

	mu         sync.Mutex
	closed     bool
	writeOrder map[string]chan struct{}
	writers    map[*sql.DB]*writeQueue
}

// Contrib provides the .db service running ops against the databases resolver picks.
func Contrib(resolver Resolver, dialect Dialect, ops []Op) *contrib.Contrib {
	return contrib.New("db", contrib.WithService(ServiceName, func() runtime.ServiceHandler {
		s := &service{resolver: resolver, dialect: dialect, ops: map[string]Op{}}
		for _, op := range ops {
			s.ops[op.Name] = op
		}
		return s
	}))
}

func (s *service) Init(actor *runtime.Actor, _ string) error {
	s.node, s.handle = actor.Node(), actor.Handle()
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.writeOrder = map[string]chan struct{}{}
	s.writers = map[*sql.DB]*writeQueue{}
	s.node.Command(actor, "REG", ".db")
	return nil
}

func metadataKey(m map[string]string) string {
	if len(m) == 0 {
		return ""
	}
	if len(m) == 1 {
		for k, v := range m {
			return strconv.Itoa(len(k)) + ":" + k + "=" + strconv.Itoa(len(v)) + ":" + v + ";"
		}
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		v := m[k]
		b.WriteString(strconv.Itoa(len(k)))
		b.WriteByte(':')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.Itoa(len(v)))
		b.WriteByte(':')
		b.WriteString(v)
		b.WriteByte(';')
	}
	return b.String()
}

// Dispatch takes name(metadata, args...) from Lua and runs it off the service, so a
// slow resolver or query for one scope never holds up requests for other scopes.
// Writes preserve arrival order per metadata scope and run sequentially per resolved
// database; reads run in parallel.
func (s *service) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	if msg.Type != runtime.PTypeLua {
		return nil
	}
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) < 2 {
		s.reply(msg.Source, msg.Session, nil, fmt.Errorf("db: malformed request"))
		return nil
	}
	name, _ := args[0].(string)
	op, ok := s.ops[name]
	if !ok {
		s.reply(msg.Source, msg.Session, nil, fmt.Errorf("db: unknown operation %q", name))
		return nil
	}
	metadata := map[string]string{}
	if m, ok := args[1].(map[any]any); ok {
		for k, v := range m {
			metadata[fmt.Sprint(k)] = fmt.Sprint(v)
		}
	}
	if !op.Write {
		go func(source uint32, session int32, opArgs []any) {
			db, err := s.resolve(metadata)
			if err != nil {
				s.reply(source, session, nil, err)
				return
			}
			out, err := s.runTx(db, op, opArgs)
			s.reply(source, session, out, err)
		}(msg.Source, msg.Session, args[2:])
		return nil
	}

	req := writeReq{
		op:       op,
		metadata: metadata,
		args:     args[2:],
		source:   msg.Source,
		session:  msg.Session,
	}
	scopeKey := metadataKey(metadata)
	ready := make(chan struct{})
	s.mu.Lock()
	prev := s.writeOrder[scopeKey]
	s.writeOrder[scopeKey] = ready
	s.mu.Unlock()
	go func(req writeReq, scopeKey string, prev, ready chan struct{}) {
		var closed bool
		closeReady := func() {
			if !closed {
				closed = true
				s.mu.Lock()
				if s.writeOrder[scopeKey] == ready {
					delete(s.writeOrder, scopeKey)
				}
				s.mu.Unlock()
				close(ready)
			}
		}
		defer closeReady()

		db, err := s.resolve(req.metadata)
		if prev != nil {
			select {
			case <-prev:
			case <-s.ctx.Done():
				closeReady()
				s.reply(req.source, req.session, nil, errors.New("db: service closed"))
				return
			}
		}
		if err != nil {
			closeReady()
			s.reply(req.source, req.session, nil, err)
			return
		}
		s.enqueueWrite(db, req)
		closeReady()
	}(req, scopeKey, prev, ready)
	return nil
}

func (s *service) resolve(metadata map[string]string) (*sql.DB, error) {
	db, err := s.resolver.Resolve(s.ctx, metadata)
	if err != nil {
		return nil, err
	}
	if db == nil {
		return nil, errors.New("db: resolver returned nil database")
	}
	return db, nil
}

func (s *service) enqueueWrite(db *sql.DB, req writeReq) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.reply(req.source, req.session, nil, errors.New("db: service closed"))
		return
	}
	q := s.writers[db]
	if q == nil {
		q = &writeQueue{pending: []writeReq{req}}
		s.writers[db] = q
		s.mu.Unlock()
		go s.drainWrites(db, q)
		return
	}
	q.pending = append(q.pending, req)
	s.mu.Unlock()
}

func (s *service) drainWrites(db *sql.DB, q *writeQueue) {
	for {
		s.mu.Lock()
		if s.closed {
			rem := q.pending[q.head:]
			delete(s.writers, db)
			s.mu.Unlock()
			for _, req := range rem {
				s.reply(req.source, req.session, nil, errors.New("db: service closed"))
			}
			return
		}
		if q.head == len(q.pending) {
			delete(s.writers, db)
			s.mu.Unlock()
			return
		}
		req := q.pending[q.head]
		q.pending[q.head] = writeReq{}
		q.head++
		if q.head == len(q.pending) {
			q.pending = nil
			q.head = 0
		} else if q.head >= 64 && q.head*2 >= len(q.pending) {
			n := copy(q.pending, q.pending[q.head:])
			clear(q.pending[n:])
			q.pending = q.pending[:n]
			q.head = 0
		}
		s.mu.Unlock()

		out, err := s.runTx(db, req.op, req.args)
		s.reply(req.source, req.session, out, err)
	}
}

func (s *service) txOptions(write bool) *sql.TxOptions {
	if opt, ok := s.dialect.(TxOptioner); ok {
		return opt.TxOptions(write)
	}
	return &sql.TxOptions{ReadOnly: !write}
}

func (s *service) runTx(db *sql.DB, op Op, args []any) ([]any, error) {
	ctx := context.WithValue(s.ctx, timerKey{}, s.node.Timer())
	tx, err := db.BeginTx(ctx, s.txOptions(op.Write))
	if err != nil {
		return nil, err
	}
	out, err := op.Run(ctx, tx, s.dialect, args)
	if err != nil {
		tx.Rollback()
		return nil, err
	}
	return out, tx.Commit()
}

// reply answers a call with ("ok", values...) or ("error", message[, code]).
func (s *service) reply(dest uint32, session int32, out []any, err error) {
	if session == 0 {
		return
	}
	values := append([]any{"ok"}, out...)
	if err != nil {
		var ce CodedError
		if errors.As(err, &ce) {
			values = []any{"error", ce.ErrorMessage(), ce.ErrorCode()}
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

func (s *service) Close(*runtime.Actor) {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}
}
