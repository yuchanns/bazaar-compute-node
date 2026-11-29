package orchestrator

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/bridge"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/reminder"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

const (
	defaultHarnessBanDuration      = time.Hour
	defaultSteerDebounce           = 3 * time.Second
	defaultApprovalTimeout         = 600 * time.Second // 0.3 parity (10 minutes)
	defaultOpenSessionRetries      = 3
	defaultOpenSessionTimeout      = 600 * time.Second
	defaultBackgroundCheckTimeout  = 600 * time.Second // 0.3 parity (loop.py:776)
	defaultCloseSessionTimeout     = 600 * time.Second // 0.3 parity (loop.py:736)
	defaultReconcileSessionTimeout = 60 * time.Second  // 0.3 parity (loop.py:828)
	defaultNodeHealthInterval      = 60 * time.Second  // 0.3 parity (60s node.health heartbeat)
)

// Options configures a Node Orchestrator instance.
type Options struct {
	HomeDir         string
	HostVersion     string
	PluginSource    plugin.Source
	AccessChecker   host.AccessChecker
	DBSource        storage.DBSource
	RouteEnumerator func(ctx context.Context) ([]map[string]string, error)
	ConfigSource    config.ConfigSource
	HostModules     map[string]plugin.HostModule
	Wheel           *timerwheel.Wheel
	SpaceNet        *spacenet.Node
	SpaceNetOptions []spacenet.Option
	Logger          *slog.Logger

	// Optional overrides for deterministic tests & tuning.
	HarnessBanDuration time.Duration
	SteerDebounce      time.Duration
	ApprovalTimeout    time.Duration
	TurnTimeout        time.Duration
	OpenSessionRetries *int
	OpenRetryBaseDelay time.Duration
	NowFunc            func() time.Time
}

// Orchestrator coordinates all configured agents, channels, harnesses, reminders,
// bridges, IPC commands, and live config reloads inside a single BCN process.
type Orchestrator struct {
	opts   Options
	logger *slog.Logger

	wheel         *timerwheel.Wheel
	ownWheel      bool
	spaceNet      *spacenet.Node
	ownSpaceNet   bool
	kernel        *kernelState
	dbSrc         storage.DBSource
	convStore     *conversation.Store
	remStore      *reminder.Store
	remScheduler  *reminder.Scheduler
	remDispatcher *reminder.Dispatcher
	bccDispatcher *bcc.Dispatcher
	events        *bridge.EventBus
	ipcServer     *ipc.Server
	adminToken    string
	activity      *ActivityTracker
	quotaWatcher  *QuotaWatcher
	attStore      *host.DiskAttachmentStore
	kvStore       *storage.PluginKVStore

	mu           sync.RWMutex
	cfg          config.Config
	agents       map[string]*agentRuntime
	failedAgents map[string]failedAgentState
	bridges      map[string]*bridgeSlot
	ready        bool
	startedAtMs  int64
	ctx          context.Context
	cancel       context.CancelFunc
	ipcCancel    context.CancelFunc

	noticeMu sync.RWMutex
	notices  map[string]string

	saveMu    sync.Mutex
	applyMu   sync.Mutex
	reloadMu  sync.Mutex
	reloadGen atomic.Uint64

	settleMu sync.Mutex
	settling map[string]*agentSettleTask

	failedTeardownMu sync.Mutex
	failedTeardowns  map[string][]chan struct{}
	failedTeardownWg sync.WaitGroup

	healthWg     sync.WaitGroup
	stopping     atomic.Bool
	shutdownOnce sync.Once
	shutdownCh   chan struct{}

	approvalsMu sync.Mutex
	approvals   map[string]*pendingApproval

	attInFlight sync.Map // attID -> chan struct{} (deduplicates concurrent materialization per attachment)
}

type agentSettleTask struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type failedAgentState struct {
	cfg        config.AgentConfig
	reason     string
	failedAtMs int64
}

type pendingReloadBatch struct {
	gen       uint64
	targetCfg config.Config
	remaining atomic.Int64
	mu        sync.Mutex
	errs      []error
}

func (b *pendingReloadBatch) recordErr(err error) {
	if b == nil || err == nil {
		return
	}
	b.mu.Lock()
	b.errs = append(b.errs, err)
	b.mu.Unlock()
}

func (b *pendingReloadBatch) err() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return errors.Join(b.errs...)
}

type bridgeSlot struct {
	cfg     config.PluginConfig
	adapter *bridge.Adapter
	errMsg  string
}

type channelSlot struct {
	gen        uint64
	cfg        config.PluginConfig
	adapter    *channel.Adapter
	identity   *channel.Identity
	turnEvents *turnEventDispatcher
	draining   atomic.Bool
	stopping   atomic.Bool
}

type harnessSlot struct {
	gen              uint64
	cfg              config.PluginConfig
	adapter          *harness.Adapter
	priority         int
	bannedUntil      time.Time
	stopping         atomic.Bool
	pendingTeardowns atomic.Int64
}

type openedSession struct {
	sessionID        string
	providerThreadID string
	sessionToken     string
}

type wakeupItem struct {
	conversation conversation.Conversation
	message      conversation.Message
	anchor       conversation.Message
	channelID    string
	channelSlot  *channelSlot
	wakeID       string
	routeMeta    map[string]string
	routeKey     string
}

type pendingApproval struct {
	requestID      string
	promptID       string
	agentID        string
	channelID      string
	channelGen     uint64
	conversationID string
	sessionID      string
	turnID         string
	allowedActorID string
	allowedScopes  []string
	decisionCh     chan approvalDecision
	once           sync.Once
}

type approvalDecision struct {
	approved bool
	scope    string
	reason   string
}

func (p *pendingApproval) resolve(d approvalDecision) bool {
	resolved := false
	p.once.Do(func() {
		resolved = true
		p.decisionCh <- d
		close(p.decisionCh)
	})
	return resolved
}

type agentRuntime struct {
	orch         *Orchestrator
	id           string
	workspaceDir string
	bccCommand   string
	startedAtMs  int64

	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	teardownWg sync.WaitGroup

	mu              sync.Mutex
	cfg             config.AgentConfig
	lifecycleState  string
	lifecycleReason string
	failedOnce      sync.Once
	channels          map[string]*channelSlot
	failedChannels    map[string]string
	harnesses         []*harnessSlot
	retiringHarnesses []*harnessSlot
	failedHarnesses   map[string]string
	notified        map[string]int64 // conversationID -> highest seq queued to actor
	published       atomic.Bool
}
