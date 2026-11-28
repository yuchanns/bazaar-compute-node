package orchestrator

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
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
	"github.com/yuchanns/bazaar-compute-node/internal/upgrade"
)

const (
	defaultHarnessBanDuration     = time.Hour
	defaultSteerDebounce          = 3 * time.Second
	defaultApprovalTimeout        = 600 * time.Second // 0.3 parity (10 minutes)
	defaultQuotaPollInterval      = 15 * time.Minute
	defaultVersionCheckInterval   = 6 * time.Hour
	defaultOpenSessionRetries     = 3
	defaultOpenSessionTimeout     = 600 * time.Second
	defaultTurnTimeout            = 60 * time.Minute
	defaultBackgroundCheckTimeout = 30 * time.Second
	defaultReviewReplyAttempts    = 3
	defaultHotReloadDrainTimeout  = 30 * time.Second
)

// Options configures a Node Orchestrator instance.
type Options struct {
	HomeDir       string
	HostVersion   string
	BCCBinaryPath string
	Store         *plugin.PackageStore
	PoolManager   *storage.PoolManager
	DBSource      storage.DBSource
	ConfigSource  bootstrap.ConfigSource
	Wheel         *timerwheel.Wheel
	SpaceNet      *spacenet.Node
	WebhookAddr   string

	// Optional overrides for deterministic tests & tuning.
	HarnessBanDuration   time.Duration
	SteerDebounce        time.Duration
	ApprovalTimeout      time.Duration
	TurnTimeout          time.Duration
	QuotaPollInterval    time.Duration
	VersionCheckInterval time.Duration
	OpenSessionRetries   *int
	OpenRetryBaseDelay   time.Duration
	VersionCheckFn       func(ctx context.Context) (*upgrade.Result, error)
	NowFunc              func() time.Time
	UpgradeRestartFn     func(ctx context.Context, targetVersion string) error
}

// Orchestrator coordinates all configured agents, channels, harnesses, reminders,
// bridges, IPC commands, and live config reloads inside a single BCN process.
type Orchestrator struct {
	opts Options

	wheel          *timerwheel.Wheel
	ownWheel       bool
	spaceNet       *spacenet.Node
	ownSpaceNet    bool
	dbSrc          storage.DBSource
	convStore      *conversation.Store
	remStore       *reminder.Store
	remScheduler   *reminder.Scheduler
	bccDispatcher  *bcc.Dispatcher
	events         *bridge.EventBus
	ipcServer      *ipc.Server
	adminToken     string
	activity       *ActivityTracker
	quotaWatcher   *QuotaWatcher
	versionWatcher *VersionWatcher
	webhookDisp    *host.WebhookDispatcher
	webhookSrv     *http.Server
	attStore       *host.DiskAttachmentStore
	kvStore        *storage.PluginKVStore
	bccShimDir     string

	mu          sync.RWMutex
	cfg         config.Config
	agents      map[string]*agentRuntime
	bridges     map[string]*bridgeSlot
	ready       bool
	startedAtMs int64
	ctx         context.Context
	cancel      context.CancelFunc

	saveMu    sync.Mutex
	upgradeMu sync.Mutex
	upgrading bool
	reloadMu  sync.Mutex
	attMatMu  sync.Mutex

	sendMu        sync.Mutex
	sendAccepting bool
	sendInFlight  int
	sendDrainedCh chan struct{}

	approvalsMu sync.Mutex
	approvals   map[string]*pendingApproval
}

type bridgeSlot struct {
	cfg     config.PluginConfig
	adapter *bridge.Adapter
	errMsg  string
}

type channelSlot struct {
	cfg      config.PluginConfig
	adapter  *channel.Adapter
	identity *channel.Identity
	draining atomic.Bool
	stopping atomic.Bool
}

type harnessSlot struct {
	cfg           config.PluginConfig
	adapter       *harness.Adapter
	priority      int
	bannedUntil   time.Time
	inspected     bool
	cachedInspect harness.InspectResult
	stopping      atomic.Bool
}

type sessionBinding struct {
	sessionID        string
	providerThreadID string
	sessionToken     string
	slot             *harnessSlot
	expired          bool
}

type wakeupItem struct {
	conversation conversation.Conversation
	message      conversation.Message
	anchor       conversation.Message
	channelID    string
	channelSlot  *channelSlot
	wakeID       string
}

type activeTurn struct {
	turnID       string
	sessionID    string
	sessionToken string
	slot         *harnessSlot
	ctx          context.Context
	cancel       context.CancelFunc
	mu           sync.Mutex
	participants map[string]wakeupItem // conversationID -> wakeupItem
	running      bool
	finished     bool
	primaryConv  string
	doneCh       chan struct{}
	terminalEv   *harness.Event
}

func (t *activeTurn) setTerminal(ev harness.Event) {
	t.mu.Lock()
	if t.terminalEv == nil {
		cp := ev
		t.terminalEv = &cp
		t.finished = true
		close(t.doneCh)
	}
	t.mu.Unlock()
}

func (t *activeTurn) getTerminal() *harness.Event {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.terminalEv == nil {
		return nil
	}
	cp := *t.terminalEv
	return &cp
}

func (t *activeTurn) isRunning() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.running && !t.finished
}

func (t *activeTurn) markRunning() {
	t.mu.Lock()
	if !t.finished {
		t.running = true
	}
	t.mu.Unlock()
}

func (t *activeTurn) addParticipant(item wakeupItem) {
	t.mu.Lock()
	if t.participants == nil {
		t.participants = make(map[string]wakeupItem)
	}
	if _, exists := t.participants[item.conversation.ID]; !exists {
		t.participants[item.conversation.ID] = item
	}
	t.mu.Unlock()
}

func (t *activeTurn) snapshotParticipants() []wakeupItem {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]wakeupItem, 0, len(t.participants))
	for _, it := range t.participants {
		out = append(out, it)
	}
	return out
}

func (t *activeTurn) primaryParticipant() (wakeupItem, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	it, ok := t.participants[t.primaryConv]
	return it, ok
}

type pendingApproval struct {
	requestID      string
	promptID       string
	agentID        string
	channelID      string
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

type actorSession struct {
	ar      *agentRuntime
	actorID string // agentID in dangerous_individual, conversationID in session
	scopeID string // "" in dangerous_individual, conversationID in session

	mu               sync.Mutex
	binding          *sessionBinding
	active           *activeTurn
	pending          []wakeupItem
	wakeNotify       chan struct{}
	upgradeAnnounced string
	workingSinceMs   int64
	workingOn        string
	idleRemaining    time.Duration
	stopped          bool
	doneCh           chan struct{}
}

type agentRuntime struct {
	orch         *Orchestrator
	id           string
	workspaceDir string
	startedAtMs  int64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	cfg       config.AgentConfig
	channels  map[string]*channelSlot
	harnesses []*harnessSlot
	actors    map[string]*actorSession
	notified  map[string]int64 // conversationID -> highest seq queued to actor
	recovered bool
}
