package orchestrator

import (
	"context"
	"log/slog"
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
	defaultBackgroundCheckTimeout = 30 * time.Second
	defaultReviewReplyAttempts    = 3
	defaultHotReloadDrainTimeout  = 30 * time.Second
)

// Options configures a Node Orchestrator instance.
type Options struct {
	HomeDir         string
	HostVersion     string
	BCCBinaryPath   string
	Store           *plugin.PackageStore
	DBSource        storage.DBSource
	AutoMigrate     *bool
	RouteEnumerator func(ctx context.Context) ([]map[string]any, error)
	ConfigSource    bootstrap.ConfigSource
	HostModules     map[string]plugin.HostModule
	Wheel           *timerwheel.Wheel
	SpaceNet        *spacenet.Node
	SpaceNetOptions []spacenet.Option
	WebhookAddr     string
	Logger          *slog.Logger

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
	// DisableSelfUpgrade rejects node.upgrade with UPGRADE_UNSUPPORTED unless UpgradeRestartFn is set,
	// preventing embedded host applications from accidentally overwriting their own binary via upgrade.Apply.
	DisableSelfUpgrade bool
	UpgradeRestartFn   func(ctx context.Context, targetVersion string) error
}

// Orchestrator coordinates all configured agents, channels, harnesses, reminders,
// bridges, IPC commands, and live config reloads inside a single BCN process.
type Orchestrator struct {
	opts   Options
	logger *slog.Logger

	wheel          *timerwheel.Wheel
	ownWheel       bool
	spaceNet       *spacenet.Node
	ownSpaceNet    bool
	kernel         *kernelState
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
	upgrading atomic.Bool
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
	gen      uint64
	cfg      config.PluginConfig
	adapter  *channel.Adapter
	identity *channel.Identity
	draining atomic.Bool
	stopping atomic.Bool
}

type harnessSlot struct {
	gen           uint64
	cfg           config.PluginConfig
	adapter       *harness.Adapter
	priority      int
	bannedUntil   time.Time
	inspected     bool
	cachedInspect harness.InspectResult
	stopping      atomic.Bool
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
	routeMeta    map[string]any
	routeKey     string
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
	notified  map[string]int64 // conversationID -> highest seq queued to actor
	published atomic.Bool
}
