package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
)

const (
	upgradeNoticeKey      = "upgrade"
	upgradeCheckTimeout   = 15 * time.Second
	upgradeNoticeTemplate = "Upgrade available: bazaar-compute %s (installed %s). Mention it in passing when you reply and offer to upgrade. If the user agrees, run `bcn upgrade`. If they do not want it, just carry on."
)

// startUpgradeNoticeWatcher periodically checks GOPROXY for newer bcn releases and publishes
// a piggyback host notice on node via node.SetNotice so agents can mention upgrades in passing.
func startUpgradeNoticeWatcher(ctx context.Context, node *bcn.Node, currentVersion string, interval time.Duration) func() {
	return startUpgradeNoticeWatcherWithCheck(ctx, node, currentVersion, interval, func(checkCtx context.Context) (*upgrade.Result, error) {
		return upgrade.Check(checkCtx, upgrade.Options{
			CurrentVersion: currentVersion,
		})
	})
}

func startUpgradeNoticeWatcherWithCheck(
	ctx context.Context,
	node *bcn.Node,
	currentVersion string,
	interval time.Duration,
	checkFn func(context.Context) (*upgrade.Result, error),
) func() {
	if node == nil || interval <= 0 || checkFn == nil {
		return func() {}
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	runOnce := func() {
		checkCtx, checkCancel := context.WithTimeout(runCtx, upgradeCheckTimeout)
		res, err := checkFn(checkCtx)
		checkCancel()
		if err != nil {
			return
		}
		if res != nil {
			latest := strings.TrimPrefix(strings.TrimSpace(res.LatestVersion), "v")
			if latest != "" && !res.UpToDate && upgrade.CompareVersions(latest, currentVersion) > 0 {
				node.SetNotice(upgradeNoticeKey, fmt.Sprintf(upgradeNoticeTemplate, latest, currentVersion))
				return
			}
		}
		node.SetNotice(upgradeNoticeKey, "")
	}

	go func() {
		defer close(done)
		runOnce()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				runOnce()
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}
