package orchestrator

import (
	"strings"
	"time"
)

var processStartedAtMs = time.Now().UnixMilli()

// HostCPUMetrics matches 0.3 node-management node.py cpu metrics.
type HostCPUMetrics struct {
	Cores   int     `json:"cores"`
	Percent float64 `json:"percent"`
}

// HostMemoryMetrics matches 0.3 node-management node.py memory metrics.
type HostMemoryMetrics struct {
	Total uint64 `json:"total"`
	Used  uint64 `json:"used"`
}

// HostDiskMetric matches 0.3 node-management node.py disk metrics.
type HostDiskMetric struct {
	Mount string `json:"mount"`
	Total uint64 `json:"total"`
	Used  uint64 `json:"used"`
}

// HostMetrics carries the 0.3 node.info host system/CPU/memory/disk metrics (F71).
type HostMetrics struct {
	System    string            `json:"system"`
	Name      string            `json:"name"`
	Release   string            `json:"release"`
	Machine   string            `json:"machine"`
	StartedMs int64             `json:"started_ms"`
	CPU       HostCPUMetrics    `json:"cpu"`
	Memory    HostMemoryMetrics `json:"memory"`
	Disks     []HostDiskMetric  `json:"disks"`
}

func isIgnoredDiskFSType(fstype string) bool {
	switch strings.ToLower(strings.TrimSpace(fstype)) {
	case "squashfs", "iso9660", "udf", "cdfs":
		return true
	default:
		return false
	}
}
