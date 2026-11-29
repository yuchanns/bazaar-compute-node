//go:build darwin

package orchestrator

import (
	"bytes"
	"context"
	"math"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

var (
	darwinOSInfoOnce sync.Once
	darwinOSName     string
	darwinOSRelease  string
	darwinOSMachine  string
)

func initDarwinOSInfo() {
	darwinOSInfoOnce.Do(func() {
		darwinOSName = "macOS"
		var u unix.Utsname
		if err := unix.Uname(&u); err == nil {
			darwinOSRelease = cString(u.Release[:])
			darwinOSMachine = cString(u.Machine[:])
		}
		if darwinOSMachine == "" {
			darwinOSMachine = runtime.GOARCH
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(ctx, "sw_vers", "-productVersion").Output(); err == nil {
			if ver := strings.TrimSpace(string(out)); ver != "" {
				darwinOSName = "macOS " + ver
			}
		}
	})
}

func cString(b []byte) string {
	if idx := bytes.IndexByte(b, 0); idx >= 0 {
		b = b[:idx]
	}
	return string(b)
}

func collectHostMetrics() HostMetrics {
	initDarwinOSInfo()
	return HostMetrics{
		System:    "Darwin",
		Name:      darwinOSName,
		Release:   darwinOSRelease,
		Machine:   darwinOSMachine,
		StartedMs: processStartedAtMs,
		CPU: HostCPUMetrics{
			Cores:   runtime.NumCPU(),
			Percent: darwinCPUPercent(),
		},
		Memory: darwinMemoryMetrics(),
		Disks:  darwinDiskMetrics(),
	}
}

func darwinCPUPercent() float64 {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-A", "-o", "%cpu=").Output()
	if err != nil {
		return 0
	}
	var sum float64
	for line := range strings.SplitSeq(string(out), "\n") {
		f, err := strconv.ParseFloat(strings.TrimSpace(line), 64)
		if err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			sum += f
		}
	}
	cores := float64(max(1, runtime.NumCPU()))
	pct := math.Round((sum/cores)*10) / 10
	return max(0, min(100, pct))
}

func darwinMemoryMetrics() HostMemoryMetrics {
	total, err := unix.SysctlUint64("hw.memsize")
	if err != nil || total == 0 {
		return HostMemoryMetrics{}
	}
	pageSize := uint64(unix.Getpagesize())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "vm_stat").Output()
	if err != nil {
		return HostMemoryMetrics{Total: total}
	}
	var freePages, inactivePages, speculativePages uint64
	for line := range strings.SplitSeq(string(out), "\n") {
		if strings.Contains(line, "page size of") {
			fields := strings.Fields(line)
			for i, f := range fields {
				if f == "of" && i+1 < len(fields) {
					if ps, perr := strconv.ParseUint(fields[i+1], 10, 64); perr == nil && ps > 0 {
						pageSize = ps
					}
				}
			}
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		v = strings.TrimSuffix(strings.TrimSpace(v), ".")
		pages, perr := strconv.ParseUint(v, 10, 64)
		if perr != nil {
			continue
		}
		switch strings.TrimSpace(k) {
		case "Pages free":
			freePages = pages
		case "Pages inactive":
			inactivePages = pages
		case "Pages speculative":
			speculativePages = pages
		}
	}
	avail := (freePages + inactivePages + speculativePages) * pageSize
	if avail > total {
		avail = total
	}
	return HostMemoryMetrics{
		Total: total,
		Used:  total - avail,
	}
}

func darwinDiskMetrics() []HostDiskMetric {
	n, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil || n <= 0 {
		return []HostDiskMetric{}
	}
	buf := make([]unix.Statfs_t, n)
	n, err = unix.Getfsstat(buf, unix.MNT_NOWAIT)
	if err != nil || n <= 0 {
		return []HostDiskMetric{}
	}
	type diskKey struct {
		total uint64
		free  uint64
	}
	seen := make(map[diskKey]struct{})
	disks := make([]HostDiskMetric, 0, n)
	for _, st := range buf[:n] {
		fstype := cString(st.Fstypename[:])
		if isIgnoredDiskFSType(fstype) || fstype == "devfs" || fstype == "autofs" {
			continue
		}
		mount := cString(st.Mntonname[:])
		if mount == "" {
			continue
		}
		bsize := uint64(st.Bsize)
		total := st.Blocks * bsize
		free := st.Bfree * bsize
		if total == 0 {
			continue
		}
		key := diskKey{total: total, free: free}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		used := uint64(0)
		if total >= free {
			used = total - free
		}
		disks = append(disks, HostDiskMetric{
			Mount: mount,
			Total: total,
			Used:  used,
		})
	}
	return disks
}
