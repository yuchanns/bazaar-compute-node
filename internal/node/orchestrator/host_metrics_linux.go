//go:build linux

package orchestrator

import (
	"bytes"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

var (
	linuxOSInfoOnce sync.Once
	linuxOSName     string
	linuxOSRelease  string
	linuxOSMachine  string

	linuxCPUMu    sync.Mutex
	linuxLastIdle uint64
	linuxLastTot  uint64
	linuxHasLast  bool
)

func initLinuxOSInfo() {
	linuxOSInfoOnce.Do(func() {
		linuxOSName = "Linux"
		var u unix.Utsname
		if err := unix.Uname(&u); err == nil {
			linuxOSRelease = cString(u.Release[:])
			linuxOSMachine = cString(u.Machine[:])
		}
		if linuxOSMachine == "" {
			linuxOSMachine = runtime.GOARCH
		}
		if raw, err := os.ReadFile("/etc/os-release"); err == nil {
			var name, verID string
			for line := range strings.SplitSeq(string(raw), "\n") {
				line = strings.TrimSpace(line)
				if k, v, ok := strings.Cut(line, "="); ok {
					v = strings.Trim(v, `"'`)
					switch k {
					case "NAME":
						name = v
					case "VERSION_ID":
						verID = v
					}
				}
			}
			if name != "" && verID != "" {
				linuxOSName = name + " " + verID
			} else if name != "" {
				linuxOSName = name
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
	initLinuxOSInfo()
	return HostMetrics{
		System:    "Linux",
		Name:      linuxOSName,
		Release:   linuxOSRelease,
		Machine:   linuxOSMachine,
		StartedMs: processStartedAtMs,
		CPU: HostCPUMetrics{
			Cores:   runtime.NumCPU(),
			Percent: linuxCPUPercent(),
		},
		Memory: linuxMemoryMetrics(),
		Disks:  linuxDiskMetrics(),
	}
}

func readLinuxProcStat() (idle, total uint64, ok bool) {
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0, false
	}
	firstLine, _, _ := strings.Cut(string(raw), "\n")
	fields := strings.Fields(firstLine)
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0, false
	}
	var vals []uint64
	for _, f := range fields[1:] {
		n, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			break
		}
		vals = append(vals, n)
		total += n
	}
	if len(vals) < 4 {
		return 0, 0, false
	}
	idle = vals[3]
	if len(vals) > 4 {
		idle += vals[4] // iowait
	}
	return idle, total, true
}

func linuxCPUPercent() float64 {
	idle1, tot1, ok := readLinuxProcStat()
	if !ok {
		return 0
	}
	linuxCPUMu.Lock()
	prevIdle, prevTot, hasPrev := linuxLastIdle, linuxLastTot, linuxHasLast
	linuxLastIdle, linuxLastTot, linuxHasLast = idle1, tot1, true
	linuxCPUMu.Unlock()

	if !hasPrev || tot1 <= prevTot {
		time.Sleep(100 * time.Millisecond)
		idle2, tot2, ok2 := readLinuxProcStat()
		if !ok2 || tot2 <= tot1 {
			return 0
		}
		linuxCPUMu.Lock()
		linuxLastIdle, linuxLastTot, linuxHasLast = idle2, tot2, true
		linuxCPUMu.Unlock()
		prevIdle, prevTot = idle1, tot1
		idle1, tot1 = idle2, tot2
	}
	dTot := tot1 - prevTot
	if dTot == 0 {
		return 0
	}
	dIdle := uint64(0)
	if idle1 >= prevIdle {
		dIdle = idle1 - prevIdle
	}
	pct := float64(dTot-min(dIdle, dTot)) / float64(dTot) * 100.0
	return math.Round(pct*10) / 10
}

func linuxMemoryMetrics() HostMemoryMetrics {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return HostMemoryMetrics{}
	}
	var totalKB, availKB, freeKB, buffersKB, cachedKB uint64
	hasAvail := false
	for line := range strings.SplitSeq(string(raw), "\n") {
		k, rest, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		v, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			continue
		}
		switch strings.TrimSpace(k) {
		case "MemTotal":
			totalKB = v
		case "MemAvailable":
			availKB = v
			hasAvail = true
		case "MemFree":
			freeKB = v
		case "Buffers":
			buffersKB = v
		case "Cached":
			cachedKB = v
		}
	}
	total := totalKB * 1024
	if !hasAvail {
		availKB = freeKB + buffersKB + cachedKB
	}
	avail := availKB * 1024
	if avail > total {
		avail = total
	}
	return HostMemoryMetrics{
		Total: total,
		Used:  total - avail,
	}
}

func linuxDiskMetrics() []HostDiskMetric {
	raw, err := os.ReadFile("/proc/self/mounts")
	if err != nil {
		return []HostDiskMetric{}
	}
	type diskKey struct {
		total uint64
		free  uint64
	}
	seen := make(map[diskKey]struct{})
	disks := make([]HostDiskMetric, 0)
	for line := range strings.SplitSeq(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		dev, mount, fstype := fields[0], fields[1], fields[2]
		if !strings.HasPrefix(dev, "/") && fstype != "zfs" && fstype != "btrfs" {
			continue
		}
		if isIgnoredDiskFSType(fstype) {
			continue
		}
		mount = strings.ReplaceAll(mount, `\040`, " ")
		var st unix.Statfs_t
		if err := unix.Statfs(mount, &st); err != nil {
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
