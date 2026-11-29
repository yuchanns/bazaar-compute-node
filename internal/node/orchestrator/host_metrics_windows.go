//go:build windows

package orchestrator

import (
	"fmt"
	"math"
	"runtime"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	kernel32Metrics          = windows.NewLazySystemDLL("kernel32.dll")
	procGlobalMemoryStatusEx = kernel32Metrics.NewProc("GlobalMemoryStatusEx")
	procGetSystemTimes       = kernel32Metrics.NewProc("GetSystemTimes")
	procGetLogicalDrives     = kernel32Metrics.NewProc("GetLogicalDriveStringsW")
	procGetDriveTypeW        = kernel32Metrics.NewProc("GetDriveTypeW")

	winCPUMu       sync.Mutex
	winLastIdle    uint64
	winLastKernel  uint64
	winLastUser    uint64
	winHasLastTime bool
)

type memoryStatusEx struct {
	Length               uint32
	MemoryLoad           uint32
	TotalPhys            uint64
	AvailPhys            uint64
	TotalPageFile        uint64
	AvailPageFile        uint64
	TotalVirtual         uint64
	AvailVirtual         uint64
	AvailExtendedVirtual uint64
}

func collectHostMetrics() HostMetrics {
	ver := windows.RtlGetVersion()
	name := "Windows"
	release := ""
	if ver != nil {
		release = fmt.Sprintf("%d.%d.%d", ver.MajorVersion, ver.MinorVersion, ver.BuildNumber)
		if ver.MajorVersion == 10 && ver.BuildNumber >= 22000 {
			name = "Windows 11"
		} else {
			name = fmt.Sprintf("Windows %d", ver.MajorVersion)
		}
	}
	return HostMetrics{
		System:    "Windows",
		Name:      name,
		Release:   release,
		Machine:   runtime.GOARCH,
		StartedMs: processStartedAtMs,
		CPU: HostCPUMetrics{
			Cores:   runtime.NumCPU(),
			Percent: windowsCPUPercent(),
		},
		Memory: windowsMemoryMetrics(),
		Disks:  windowsDiskMetrics(),
	}
}

func filetimeToUint64(ft windows.Filetime) uint64 {
	return (uint64(ft.HighDateTime) << 32) | uint64(ft.LowDateTime)
}

func readWindowsSystemTimes() (idle, kernel, user uint64, ok bool) {
	var ftIdle, ftKernel, ftUser windows.Filetime
	r1, _, _ := procGetSystemTimes.Call(
		uintptr(unsafe.Pointer(&ftIdle)),
		uintptr(unsafe.Pointer(&ftKernel)),
		uintptr(unsafe.Pointer(&ftUser)),
	)
	if r1 == 0 {
		return 0, 0, 0, false
	}
	return filetimeToUint64(ftIdle), filetimeToUint64(ftKernel), filetimeToUint64(ftUser), true
}

func windowsCPUPercent() float64 {
	i1, k1, u1, ok := readWindowsSystemTimes()
	if !ok {
		return 0
	}
	winCPUMu.Lock()
	pi, pk, pu, hasPrev := winLastIdle, winLastKernel, winLastUser, winHasLastTime
	winLastIdle, winLastKernel, winLastUser, winHasLastTime = i1, k1, u1, true
	winCPUMu.Unlock()

	if !hasPrev || (k1+u1) <= (pk+pu) {
		time.Sleep(100 * time.Millisecond)
		i2, k2, u2, ok2 := readWindowsSystemTimes()
		if !ok2 || (k2+u2) <= (k1+u1) {
			return 0
		}
		winCPUMu.Lock()
		winLastIdle, winLastKernel, winLastUser, winHasLastTime = i2, k2, u2, true
		winCPUMu.Unlock()
		pi, pk, pu = i1, k1, u1
		i1, k1, u1 = i2, k2, u2
	}
	dTot := (k1 - pk) + (u1 - pu)
	if dTot == 0 {
		return 0
	}
	dIdle := uint64(0)
	if i1 >= pi {
		dIdle = i1 - pi
	}
	pct := float64(dTot-min(dIdle, dTot)) / float64(dTot) * 100.0
	return math.Round(pct*10) / 10
}

func windowsMemoryMetrics() HostMemoryMetrics {
	var st memoryStatusEx
	st.Length = uint32(unsafe.Sizeof(st))
	r1, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&st)))
	if r1 == 0 || st.TotalPhys == 0 {
		return HostMemoryMetrics{}
	}
	used := uint64(0)
	if st.TotalPhys >= st.AvailPhys {
		used = st.TotalPhys - st.AvailPhys
	}
	return HostMemoryMetrics{
		Total: st.TotalPhys,
		Used:  used,
	}
}

func windowsDiskMetrics() []HostDiskMetric {
	buf := make([]uint16, 256)
	n, _, _ := procGetLogicalDrives.Call(uintptr(len(buf)), uintptr(unsafe.Pointer(&buf[0])))
	if n == 0 || int(n) >= len(buf) {
		return []HostDiskMetric{}
	}
	type diskKey struct {
		total uint64
		free  uint64
	}
	seen := make(map[diskKey]struct{})
	disks := make([]HostDiskMetric, 0)
	for i := 0; i < int(n); {
		end := i
		for end < int(n) && buf[end] != 0 {
			end++
		}
		if end == i {
			break
		}
		root := windows.UTF16ToString(buf[i:end])
		i = end + 1
		rootPtr, err := windows.UTF16PtrFromString(root)
		if err != nil {
			continue
		}
		dt, _, _ := procGetDriveTypeW.Call(uintptr(unsafe.Pointer(rootPtr)))
		if dt == windows.DRIVE_CDROM || dt == windows.DRIVE_NO_ROOT_DIR || dt == windows.DRIVE_UNKNOWN {
			continue
		}
		var freeAvail, totalBytes, totalFree uint64
		if err := windows.GetDiskFreeSpaceEx(rootPtr, &freeAvail, &totalBytes, &totalFree); err != nil || totalBytes == 0 {
			continue
		}
		key := diskKey{total: totalBytes, free: totalFree}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		used := uint64(0)
		if totalBytes >= totalFree {
			used = totalBytes - totalFree
		}
		disks = append(disks, HostDiskMetric{
			Mount: root,
			Total: totalBytes,
			Used:  used,
		})
	}
	return disks
}
