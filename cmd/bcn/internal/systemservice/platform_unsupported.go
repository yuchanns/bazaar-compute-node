//go:build !linux && !darwin && !windows

package systemservice

import (
	"context"
	"fmt"
	"runtime"
)

func unsupportedErr() error {
	return fmt.Errorf("unsupported host service platform: %s", runtime.GOOS)
}

func registeredDataDir(_ context.Context) (string, bool) {
	return "", false
}

func platformInstall(_ context.Context, _ Context, _ bool) ([]string, error) {
	return nil, unsupportedErr()
}

func platformRestart(_ context.Context, _ Context) error {
	return unsupportedErr()
}

func platformStop(_ context.Context, _ Context) error {
	return unsupportedErr()
}

func platformUninstall(_ context.Context, _ Context) ([]string, error) {
	return nil, unsupportedErr()
}

func NativeStatusQuery(_ context.Context) (NativeStatus, error) {
	return NativeStatus{}, unsupportedErr()
}
