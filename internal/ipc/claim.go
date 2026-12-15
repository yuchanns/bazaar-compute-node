package ipc

import (
	"fmt"
	"net"
	"sync"
)

var (
	claimMu sync.Mutex
	claimed = map[string]net.Listener{}
)

// Claim binds endpoint exclusively before the node starts and reserves the listener
// for the matching IPC server in this process. Calling the returned release function
// closes the listener if the server never took ownership (for example, on an earlier
// startup error).
func Claim(endpoint string) (func(), error) {
	claimMu.Lock()
	if _, exists := claimed[endpoint]; exists {
		claimMu.Unlock()
		return nil, fmt.Errorf("%s is served by another node", endpoint)
	}
	l, err := listen(endpoint)
	if err != nil {
		claimMu.Unlock()
		return nil, err
	}
	claimed[endpoint] = l
	claimMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			claimMu.Lock()
			held := claimed[endpoint] == l
			if held {
				delete(claimed, endpoint)
			}
			claimMu.Unlock()
			if held {
				_ = l.Close()
			}
		})
	}, nil
}

func takeOrListen(endpoint string) (net.Listener, error) {
	claimMu.Lock()
	l, ok := claimed[endpoint]
	if ok {
		delete(claimed, endpoint)
	}
	claimMu.Unlock()
	if ok {
		return l, nil
	}
	return listen(endpoint)
}
