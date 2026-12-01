//go:build !windows

package main

import (
	"os"
	"os/signal"
	"syscall"

	"github.com/yuchanns/spacenet"
)

// startLogReopenHandler wires SIGHUP to reopen the logger file via PTYPE_SYSTEM,
// matching skynet-src/skynet_main.c:sigign / SIGHUP rotation.
func startLogReopenHandler(node *spacenet.Node) func() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGHUP)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-ch:
				node.Runtime().ReopenLogger()
			case <-stop:
				return
			}
		}
	}()
	return func() {
		signal.Stop(ch)
		close(stop)
	}
}
