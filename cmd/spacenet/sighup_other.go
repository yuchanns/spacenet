//go:build windows

package main

import "github.com/yuchanns/spacenet"

func startLogReopenHandler(_ *spacenet.Node) func() {
	return func() {}
}
