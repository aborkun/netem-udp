// SPDX-License-Identifier: MIT

//go:build unix

package main

import (
	"os"
	"os/signal"
	"syscall"
)

func notifySignals(ch chan<- os.Signal) {
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM, syscall.SIGUSR1)
}

func stopSignals(ch chan<- os.Signal) {
	signal.Stop(ch)
}

func isSnapSignal(sig os.Signal) bool {
	return sig == syscall.SIGUSR1
}
