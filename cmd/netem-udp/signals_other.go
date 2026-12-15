// SPDX-License-Identifier: MIT

//go:build !unix

package main

import (
	"os"
	"os/signal"
)

func notifySignals(ch chan<- os.Signal) {
	signal.Notify(ch, os.Interrupt)
}

func stopSignals(ch chan<- os.Signal) {
	signal.Stop(ch)
}

func isSnapSignal(os.Signal) bool { return false }
