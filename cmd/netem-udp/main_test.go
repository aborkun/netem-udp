// SPDX-License-Identifier: MIT

//go:build unix

package main

import (
	"bytes"
	"encoding/json"
	"net"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type lockedBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestCLIAsymmetricBlackoutAndJSON(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "netem-udp")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	echo, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, rerr := echo.ReadFromUDPAddrPort(buf)
			if rerr != nil {
				return
			}
			_, _ = echo.WriteToUDPAddrPort(buf[:n], addr)
		}
	}()

	tmp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	listenAddr := tmp.LocalAddr().(*net.UDPAddr)
	_ = tmp.Close()

	var stdout, stderr lockedBuf
	cmd := exec.Command(bin,
		"-listen", listenAddr.String(),
		"-target", echo.LocalAddr().String(),
		"-delay", "0ms",
		"-down-delay", "10ms",
		"-up-loss", "0",
		"-down-loss", "0.25",
		"-up-rate", "80",
		"-up-rate-mode", "policer",
		"-down-rate", "100",
		"-down-rate-mode", "shaper",
		"-sock-buf", "2097152",
		"-step", "80ms:loss=1,160ms:loss=0",
		"-json",
		"-seed", "42",
	)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start cli: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(stderr.String(), "netem-udp listening=") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(stderr.String(), "netem-udp listening=") {
		_ = cmd.Process.Kill()
		t.Fatalf("cli did not start listening: stderr=%s", stderr.String())
	}

	cli, err := net.DialUDP("udp4", nil, listenAddr)
	if err != nil {
		_ = cmd.Process.Kill()
		t.Fatal(err)
	}
	defer cli.Close()

	for i := 0; i < 20; i++ {
		_, _ = cli.Write([]byte("hello-cli"))
		time.Sleep(12 * time.Millisecond)
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("cli exit: %v\nstderr=%s", err, stderr.String())
	}

	line := strings.TrimSpace(stdout.String())
	var snap map[string]any
	if err := json.Unmarshal([]byte(line), &snap); err != nil {
		t.Fatalf("invalid final JSON: %v\nstdout=%q\nstderr=%s", err, line, stderr.String())
	}
	if snap["tag"] != "FINAL" {
		t.Fatalf("tag = %v, want FINAL", snap["tag"])
	}
	up := snap["up"].(map[string]any)
	if uint64(up["rx_pkts"].(float64)) != 20 {
		t.Fatalf("up.rx_pkts = %v, want 20", up["rx_pkts"])
	}
	if _, ok := up["queue_p95_ms"]; !ok {
		t.Fatalf("missing queue_p95_ms in CLI JSON: %+v", up)
	}
}
