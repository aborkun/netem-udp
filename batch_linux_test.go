// SPDX-License-Identifier: MIT

//go:build linux && (amd64 || arm64)

package netem

import (
	"encoding/binary"
	"net"
	"syscall"
	"testing"
)

func TestParseRxOvflAndSocketBufs(t *testing.T) {
	// Construct a valid 64-bit Linux cmsghdr for SOL_SOCKET / SO_RXQ_OVFL.
	var oob [oobBufSize]byte
	binary.LittleEndian.PutUint64(oob[0:8], 20)
	binary.LittleEndian.PutUint32(oob[8:12], uint32(syscall.SOL_SOCKET))
	binary.LittleEndian.PutUint32(oob[12:16], uint32(soRxqOvfl))
	binary.LittleEndian.PutUint32(oob[16:20], 42)

	got, ok := parseRxOvfl(oob[:24])
	if !ok || got != 42 {
		t.Fatalf("parseRxOvfl = (%d, %v), want (42, true)", got, ok)
	}

	// Non-matching cmsg type must return false.
	binary.LittleEndian.PutUint32(oob[12:16], 999)
	if _, ok := parseRxOvfl(oob[:24]); ok {
		t.Fatal("expected false for unrelated cmsg type")
	}

	// Verify socketBufSizes reports positive kernel-granted buffer sizes on Linux.
	echo, stopEcho := startUDPEcho(t)
	defer stopEcho()
	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: echo.LocalAddr().String(),
		SocketBuf:  2 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emu.Close()
	st := emu.Stats()
	if st.SockRcvBuf <= 0 || st.SockSndBuf <= 0 {
		t.Fatalf("expected positive Linux SockRcvBuf/SockSndBuf, got (%d, %d)", st.SockRcvBuf, st.SockSndBuf)
	}

	// Verify SocketBuf < 0 preserves OS default without error.
	emuDef, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: echo.LocalAddr().String(),
		SocketBuf:  -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer emuDef.Close()
	if emuDef.Stats().SockRcvBuf <= 0 {
		t.Fatal("expected positive OS default SockRcvBuf")
	}

	// Verify live kernel SO_RXQ_OVFL delta reporting via udpBatchReader on a tiny rcvbuf.
	srv, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	_ = srv.SetReadBuffer(4096)
	enableRxOvfl(srv)

	cli, err := net.DialUDP("udp4", nil, srv.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	p := make([]byte, 1200)
	for i := 0; i < 200; i++ {
		_, _ = cli.Write(p)
	}
	br := newUDPBatchReader(srv, 32, 2048, false)
	// Drain pre-overflow queued packets, then send one post-overflow packet so Linux
	// attaches the cumulative sk_drops cmsg (SO_RXQ_OVFL).
	var totalOvfl uint64
	if _, ovfl, rerr := br.readBatch(); rerr != nil {
		t.Fatalf("readBatch 1: %v", rerr)
	} else {
		totalOvfl += ovfl
	}
	_, _ = cli.Write(p)
	if _, ovfl, rerr := br.readBatch(); rerr != nil {
		t.Fatalf("readBatch 2: %v", rerr)
	} else {
		totalOvfl += ovfl
	}
	if totalOvfl == 0 {
		t.Fatal("expected non-zero SO_RXQ_OVFL kernel drop count on 4 KiB rcvbuf overflow")
	}
}
