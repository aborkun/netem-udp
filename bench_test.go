// SPDX-License-Identifier: MIT

package netem

import (
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkPktHeapPushPop(b *testing.B) {
	var h pktHeap
	t0 := time.Now()
	// Pre-fill 256 in-flight packets (typical BDP queue depth).
	for i := 0; i < 256; i++ {
		h.push(schedPkt{due: t0.Add(time.Duration(i) * time.Millisecond), seq: uint64(i)})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pkt := h.pop()
		pkt.due = t0.Add(time.Duration(i+256) * time.Millisecond)
		pkt.seq = uint64(i + 256)
		h.push(pkt)
	}
}

func BenchmarkRateLimiterShaperAdmit(b *testing.B) {
	rl := newRateLimiterWithMode(1000, 80*time.Millisecond, RateModeShaper, 0)
	t0 := time.Unix(1000, 0)
	var stats atomicDirStats
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now := t0.Add(time.Duration(i) * 12 * time.Microsecond)
		if _, qWait, ok := rl.admit(now, 1200); ok {
			stats.queueHist.record(qWait)
		}
	}
}

func BenchmarkMarkovLossTracked(b *testing.B) {
	ml := newMarkovLoss(0.20, 0.50, 42, 17)
	var stats, flowStats atomicDirStats
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ml.dropTracked(&stats, &flowStats)
	}
}

func BenchmarkUDPForwardNoDelay1200B(b *testing.B) {
	sink, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	defer sink.Close()
	_ = sink.SetReadBuffer(16 << 20)

	sinkDone := make(chan struct{})
	go func() {
		defer close(sinkDone)
		buf := make([]byte, 2048)
		for {
			if _, _, rerr := sink.ReadFromUDPAddrPort(buf); rerr != nil {
				return
			}
		}
	}()

	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: sink.LocalAddr().String(),
		Seed:       42,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = emu.Close()
		_ = sink.Close()
		<-sinkDone
	}()

	cli, err := net.DialUDP("udp4", nil, emu.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer cli.Close()
	_ = cli.SetWriteBuffer(16 << 20)

	payload := make([]byte, 1200)
	// Warm flow and buffer pool before timing.
	for i := 0; i < 64; i++ {
		_, _ = cli.Write(payload)
	}
	time.Sleep(15 * time.Millisecond)

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = cli.Write(payload)
	}
	b.StopTimer()
	deadline := time.Now().Add(2 * time.Second)
	want := uint64(b.N + 64)
	for time.Now().Before(deadline) {
		st := emu.Stats().Up
		if st.RxPkts+st.SockDrop >= want && st.TxPkts+st.QueueDrop >= st.RxPkts {
			break
		}
		time.Sleep(time.Millisecond)
	}
	st := emu.Stats().Up
	b.ReportMetric(float64(st.RxPkts)/float64(max(b.N+64, 1))*100, "rx%")
	b.ReportMetric(float64(st.TxPkts)/float64(max(b.N+64, 1))*100, "deliv%")
	b.ReportMetric(float64(st.SockDrop), "sockDrop")
}

func BenchmarkUDPForwardDelayed50ms1000M(b *testing.B) {
	sink, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	defer sink.Close()
	_ = sink.SetReadBuffer(16 << 20)

	sinkDone := make(chan struct{})
	go func() {
		defer close(sinkDone)
		buf := make([]byte, 2048)
		for {
			if _, _, rerr := sink.ReadFromUDPAddrPort(buf); rerr != nil {
				return
			}
		}
	}()

	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: sink.LocalAddr().String(),
		UpDelay:    25 * time.Millisecond,
		DownDelay:  25 * time.Millisecond,
		UpMbps:     1000,
		QueueDepth: 80 * time.Millisecond,
		Seed:       42,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = emu.Close()
		_ = sink.Close()
		<-sinkDone
	}()

	cli, err := net.DialUDP("udp4", nil, emu.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer cli.Close()
	_ = cli.SetWriteBuffer(16 << 20)

	payload := make([]byte, 1200)
	for i := 0; i < 64; i++ {
		_, _ = cli.Write(payload)
	}
	time.Sleep(40 * time.Millisecond)

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = cli.Write(payload)
	}
	b.StopTimer()
	time.Sleep(120 * time.Millisecond)
	st := emu.Stats().Up
	b.ReportMetric(float64(st.RxPkts)/float64(max(b.N+64, 1))*100, "rx%")
	b.ReportMetric(float64(st.TxPkts)/float64(max(b.N+64, 1))*100, "tx%")
	b.ReportMetric(float64(st.SockDrop), "sockDrop")
}

func BenchmarkUDPDownlink1200B(b *testing.B) {
	cli, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	defer cli.Close()
	_ = cli.SetReadBuffer(16 << 20)

	var cliRx atomic.Uint64
	cliDone := make(chan struct{})
	go func() {
		defer close(cliDone)
		buf := make([]byte, 2048)
		for {
			if _, _, rerr := cli.ReadFromUDPAddrPort(buf); rerr != nil {
				return
			}
			cliRx.Add(1)
		}
	}()

	srv, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()
	_ = srv.SetWriteBuffer(16 << 20)

	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: srv.LocalAddr().String(),
		DownDelay:  25 * time.Millisecond,
		DownMbps:   1000,
		QueueDepth: 80 * time.Millisecond,
		Seed:       42,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = emu.Close()
		_ = cli.Close()
		<-cliDone
	}()

	emuAP := emu.Addr().AddrPort()
	_, _ = cli.WriteToUDPAddrPort([]byte("hi"), emuAP)
	var peerAP netip.AddrPort
	buf := make([]byte, 64)
	_ = srv.SetReadDeadline(time.Now().Add(time.Second))
	_, peerAP, err = srv.ReadFromUDPAddrPort(buf)
	if err != nil {
		b.Fatal(err)
	}

	payload := make([]byte, 1200)
	for i := 0; i < 64; i++ {
		_, _ = srv.WriteToUDPAddrPort(payload, peerAP)
	}
	time.Sleep(40 * time.Millisecond)

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = srv.WriteToUDPAddrPort(payload, peerAP)
	}
	b.StopTimer()
	time.Sleep(120 * time.Millisecond)
	st := emu.Stats().Down
	b.ReportMetric(float64(st.TxPkts)/float64(max(b.N+64, 1))*100, "tx%")
	b.ReportMetric(float64(st.SockDrop), "sockDrop")
}

func BenchmarkLoopbackBurstCeiling(b *testing.B) {
	// 4 parallel senders saturate the Emulator front socket to measure real
	// multi-sender loopback forwarding throughput and kernel drop resilience.
	sink, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	defer sink.Close()
	_ = sink.SetReadBuffer(16 << 20)

	sinkDone := make(chan struct{})
	go func() {
		defer close(sinkDone)
		br := newUDPBatchReader(sink, frontBatchSize, 2048, false)
		for {
			if _, _, rerr := br.readBatch(); rerr != nil {
				return
			}
		}
	}()

	emu, err := Start(Config{
		ListenAddr: "127.0.0.1:0",
		TargetAddr: sink.LocalAddr().String(),
		UpDelay:    25 * time.Millisecond,
		UpLoss:     0.20,
		LossCorr:   0.35,
		UpMbps:     1000,
		QueueDepth: 80 * time.Millisecond,
		BufSize:    2048,
		Seed:       42,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = emu.Close()
		_ = sink.Close()
		<-sinkDone
	}()

	const senders = 4
	clis := make([]*net.UDPConn, senders)
	payload := make([]byte, 1200)
	for i := 0; i < senders; i++ {
		c, derr := net.DialUDP("udp4", nil, emu.Addr())
		if derr != nil {
			b.Fatal(derr)
		}
		defer c.Close()
		_ = c.SetWriteBuffer(16 << 20)
		clis[i] = c
		_, _ = c.Write(payload)
	}
	time.Sleep(40 * time.Millisecond)

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	t0 := time.Now()
	b.ResetTimer()
	var idx atomic.Int64
	var wg sync.WaitGroup
	for s := 0; s < senders; s++ {
		wg.Add(1)
		go func(c *net.UDPConn) {
			defer wg.Done()
			for {
				if idx.Add(1) > int64(b.N) {
					return
				}
				_, _ = c.Write(payload)
			}
		}(clis[s])
	}
	wg.Wait()
	elapsed := time.Since(t0)
	b.StopTimer()
	time.Sleep(120 * time.Millisecond)
	st := emu.Stats().Up
	b.ReportMetric(float64(st.RxBytes)*8/(elapsed.Seconds()*1e6), "rxMbps")
	b.ReportMetric(float64(st.TxBytes)*8/(elapsed.Seconds()*1e6), "txMbps")
	b.ReportMetric(float64(st.SockDrop), "sockDrop")
}

func BenchmarkSimLinkForward(b *testing.B) {
	t0 := time.Unix(1000, 0)
	sim, err := NewSim(Config{
		UpDelay:    25 * time.Millisecond,
		DownDelay:  55 * time.Millisecond,
		UpLoss:     0.10,
		DownLoss:   0.20,
		LossCorr:   0.40,
		UpMbps:     1000,
		DownMbps:   1000,
		QueueDepth: 80 * time.Millisecond,
		Seed:       42,
	}, t0)
	if err != nil {
		b.Fatal(err)
	}
	payload := make([]byte, 1200)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now := t0.Add(time.Duration(i) * 15 * time.Microsecond)
		sim.SendUp(now, payload)
		for {
			if _, ok := sim.PopUp(now); !ok {
				break
			}
		}
	}
}
