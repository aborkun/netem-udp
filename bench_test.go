// SPDX-License-Identifier: MIT

package netem

import (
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
