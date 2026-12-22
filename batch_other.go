// SPDX-License-Identifier: MIT

//go:build !(linux && (amd64 || arm64))

package netem

import (
	"net"
	"net/netip"
)

const (
	frontBatchSize = 1
	backBatchSize  = 1
	sendBatchSize  = 32
)

func enableRxOvfl(*net.UDPConn) {}

func socketBufSizes(*net.UDPConn) (rcv, snd int) { return 0, 0 }

type udpBatchReader struct {
	conn      *net.UDPConn
	connected bool
	buf       []byte
	lastLen   int
	lastAP    netip.AddrPort
}

func newUDPBatchReader(conn *net.UDPConn, _, bufSize int, connected bool) *udpBatchReader {
	return &udpBatchReader{
		conn:      conn,
		connected: connected,
		buf:       make([]byte, bufSize),
	}
}

func (b *udpBatchReader) reset(conn *net.UDPConn, connected bool) {
	b.conn = conn
	b.connected = connected
}

func (b *udpBatchReader) release() {
	b.conn = nil
}

func (b *udpBatchReader) payload(int) []byte {
	return b.buf[:b.lastLen]
}

func (b *udpBatchReader) addr(int) netip.AddrPort {
	return b.lastAP
}

func (b *udpBatchReader) readBatch() (count int, rxOvflDelta uint64, err error) {
	if b.connected {
		n, rerr := b.conn.Read(b.buf)
		if rerr != nil {
			return 0, 0, rerr
		}
		b.lastLen = n
		return 1, 0, nil
	}
	n, ap, rerr := b.conn.ReadFromUDPAddrPort(b.buf)
	if rerr != nil {
		return 0, 0, rerr
	}
	b.lastLen = n
	b.lastAP = ap
	return 1, 0, nil
}

type udpBatchWriter struct{}

func (w *udpBatchWriter) writeBatch(pkts []schedPkt) (sentPkts, sentBytes uint64) {
	for i := range pkts {
		pkt := &pkts[i]
		var werr error
		if pkt.dst.IsValid() {
			_, werr = pkt.conn.WriteToUDPAddrPort((*pkt.bp)[:pkt.n], pkt.dst)
		} else {
			_, werr = pkt.conn.Write((*pkt.bp)[:pkt.n])
		}
		if werr == nil {
			sentPkts++
			sentBytes += uint64(pkt.n)
		}
	}
	return sentPkts, sentBytes
}
