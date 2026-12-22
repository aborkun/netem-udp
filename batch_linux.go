// SPDX-License-Identifier: MIT

//go:build linux && (amd64 || arm64)

package netem

import (
	"encoding/binary"
	"net"
	"net/netip"
	"runtime"
	"syscall"
	"unsafe"
)

const (
	frontBatchSize = 32
	backBatchSize  = 16
	sendBatchSize  = 32
	soRxqOvfl      = 40 // Linux asm-generic/socket.h SO_RXQ_OVFL
	oobBufSize     = 32 // fits 16-byte 64-bit cmsghdr + 4-byte uint32 + alignment
)

// mmsghdr matches Linux 64-bit struct mmsghdr (sizeof == 64).
type mmsghdr struct {
	hdr    syscall.Msghdr
	msgLen uint32
	_      [4]byte
}

func enableRxOvfl(conn *net.UDPConn) {
	rc, err := conn.SyscallConn()
	if err != nil {
		return
	}
	_ = rc.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, soRxqOvfl, 1)
	})
}

func socketBufSizes(conn *net.UDPConn) (rcv, snd int) {
	rc, err := conn.SyscallConn()
	if err != nil {
		return 0, 0
	}
	_ = rc.Control(func(fd uintptr) {
		if v, gerr := syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF); gerr == nil {
			rcv = v
		}
		if v, gerr := syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF); gerr == nil {
			snd = v
		}
	})
	return rcv, snd
}

type udpBatchReader struct {
	conn       *net.UDPConn
	raw        syscall.RawConn
	readFn     func(uintptr) bool // pre-bound to avoid closure alloc per Read
	connected  bool
	bufSize    int
	batchN     int
	slab       []byte
	msgs       []mmsghdr
	iovs       []syscall.Iovec
	sas        []syscall.RawSockaddrAny
	oobs       [][oobBufSize]byte
	prevCount  int
	disabled   bool
	fallbackAP netip.AddrPort
	got        int
	sysErr     syscall.Errno
	hasOvfl    bool
	lastOvfl   uint32
}

func newUDPBatchReader(conn *net.UDPConn, batchN, bufSize int, connected bool) *udpBatchReader {
	b := &udpBatchReader{
		conn:      conn,
		connected: connected,
		bufSize:   bufSize,
		batchN:    batchN,
		slab:      make([]byte, batchN*bufSize),
		msgs:      make([]mmsghdr, batchN),
		iovs:      make([]syscall.Iovec, batchN),
		oobs:      make([][oobBufSize]byte, batchN),
		prevCount: batchN,
	}
	b.readFn = b.doRead
	if !connected {
		b.sas = make([]syscall.RawSockaddrAny, batchN)
	}
	for i := 0; i < batchN; i++ {
		off := i * bufSize
		b.iovs[i] = syscall.Iovec{
			Base: &b.slab[off],
			Len:  uint64(bufSize),
		}
		b.msgs[i].hdr.Iov = &b.iovs[i]
		b.msgs[i].hdr.Iovlen = 1
		if !connected {
			b.msgs[i].hdr.Name = (*byte)(unsafe.Pointer(&b.sas[i]))
			b.msgs[i].hdr.Namelen = syscall.SizeofSockaddrAny
		}
		b.msgs[i].hdr.Control = &b.oobs[i][0]
		b.msgs[i].hdr.Controllen = oobBufSize
	}
	if conn != nil {
		b.reset(conn, connected)
	}
	return b
}

func (b *udpBatchReader) reset(conn *net.UDPConn, connected bool) {
	b.conn = conn
	b.connected = connected
	b.hasOvfl = false
	b.lastOvfl = 0
	b.prevCount = b.batchN
	rc, err := conn.SyscallConn()
	if err != nil {
		b.raw = nil
		b.disabled = true
		return
	}
	b.raw = rc
	b.disabled = false
}

func (b *udpBatchReader) release() {
	b.conn = nil
	b.raw = nil
}

func (b *udpBatchReader) doRead(fd uintptr) bool {
	for {
		n, _, errno := syscall.Syscall6(
			sysRecvMmsg,
			fd,
			uintptr(unsafe.Pointer(&b.msgs[0])),
			uintptr(b.batchN),
			syscall.MSG_DONTWAIT,
			0,
			0,
		)
		if errno == syscall.EINTR {
			continue
		}
		if errno == syscall.EAGAIN || errno == syscall.EWOULDBLOCK {
			return false
		}
		if errno != 0 {
			b.sysErr = errno
			return true
		}
		if n == 0 {
			return false
		}
		b.got = int(n)
		return true
	}
}

func (b *udpBatchReader) payload(i int) []byte {
	off := i * b.bufSize
	n := int(b.msgs[i].msgLen)
	if n > b.bufSize {
		n = b.bufSize
	}
	return b.slab[off : off+n]
}

func (b *udpBatchReader) addr(i int) netip.AddrPort {
	if b.connected {
		return netip.AddrPort{}
	}
	if b.disabled {
		return b.fallbackAP
	}
	return decodeSockaddr(&b.sas[i], b.msgs[i].hdr.Namelen)
}

func (b *udpBatchReader) readBatch() (count int, rxOvflDelta uint64, err error) {
	if b.disabled {
		if b.connected {
			n, rerr := b.conn.Read(b.slab[:b.bufSize])
			if rerr != nil {
				return 0, 0, rerr
			}
			b.msgs[0].msgLen = uint32(n)
			return 1, 0, nil
		}
		n, ap, rerr := b.conn.ReadFromUDPAddrPort(b.slab[:b.bufSize])
		if rerr != nil {
			return 0, 0, rerr
		}
		b.msgs[0].msgLen = uint32(n)
		b.fallbackAP = ap
		return 1, 0, nil
	}

	// Only reset slots written by the previous call.
	for i := 0; i < b.prevCount; i++ {
		if !b.connected {
			b.msgs[i].hdr.Namelen = syscall.SizeofSockaddrAny
		}
		b.msgs[i].hdr.Controllen = oobBufSize
		b.msgs[i].hdr.Flags = 0
		b.msgs[i].msgLen = 0
	}

	b.got = 0
	b.sysErr = 0
	rerr := b.raw.Read(b.readFn)
	runtime.KeepAlive(b)

	if rerr != nil {
		return 0, 0, rerr
	}
	if b.sysErr != 0 {
		if b.sysErr == syscall.ENOSYS || b.sysErr == syscall.EPERM {
			b.disabled = true
			return b.readBatch()
		}
		return 0, 0, b.sysErr
	}

	got := b.got
	b.prevCount = got
	for i := 0; i < got; i++ {
		if clen := int(b.msgs[i].hdr.Controllen); clen >= 20 {
			if ovfl, ok := parseRxOvfl(b.oobs[i][:min(clen, oobBufSize)]); ok {
				if !b.hasOvfl {
					rxOvflDelta += uint64(ovfl)
					b.lastOvfl = ovfl
					b.hasOvfl = true
				} else if ovfl != b.lastOvfl {
					rxOvflDelta += uint64(uint32(ovfl - b.lastOvfl))
					b.lastOvfl = ovfl
				}
			}
		}
	}
	return got, rxOvflDelta, nil
}

func parseRxOvfl(oob []byte) (uint32, bool) {
	// 64-bit Linux cmsghdr: Len(uint64=8) + Level(int32=4) + Type(int32=4) = 16B.
	for off := 0; off+16 <= len(oob); {
		cmsgLen := int(binary.LittleEndian.Uint64(oob[off : off+8]))
		if cmsgLen < 16 || off+cmsgLen > len(oob) {
			break
		}
		level := int32(binary.LittleEndian.Uint32(oob[off+8 : off+12]))
		typ := int32(binary.LittleEndian.Uint32(oob[off+12 : off+16]))
		if level == syscall.SOL_SOCKET && typ == soRxqOvfl && cmsgLen >= 20 {
			return binary.LittleEndian.Uint32(oob[off+16 : off+20]), true
		}
		step := (cmsgLen + 7) &^ 7
		if step <= 0 {
			break
		}
		off += step
	}
	return 0, false
}

func decodeSockaddr(sa *syscall.RawSockaddrAny, namelen uint32) netip.AddrPort {
	if namelen < 2 {
		return netip.AddrPort{}
	}
	family := *(*uint16)(unsafe.Pointer(sa))
	switch family {
	case syscall.AF_INET:
		if namelen < syscall.SizeofSockaddrInet4 {
			return netip.AddrPort{}
		}
		sa4 := (*syscall.RawSockaddrInet4)(unsafe.Pointer(sa))
		port := uint16(sa4.Port>>8) | uint16(sa4.Port<<8)
		return netip.AddrPortFrom(netip.AddrFrom4(sa4.Addr), port)
	case syscall.AF_INET6:
		if namelen < syscall.SizeofSockaddrInet6 {
			return netip.AddrPort{}
		}
		sa6 := (*syscall.RawSockaddrInet6)(unsafe.Pointer(sa))
		port := uint16(sa6.Port>>8) | uint16(sa6.Port<<8)
		addr := netip.AddrFrom16(sa6.Addr).Unmap()
		if sa6.Scope_id != 0 {
			if ifi, err := net.InterfaceByIndex(int(sa6.Scope_id)); err == nil {
				addr = addr.WithZone(ifi.Name)
			}
		}
		return netip.AddrPortFrom(addr, port)
	default:
		return netip.AddrPort{}
	}
}

func htons(p uint16) uint16 {
	return (p >> 8) | (p << 8)
}

var sendZeroByte byte

type udpBatchWriter struct {
	conn     *net.UDPConn
	raw      syscall.RawConn
	writeFn  func(uintptr) bool // pre-bound to avoid closure alloc per Write
	disabled bool
	off      int
	rem      int
	sent     int
	sysErr   syscall.Errno
	msgs     [sendBatchSize]mmsghdr
	iovs     [sendBatchSize]syscall.Iovec
	sas      [sendBatchSize]syscall.RawSockaddrAny
}

func (w *udpBatchWriter) initConn(conn *net.UDPConn) bool {
	if w.disabled {
		return false
	}
	if w.writeFn == nil {
		w.writeFn = w.doWrite
	}
	if w.conn == conn {
		return w.raw != nil
	}
	w.conn = conn
	rc, err := conn.SyscallConn()
	if err != nil {
		w.raw = nil
		w.disabled = true
		return false
	}
	w.raw = rc
	return true
}

func (w *udpBatchWriter) doWrite(fd uintptr) bool {
	for {
		r, _, errno := syscall.Syscall6(
			sysSendMmsg,
			fd,
			uintptr(unsafe.Pointer(&w.msgs[w.off])),
			uintptr(w.rem),
			syscall.MSG_DONTWAIT,
			0,
			0,
		)
		if errno == syscall.EINTR {
			continue
		}
		if errno == syscall.EAGAIN || errno == syscall.EWOULDBLOCK {
			return false
		}
		if errno != 0 {
			w.sysErr = errno
			return true
		}
		w.sent = int(r)
		return true
	}
}

// writeBatch transmits pkts (which must share the same conn) via sendmmsg,
// falling back cleanly to single-packet writes when needed. Returns the number
// of successfully transmitted packets and bytes.
func (w *udpBatchWriter) writeBatch(pkts []schedPkt) (sentPkts, sentBytes uint64) {
	if len(pkts) == 0 {
		return 0, 0
	}
	if len(pkts) == 1 || !w.initConn(pkts[0].conn) {
		return writeSingleFallback(pkts)
	}

	conn := pkts[0].conn
	isV6 := pkts[0].dstIsV6
	n := len(pkts)
	for i := 0; i < n; i++ {
		pkt := &pkts[i]
		if pkt.dst.IsValid() && pkt.dst.Addr().Zone() != "" {
			return writeSingleFallback(pkts)
		}
		if pkt.n > 0 {
			w.iovs[i] = syscall.Iovec{Base: &(*pkt.bp)[0], Len: uint64(pkt.n)}
		} else {
			w.iovs[i] = syscall.Iovec{Base: &sendZeroByte, Len: 0}
		}
		m := &w.msgs[i]
		m.hdr = syscall.Msghdr{
			Iov:    &w.iovs[i],
			Iovlen: 1,
		}
		m.msgLen = 0
		if pkt.dst.IsValid() {
			if isV6 {
				sa6 := (*syscall.RawSockaddrInet6)(unsafe.Pointer(&w.sas[i]))
				*sa6 = syscall.RawSockaddrInet6{
					Family: syscall.AF_INET6,
					Port:   htons(pkt.dst.Port()),
					Addr:   pkt.dst.Addr().As16(),
				}
				m.hdr.Name = (*byte)(unsafe.Pointer(sa6))
				m.hdr.Namelen = syscall.SizeofSockaddrInet6
			} else {
				sa4 := (*syscall.RawSockaddrInet4)(unsafe.Pointer(&w.sas[i]))
				*sa4 = syscall.RawSockaddrInet4{
					Family: syscall.AF_INET,
					Port:   htons(pkt.dst.Port()),
					Addr:   pkt.dst.Addr().As4(),
				}
				m.hdr.Name = (*byte)(unsafe.Pointer(sa4))
				m.hdr.Namelen = syscall.SizeofSockaddrInet4
			}
		}
	}

	off := 0
	for off < n {
		w.off = off
		w.rem = n - off
		w.sent = 0
		w.sysErr = 0
		werr := w.raw.Write(w.writeFn)
		runtime.KeepAlive(pkts)
		runtime.KeepAlive(w)
		runtime.KeepAlive(conn)

		if werr != nil {
			break
		}
		if w.sysErr != 0 {
			if w.sysErr == syscall.ENOSYS || w.sysErr == syscall.EPERM {
				w.disabled = true
				sp, sb := writeSingleFallback(pkts[off:])
				sentPkts += sp
				sentBytes += sb
				return sentPkts, sentBytes
			}
			// Transient error on pkt[off]; skip it and continue remaining packets.
			off++
			continue
		}
		if w.sent <= 0 {
			break
		}
		for i := off; i < off+w.sent; i++ {
			sentPkts++
			sentBytes += uint64(pkts[i].n)
		}
		off += w.sent
	}
	return sentPkts, sentBytes
}

func writeSingleFallback(pkts []schedPkt) (sentPkts, sentBytes uint64) {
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
