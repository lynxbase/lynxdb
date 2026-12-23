package s3

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxRingIPs              = 64
	defaultDNSRefreshPeriod = 5 * time.Second
	defaultUnhealthyWindow  = 15 * time.Second
	defaultMaxConnAge       = 120 * time.Second
	defaultDialTimeout      = 5 * time.Second
	defaultDialKeepAlive    = 30 * time.Second
)

// IPResolver resolves a hostname to its active IP addresses.
type IPResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

type ipSlot struct {
	ip             string
	addr           string       // preformatted "ip:port" for zero-alloc URL.Host assignment
	unhealthyUntil atomic.Int64 // unixNano; 0 when healthy
	h1Idle         h1SlotPool
}

func (s *ipSlot) isHealthy(nowNano int64) bool {
	until := s.unhealthyUntil.Load()

	return until == 0 || nowNano >= until
}

func (s *ipSlot) markUnhealthy(untilNano int64) {
	s.unhealthyUntil.Store(untilNano)
}

type ipRing struct {
	slots  []*ipSlot
	byAddr map[string]*ipSlot
	byIP   map[string]*ipSlot
}

type dnsPoolOptions struct {
	host            string
	port            string
	tlsServerName   string
	useTLS          bool
	tlsConfig       *tls.Config
	globalMaxConns  int
	hedgeMaxConns   int
	refreshInterval time.Duration
	unhealthyWindow time.Duration
	maxConnAge      time.Duration
	resolver        IPResolver
	dialFn          func(ctx context.Context, network, addr string) (net.Conn, error)
	nowFn           func() time.Time
}

// dnsPool maintains a background-refreshed ring of up to 64 S3 endpoint IPs,
// round-robins HTTP/1.1 requests across distinct IPs, fails over immediately
// past unreachable IPs with a 15s cooldown, and retires connections on return
// to idle once they reach maxConnAge (120s).
type dnsPool struct {
	host            string
	port            string
	isLiteralIP     bool
	refreshInterval time.Duration
	unhealthyWindow time.Duration
	maxConnAge      time.Duration
	resolver        IPResolver
	dialFn          func(ctx context.Context, network, addr string) (net.Conn, error)
	nowFn           func() time.Time

	ring    atomic.Pointer[ipRing]
	rrCount atomic.Uint64

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func newDNSPool(opts dnsPoolOptions) (*dnsPool, *http.Transport) {
	if opts.refreshInterval <= 0 {
		opts.refreshInterval = defaultDNSRefreshPeriod
	}
	if opts.unhealthyWindow <= 0 {
		opts.unhealthyWindow = defaultUnhealthyWindow
	}
	if opts.maxConnAge <= 0 {
		opts.maxConnAge = defaultMaxConnAge
	}
	if opts.resolver == nil {
		opts.resolver = net.DefaultResolver
	}
	if opts.dialFn == nil {
		d := &net.Dialer{
			Timeout:   defaultDialTimeout,
			KeepAlive: defaultDialKeepAlive,
		}
		opts.dialFn = d.DialContext
	}
	if opts.nowFn == nil {
		opts.nowFn = time.Now
	}

	_, addrErr := netip.ParseAddr(opts.host)
	isLiteral := addrErr == nil

	p := &dnsPool{
		host:            opts.host,
		port:            opts.port,
		isLiteralIP:     isLiteral,
		refreshInterval: opts.refreshInterval,
		unhealthyWindow: opts.unhealthyWindow,
		maxConnAge:      opts.maxConnAge,
		resolver:        opts.resolver,
		dialFn:          opts.dialFn,
		nowFn:           opts.nowFn,
		stopCh:          make(chan struct{}),
	}

	// Seed initial ring synchronously (with a bounded timeout) so the very first
	// burst of range GETs fans out across all resolved S3 frontend IPs.
	if isLiteral {
		slot := &ipSlot{
			ip:   opts.host,
			addr: net.JoinHostPort(opts.host, opts.port),
		}
		p.ring.Store(&ipRing{
			slots:  []*ipSlot{slot},
			byAddr: map[string]*ipSlot{slot.addr: slot},
			byIP:   map[string]*ipSlot{slot.ip: slot},
		})
	} else {
		initCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		p.refresh(initCtx)
		cancel()
		if p.ring.Load() == nil {
			// Fallback slot using raw hostname so DialContext still resolves lazily if initial DNS timed out.
			slot := &ipSlot{
				ip:   opts.host,
				addr: net.JoinHostPort(opts.host, opts.port),
			}
			p.ring.Store(&ipRing{
				slots:  []*ipSlot{slot},
				byAddr: map[string]*ipSlot{slot.addr: slot},
				byIP:   map[string]*ipSlot{slot.ip: slot},
			})
		}

		p.wg.Add(1)
		go p.refreshLoop()
	}

	// Strictly HTTP/1.1-only transport to avoid HTTP/2 single-TCP-stream
	// head-of-line blocking and flow-control contention on high-bandwidth NICs.
	var protocols http.Protocols
	protocols.SetHTTP1(true)

	maxIdle := 2 * opts.globalMaxConns
	if maxIdle < 64 {
		maxIdle = 64
	}
	maxConnsPerHost := opts.globalMaxConns + opts.hedgeMaxConns
	if maxConnsPerHost < 64 {
		maxConnsPerHost = 64
	}

	var tlsCfg *tls.Config
	if opts.useTLS {
		if opts.tlsConfig != nil {
			tlsCfg = opts.tlsConfig.Clone()
		} else {
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		// Because req.URL.Host carries each target IP:port for per-IP connection
		// pooling, pin TLS SNI and certificate verification to the endpoint hostname.
		if tlsCfg.ServerName == "" && opts.tlsServerName != "" && !isLiteral {
			tlsCfg.ServerName = opts.tlsServerName
		}
		tlsCfg.NextProtos = []string{"http/1.1"}
	}

	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           p.DialContext,
		Protocols:             &protocols,
		TLSClientConfig:       tlsCfg,
		TLSNextProto:          make(map[string]func(string, *tls.Conn) http.RoundTripper),
		DisableCompression:    true,
		ReadBufferSize:        128 << 10,
		WriteBufferSize:       128 << 10,
		MaxIdleConns:          maxIdle,
		MaxIdleConnsPerHost:   maxIdle,
		MaxConnsPerHost:       maxConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return p, tr
}

func (p *dnsPool) refreshLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(p.refreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			p.refresh(ctx)
			cancel()
		}
	}
}

func (p *dnsPool) refresh(ctx context.Context) {
	addrs, err := p.resolver.LookupIPAddr(ctx, p.host)
	if err != nil || len(addrs) == 0 {
		return
	}

	prev := p.ring.Load()
	slots := make([]*ipSlot, 0, min(len(addrs), maxRingIPs))
	byAddr := make(map[string]*ipSlot, min(len(addrs), maxRingIPs))
	byIP := make(map[string]*ipSlot, min(len(addrs), maxRingIPs))

	for _, ia := range addrs {
		if len(slots) >= maxRingIPs {
			break
		}
		ipStr := ia.IP.String()
		if ipStr == "" || ipStr == "<nil>" {
			continue
		}
		if _, dup := byIP[ipStr]; dup {
			continue
		}
		var slot *ipSlot
		if prev != nil {
			if existing, ok := prev.byIP[ipStr]; ok {
				slot = existing
			}
		}
		if slot == nil {
			slot = &ipSlot{
				ip:   ipStr,
				addr: net.JoinHostPort(ipStr, p.port),
			}
		}
		slots = append(slots, slot)
		byAddr[slot.addr] = slot
		byIP[slot.ip] = slot
	}
	if len(slots) == 0 {
		return
	}

	p.ring.Store(&ipRing{
		slots:  slots,
		byAddr: byAddr,
		byIP:   byIP,
	})
	if prev != nil {
		for _, oldSlot := range prev.slots {
			if _, kept := byIP[oldSlot.ip]; !kept {
				oldSlot.h1Idle.closeAll()
			}
		}
	}
}

// pick selects the next healthy ipSlot in round-robin order, skipping excludeIP
// when another IP is available.
func (p *dnsPool) pick(excludeIP string) *ipSlot {
	ring := p.ring.Load()
	if ring == nil || len(ring.slots) == 0 {
		return &ipSlot{ip: p.host, addr: net.JoinHostPort(p.host, p.port)}
	}
	n := len(ring.slots)
	if n == 1 {
		return ring.slots[0]
	}

	nowNano := p.nowFn().UnixNano()
	start := int((p.rrCount.Add(1) - 1) % uint64(n))

	var fallbackAlt *ipSlot
	for i := range n {
		slot := ring.slots[(start+i)%n]
		if excludeIP != "" && slot.ip == excludeIP {
			continue
		}
		if slot.isHealthy(nowNano) {
			return slot
		}
		if fallbackAlt == nil {
			fallbackAlt = slot
		}
	}
	if fallbackAlt != nil {
		return fallbackAlt
	}

	return ring.slots[start]
}

// hasAlternateHealthyIP reports whether ring holds at least one healthy IP distinct from excludeIP.
func (p *dnsPool) hasAlternateHealthyIP(excludeIP string) bool {
	ring := p.ring.Load()
	if ring == nil || len(ring.slots) <= 1 {
		return false
	}
	nowNano := p.nowFn().UnixNano()
	for _, slot := range ring.slots {
		if slot.ip != excludeIP && slot.isHealthy(nowNano) {
			return true
		}
	}

	return false
}

// DialContext dials addr and, on TCP connect failure, marks that IP unhealthy
// for 15s and immediately fails over across remaining healthy IPs in the ring.
func (p *dnsPool) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	ring := p.ring.Load()
	if ring == nil || len(ring.slots) == 0 {
		conn, err := p.dialFn(ctx, network, addr)
		if err != nil {
			return nil, err
		}

		return newAgedConn(conn, p.host, p.nowFn(), p.maxConnAge), nil
	}

	// Locate starting index for addr if it came from pick(); otherwise start from round-robin.
	n := len(ring.slots)
	startIdx := 0
	foundTarget := false
	if targetSlot, ok := ring.byAddr[addr]; ok {
		foundTarget = true
		for i, s := range ring.slots {
			if s == targetSlot {
				startIdx = i

				break
			}
		}
	} else if !p.isLiteralIP {
		// External address not in ring (for example proxy): dial directly.
		host, _, splitErr := net.SplitHostPort(addr)
		if splitErr != nil || host != p.host {
			conn, err := p.dialFn(ctx, network, addr)
			if err != nil {
				return nil, err
			}

			return newAgedConn(conn, host, p.nowFn(), p.maxConnAge), nil
		}
		startIdx = int((p.rrCount.Add(1) - 1) % uint64(n))
	}

	var lastErr error
	nowNano := p.nowFn().UnixNano()

	for attempt := range n {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		slot := ring.slots[(startIdx+attempt)%n]
		// Skip known-unhealthy slots on failover attempts unless it's the final fallback.
		if attempt > 0 && !slot.isHealthy(nowNano) {
			continue
		}
		if attempt == 0 && foundTarget && !slot.isHealthy(nowNano) && n > 1 {
			// If slot became unhealthy between pick() and DialContext, try healthy peers first.
			continue
		}

		conn, err := p.dialFn(ctx, network, slot.addr)
		if err == nil {
			return newAgedConn(conn, slot.ip, p.nowFn(), p.maxConnAge), nil
		}
		lastErr = err
		if ctx.Err() == nil {
			slot.markUnhealthy(p.nowFn().Add(p.unhealthyWindow).UnixNano())
		}
	}

	// Final attempt on startIdx if every slot was in unhealthy cooldown.
	if lastErr == nil {
		slot := ring.slots[startIdx]
		conn, err := p.dialFn(ctx, network, slot.addr)
		if err == nil {
			return newAgedConn(conn, slot.ip, p.nowFn(), p.maxConnAge), nil
		}
		lastErr = err
	}

	return nil, fmt.Errorf("s3 dial %s: %w", p.host, lastErr)
}

func (p *dnsPool) close() {
	p.stopOnce.Do(func() {
		close(p.stopCh)
	})
	p.wg.Wait()
	if ring := p.ring.Load(); ring != nil {
		for _, slot := range ring.slots {
			slot.h1Idle.closeAll()
		}
	}
}

// agedConn wraps a net.Conn with its target IP and maxConnAge expiration timestamp
// so connections close cleanly on return to idle once maxConnAge has elapsed.
type agedConn struct {
	net.Conn
	ip       string
	expireAt int64 // unixNano
	inUse    atomic.Int32
	closed   atomic.Bool
}

func newAgedConn(c net.Conn, ip string, now time.Time, maxAge time.Duration) *agedConn {
	return &agedConn{
		Conn:     c,
		ip:       ip,
		expireAt: now.Add(maxAge).UnixNano(),
	}
}

func (c *agedConn) Close() error {
	c.closed.Store(true)

	return c.Conn.Close()
}

func (c *agedConn) retireIfExpired(nowNano int64) {
	if nowNano < c.expireAt {
		return
	}
	if c.inUse.Load() == 0 && c.closed.CompareAndSwap(false, true) {
		_ = c.Conn.Close()
	}
}

func unwrapAgedConn(c net.Conn) *agedConn {
	if ac, ok := c.(*agedConn); ok {
		return ac
	}
	if tc, ok := c.(*tls.Conn); ok {
		if ac, ok := tc.NetConn().(*agedConn); ok {
			return ac
		}
	}

	return nil
}

var errRetryableReset = errors.New("connection reset")
