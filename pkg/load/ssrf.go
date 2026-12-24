package load

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
)

var (
	prefixLoopbackV4  = netip.MustParsePrefix("127.0.0.0/8")
	prefixPrivate10   = netip.MustParsePrefix("10.0.0.0/8")
	prefixPrivate172  = netip.MustParsePrefix("172.16.0.0/12")
	prefixPrivate192  = netip.MustParsePrefix("192.168.0.0/16")
	prefixLinkLocalV4 = netip.MustParsePrefix("169.254.0.0/16")
	prefixCGNAT       = netip.MustParsePrefix("100.64.0.0/10")
	prefixZeroV4      = netip.MustParsePrefix("0.0.0.0/8")
	prefixULAV6       = netip.MustParsePrefix("fc00::/7")
	prefixLinkLocalV6 = netip.MustParsePrefix("fe80::/10")
	awsIMDSv6         = netip.MustParseAddr("fd00:ec2::254")
)

// IsBlockedIP reports whether ip falls into loopback, RFC1918 private,
// link-local / cloud metadata, ULA, CGNAT, multicast, or unspecified ranges.
func IsBlockedIP(ip netip.Addr) bool {
	if !ip.IsValid() {
		return true
	}
	ip = ip.Unmap()
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() || ip.IsUnspecified() || ip.IsPrivate() {
		return true
	}
	if ip.Is4() {
		return prefixLoopbackV4.Contains(ip) ||
			prefixPrivate10.Contains(ip) ||
			prefixPrivate172.Contains(ip) ||
			prefixPrivate192.Contains(ip) ||
			prefixLinkLocalV4.Contains(ip) ||
			prefixCGNAT.Contains(ip) ||
			prefixZeroV4.Contains(ip) ||
			ip == netip.AddrFrom4([4]byte{255, 255, 255, 255})
	}
	return prefixULAV6.Contains(ip) || prefixLinkLocalV6.Contains(ip) || ip == awsIMDSv6
}

// ssrfDialControl inspects the concrete resolved IP address at connect time
// (immune to DNS rebinding) and refuses connections to blocked addresses.
func ssrfDialControl(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("%w: invalid connect address %q", ErrForbidden, address)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("%w: unparseable resolved IP %q", ErrForbidden, host)
	}
	if IsBlockedIP(ip) {
		return fmt.Errorf("%w: connection to private or metadata IP %s blocked by SSRF guard", ErrForbidden, ip)
	}
	return nil
}

// NewSafeHTTPClient returns an *http.Client with connect-time SSRF IP
// validation and redirect-hop PolicyGuard re-authorization.
func NewSafeHTTPClient(guard PolicyGuard, principal auth.KeyInfo) *http.Client {
	return newSafeHTTPClient(guard, principal, false)
}

func newSafeHTTPClient(guard PolicyGuard, principal auth.KeyInfo, allowLoopbackForTest bool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	if !allowLoopbackForTest {
		dialer.Control = ssrfDialControl
	}
	tr := &http.Transport{
		DialContext:           dialer.DialContext,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		DisableCompression:    true,
	}
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return fmt.Errorf("%w: too many redirects", ErrForbidden)
			}
			if guard != nil {
				if _, err := guard.AuthorizeSource(req.Context(), principal, req.URL.String()); err != nil {
					return fmt.Errorf("%w: redirect to %s blocked: %v", ErrForbidden, req.URL.String(), err)
				}
			}
			// Preserve Range and If-Match headers on authorized redirects.
			if len(via) > 0 {
				prev := via[len(via)-1]
				if rng := prev.Header.Get("Range"); rng != "" && req.Header.Get("Range") == "" {
					req.Header.Set("Range", rng)
				}
				if im := prev.Header.Get("If-Match"); im != "" && req.Header.Get("If-Match") == "" {
					req.Header.Set("If-Match", im)
				}
			}
			return nil
		},
	}
}

// CheckDialAddress exposes connect-time IP validation for unit tests.
func CheckDialAddress(_ context.Context, address string) error {
	return ssrfDialControl("tcp", address, nil)
}
