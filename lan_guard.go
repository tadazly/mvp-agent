package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxLANConnections    = 512
	maxSourceConnections = 64
	maxTrackedSources    = 2048
	maxAllowedSources    = 32
	sourceInterval       = time.Second / 8
	globalInterval       = time.Second / 128
)

var privateNetworks = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"), netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("fc00::/7"), netip.MustParsePrefix("::1/128"),
}

func parseSources(values []string) ([]netip.Prefix, error) {
	if len(values) > maxAllowedSources {
		return nil, errors.New("来源白名单最多 32 项")
	}
	var rules []netip.Prefix
	for _, v := range values {
		p, err := netip.ParsePrefix(v)
		if err != nil {
			addr, err := netip.ParseAddr(v)
			if err != nil || addr.Zone() != "" {
				return nil, fmt.Errorf("无效的来源 IP 或 CIDR：%q", v)
			}
			addr = addr.Unmap()
			p = netip.PrefixFrom(addr, addr.BitLen())
		}
		p = p.Masked()
		if !slices.ContainsFunc(privateNetworks, func(lan netip.Prefix) bool {
			return lan.Contains(p.Addr()) && lan.Bits() <= p.Bits()
		}) {
			return nil, fmt.Errorf("来源范围须完全位于私网或回环网段：%q", v)
		}
		if !slices.Contains(rules, p) {
			rules = append(rules, p)
		}
	}
	return rules, nil
}

func sourceAllowed(ip netip.Addr, rules []netip.Prefix) bool {
	return lanIP(ip) && (len(rules) == 0 || slices.ContainsFunc(rules, func(p netip.Prefix) bool { return p.Contains(ip) }))
}

// debt is charged before TLS and refunded once a connection authenticates.
// No limiter runs on application reads, writes or individual attachment bytes.
type sourceLoad struct {
	active int
	debt   time.Time
}
type lanGuard struct {
	net.Listener
	mu                                       sync.Mutex
	rules                                    []netip.Prefix
	sources                                  map[netip.Addr]*sourceLoad
	active                                   map[*lanConn]bool
	globalDebt, nextSweep                    time.Time
	denied, limited, authFailures, tlsErrors atomic.Uint64
}
type lanConn struct {
	net.Conn
	guard *lanGuard
	ip    netip.Addr
	peer  string // guarded by guard.mu
}

func newLANGuard(l net.Listener, rules []netip.Prefix) *lanGuard {
	return &lanGuard{Listener: l, rules: rules, sources: make(map[netip.Addr]*sourceLoad), active: make(map[*lanConn]bool)}
}

func charge(debt, now time.Time, interval time.Duration) time.Time {
	if debt.Before(now) {
		debt = now
	}
	return debt.Add(interval)
}
func (g *lanGuard) admit(raw net.Conn, ip netip.Addr, now time.Time) *lanConn {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !sourceAllowed(ip, g.rules) {
		g.denied.Add(1)
		return nil
	}
	if len(g.active) >= maxLANConnections || g.globalDebt.Sub(now) >= maxLANConnections*globalInterval {
		g.limited.Add(1)
		return nil
	}
	s := g.sources[ip]
	if s == nil {
		if !now.Before(g.nextSweep) {
			for k, v := range g.sources {
				if v.active == 0 && !v.debt.After(now) {
					delete(g.sources, k)
				}
			}
			g.nextSweep = now.Add(time.Second)
		}
		if len(g.sources) >= maxTrackedSources {
			g.limited.Add(1)
			return nil
		}
		s = &sourceLoad{}
		g.sources[ip] = s
	}
	if s.active >= maxSourceConnections || s.debt.Sub(now) >= maxSourceConnections*sourceInterval {
		g.limited.Add(1)
		return nil
	}
	s.active++
	s.debt = charge(s.debt, now, sourceInterval)
	g.globalDebt = charge(g.globalDebt, now, globalInterval)
	c := &lanConn{Conn: raw, guard: g, ip: ip}
	g.active[c] = true
	return c
}
func (g *lanGuard) Accept() (net.Conn, error) {
	for {
		raw, err := g.Listener.Accept()
		if err != nil {
			return nil, err
		}
		addr := raw.RemoteAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()
		if c := g.admit(raw, addr, time.Now()); c != nil {
			return c, nil
		}
		raw.Close()
	}
}
func (c *lanConn) Close() error {
	err := c.Conn.Close()
	g := c.guard
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active[c] {
		delete(g.active, c)
		s := g.sources[c.ip]
		s.active--
		if s.active == 0 && !s.debt.After(time.Now()) {
			delete(g.sources, c.ip)
		}
	}
	return err
}

type lanContextKey struct{}

func lanConnContext(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, lanContextKey{}, c.(*tls.Conn).NetConn().(*lanConn))
}
func (c *lanConn) authorize(n *node, peer string) bool {
	g := c.guard
	g.mu.Lock()
	if !g.active[c] || !sourceAllowed(c.ip, g.rules) || (c.peer != "" && c.peer != peer) {
		g.mu.Unlock()
		return false
	}
	first := c.peer == ""
	c.peer = peer
	g.mu.Unlock()
	// Register before reading the durable policy so a concurrent revocation
	// either sees this socket or is visible in the snapshot below.
	d, _ := n.view()
	if !d.Host.Enabled || !d.Peers[peer] {
		return false
	}
	if first {
		g.mu.Lock()
		defer g.mu.Unlock()
		if !g.active[c] {
			return false
		}
		s := g.sources[c.ip]
		s.debt = s.debt.Add(-sourceInterval)
		g.globalDebt = g.globalDebt.Add(-globalInterval)
	}
	return true
}

// Update and collect under the lock, then close outside it. Close also updates
// the active set. Rejected streams cannot outlive a policy change.
func (g *lanGuard) enforce(rules []netip.Prefix, revoked string) {
	g.mu.Lock()
	g.rules = rules
	var closeList []*lanConn
	for c := range g.active {
		if !sourceAllowed(c.ip, rules) || (revoked != "" && c.peer == revoked) {
			closeList = append(closeList, c)
		}
	}
	g.mu.Unlock()
	for _, c := range closeList {
		c.Close()
	}
}
func (g *lanGuard) counters() fields {
	return fields{"sourceDenied": g.denied.Load(), "connectionsLimited": g.limited.Load(), "authenticationRejected": g.authFailures.Load(), "tlsErrors": g.tlsErrors.Load()}
}

// Keep a count of handshake failures without writing a log line per connection.
func (g *lanGuard) Write(p []byte) (int, error) {
	if bytes.HasPrefix(p, []byte("http: TLS handshake error from ")) {
		g.tlsErrors.Add(1)
		return len(p), nil
	}
	return log.Writer().Write(p)
}
func denyLAN(w http.ResponseWriter, r *http.Request, code int) {
	if c, ok := r.Context().Value(lanContextKey{}).(*lanConn); ok {
		c.guard.authFailures.Add(1)
	}
	w.Header().Set("Connection", "close")
	http.Error(w, http.StatusText(code), code)
}
