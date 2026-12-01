package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"testing"
	"time"
)

func TestSourceRules(t *testing.T) {
	fresh := testNode(t)
	onlyLocal := []string{"127.0.0.1"}
	if _, err := fresh.host(context.Background(), uuid(), args{AllowFrom: &onlyLocal}); err == nil || fresh.lan != nil {
		t.Fatal("policy-only request opened a listener")
	}
	rules, err := parseSources([]string{"192.168.12.8", "192.168.12.8/32", "fd12::5/64", "127.0.0.1"})
	must(t, err)
	if len(rules) != 3 {
		t.Fatal(rules)
	}
	for addr, want := range map[string]bool{"192.168.12.8": true, "192.168.12.9": false, "fd12::ab": true, "::1": false, "127.0.0.1": true} {
		if sourceAllowed(netip.MustParseAddr(addr), rules) != want {
			t.Fatal(addr)
		}
	}
	for _, v := range []string{"172.16.0.0/11", "::/0", "example.com", "192.0.2.1", "fd12::5%en0"} {
		if _, err := parseSources([]string{v}); err == nil {
			t.Fatal(v)
		}
	}
	if sourceAllowed(netip.MustParseAddr("192.0.2.1"), nil) {
		t.Fatal("default permits a public source")
	}
}

// Exercise accounting with a fixed clock and no network traffic.
func TestConnectionAccounting(t *testing.T) {
	g := newLANGuard(nil, nil)
	now := time.Now().Add(time.Minute)
	ip := netip.MustParseAddr("192.168.12.8")
	g.sources[ip] = &sourceLoad{debt: now.Add(maxSourceConnections * sourceInterval)}
	if g.admit(nil, ip, now) != nil {
		t.Fatal("source budget exceeded")
	}
	other := netip.MustParseAddr("192.168.12.9")
	g.globalDebt = now.Add(maxLANConnections * globalInterval)
	if g.admit(nil, other, now) != nil {
		t.Fatal("global budget exceeded")
	}
	g.globalDebt = now
	n := testNode(t)
	peer := digest(secret())
	must(t, n.update(func(d *db) error { d.Host.Enabled = true; d.Peers[peer] = true; return nil }))
	left, right := net.Pipe()
	defer right.Close()
	c := g.admit(left, ip, now.Add(sourceInterval))
	if c == nil {
		t.Fatal("released budget unavailable")
	}
	defer c.Close()
	debt := g.sources[ip].debt
	if !c.authorize(n, peer) || !c.authorize(n, peer) {
		t.Fatal("paired device denied")
	}
	if !g.sources[ip].debt.Equal(debt.Add(-sourceInterval)) {
		t.Fatal("authentication must refund exactly one admission")
	}
	g.enforce([]netip.Prefix{netip.PrefixFrom(other, 32)}, "")
	if len(g.active) != 0 || g.admit(nil, ip, now) != nil || g.limited.Load() != 2 || g.denied.Load() != 1 {
		t.Fatal("incorrect admission counters or open socket")
	}
}

func TestPeerRevocationAndPolicyPersistence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	h, _, hub, first := pairTest(t)
	invited, err := h.host(ctx, hub, args{})
	must(t, err)
	second := testNode(t)
	origin := uuid()
	paired, err := second.pair(ctx, origin, args{Code: invited.(fields)["code"].(string)})
	must(t, err)
	secondState, _ := second.view()
	secondLink := secondState.Hosts[first.Pin].Link
	secondID := paired.(fields)["peerId"].(string)
	if secondID != digest(secondLink.Token) {
		t.Fatal("device ID mismatch")
	}
	source := []string{"127.0.0.1"}
	change, err := h.host(ctx, hub, args{AllowFrom: &source})
	must(t, err)
	if _, issued := change.(fields)["code"]; issued {
		t.Fatal("policy update issued an invitation")
	}
	if _, err = h.host(ctx, uuid(), args{RevokePeerID: secondID}); err == nil {
		t.Fatal("another chat changed the policy")
	}
	req, err := http.NewRequestWithContext(ctx, "GET", first.URL+"/v1/events", nil)
	must(t, err)
	req.Header.Set("Authorization", "Bearer "+first.Token)
	stream, err := pinned(first).Do(req)
	must(t, err)
	defer stream.Body.Close()
	if stream.StatusCode != 200 || stream.TLS == nil || stream.TLS.Version != tls.VersionTLS13 {
		t.Fatal("expected authenticated TLS 1.3 stream")
	}
	t.Logf("negotiated %s / %s", tls.VersionName(stream.TLS.Version), tls.CipherSuiteName(stream.TLS.CipherSuite))
	firstID := digest(first.Token)
	for range 2 {
		_, err = h.host(ctx, hub, args{RevokePeerID: firstID})
		must(t, err)
	}
	// The original stream must terminate without waiting for its request timeout.
	_, _ = io.Copy(io.Discard, stream.Body)
	if ctx.Err() != nil {
		t.Fatal("stream remained open after revocation")
	}
	if err := post(ctx, pinned(first), first.URL, "/v1/files", first.Token, struct{}{}, nil); err == nil {
		t.Fatal("revoked device retained access")
	}
	list, err := h.host(ctx, hub, args{ListPeers: true})
	must(t, err)
	peers := list.(fields)["peers"].([]fields)
	if len(peers) != 2 || !slices.ContainsFunc(peers, func(p fields) bool {
		return p["peerId"] == firstID && p["allowed"] == false && p["pairedFrom"] == "127.0.0.1"
	}) {
		t.Fatal("incorrect inventory")
	}
	m := submission{ID: uuid(), Task: uuid(), Origin: origin, Text: "check a report", New: true}
	must(t, post(ctx, pinned(secondLink), secondLink.URL, "/v1/send", secondLink.Token, m, nil))
	reopened, err := openStore(h.dir)
	must(t, err)
	d, _ := reopened.view()
	if allowed, known := d.Peers[firstID]; !known || allowed || !d.Peers[secondID] || d.Tasks[m.Task].Peer != secondID || !slices.Equal(d.Host.AllowFrom, []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}) {
		t.Fatal("persisted policy or task mismatch")
	}
	for key := range d.Invites {
		if d.canEnroll(key, firstID) {
			t.Fatal("revoked device identity can be re-enrolled")
		}
	}
	var reset args
	must(t, json.Unmarshal([]byte(`{"allowFrom":[]}`), &reset))
	wire, err := json.Marshal(reset)
	must(t, err)
	var roundTrip args
	must(t, json.Unmarshal(wire, &roundTrip))
	if roundTrip.AllowFrom == nil {
		t.Fatal("explicit policy reset lost")
	}
	_, err = h.host(ctx, hub, roundTrip)
	must(t, err)
	d, _ = h.view()
	if len(d.Host.AllowFrom) != 0 || d.Peers[firstID] {
		t.Fatal("policy reset affected device revocation")
	}
	_, err = h.host(ctx, hub, args{Stop: true})
	must(t, err)
	changed, err := h.host(ctx, hub, args{AllowFrom: &source})
	must(t, err)
	if changed.(fields)["sharing"] != false || h.lan != nil {
		t.Fatal("updating the policy reopened a stopped listener")
	}
}
