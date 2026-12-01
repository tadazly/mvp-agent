package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCompactPairCodeAndProof(t *testing.T) {
	for _, tc := range []struct {
		addr   string
		length int
	}{{"192.168.2.1:8888", 35}, {"[fd00::12]:444", 51}} {
		code, token, proof := newPairCode(tc.addr)
		l, key, err := compactPair(code)
		must(t, err)
		if len(code) != tc.length || l.URL != "https://"+tc.addr || l.Token != token || key != proof || key == token {
			t.Fatal("invalid compact invitation")
		}
	}
	for _, s := range []string{"mvp1.AA", "mvp2.", strings.Repeat("a", 35)} {
		if _, err := resolvePairCode(context.Background(), s); err == nil {
			t.Fatal("accepted unsupported code")
		}
	}
	// An unrelated HTTPS certificate and a well-formed but incorrect proof must
	// never become a trusted pin, and discovery must carry no bearer credential.
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("credential sent before server authentication")
		}
		response(w, fields{"proof": digest("different key")})
	}))
	defer srv.Close()
	code, _, _ := newPairCode(strings.TrimPrefix(srv.URL, "https://"))
	if _, err := resolvePairCode(context.Background(), code); err == nil {
		t.Fatal("trusted unverified certificate")
	}
	host := testNode(t)
	issued, err := host.host(context.Background(), uuid(), args{Listen: "127.0.0.1:0", Workspace: host.dir})
	must(t, err)
	defer host.lan.server.Close()
	out := issued.(fields)
	if _, ok := out["notification"]; ok {
		t.Fatal("pairing wording hard-coded by host")
	}
	code = out["code"].(string)
	resolved, err := resolvePairCode(context.Background(), code)
	must(t, err)
	if resolved.Pin != host.lan.pin {
		t.Fatal("wrong certificate")
	}
	must(t, host.update(func(d *db) error {
		for k, v := range d.Invites {
			v.Expires = time.Now().Add(-time.Second)
			d.Invites[k] = v
		}
		return nil
	}))
	if _, err := resolvePairCode(context.Background(), code); err == nil {
		t.Fatal("expired code authenticated")
	}
}
