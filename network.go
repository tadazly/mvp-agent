package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type lanServer struct {
	server       *http.Server
	address, pin string
}

func validKey(s string) bool   { b, err := hex.DecodeString(s); return err == nil && len(b) == 32 }
func lanIP(ip netip.Addr) bool { return ip.IsPrivate() || ip.IsLoopback() }
func listenAddress(addr string) (string, error) {
	if addr == "" {
		ips, err := net.InterfaceAddrs()
		if err != nil {
			return "", err
		}
		choices := []string{}
		for _, a := range ips {
			p, err := netip.ParsePrefix(a.String())
			if err == nil && p.Addr().Is4() && p.Addr().IsPrivate() {
				choices = append(choices, p.Addr().String())
			}
		}
		if len(choices) != 1 {
			return "", fmt.Errorf("请用 listen 指定局域网 IP:端口，可用 IPv4 为 %v", choices)
		}
		addr = net.JoinHostPort(choices[0], "0")
	}
	ap, err := netip.ParseAddrPort(addr)
	if err != nil || !lanIP(ap.Addr()) {
		return "", errors.New("listen 需指定单个局域网或回环 IP:端口")
	}
	return ap.String(), nil
}
func certFor(dir string) (tls.Certificate, string, error) {
	path := filepath.Join(dir, "host.pem")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return tls.Certificate{}, "", err
		}
		serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
		if err != nil {
			return tls.Certificate{}, "", err
		}
		now := time.Now()
		cert := x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "mvp-agent"}, NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(5, 0, 0), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
		der, err := x509.CreateCertificate(rand.Reader, &cert, &cert, &key.PublicKey, key)
		if err != nil {
			return tls.Certificate{}, "", err
		}
		priv, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			return tls.Certificate{}, "", err
		}
		data = append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: priv})...)
		if err := atomicFile(path, data); err != nil {
			return tls.Certificate{}, "", err
		}
	} else if err != nil {
		return tls.Certificate{}, "", err
	}
	cert, err := tls.X509KeyPair(data, data)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	sum := sha256.Sum256(cert.Certificate[0])
	return cert, hex.EncodeToString(sum[:]), nil
}
func pinned(l link) *http.Client {
	transport := &http.Transport{DialContext: (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 20 * time.Second}).DialContext,
		TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 10 * time.Second, DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, // Trust the certificate fingerprint supplied out of band.
			VerifyConnection: func(c tls.ConnectionState) error {
				if len(c.PeerCertificates) == 0 {
					return errors.New("缺少主机证书")
				}
				sum := sha256.Sum256(c.PeerCertificates[0].Raw)
				if subtle.ConstantTimeCompare([]byte(hex.EncodeToString(sum[:])), []byte(l.Pin)) != 1 {
					return errors.New("主机证书指纹不匹配")
				}
				return nil
			}}}
	return &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func post(ctx context.Context, client *http.Client, base, route, token string, in, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", base+route, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1600))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}
func response(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
func incoming(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := decodeOne(http.MaxBytesReader(w, r.Body, 192<<10), v); err != nil {
		http.Error(w, "无效的请求", 400)
		return false
	}
	return true
}

func (n *node) startLAN(addr string) (*lanServer, error) {
	cert, pin, err := certFor(n.dir)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{Handler: http.HandlerFunc(n.serveLAN), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 25 * time.Second, MaxHeaderBytes: 16 << 10}
	go srv.Serve(tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}))
	return &lanServer{srv, listener.Addr().String(), pin}, nil
}
func (n *node) host(ctx context.Context, thread string, a args) (any, error) {
	n.hostMu.Lock()
	defer n.hostMu.Unlock()
	d, _ := n.view()
	if d.Host.Enabled && d.Host.Dispatcher != thread {
		return nil, errors.New("已有主调度，请先由原调度停止共享")
	}
	if a.Stop {
		if thread != d.Host.Dispatcher {
			return nil, errAccess
		}
		if err := n.update(func(d *db) error { d.Host.Enabled = false; d.Invites = map[string]inviteRecord{}; return nil }); err != nil {
			return nil, err
		}
		if n.lan != nil {
			n.lan.server.Close()
			n.lan = nil
		}
		return fields{"sharing": false}, nil
	}
	dir := a.Workspace
	if dir == "" {
		if d.Host.Dispatcher == thread {
			dir = d.Host.Workspace
		} else {
			t, err := n.runtime.info(ctx, thread)
			if err != nil {
				return nil, err
			}
			dir = t.Cwd
		}
	}
	dir, err := workspace(dir)
	if err != nil {
		return nil, err
	}
	if d.Host.Workspace != "" && d.Host.Workspace != dir && len(d.Tasks) > 0 {
		return nil, errors.New("已有任务绑定到另一个项目目录")
	}
	addr := a.Listen
	if addr == "" {
		addr = d.Host.Listen
	}
	addr, err = listenAddress(addr)
	if err != nil {
		return nil, err
	}
	created := n.lan == nil
	if created {
		n.lan, err = n.startLAN(addr)
		if err != nil {
			return nil, err
		}
	} else if a.Listen != "" && addr != n.lan.address {
		old, _ := netip.ParseAddrPort(n.lan.address)
		want, _ := netip.ParseAddrPort(addr)
		if want.Addr() != old.Addr() || want.Port() != 0 {
			return nil, errors.New("更换监听地址前先停止共享")
		}
	}
	code, token, proofKey := newPairCode(n.lan.address)
	expires := time.Now().UTC().Add(10 * time.Minute)
	err = n.update(func(d *db) error {
		d.Host = hostConfig{Dispatcher: thread, Workspace: dir, Listen: n.lan.address, Enabled: true}
		for i, p := range d.Pending {
			if p.Event.To == "dispatcher" {
				d.Pending[i].Thread = thread
			}
		}
		for k, v := range d.Invites {
			if time.Now().After(v.Expires) {
				delete(d.Invites, k)
			}
		}
		d.Invites[digest(token)] = inviteRecord{Expires: expires, ProofKey: proofKey}
		return nil
	})
	if err != nil {
		if created {
			n.lan.server.Close()
			n.lan = nil
		}
		return nil, err
	}
	return fields{"dispatcherThreadId": thread, "listen": n.lan.address, "workspace": dir, "expires": expires, "code": code}, nil
}
func (n *node) pair(ctx context.Context, code string) (any, error) {
	n.pairMu.Lock()
	defer n.pairMu.Unlock()
	offered, err := resolvePairCode(ctx, code)
	if err != nil {
		return nil, err
	}
	d, _ := n.view()
	if d.Link != nil && d.Link.Pin != offered.Pin {
		return nil, errors.New("此电脑已配对另一台主机")
	}
	seed, err := os.ReadFile(filepath.Join(n.dir, "device.key"))
	if err != nil {
		return nil, err
	}
	next := offered
	next.Token = digest(string(seed) + offered.Pin)
	if err = post(ctx, pinned(next), next.URL, "/v1/pair", offered.Token, fields{"deviceToken": next.Token}, nil); err != nil {
		return nil, err
	}
	if err = n.update(func(d *db) error { d.Link = &next; return nil }); err != nil {
		return nil, err
	}
	return fields{"paired": true, "host": next.URL}, nil
}
func (n *node) serveLAN(w http.ResponseWriter, r *http.Request) {
	addr, _, err := net.SplitHostPort(r.RemoteAddr)
	ip, e := netip.ParseAddr(addr)
	if err != nil || e != nil || !lanIP(ip.Unmap()) {
		http.Error(w, "LAN only", 403)
		return
	}
	if r.Method == "POST" && r.URL.Path == "/v2/pair/proof" {
		n.servePairProof(w, r)
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	d, _ := n.view()
	if !ok || !validKey(token) || !d.Host.Enabled {
		http.Error(w, "unauthorized", 401)
		return
	}
	peer := digest(token)
	if r.URL.Path == "/v1/pair" && r.Method == "POST" {
		var p struct {
			DeviceToken string `json:"deviceToken"`
		}
		if !incoming(w, r, &p) {
			return
		}
		err := n.update(func(d *db) error {
			i, ok := d.Invites[peer]
			device := digest(p.DeviceToken)
			if !d.Host.Enabled || !ok || !validKey(i.ProofKey) || time.Now().After(i.Expires) || !validKey(p.DeviceToken) || i.Paired != "" && i.Paired != device {
				return errAccess
			}
			d.Peers[device] = true
			i.Paired = device
			d.Invites[peer] = i
			return nil
		})
		if err != nil {
			http.Error(w, "配对码无效或已使用", 403)
			return
		}
		response(w, fields{"paired": true})
		return
	}
	if !d.Peers[peer] {
		http.Error(w, "unauthorized", 401)
		return
	}
	switch {
	case r.Method == "POST" && r.URL.Path == "/v1/files":
		if err := n.noteFilePeer(peer); err != nil {
			http.Error(w, "附件协议不可用", 403)
			return
		}
		response(w, fields{"version": 1})
	case r.Method == "POST" && r.URL.Path == "/v1/files/turn":
		var request controlRequest
		if !incoming(w, r, &request) {
			return
		}
		result, err := n.fileTurn(r.Context(), peer, request.Origin, request.Args)
		if err != nil {
			http.Error(w, err.Error(), 403)
			return
		}
		response(w, result)
	case strings.HasPrefix(r.URL.Path, "/v1/files/"):
		n.serveFile(w, r, peer)
	case r.Method == "POST" && r.URL.Path == "/v1/control":
		var request controlRequest
		if !incoming(w, r, &request) {
			return
		}
		result, err := n.hostControl(r.Context(), peer, request.Origin, request.Args)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		response(w, result)
	case r.Method == "POST" && r.URL.Path == "/v1/send":
		var m submission
		if !incoming(w, r, &m) {
			return
		}
		if err := n.accept(peer, m); err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
		response(w, fields{"accepted": true})
	case r.Method == "POST" && r.URL.Path == "/v1/ack":
		var a struct {
			ID string `json:"eventId"`
		}
		if !incoming(w, r, &a) {
			return
		}
		if !validID(a.ID) {
			http.Error(w, "invalid event", 400)
			return
		}
		if err := n.removeDelivery(a.ID, peer); err != nil {
			http.Error(w, "存储失败", 500)
			return
		}
		response(w, fields{"ok": true})
	case r.Method == "GET" && r.URL.Path == "/v1/events":
		if r.Header.Get(fileProtocol) == "1" {
			if err := n.noteFilePeer(peer); err != nil {
				http.Error(w, "附件协议不可用", 403)
				return
			}
			w.Header().Set(fileProtocol, "1")
		}
		n.stream(w, r, peer)
	default:
		http.NotFound(w, r)
	}
}

func (n *node) removeDelivery(id, peer string) error {
	return n.update(func(d *db) error {
		for i, p := range d.Pending {
			if p.Event.ID == id && p.Peer == peer {
				d.Pending = append(d.Pending[:i], d.Pending[i+1:]...)
				break
			}
		}
		return nil
	})
}
func (n *node) stream(w http.ResponseWriter, r *http.Request, peer string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	ctl := http.NewResponseController(w)
	if err := ctl.Flush(); err != nil {
		return
	}
	sent := map[string]bool{}
	heartbeat := time.NewTicker(12 * time.Second)
	defer heartbeat.Stop()
	for {
		d, changed := n.view()
		if !d.Host.Enabled || !d.Peers[peer] {
			return
		}
		alive := map[string]bool{}
		for _, p := range d.Pending {
			if p.Peer != peer {
				continue
			}
			if len(p.Event.Files) > 0 && r.Header.Get(fileProtocol) != "1" {
				continue
			}
			if p.Event.Mode == "status_only" && r.Header.Get("Mvp-Agent-Status-Only") != "1" {
				continue
			}
			id := p.Event.ID
			alive[id] = true
			if sent[id] {
				continue
			}
			b, _ := json.Marshal(p.Event)
			ctl.SetWriteDeadline(time.Now().Add(6 * time.Second))
			if _, err := fmt.Fprintf(w, "id: %s\ndata: %s\n\n", id, b); err != nil {
				return
			}
			if err := ctl.Flush(); err != nil {
				return
			}
		}
		sent = alive
		select {
		case <-r.Context().Done():
			return
		case <-changed:
		case <-heartbeat.C:
			ctl.SetWriteDeadline(time.Now().Add(6 * time.Second))
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			if ctl.Flush() != nil {
				return
			}
		}
	}
}
func (n *node) subscribe(ctx context.Context, l link) error {
	client := pinned(l)
	req, err := http.NewRequestWithContext(ctx, "GET", l.URL+"/v1/events", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+l.Token)
	req.Header.Set("Mvp-Agent-Status-Only", "1")
	req.Header.Set(fileProtocol, "1")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return errors.New("事件流 HTTP " + strconv.Itoa(resp.StatusCode))
	}
	r := bufio.NewScanner(resp.Body)
	r.Buffer(make([]byte, 4096), 256<<10)
	for r.Scan() {
		value, ok := strings.CutPrefix(r.Text(), "data: ")
		if !ok {
			continue
		}
		var e envelope
		if err = json.Unmarshal([]byte(value), &e); err != nil {
			return err
		}
		if err = n.receive(l, e); err != nil {
			return err
		}
		if err = post(ctx, client, l.URL, "/v1/ack", l.Token, fields{"eventId": e.ID}, nil); err != nil {
			return err
		}
	}
	return r.Err()
}
