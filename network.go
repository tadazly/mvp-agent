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
	"log"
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
	guard        *lanGuard
	address, pin string
}

func validKey(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	var key [sha256.Size]byte
	_, err := hex.Decode(key[:], []byte(s))
	return err == nil
}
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
	transport := &http.Transport{DialContext: peerDial(&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 20 * time.Second}),
		TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 10 * time.Second, MaxResponseHeaderBytes: 16 << 10, DisableKeepAlives: true, DisableCompression: true,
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

type httpFailure struct {
	code    int
	message string
}

func (e *httpFailure) Error() string { return fmt.Sprintf("HTTP %d: %s", e.code, e.message) }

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
		return &httpFailure{resp.StatusCode, strings.TrimSpace(string(msg))}
	}
	if out != nil {
		if req.URL.Scheme == "https" {
			return json.NewDecoder(io.LimitReader(resp.Body, 192<<10)).Decode(out)
		}
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}
func response(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

// Old hosts strictly decode the JSON body and ignore URL options, so they
// can still accept the very same new task into their normal queue.
func (m submission) submit(ctx context.Context, l link) error {
	// Existing text controls retain their established endpoint and request ID.
	// Both endpoints feed the same durable delivery path on an upgraded host.
	if !m.New && len(m.Files) == 0 && m.RequestID != "" && (m.PreferSteer || m.To == "worker") {
		a := args{Task: m.Task, Key: m.RequestID, Text: m.Text, To: m.To, Mode: "queue", Turn: m.ExpectedTurn}
		if a.To == "" {
			a.To = "dispatcher"
		}
		if m.PreferSteer {
			a.Mode = "steer"
		}
		var result controlResult
		if err := post(ctx, pinned(l), l.URL, "/v1/control", l.Token, controlRequest{m.Origin, a}, &result); err != nil {
			return err
		}
		if result.Status != "unavailable" {
			return nil
		}
		if result.Turn != "" {
			return errors.New("旧主机的引导回执需核实，原请求保留待重试")
		}
		// An older host can reject before attempting a native call. Queue the
		// same content only after that definite no-write result.
		if a.To == "worker" {
			a.Mode, a.Turn, a.Key = "queue", "", "queue/"+digest(a.Key)
			return post(ctx, pinned(l), l.URL, "/v1/control", l.Token, controlRequest{m.Origin, a}, nil)
		}
		// The old control endpoint only queues worker messages.
		m.PreferSteer = false
	}
	m.RequestID = ""
	route := "/v1/send"
	if m.PreferSteer {
		route += "?mode=steer"
		if m.ExpectedTurn != "" {
			route += "&expectedTurnId=" + m.ExpectedTurn
		}
		m.PreferSteer = false
	}
	m.ExpectedTurn = ""
	return post(ctx, pinned(l), l.URL, route, l.Token, m, nil)
}
func incoming(w http.ResponseWriter, r *http.Request, v any) bool {
	return incomingLimit(w, r, v, 192<<10)
}
func incomingLimit(w http.ResponseWriter, r *http.Request, v any, limit int64) bool {
	if r.ContentLength > limit {
		http.Error(w, "请求过大", http.StatusRequestEntityTooLarge)
		return false
	}
	if err := decodeOne(http.MaxBytesReader(w, r.Body, limit), v); err != nil {
		http.Error(w, "无效的请求", 400)
		return false
	}
	return true
}

func (n *node) startLAN(addr string, rules []netip.Prefix) (*lanServer, error) {
	cert, pin, err := certFor(n.dir)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	guard := newLANGuard(listener, rules)
	srv := &http.Server{Handler: http.HandlerFunc(n.serveLAN), ConnContext: lanConnContext, ErrorLog: log.New(guard, "", 0), DisableGeneralOptionsHandler: true,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 25 * time.Second, MaxHeaderBytes: 16 << 10}
	go srv.Serve(tls.NewListener(guard, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}))
	return &lanServer{server: srv, guard: guard, address: listener.Addr().String(), pin: pin}, nil
}
func (n *node) host(ctx context.Context, thread string, a args) (any, error) {
	n.hostMu.Lock()
	defer n.hostMu.Unlock()
	d, _ := n.view()
	if d.Host.Enabled && d.Host.Dispatcher != thread {
		return nil, errors.New("已有主调度，请先由原调度停止共享")
	}
	mode := d.Host.DispatchMode
	if a.DispatchMode != "" {
		if a.Stop || a.ListPeers || a.RevokePeerID != "" || a.AllowFrom != nil ||
			(a.DispatchMode != workerRequired && a.DispatchMode != "manual") {
			return nil, errors.New("dispatchMode 仅支持 worker_required 或 manual，请与管理操作分开调用")
		}
		mode = a.DispatchMode
		if d.Host.Enabled && a.Workspace == "" && a.Listen == "" {
			if err := n.update(func(d *db) error { d.Host.DispatchMode = mode; return nil }); err != nil {
				return nil, err
			}
			return fields{"sharing": true, "dispatchMode": mode, "dispatcherThreadId": thread}, nil
		}
	}
	if a.ListPeers || a.RevokePeerID != "" {
		if thread != d.Host.Dispatcher {
			return nil, errAccess
		}
		if a.Stop || a.AllowFrom != nil || a.Workspace != "" || a.Listen != "" || (a.ListPeers && a.RevokePeerID != "") {
			return nil, errors.New("设备管理操作需单独调用")
		}
		return n.managePeers(d, a)
	}
	rules := d.Host.AllowFrom
	if a.AllowFrom != nil {
		if a.Stop {
			return nil, errors.New("更新来源规则和停止共享需分别调用")
		}
		var err error
		rules, err = parseSources(*a.AllowFrom)
		if err != nil {
			return nil, err
		}
		if a.Workspace == "" && a.Listen == "" {
			if d.Host.Dispatcher == "" {
				return nil, errors.New("首次共享并限制来源时，请同时指定 workspace 或 listen")
			}
			if thread != d.Host.Dispatcher {
				return nil, errAccess
			}
			if err := n.update(func(d *db) error { d.Host.AllowFrom = rules; return nil }); err != nil {
				return nil, err
			}
			if n.lan != nil {
				n.lan.guard.enforce(rules, "")
			}
			return fields{"sharing": d.Host.Enabled, "allowFrom": rules}, nil
		}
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
		n.lan, err = n.startLAN(addr, rules)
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
		d.Host = hostConfig{Dispatcher: thread, Workspace: dir, Listen: n.lan.address, Enabled: true, AllowFrom: rules, DispatchMode: mode}
		d.retireWatches()
		for i, p := range d.Pending {
			if p.Event.To == "dispatcher" {
				// A native attempt may already have reached the old dispatcher.
				// Reconcile that exact chat before considering another delivery.
				if p.Attempted || p.Steer != nil && p.Steer.Sent {
					continue
				}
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
	if !created && a.AllowFrom != nil {
		n.lan.guard.enforce(rules, "")
	}
	return fields{"dispatcherThreadId": thread, "listen": n.lan.address, "workspace": dir, "expires": expires, "code": code, "allowFrom": rules, "dispatchMode": mode}, nil
}
func (n *node) pair(ctx context.Context, thread string, a args) (any, error) {
	n.pairMu.Lock()
	defer n.pairMu.Unlock()
	if (a.Code == "") == (a.HostID == "") || !validHostName(a.Name) {
		return nil, errors.New("用 code 添加主机，或用 hosts 中的 hostId 选择已有主机；名称最多 128 字节")
	}
	if a.Code == "" {
		return n.selectHost(thread, a.HostID, a.Name, nil)
	}
	offered, err := resolvePairCode(ctx, a.Code)
	if err != nil {
		return nil, err
	}
	seed, err := os.ReadFile(filepath.Join(n.dir, "device.key"))
	if err != nil {
		return nil, err
	}
	next := offered
	next.Token = digest(string(seed) + offered.Pin)
	d, _ := n.view()
	if existing, ok := d.Hosts[offered.Pin]; ok {
		next.Token = existing.Link.Token
	}
	enroll := func() error {
		return post(ctx, pinned(next), next.URL, "/v1/pair", offered.Token, fields{"deviceToken": next.Token}, nil)
	}
	if err = enroll(); err != nil {
		var f *httpFailure
		if !errors.As(err, &f) || f.code != http.StatusConflict || f.message != rotateCredential {
			return nil, err
		}
		// Deterministic for retries of this one invitation, even after a
		// dropped response. Other hosts and the device seed remain unchanged.
		next.Token = digest("mvp-agent/re-enroll\x00" + string(seed) + offered.Pin + offered.Token)
		if err = enroll(); err != nil {
			return nil, err
		}
	}
	return n.selectHost(thread, next.Pin, a.Name, &next)
}

func (n *node) selectHost(thread, id, name string, next *link) (any, error) {
	var selected hostInfo
	err := n.update(func(d *db) error {
		h, exists := d.Hosts[id]
		if next != nil {
			h.Link = *next
		} else if !exists {
			return errors.New("未知主机，请用 hosts 查看已配对主机")
		}
		if label := strings.TrimSpace(name); label != "" {
			h.Name = label
		}
		d.Hosts[id], d.ChatHosts[thread] = h, id
		selected = h.info()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return fields{"paired": true, "hostId": selected.ID, "host": selected.URL, "name": selected.Name, "peerId": selected.PeerID}, nil
}
func (n *node) serveLAN(w http.ResponseWriter, r *http.Request) {
	conn, ok := r.Context().Value(lanContextKey{}).(*lanConn)
	if !ok {
		denyLAN(w, r, http.StatusForbidden)
		return
	}
	if r.Method == "POST" && r.URL.Path == "/v2/pair/proof" {
		n.servePairProof(w, r)
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || !validKey(token) {
		denyLAN(w, r, http.StatusUnauthorized)
		return
	}
	peer := digest(token)
	if r.URL.Path == "/v1/pair" && r.Method == "POST" {
		n.enroll(w, r, conn, peer)
		return
	}
	if !conn.authorize(n, peer) {
		denyLAN(w, r, http.StatusUnauthorized)
		return
	}
	switch {
	case r.Method == "POST" && r.URL.Path == "/v1/queue/status":
		var q queueQuery
		if !incomingLimit(w, r, &q, 256) {
			return
		}
		s, err := n.hostQueue(peer, q)
		if err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
		response(w, s)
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
		m.PreferSteer = r.URL.Query().Get("mode") == "steer"
		m.ExpectedTurn = r.URL.Query().Get("expectedTurnId")
		if err := n.accept(peer, m); err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
		response(w, fields{"accepted": true})
	case r.Method == "POST" && r.URL.Path == "/v1/ack":
		var a originAck
		if !incomingLimit(w, r, &a, 4096) {
			return
		}
		if !a.valid() {
			http.Error(w, "invalid event", 400)
			return
		}
		if err := n.acknowledgeDelivery(peer, a); err != nil {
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
			w.Header().Set(fileBudgetHeader, strconv.Itoa(maxTaskFiles))
			n.noteFileBudget("peer/"+peer, r.Header.Get(fileBudgetHeader))
		}
		n.stream(w, r, peer)
	default:
		http.NotFound(w, r)
	}
}

func (d *db) pendingIndex(id, peer string) int {
	for i, p := range d.Pending {
		if p.Event.ID == id && p.Peer == peer {
			return i
		}
	}
	return -1
}

func (n *node) removeDelivery(id, peer string) error {
	return n.acknowledgeDelivery(peer, originAck{ID: id})
}

const eventHeartbeat = 12 * time.Second

func (n *node) stream(w http.ResponseWriter, r *http.Request, peer string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	ctl := http.NewResponseController(w)
	supportsSteer := r.Header.Get(originSteerHeader) == originSteerProtocol
	if r.Header.Get(reportProtocol) == "1" {
		w.Header().Set(reportProtocol, "1")
	}
	if supportsSteer {
		w.Header().Set(originSteerHeader, originSteerProtocol)
	}
	if err := ctl.Flush(); err != nil {
		return
	}
	sent := map[string]bool{}
	heartbeat := time.NewTicker(eventHeartbeat)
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
			event := p.Event
			if event.Mode == "steer" && !supportsSteer {
				if d.Controls[p.ReturnKey].Status == "unconfirmed" {
					continue // An outstanding native call needs its receiver's decision.
				}
				event.Mode, event.ExpectedTurn = "queue", ""
			}
			b, _ := json.Marshal(event)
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
	req.Header.Set(fileBudgetHeader, strconv.Itoa(maxTaskFiles))
	req.Header.Set(originSteerHeader, originSteerProtocol)
	req.Header.Set(reportProtocol, "1")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return errors.New("事件流 HTTP " + strconv.Itoa(resp.StatusCode))
	}
	n.noteFileBudget("host/"+l.Pin, resp.Header.Get(fileBudgetHeader))
	r := bufio.NewScanner(resp.Body)
	r.Buffer(make([]byte, 4096), 256<<10)
	var eventType string
	for r.Scan() {
		if r.Text() == "" {
			eventType = ""
			continue
		}
		if kind, ok := strings.CutPrefix(r.Text(), "event: "); ok {
			eventType = kind
			continue
		}
		value, ok := strings.CutPrefix(r.Text(), "data: ")
		if !ok {
			continue
		}
		if eventType != "" {
			continue
		}
		var e envelope
		if err = json.Unmarshal([]byte(value), &e); err != nil {
			return err
		}
		tracked := resp.Header.Get(reportProtocol) == "1" && (e.Mode == "queue" || e.Mode == "steer")
		if err = n.receiveReport(l, e, tracked); err != nil {
			return err
		}
		if (tracked || e.Mode == "steer") && n.originDecisionOutstanding(l, e.ID) {
			// The receiver will acknowledge the actual decision from its outbox.
			continue
		}
		if err = post(ctx, client, l.URL, "/v1/ack", l.Token, fields{"eventId": e.ID}, nil); err != nil {
			return err
		}
	}
	return r.Err()
}
