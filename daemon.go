package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

type endpoint struct {
	URL, Token string
	PID        int
}
type command struct {
	Operation string
	Thread    string
	Args      args
}

func waitChange(ctx context.Context, ch <-chan struct{}, t time.Duration) {
	timer := time.NewTimer(t)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-ch:
	case <-timer.C:
	}
}

type retry struct {
	next     time.Time
	failures int
}

func (r retry) after(id string, err error, delay time.Duration) retry {
	if err != nil {
		r.failures++
		delay = time.Second << min(r.failures-1, 5)
		if r.failures == 1 || r.failures%8 == 0 {
			log.Printf("%s: %v", id, err)
		}
	} else {
		r.failures = 0
	}
	r.next = time.Now().Add(delay)
	return r
}

// Each certificate owns independent connections. On re-pair, finish the old
// worker before starting its replacement, including any partial file write.
func (n *node) eachHost(ctx context.Context, run func(context.Context, link)) {
	type worker struct {
		link   link
		cancel context.CancelFunc
	}
	active := map[string]worker{}
	done := make(chan string)
	var wg sync.WaitGroup
	defer wg.Wait()
	for ctx.Err() == nil {
		d, changed := n.view()
		for id, w := range active {
			if d.Hosts[id].Link != w.link {
				w.cancel()
			}
		}
		for id, h := range d.Hosts {
			if _, ok := active[id]; ok {
				continue
			}
			child, cancel := context.WithCancel(ctx)
			active[id] = worker{h.Link, cancel}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer cancel()
				run(child, h.Link)
				select {
				case done <- id:
				case <-ctx.Done():
				}
			}()
		}
		select {
		case <-ctx.Done():
			return
		case id := <-done:
			delete(active, id)
		case <-changed:
		}
	}
}

func (n *node) outgoing(ctx context.Context) { n.eachHost(ctx, n.sendOutbox) }

func (n *node) sendOutbox(ctx context.Context, l link) {
	retries := map[string]retry{}
	for ctx.Err() == nil {
		d, ch := n.view()
		for key, ack := range d.OriginAcks {
			if key != receivedKey(l.Pin, ack.ID) || time.Now().Before(retries[key].next) {
				continue
			}
			if err := n.sendOriginAck(ctx, l, key, ack); err != nil {
				retries[key] = retries[key].after(key, err, time.Second)
			} else {
				delete(retries, key)
			}
		}
		visited := map[string]bool{}
		for _, m := range d.Outbox {
			if d.Local[m.Task].HostID != l.Pin || visited[m.Task] {
				continue
			}
			visited[m.Task] = true
			if time.Now().Before(retries[m.ID].next) {
				continue
			}
			c, cancel := context.WithTimeout(ctx, 12*time.Second)
			err := m.submit(c, l)
			cancel()
			if reason := rejectionReason(m, err); reason != "" {
				err = n.rejectSubmission(l, m, reason)
			} else if err == nil {
				err = n.update(func(db *db) error {
					for i, x := range db.Outbox {
						if x.ID == m.ID {
							db.Outbox = append(db.Outbox[:i], db.Outbox[i+1:]...)
							break
						}
					}
					t := db.Local[m.Task]
					if m.New && t.State == "queued" {
						t.State = "accepted"
						t.Updated = time.Now().UTC()
						db.Local[m.Task] = t
					}
					return nil
				})
			}
			if err == nil {
				delete(retries, m.ID)
			} else {
				for _, f := range m.Files {
					n.fileProgress.Store(m.Task+"/"+f.ID, transferProgress{detail: err.Error()})
				}
				retries[m.ID] = retries[m.ID].after(m.ID, err, time.Second)
			}
		}
		waitChange(ctx, ch, time.Second)
	}
}
func (n *node) events(ctx context.Context) {
	n.eachHost(ctx, func(ctx context.Context, l link) {
		var reconnect retry
		for ctx.Err() == nil {
			started := time.Now()
			c, cancel := context.WithTimeout(ctx, 100*time.Second)
			err := n.subscribe(c, l)
			cancel()
			if ctx.Err() != nil {
				return
			}
			// Reconnect promptly after a healthy stream. Back off repeated
			// failures, including a host that has revoked this credential.
			if time.Since(started) >= 2*eventHeartbeat {
				err = nil
			}
			reconnect = reconnect.after("事件连接 "+l.URL, err, time.Second)
			waitChange(ctx, nil, time.Until(reconnect.next))
		}
	})
}

// A laptop's saved LAN interface may come up after the local service.
func (n *node) restoreListener(ctx context.Context) {
	for ctx.Err() == nil {
		n.hostMu.Lock()
		d, _ := n.view()
		if n.lan == nil && d.Host.Enabled {
			if lan, err := n.startLAN(d.Host.Listen, d.Host.AllowFrom); err == nil {
				n.lan = lan
			}
		}
		n.hostMu.Unlock()
		waitChange(ctx, nil, 5*time.Second)
	}
}
func (n *node) markEvent(id string, admitted bool) error {
	return n.update(func(d *db) error {
		for i, p := range d.Pending {
			if p.Event.ID == id {
				d.Pending[i].Attempted = true
				d.Pending[i].Admitted = admitted
				if admitted {
					d.Pending[i].DeliveryError = ""
					d.reportAdmission(p)
					d.finishDelivery(p, "admitted", "")
				}
				break
			}
		}
		return nil
	})
}

func (d *db) paused(p delivery) bool {
	switch p.Event.To {
	case "origin":
		return d.Local[p.Event.Task].NotificationsPaused
	case "dispatcher":
		t := d.Tasks[p.Event.Task]
		if p.Event.Subagent != nil && (!d.Host.Enabled || t.WorkerPaused || t.Task.State == "paused") {
			return true
		}
		return p.Event.From != "origin" && t.Task.NotificationsPaused
	case "worker":
		return d.Tasks[p.Event.Task].WorkerPaused
	}
	return false
}
func (n *node) deliver(ctx context.Context, p delivery) (bool, error) {
	if p.Steer != nil {
		return n.deliverSteer(ctx, p)
	}
	if p.Attempted {
		// Once the user input and its start marker are known, follow new
		// lifecycle records instead of reloading full turns every two seconds.
		if c := n.rollouts[p.Event.ID]; c.started && c.thread == p.Thread && c.turn == p.ObservedTurn {
			return n.desktopDelivery(ctx, p, c.turn)
		}
		var resumed bool
		d, _ := n.view()
		if p.Event.To == "worker" && !d.Tasks[p.Event.Task].WorkerPaused {
			var err error
			if resumed, err = n.runtime.prepareWorker(ctx, p.Thread, d.Host.Dispatcher, false); err != nil {
				return false, err
			}
		}
		exists, headID, err := n.runtime.queued(ctx, p.Thread, p.Event.ID)
		if err != nil {
			return false, err
		}
		if exists {
			if !p.Admitted {
				return false, n.markEvent(p.Event.ID, true)
			}
			if headID != "" && p.Event.To == "worker" {
				return false, n.resumeQueuedWorker(ctx, p, headID)
			}
			return false, nil
		}
		turn, err := n.runtime.eventTurn(ctx, p.Thread, p.Event.ID)
		if err != nil {
			return false, err
		}
		status := turn.Status
		// A read from a different App Server can synthesize "interrupted"
		// for a desktop turn that is still running on its owner.
		if p.Event.To != "worker" && (status == "interrupted" || status == "inProgress") {
			return n.desktopDelivery(ctx, p, turn.ID)
		}
		if status != "" {
			delete(n.rollouts, p.Event.ID)
			if p.Event.To == "worker" && status != "completed" {
				if status == "inProgress" {
					if !resumed {
						return false, n.markObserved(p, turn.ID)
					}
					t, err := n.runtime.info(ctx, p.Thread)
					if err != nil || t.Status.Type != "idle" {
						return false, err
					}
				}
				return true, n.interruptedWork(p, status)
			}
			return true, n.removeDelivery(p.Event.ID, "")
		}
		// Codex may have taken the queue item but not yet persisted its turn.
		if p.Admitted {
			return false, nil
		}
	}
	if p.Event.To == "worker" {
		d, _ := n.view()
		if workerPermissionMode(d.Host.Dispatcher) != "default" {
			if !d.Host.Enabled || d.Tasks[p.Event.Task].Task.Worker != p.Thread || d.paused(p) {
				return false, nil
			}
			if _, err := n.runtime.prepareWorker(ctx, p.Thread, d.Host.Dispatcher, true); err != nil {
				return false, err
			}
		}
	}
	var send bool
	if err := n.update(func(d *db) error {
		if p.Event.To == "worker" && (!d.Host.Enabled || d.Tasks[p.Event.Task].Task.Worker != p.Thread || workerPermissionMode(d.Host.Dispatcher) == "mismatch") {
			return errAccess
		}
		for i, current := range d.Pending {
			if current.Event.ID == p.Event.ID && !d.paused(current) && !current.Admitted {
				d.Pending[i].Attempted = true
				send = true
				break
			}
		}
		return nil
	}); err != nil || !send {
		return false, err
	}
	if p.Event.To == "dispatcher" && p.Event.Subagent == nil && p.Event.From != "delivery" {
		d, _ := n.view()
		updates := d.Tasks[p.Event.Task].Task.OriginUpdates
		if len(updates) > 0 {
			p.Event.LatestOriginUpdate = &updates[len(updates)-1]
		}
	}
	p.Event.Files = n.localFileRefs(p.Event.Task, p.Event.Files)
	current, _ := n.view()
	p.Event.requireWorker = current.Host.DispatchMode == workerRequired
	if err := n.prepareReport(p.Thread, &p.Event); err != nil {
		return false, err
	}
	if err := n.runtime.enqueue(ctx, p); err != nil {
		return false, err
	}
	return false, n.markEvent(p.Event.ID, true)
}

func (n *node) desktopDelivery(ctx context.Context, p delivery, turn string) (bool, error) {
	status, err := n.confirmDesktopTurn(ctx, p, turn)
	if err != nil {
		return false, err
	}
	switch status {
	case "completed":
		return true, n.removeDelivery(p.Event.ID, "")
	case "interrupted":
		return true, n.pauseNotifications(p)
	case "superseded":
		return true, n.recoverDelivery(p, turn)
	}
	return false, n.markObserved(p, turn)
}

func (n *node) markObserved(p delivery, turn string) error {
	if p.ObservedTurn == turn {
		return nil
	}
	return n.update(func(d *db) error {
		if i := d.pendingIndex(p.Event.ID, ""); i >= 0 && d.Pending[i].Thread == p.Thread {
			if !d.Pending[i].Admitted {
				d.reportAdmission(d.Pending[i])
			}
			d.Pending[i].DeliveryError = ""
			d.Pending[i].Admitted = true
			d.Pending[i].ObservedTurn = turn
		}
		return nil
	})
}

// The event reached its chat but its outcome is unknown. Retire only that
// event and record why in the same transaction. Never replay it or infer
// a task result, pause, or new report sequence from a missing end marker.
func (n *node) recoverDelivery(p delivery, turn string) error {
	return n.update(func(d *db) error {
		i := d.pendingIndex(p.Event.ID, "")
		if i < 0 || d.Pending[i].Thread != p.Thread {
			return nil
		}
		if !d.Pending[i].Admitted {
			d.reportAdmission(d.Pending[i])
		}
		d.Pending = append(d.Pending[:i], d.Pending[i+1:]...)
		rec := &queueRecovery{Event: p.Event.ID, Turn: turn, To: p.Event.To, At: time.Now().UTC()}
		if p.Event.To == "origin" {
			t := d.Local[p.Event.Task]
			t.LastQueueRecovery = rec
			d.Local[p.Event.Task] = t
		} else {
			t := d.Tasks[p.Event.Task]
			t.Task.LastQueueRecovery = rec
			d.Tasks[p.Event.Task] = t
		}
		return nil
	})
}

// Codex holds the native queue after an interrupt. Start the exact queued
// submission only for a fresh instruction on the plugin's own idle worker.
func (n *node) resumeQueuedWorker(ctx context.Context, p delivery, headID string) error {
	n.controlMu.Lock()
	defer n.controlMu.Unlock()
	d, _ := n.view()
	t := d.Tasks[p.Event.Task]
	if !d.Host.Enabled || t.WorkerPaused || t.Task.Worker != p.Thread {
		return nil
	}
	thread, err := n.runtime.info(ctx, p.Thread)
	if err != nil || thread.Status.Type != "idle" {
		return err
	}
	turns, _, err := n.runtime.turns(ctx, p.Thread, "", 1)
	if err != nil || len(turns) != 1 || !p.afterInterrupt(turns[0]) {
		return err
	}
	return n.runtime.call(ctx, "thread/queue/start", fields{"threadId": p.Thread, "queuedSubmissionId": headID}, nil)
}

func (p delivery) afterInterrupt(turn codexTurn) bool {
	if turn.Status != "interrupted" || turn.CompletedAt == nil || p.Event.SentAt.IsZero() {
		return false
	}
	// The runtime stores whole seconds. The durable explicit-resume flag resolves
	// a same-second stop and resume. Older snapshots can use the strict ordering.
	sent, stopped := p.Event.SentAt.Unix(), *turn.CompletedAt
	return sent > stopped || (sent == stopped && p.ResumeWorker)
}

func (n *node) pauseNotifications(p delivery) error {
	return n.update(func(d *db) error {
		for i, v := range d.Pending {
			if v.Event.ID != p.Event.ID {
				continue
			}
			if !v.Admitted {
				d.reportAdmission(v)
			}
			d.Pending = append(d.Pending[:i], d.Pending[i+1:]...)
			if p.Event.To == "origin" {
				t := d.Local[p.Event.Task]
				t.NotificationsPaused = true
				d.Local[t.ID] = t
			} else {
				t := d.Tasks[p.Event.Task]
				t.Task.NotificationsPaused = true
				d.Tasks[t.Task.ID] = t
			}
			break
		}
		return nil
	})
}

func (n *node) interruptedWork(p delivery, status string) error {
	n.controlMu.Lock()
	defer n.controlMu.Unlock()
	return n.update(func(d *db) error {
		for i, queued := range d.Pending {
			if queued.Event.ID != p.Event.ID {
				continue
			}
			d.Pending = append(d.Pending[:i], d.Pending[i+1:]...)
			t := d.Tasks[p.Event.Task]
			if t.WorkerPaused {
				break
			}
			if status == "interrupted" {
				d.pauseWorker(t)
				t = d.Tasks[p.Event.Task]
			}
			note := "工作回合已结束（" + status + "）。"
			d.emit(t, "service", "dispatcher", note, t.Task.State)
			break
		}
		return nil
	})
}

// Track each task's first outstanding delivery until the receiving turn settles.
// A different task in the same chat can already enter the native queue.
func (d *db) deliveryHeads() []delivery {
	type destination struct{ thread, task string }
	seen := make(map[destination]bool)
	var heads []delivery
	for _, p := range d.Pending {
		if p.Steer != nil {
			// An earlier admitted message can still be running. Any new steer
			// must reach that turn without waiting for the admitted input to finish.
			t, allowed := d.steerTarget(p)
			if p.Steer.Sent || allowed && (p.Steer.Turn == "" || d.paused(p) || t.filesReady(p.Event.Files)) {
				heads = append(heads, p)
			}
			continue
		}
		if p.Thread == "" || p.Event.To != "origin" && !d.Host.Enabled || !p.Admitted && d.paused(p) {
			continue
		}
		key := destination{p.Thread, p.Event.Task}
		if p.Event.To == "dispatcher" {
			// An admitted message may still belong to the previous dispatcher.
			key.thread = d.Host.Dispatcher
		}
		if !seen[key] {
			seen[key] = true
			t := d.Tasks[p.Event.Task].Task
			if p.Event.To == "origin" {
				t = d.Local[p.Event.Task]
			}
			if !t.filesReady(p.Event.Files) {
				continue
			}
			heads = append(heads, p)
		}
	}
	return heads
}

func (n *node) deliveries(ctx context.Context) {
	retries := map[string]retry{}
	var previous <-chan struct{}
	var nextAlertCheck time.Time
	for ctx.Err() == nil {
		if now := time.Now().UTC(); !now.Before(nextAlertCheck) {
			if err := n.alertReports(now); err != nil {
				log.Printf("投递告警保存失败: %v", err)
			}
			nextAlertCheck = now.Add(5 * time.Second)
		}
		d, ch := n.view()
		// Cancellation or a change of dispatcher can retire a delivery
		// outside this loop. Discard its cached retry and rollout offset.
		if ch != previous && len(retries) != 0 {
			live := make(map[string]bool, len(d.Pending))
			for _, p := range d.Pending {
				live[p.Event.ID] = true
			}
			for id := range retries {
				if !live[id] {
					delete(retries, id)
					delete(n.rollouts, id)
				}
			}
		}
		previous = ch
		for _, p := range d.deliveryHeads() {
			if time.Now().Before(retries[p.Event.ID].next) {
				continue
			}
			c, cancel := context.WithTimeout(ctx, 25*time.Second)
			done, err := n.deliver(c, p)
			cancel()
			if err != nil && ctx.Err() == nil {
				if saveErr := n.reportQueueError(p, err); saveErr != nil {
					log.Printf("投递错误回执保存失败: %v", saveErr)
				}
			}
			if done && err == nil {
				delete(n.rollouts, p.Event.ID)
				delete(retries, p.Event.ID)
			} else {
				retries[p.Event.ID] = retries[p.Event.ID].after(p.Event.ID, err, 2*time.Second)
			}
		}
		waitChange(ctx, ch, time.Second)
	}
}

func (n *node) serveLocal(token string, stop context.CancelFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			http.Error(w, "unauthorized", 401)
			return
		}
		switch {
		case r.Method == "POST" && r.URL.Path == "/health":
			n.hostMu.Lock()
			listening := n.lan != nil
			n.hostMu.Unlock()
			response(w, fields{"version": version, "pid": os.Getpid(), "listening": listening, "pairProtocol": 2, "multiHost": true, "lanProtection": 1, "originSteer": true, "queueInspection": true, "subagentWatch": true, "reportSummaries": true, "dispatchPolicy": true, "reportReceipts": true})
		case r.Method == "POST" && r.URL.Path == "/report-runtime":
			response(w, n.runtime.diagnostics())
		case r.Method == "POST" && r.URL.Path == "/dispatcher-runtime":
			d, _ := n.view()
			status := "disabled"
			if d.Host.Enabled {
				status = dispatcherRuntime(r.Context(), &n.ownerRuntime, d.Host.Dispatcher)
			}
			response(w, fields{"status": status, "workerPermissions": workerPermissionMode(d.Host.Dispatcher)})
		case r.Method == "POST" && r.URL.Path == "/quit":
			response(w, fields{"stopping": true})
			stop()
		case r.Method == "POST" && r.URL.Path == "/call":
			var c command
			if !incoming(w, r, &c) {
				return
			}
			call, cancel := context.WithTimeout(r.Context(), c.Args.callTimeout())
			defer cancel()
			result, err := n.invoke(call, c.Operation, c.Thread, c.Args)
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			response(w, result)
		default:
			http.NotFound(w, r)
		}
	})
}
func runNode(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	lock, err := lockNode(filepath.Join(dir, "service.lock"))
	if err != nil {
		return err
	}
	defer lock.Close()
	file, err := os.OpenFile(filepath.Join(dir, "service.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	log.SetOutput(file)
	keyPath := filepath.Join(dir, "device.key")
	if _, err = os.Stat(keyPath); errors.Is(err, os.ErrNotExist) {
		if err = atomicFile(keyPath, []byte(secret())); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	db, err := openStore(dir)
	if err != nil {
		return err
	}
	n := &node{store: db, dir: dir, ownerRuntime: codexClient{proxy: true}}
	if err := n.recoverSnapshots(); err != nil {
		log.Printf("恢复附件暂存记录: %v", err)
	}
	defer n.runtime.close()
	defer n.ownerRuntime.close()
	d, _ := n.view()
	if d.Host.Enabled {
		n.lan, err = n.startLAN(d.Host.Listen, d.Host.AllowFrom)
		if err != nil {
			log.Printf("恢复主机监听失败，可再次调用 host: %v", err)
		}
	}
	defer func() {
		n.hostMu.Lock()
		defer n.hostMu.Unlock()
		if n.lan != nil {
			n.lan.server.Close()
		}
	}()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	e := endpoint{"http://" + listener.Addr().String(), secret(), os.Getpid()}
	ep := filepath.Join(dir, "service.json")
	if err = saveJSON(ep, e); err != nil {
		return err
	}
	defer os.Remove(ep)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	server := &http.Server{Handler: n.serveLocal(e.Token, cancel), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, MaxHeaderBytes: 16 << 10}
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	loops := []func(context.Context){n.outgoing, n.events, n.deliveries, n.restoreListener, n.transferFiles, n.watchSubagents}
	joined := make(chan struct{}, len(loops))
	for _, loop := range loops {
		go func(f func(context.Context)) { defer func() { joined <- struct{}{} }(); f(ctx) }(loop)
	}
	select {
	case <-ctx.Done():
	case err = <-failed:
		cancel()
	}
	shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	server.Shutdown(shutdown)
	for range loops {
		<-joined
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

var localHTTP = &http.Client{Transport: &http.Transport{Proxy: nil}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func stopNode(ctx context.Context, dir string) error {
	path := filepath.Join(dir, "service.json")
	var original endpoint
	if err := readJSON(path, &original); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	e, err := findNode(ctx, dir)
	if err == nil {
		if err = post(ctx, localHTTP, e.URL, "/quit", e.Token, fields{}, nil); err != nil {
			return err
		}
	}
	for ctx.Err() == nil {
		lock, lockErr := lockNode(filepath.Join(dir, "service.lock"))
		if lockErr == nil {
			var last endpoint
			if readJSON(path, &last) == nil && last.Token == original.Token {
				err = os.Remove(path)
			} else {
				err = nil
			}
			lock.Close()
			return err
		}
		var current endpoint
		if readJSON(path, &current) == nil && current.Token != original.Token {
			return nil
		}
		waitChange(ctx, nil, 100*time.Millisecond)
	}
	return fmt.Errorf("等待本机服务停止: %w", ctx.Err())
}

func findNode(ctx context.Context, dir string) (endpoint, error) {
	var e endpoint
	if err := readJSON(filepath.Join(dir, "service.json"), &e); err != nil {
		return e, err
	}
	if !strings.HasPrefix(e.URL, "http://127.0.0.1:") || !validKey(e.Token) {
		return e, errors.New("无效的本机服务端点")
	}
	c, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return e, post(c, localHTTP, e.URL, "/health", e.Token, fields{}, nil)
}
func ensureNode(ctx context.Context, dir string) (endpoint, error) {
	if e, err := findNode(ctx, dir); err == nil {
		return e, nil
	}
	if err := ctx.Err(); err != nil {
		return endpoint{}, err
	}
	bin, err := os.Executable()
	if err != nil {
		return endpoint{}, err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return endpoint{}, err
	}
	if err = launchService(ctx, bin, []string{"serve"}, dir); err != nil {
		return endpoint{}, err
	}
	var last error
	for i := 0; i < 80 && ctx.Err() == nil; i++ {
		if e, err := findNode(ctx, dir); err == nil {
			return e, nil
		} else {
			last = err
		}
		waitChange(ctx, nil, 100*time.Millisecond)
	}
	return endpoint{}, fmt.Errorf("本机 mvp-agent 服务未启动: %w", last)
}
func callNode(ctx context.Context, dir, op, thread string, a args) (any, error) {
	e, err := ensureNode(ctx, dir)
	if err != nil {
		return nil, err
	}
	var health struct {
		Version         string
		MultiHost       bool
		LANProtection   int
		OriginSteer     bool
		QueueInspection bool
		SubagentWatch   bool
		ReportSummaries bool
		DispatchPolicy  bool
		ReportReceipts  bool
	}
	if err := post(ctx, localHTTP, e.URL, "/health", e.Token, fields{}, &health); err != nil {
		return nil, err
	}
	if !health.MultiHost || (op == "host" && !a.Stop && health.LANProtection < 1) {
		return nil, fmt.Errorf("本机仍在运行旧版后台 %s。现有任务结束后运行 mvp-agent service stop，再重试即可加载已安装的新版", health.Version)
	}
	if !health.DispatchPolicy && (a.DispatchMode != "" || a.CoordinationOnly || a.ReviewedRevision != 0) {
		return nil, fmt.Errorf("当前后台 %s 不支持独立派工策略，请重启新版后台", health.Version)
	}
	if !health.ReportReceipts && (a.ReportKind != "" || a.SilentByRequest || a.promoteReport()) {
		return nil, fmt.Errorf("后台 %s 不支持重要回报保护。请省略 mode 主动发送，或交接在途工作后重启新版后台", health.Version)
	}
	if op == "send" && a.Mode == "steer" && a.To == "origin" && !health.OriginSteer {
		return nil, fmt.Errorf("当前后台 %s 不支持引导委托聊天，请重新加载新版后台", health.Version)
	}
	if op == "status" && (a.WaitSeconds != 0 || a.AfterSequence != nil) && !health.OriginSteer {
		return nil, fmt.Errorf("当前后台 %s 不支持等待回报，请重新加载新版后台", health.Version)
	}
	if op == "status" && a.InspectQueue && !health.QueueInspection {
		return nil, fmt.Errorf("当前后台 %s 不支持查询队列，请重新加载新版后台", health.Version)
	}
	if op == "watch" && !health.SubagentWatch {
		return nil, fmt.Errorf("当前后台 %s 不支持独立回合通知，请重新加载新版后台", health.Version)
	}
	if (a.Summary != "" || a.ReportRef != "" || strings.HasPrefix(a.Task, "#")) && !health.ReportSummaries {
		return nil, fmt.Errorf("当前后台 %s 不支持回报摘要和编号，请重新加载新版后台", health.Version)
	}
	if op == "send" && a.Task == "" && a.Mode == "steer" {
		// Older local daemons accept the default as a normal queued first send.
		a.Mode = ""
	}
	var result any
	err = post(ctx, localHTTP, e.URL, "/call", e.Token, command{op, thread, a}, &result)
	return result, err
}

func serviceInfo(dir string) (any, error) {
	d, err := openStore(dir)
	if err != nil {
		return nil, err
	}
	s, _ := d.view()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	e, probeErr := findNode(ctx, dir)
	var health struct {
		Listening      bool
		Version        string
		ReportReceipts bool
	}
	if probeErr == nil {
		probeErr = post(ctx, localHTTP, e.URL, "/health", e.Token, fields{}, &health)
	}
	issues := []string{}
	if b, err := os.ReadFile(filepath.Join(dir, "service.log")); err == nil {
		lines := strings.Split(strings.TrimSpace(string(b)), "\n")
		if len(lines) > 4 {
			lines = lines[len(lines)-4:]
		}
		now := time.Now()
		for _, l := range lines {
			if len(l) < 19 {
				continue
			}
			when, parseErr := time.ParseInLocation("2006/01/02 15:04:05", l[:19], time.Local)
			if parseErr == nil && !when.After(now) && now.Sub(when) <= time.Hour {
				issues = append(issues, l)
			}
		}
	}
	var threads []string
	for _, p := range s.Pending {
		if p.Thread != "" {
			threads = append(threads, p.Thread)
		}
	}
	sort.Strings(threads)
	result := fields{"running": probeErr == nil, "version": health.Version, "listening": health.Listening, "sharing": s.Host.Enabled, "dispatcherThreadId": s.Host.Dispatcher, "listen": s.Host.Listen, "paired": len(s.Hosts) > 0, "pairedHostCount": len(s.Hosts), "outgoing": len(s.Outbox), "pending": len(s.Pending), "pendingThreads": threads, "recentErrors": issues}
	result["reportReceipts"] = health.ReportReceipts
	result["unconfirmedReports"] = len(s.OpenReports)
	if probeErr == nil && health.ReportReceipts {
		var runtime fields
		if post(ctx, localHTTP, e.URL, "/report-runtime", e.Token, fields{}, &runtime) == nil {
			result["codexRuntime"] = runtime
		}
	}
	if s.Host.Enabled {
		result["dispatchMode"] = s.Host.DispatchMode
		// Inspect the service's socket, even when the shell running status
		// has a different environment from the one that launched the service.
		var runtime struct{ Status, WorkerPermissions string }
		if probeErr == nil && post(ctx, localHTTP, e.URL, "/dispatcher-runtime", e.Token, fields{}, &runtime) == nil && runtime.Status != "" {
			result["dispatcherRuntime"] = runtime.Status
			result["workerPermissions"] = runtime.WorkerPermissions
		} else {
			client := &codexClient{proxy: true}
			defer client.close()
			result["dispatcherRuntime"] = dispatcherRuntime(ctx, client, s.Host.Dispatcher)
		}
	}
	result["rejectedCount"] = len(s.Rejected)
	result["errorWindowMinutes"] = 60
	return result, nil
}
