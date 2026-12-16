package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"time"
)

// The compact code carries the LAN address, port and a 128-bit one-time seed.
// The two derived keys have separate purposes. The anonymous discovery request
// sends neither key; it authenticates the certificate on that TLS connection.
func pairKeys(seed []byte) (bearer, proof string) {
	return digest("mvp2/bearer\x00" + string(seed)), digest("mvp2/server-proof\x00" + string(seed))
}

func newPairCode(address string) (code, token, proof string) {
	ap := netip.MustParseAddrPort(address)
	packet := append([]byte{}, ap.Addr().Unmap().AsSlice()...)
	packet = binary.BigEndian.AppendUint16(packet, ap.Port())
	var seed [16]byte
	rand.Read(seed[:])
	token, proof = pairKeys(seed[:])
	return "mvp2." + base64.RawURLEncoding.EncodeToString(append(packet, seed[:]...)), token, proof
}

func compactPair(code string) (link, string, error) {
	var l link
	if !strings.HasPrefix(code, "mvp2.") || len(code) != 35 && len(code) != 51 {
		return l, "", errors.New("请让主调度签发新的短配对码")
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(strings.TrimPrefix(code, "mvp2."))
	if err != nil || len(b) != 22 && len(b) != 34 {
		return l, "", errors.New("无效的短配对码")
	}
	off := len(b) - 18
	addr, ok := netip.AddrFromSlice(b[:off])
	port := binary.BigEndian.Uint16(b[off:])
	if !ok || !lanIP(addr.Unmap()) || port == 0 {
		return l, "", errors.New("配对地址须为局域网 IP:端口")
	}
	token, proof := pairKeys(b[off+2:])
	return link{URL: "https://" + netip.AddrPortFrom(addr, port).String(), Token: token}, proof, nil
}

type pairChallenge struct {
	Invite string `json:"invite"`
	Nonce  string `json:"nonce"`
}

func certificateProof(key, nonce, pin string) string {
	h := hmac.New(sha256.New, []byte(key))
	io.WriteString(h, "mvp2/certificate\x00"+nonce+pin)
	return hex.EncodeToString(h.Sum(nil))
}

func (n *node) servePairProof(w http.ResponseWriter, r *http.Request) {
	// One anonymous challenge per socket, including malformed requests.
	w.Header().Set("Connection", "close")
	var q pairChallenge
	if !incomingLimit(w, r, &q, 1024) {
		return
	}
	d, _ := n.view()
	i, ok := d.Invites[q.Invite]
	if !ok || !validKey(q.Nonce) || !d.validInvite(q.Invite) {
		denyLAN(w, r, http.StatusForbidden)
		return
	}
	n.hostMu.Lock()
	lan := n.lan
	n.hostMu.Unlock()
	if lan == nil {
		http.Error(w, "共享已停止", 403)
		return
	}
	response(w, fields{"proof": certificateProof(i.ProofKey, q.Nonce, lan.pin)})
}

func (d *db) validInvite(id string) bool {
	i, ok := d.Invites[id]
	return d.Host.Enabled && ok && validKey(i.ProofKey) && time.Now().Before(i.Expires)
}

func (d *db) canEnroll(invite, device string) bool {
	i := d.Invites[invite]
	allowed, known := d.Peers[device]
	return d.validInvite(invite) && (i.Paired == "" || i.Paired == device) && (!known || allowed)
}

const rotateCredential = "device_credential_revoked"

func (n *node) enroll(w http.ResponseWriter, r *http.Request, c *lanConn, invite string) {
	w.Header().Set("Connection", "close")
	d, _ := n.view()
	if !d.validInvite(invite) {
		denyLAN(w, r, http.StatusForbidden)
		return
	}
	var p struct {
		DeviceToken string `json:"deviceToken"`
	}
	if !incomingLimit(w, r, &p, 1024) {
		return
	}
	device := digest(p.DeviceToken)
	if allowed, known := d.Peers[device]; validKey(p.DeviceToken) && known && !allowed && !d.Invites[invite].BlockedRenewals[device] {
		// A fresh invitation can enroll a different credential. The normal
		// binding check on the second request also covers lost replies.
		// Never reactivate the old bearer or transfer its assignments.
		http.Error(w, rotateCredential, http.StatusConflict)
		return
	}
	if !validKey(p.DeviceToken) || !d.canEnroll(invite, device) {
		denyLAN(w, r, http.StatusForbidden)
		return
	}
	if d.Invites[invite].Paired != device {
		err := n.update(func(d *db) error {
			if !d.canEnroll(invite, device) {
				return errAccess
			}
			d.Peers[device] = true
			if d.PeerAddresses == nil {
				d.PeerAddresses = map[string]string{}
			}
			d.PeerAddresses[device] = c.ip.String()
			i := d.Invites[invite]
			i.Paired = device
			d.Invites[invite] = i
			return nil
		})
		if err != nil {
			if errors.Is(err, errAccess) {
				denyLAN(w, r, http.StatusForbidden)
			} else {
				http.Error(w, "保存配对失败", 500)
			}
			return
		}
	}
	if !c.authorize(n, device) {
		denyLAN(w, r, http.StatusForbidden)
		return
	}
	response(w, fields{"paired": true})
}

// Only the locally bound dispatcher can call this method via host.
func (n *node) managePeers(d db, a args) (any, error) {
	if a.ListPeers {
		ids := make([]string, 0, len(d.Peers))
		for id := range d.Peers {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		peers := make([]fields, 0, len(ids))
		for _, id := range ids {
			peers = append(peers, fields{"peerId": id, "allowed": d.Peers[id], "pairedFrom": d.PeerAddresses[id]})
		}
		result := fields{"peers": peers, "sharing": d.Host.Enabled, "allowFrom": d.Host.AllowFrom}
		if n.lan != nil {
			result["counters"] = n.lan.guard.counters()
		}
		return result, nil
	}
	id := a.RevokePeerID
	allowed, exists := d.Peers[id]
	if !validKey(id) || !exists {
		return nil, errors.New("未知设备 ID，请先列出已配对设备")
	}
	if allowed {
		err := n.update(func(d *db) error {
			d.Peers[id] = false
			d.retireWatches()
			delete(d.FilePeers, id)
			for k, i := range d.Invites {
				if i.Paired == id {
					delete(d.Invites, k)
				} else if i.Paired == "" {
					if i.BlockedRenewals == nil {
						i.BlockedRenewals = map[string]bool{}
					}
					i.BlockedRenewals[id] = true
					d.Invites[k] = i
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if n.lan != nil {
		n.lan.guard.enforce(d.Host.AllowFrom, id)
	}
	return fields{"revoked": true, "peerId": id}, nil
}

func resolvePairCode(ctx context.Context, code string) (link, error) {
	l, key, err := compactPair(code)
	if err != nil {
		return link{}, err
	}
	q := pairChallenge{digest(l.Token), secret()}
	b, err := json.Marshal(q)
	if err != nil {
		return link{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.URL+"/v2/pair/proof", bytes.NewReader(b))
	if err != nil {
		return link{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	// This request carries only a public lookup and fresh challenge. Authenticate
	// the observed certificate below before sending any credential with pinned().
	tr := &http.Transport{Proxy: nil, DialContext: peerDial(&net.Dialer{Timeout: 5 * time.Second}),
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true}, MaxResponseHeaderBytes: 16 << 10, DisableCompression: true}
	defer tr.CloseIdleConnections()
	c := &http.Client{Transport: tr, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := c.Do(req)
	if err != nil {
		return link{}, err
	}
	defer resp.Body.Close()
	var result struct {
		Proof string `json:"proof"`
	}
	if resp.StatusCode != http.StatusOK || resp.TLS == nil || len(resp.TLS.PeerCertificates) == 0 || decodeOne(io.LimitReader(resp.Body, 1024), &result) != nil {
		return link{}, errors.New("配对码无效、已过期或主机未能证明身份")
	}
	h := sha256.Sum256(resp.TLS.PeerCertificates[0].Raw)
	l.Pin = hex.EncodeToString(h[:])
	if !hmac.Equal([]byte(result.Proof), []byte(certificateProof(key, q.Nonce, l.Pin))) {
		return link{}, errors.New("配对主机证书校验失败")
	}
	return l, nil
}
