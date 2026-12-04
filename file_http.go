package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	fileProtocol     = "Mvp-Agent-Files"
	fileBudgetHeader = "Mvp-Agent-Task-Files"
	fileOffset       = "Mvp-Agent-Offset"
	fileVerified     = "Mvp-Agent-Verified"
	fileOrigin       = "Mvp-Agent-Origin"
)

func (n *node) noteFileBudget(key, header string) {
	limit, err := strconv.Atoi(header)
	if err == nil && limit >= maxTaskFiles {
		n.fileBudgets.Store(key, true)
	} else {
		n.fileBudgets.Delete(key)
	}
}

// Worker-only attachments do not consume space on the origin computer.
// Never queue more distinct shared IDs than a legacy receiver can store.
func (n *node) checkSharedBudget(t task, key string) error {
	if len(t.Attachments) <= legacyTaskFiles {
		return nil
	}
	if _, ok := n.fileBudgets.Load(key); ok {
		return nil
	}
	count := 0
	for _, f := range t.Attachments {
		if f.FromOrigin || f.Shared {
			count++
		}
	}
	if count > legacyTaskFiles {
		return fmt.Errorf("对端尚未确认支持超过 %d 个附件，请更新并连接两端后台后重试", legacyTaskFiles)
	}
	return nil
}

func (n *node) noteFilePeer(peer string) error {
	d, _ := n.view()
	if d.FilePeers[peer] {
		return nil
	}
	return n.update(func(d *db) error {
		if !d.Host.Enabled || !d.Peers[peer] {
			return errAccess
		}
		if d.FilePeers == nil {
			d.FilePeers = map[string]bool{}
		}
		d.FilePeers[peer] = true
		return nil
	})
}

func (n *node) checkFilePeer(ctx context.Context, l link) error {
	var caps struct{ Version int }
	if err := post(ctx, pinned(l), l.URL, "/v1/files", l.Token, struct{}{}, &caps); err != nil {
		return fmt.Errorf("无法确认主机的附件协议，请确认连接并更新两端插件: %w", err)
	}
	if caps.Version != 1 {
		return errors.New("主机不支持当前附件协议")
	}
	return n.update(func(d *db) error {
		h, ok := d.Hosts[l.Pin]
		if !ok || h.Link != l {
			return errAccess
		}
		h.Files = true
		d.Hosts[l.Pin] = h
		return nil
	})
}

func (n *node) setFileState(id, fid string, onHost, ready, received bool) error {
	return n.update(func(d *db) error {
		t := d.Local[id]
		a := d.Tasks[id]
		if onHost {
			t = a.Task
		}
		i := t.fileIndex(fid)
		if i < 0 {
			return errAccess
		}
		t.Attachments[i].Ready = t.Attachments[i].Ready || ready
		t.Attachments[i].PeerReceived = t.Attachments[i].PeerReceived || received
		if onHost {
			a.Task = t
			d.Tasks[id] = a
		} else {
			d.Local[id] = t
		}
		return nil
	})
}

// Only registered metadata supplies disk paths. Each request also checks the
// paired device, the task's original chat and its allowed transfer direction.
func (n *node) serveFile(w http.ResponseWriter, r *http.Request, peer string) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/files/"), "/")
	if len(parts) != 2 || !validID(parts[0]) || !validID(parts[1]) {
		http.NotFound(w, r)
		return
	}
	id, fid := parts[0], parts[1]
	// Serialize offset checks with writers and receipt commits for this attachment.
	stripe, _ := strconv.ParseUint(fid[:2], 16, 8)
	lock := &n.fileLocks[stripe%uint64(len(n.fileLocks))]
	lock.Lock()
	defer lock.Unlock()
	d, _ := n.view()
	a := d.Tasks[id]
	index := a.Task.fileIndex(fid)
	if !d.Host.Enabled || !d.Peers[peer] || a.Peer != peer || a.Task.Origin != r.Header.Get(fileOrigin) || index < 0 {
		http.NotFound(w, r)
		return
	}
	f := a.Task.Attachments[index]
	switch {
	case f.FromOrigin && (r.Method == http.MethodPut || r.Method == http.MethodHead):
		n.acceptUpload(w, r, id, f)
	case f.Shared && f.Ready && r.Method == http.MethodGet:
		n.serveRange(w, r, id, f)
	case f.Shared && f.Ready && r.Method == http.MethodPost:
		var receipt fileRef
		if !incoming(w, r, &receipt) {
			return
		}
		if f.fileRef != receipt {
			http.Error(w, "附件回执不匹配", 409)
			return
		}
		if !f.PeerReceived {
			if err := n.setFileState(id, fid, true, false, true); err != nil {
				http.Error(w, "保存收件回执失败", 500)
				return
			}
		}
		n.fileProgress.Delete(id + "/" + fid)
		response(w, fields{"received": true})
	default:
		http.NotFound(w, r)
	}
}

func partialSize(path string) (int64, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (n *node) acceptUpload(w http.ResponseWriter, r *http.Request, id string, f attachment) {
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(2 * time.Minute))
	part := n.partialPath(id, f.fileRef)
	offset, err := partialSize(part)
	if err != nil {
		http.Error(w, "读取附件进度失败", 500)
		return
	}
	if f.Ready {
		w.Header().Set(fileOffset, strconv.FormatInt(f.Size, 10))
		w.Header().Set(fileVerified, "1")
		w.WriteHeader(http.StatusOK)
		return
	}
	// Recover a publication that reached disk just before a daemon exit.
	if _, err := os.Stat(n.filePath(id, f.fileRef)); err == nil {
		if err := n.finishFile(id, f.fileRef, true); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set(fileOffset, strconv.FormatInt(f.Size, 10))
		w.Header().Set(fileVerified, "1")
		w.WriteHeader(http.StatusOK)
		return
	}
	w.Header().Set(fileOffset, strconv.FormatInt(offset, 10))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	start, err := strconv.ParseInt(r.Header.Get(fileOffset), 10, 64)
	if err != nil || start != offset {
		http.Error(w, "附件偏移已变化", 409)
		return
	}
	count := min(fileChunk, f.Size-offset)
	if count < 0 || r.ContentLength != count {
		http.Error(w, "附件分段长度错误", 400)
		return
	}
	if err := writeFilePart(part, r.Body, offset, count); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	end := offset + count
	if end == f.Size {
		if err := n.finishFile(id, f.fileRef, true); err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
		w.Header().Set(fileVerified, "1")
	}
	w.Header().Set(fileOffset, strconv.FormatInt(end, 10))
	w.WriteHeader(http.StatusOK)
}

func writeFilePart(path string, source io.Reader, offset, count int64) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	end, err := f.Seek(0, io.SeekEnd)
	if err == nil && end != offset {
		err = errors.New("附件偏移已变化")
	}
	if err == nil {
		_, err = io.CopyN(f, source, count)
		if err == nil {
			err = f.Sync()
		}
		if err != nil {
			_ = f.Truncate(offset)
		}
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

func verifyFile(path string, ref fileRef) error {
	src, err := os.Open(path)
	if err != nil {
		return err
	}
	defer src.Close()
	h := sha256.New()
	size, err := io.Copy(h, io.LimitReader(src, ref.Size+1))
	if err != nil {
		return err
	}
	if size != ref.Size || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return errFileDigest
	}
	return nil
}

var errFileDigest = errors.New("文件大小或 SHA-256 校验失败")

func (n *node) finishFile(id string, f fileRef, host bool) error {
	part, final := n.partialPath(id, f), n.filePath(id, f)
	_, err := os.Stat(final)
	if errors.Is(err, os.ErrNotExist) {
		if err = verifyFile(part, f); err != nil {
			if errors.Is(err, errFileDigest) {
				_ = os.Truncate(part, 0)
			}
			return err
		}
		if err = os.MkdirAll(filepath.Dir(final), 0700); err != nil {
			return err
		}
		if err = os.Rename(part, final); err != nil {
			return err
		}
		if err = syncDirectory(filepath.Dir(final)); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if err = verifyFile(final, f); err != nil {
		return err
	}
	return n.setFileState(id, f.ID, host, true, host)
}

func (n *node) serveRange(w http.ResponseWriter, r *http.Request, id string, f attachment) {
	raw, ok := strings.CutPrefix(r.Header.Get("Range"), "bytes=")
	left, right, split := strings.Cut(raw, "-")
	start, e1 := strconv.ParseInt(left, 10, 64)
	end, e2 := strconv.ParseInt(right, 10, 64)
	if !ok || !split || e1 != nil || e2 != nil || start < 0 || end < start || end >= f.Size || end-start >= fileChunk {
		http.Error(w, "无效的附件读取区间", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	src, err := os.Open(n.filePath(id, f.fileRef))
	if err != nil {
		http.Error(w, "无法打开已登记附件", 500)
		return
	}
	defer src.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, f.Size))
	w.Header().Set("ETag", `"`+f.SHA256+`"`)
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(2 * time.Minute))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = io.Copy(w, io.NewSectionReader(src, start, end-start+1))
}
