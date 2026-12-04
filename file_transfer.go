package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type fileJob struct {
	task, origin string
	file         attachment
	link         link
}

func (j fileJob) key() string { return j.task + "/" + j.file.ID }
func (j fileJob) url() string { return j.link.URL + "/v1/files/" + j.key() }

type fileAttempt struct {
	key string
	err error
}

// The origin initiates both directions. Large transfers never occupy the message
// outbox, the SSE reader or a Codex turn. Only one job owns a given partial file.
func (n *node) transferFiles(ctx context.Context) {
	n.eachHost(ctx, n.transferHostFiles)
}

func (n *node) transferHostFiles(ctx context.Context, l link) {
	const parallel = 3
	running := map[string]bool{}
	retries := map[string]retry{}
	done := make(chan fileAttempt, parallel)
	var wg sync.WaitGroup
	defer wg.Wait()
	for ctx.Err() == nil {
		d, changed := n.view()
		offering := map[string]bool{}
		for _, m := range d.Outbox {
			for _, f := range m.Files {
				offering[m.Task+"/"+f.ID] = true
			}
		}
		for _, t := range d.Local {
			if t.HostID != l.Pin {
				continue
			}
			for _, f := range t.Attachments {
				if len(running) >= parallel {
					break
				}
				if f.PeerReceived || (!f.FromOrigin && !f.Shared) {
					continue
				}
				j := fileJob{t.ID, t.Origin, f, l}
				key := j.key()
				if offering[key] || running[key] || time.Now().Before(retries[key].next) {
					continue
				}
				running[key] = true
				wg.Add(1)
				go func() {
					defer wg.Done()
					err := n.transferFile(ctx, j)
					done <- fileAttempt{key, err}
				}()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-time.After(time.Second):
		case r := <-done:
			delete(running, r.key)
			if r.err == nil {
				n.fileProgress.Delete(r.key)
				delete(retries, r.key)
			} else {
				value, _ := n.fileProgress.Load(r.key)
				progress, _ := value.(transferProgress)
				progress.detail = r.err.Error()
				n.fileProgress.Store(r.key, progress)
				retries[r.key] = retries[r.key].after(r.key, r.err, time.Second)
			}
		}
	}
}

func (n *node) transferFile(ctx context.Context, j fileJob) error {
	c := pinned(j.link)
	tr := c.Transport.(*http.Transport)
	tr.DisableKeepAlives = false
	tr.ResponseHeaderTimeout = 3 * time.Minute
	c.Timeout = 4 * time.Minute // Per chunk or verification receipt, not per file.
	defer c.CloseIdleConnections()
	if j.file.FromOrigin {
		return n.uploadFile(ctx, c, j)
	}
	if !j.file.Ready {
		if err := n.downloadFile(ctx, c, j); err != nil {
			return err
		}
	}
	r, err := j.request(ctx, c, http.MethodPost, nil, 0, 0)
	if err != nil {
		return err
	}
	r.Body.Close()
	return n.setFileState(j.task, j.file.ID, false, true, true)
}

func (j fileJob) request(ctx context.Context, c *http.Client, method string, body io.Reader, offset, size int64) (*http.Response, error) {
	if method == http.MethodPost {
		// The peer records this receipt only after verifying the immutable identity.
		b, err := json.Marshal(j.file.fileRef)
		if err != nil {
			return nil, err
		}
		body = strings.NewReader(string(b))
		size = int64(len(b))
	}
	req, err := http.NewRequestWithContext(ctx, method, j.url(), body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+j.link.Token)
	req.Header.Set(fileOrigin, j.origin)
	req.ContentLength = size
	want := http.StatusOK
	switch method {
	case http.MethodPut:
		req.Header.Set(fileOffset, strconv.FormatInt(offset, 10))
		req.Header.Set("Content-Type", "application/octet-stream")
	case http.MethodGet:
		req.ContentLength = 0
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+size-1))
		want = http.StatusPartialContent
	case http.MethodPost:
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != want {
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("附件请求 HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return resp, nil
}

func (n *node) uploadFile(ctx context.Context, c *http.Client, j fileJob) error {
	src, err := os.Open(n.filePath(j.task, j.file.fileRef))
	if err != nil {
		return err
	}
	defer src.Close()
	resp, err := j.request(ctx, c, http.MethodHead, nil, 0, 0)
	if err != nil {
		return err
	}
	resp.Body.Close()
	offset, err := strconv.ParseInt(resp.Header.Get(fileOffset), 10, 64)
	if err != nil || offset < 0 || offset > j.file.Size {
		return errors.New("对端返回了无效的附件偏移")
	}
	n.fileProgress.Store(j.key(), transferProgress{bytes: offset})
	start := offset
	for resp.Header.Get(fileVerified) != "1" {
		count := min(fileChunk, j.file.Size-offset)
		var body io.Reader
		if count != 0 {
			body = io.NewSectionReader(src, offset, count)
		}
		resp, err = j.request(ctx, c, http.MethodPut, body, offset, count)
		if err != nil {
			return err
		}
		resp.Body.Close()
		offset += count
		if resp.Header.Get(fileOffset) != strconv.FormatInt(offset, 10) || (offset == j.file.Size && resp.Header.Get(fileVerified) != "1") {
			return errors.New("对端未确认本段附件")
		}
		n.fileProgress.Store(j.key(), transferProgress{bytes: offset})
	}
	if offset != j.file.Size {
		return errors.New("附件收件回执大小不匹配")
	}
	if err := n.setFileState(j.task, j.file.ID, false, true, true); err != nil {
		return err
	}
	log.Printf("附件上传 %s 已签收，起始偏移 %d，本次确认 %d 字节", j.key(), start, offset-start)
	return nil
}

func (n *node) downloadFile(ctx context.Context, c *http.Client, j fileJob) error {
	f := j.file.fileRef
	if _, err := os.Stat(n.filePath(j.task, f)); err == nil {
		return n.finishFile(j.task, f, false)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	part := n.partialPath(j.task, f)
	offset, err := partialSize(part)
	if err != nil {
		return err
	}
	if offset > f.Size {
		return errors.New("本地附件断点超出文件长度")
	}
	start := offset
	if f.Size == 0 {
		if err := writeFilePart(part, strings.NewReader(""), 0, 0); err != nil {
			return err
		}
	}
	for offset < f.Size {
		count := min(fileChunk, f.Size-offset)
		resp, err := j.request(ctx, c, http.MethodGet, nil, offset, count)
		if err != nil {
			return err
		}
		want := fmt.Sprintf("bytes %d-%d/%d", offset, offset+count-1, f.Size)
		if resp.ContentLength != count || resp.Header.Get("Content-Range") != want || resp.Header.Get("ETag") != `"`+f.SHA256+`"` {
			resp.Body.Close()
			return errors.New("对端返回了不匹配的附件版本或区间")
		}
		err = writeFilePart(part, resp.Body, offset, count)
		resp.Body.Close()
		if err != nil {
			return err
		}
		offset += count
		n.fileProgress.Store(j.key(), transferProgress{bytes: offset})
	}
	if err := n.finishFile(j.task, f, false); err != nil {
		return err
	}
	log.Printf("附件下载 %s 已校验，起始偏移 %d，本次接收 %d 字节", j.key(), start, offset-start)
	return nil
}
