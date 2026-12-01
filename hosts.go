package main

import (
	"errors"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

type pairedHost struct {
	Link  link
	Name  string `json:",omitempty"`
	Files bool   `json:",omitempty"`
}

// The certificate identifies a host across address changes. Its token stays local.
type hostInfo struct {
	ID     string `json:"hostId"`
	Name   string `json:"name,omitempty"`
	URL    string `json:"url"`
	PeerID string `json:"peerId"`
}

func (h pairedHost) info() hostInfo {
	return hostInfo{ID: h.Link.Pin, Name: h.Name, URL: h.Link.URL, PeerID: digest(h.Link.Token)}
}

func (d *db) migrateSingleHost() {
	l := *d.Link
	d.Hosts[l.Pin] = pairedHost{Link: l, Files: d.HostFiles}
	for id, t := range d.Local {
		t.HostID = l.Pin
		d.Local[id] = t
		d.ChatHosts[t.Origin] = l.Pin
	}
	for id, seen := range d.Received {
		if validID(id) {
			d.Received[receivedKey(l.Pin, id)] = seen
			delete(d.Received, id)
		}
	}
	d.Link, d.HostFiles = nil, false
}

func receivedKey(hostID, eventID string) string { return hostID + "/" + eventID }

func (d *db) defaultHost(thread string) string {
	if id := d.ChatHosts[thread]; id != "" {
		return id
	}
	if len(d.Hosts) == 1 {
		for id := range d.Hosts {
			return id
		}
	}
	return ""
}

func (d *db) listHosts(thread string) fields {
	known := make([]hostInfo, 0, len(d.Hosts))
	for _, h := range d.Hosts {
		known = append(known, h.info())
	}
	sort.Slice(known, func(i, j int) bool {
		if known[i].Name != known[j].Name {
			return known[i].Name < known[j].Name
		}
		return known[i].ID < known[j].ID
	})
	return fields{"hosts": known, "defaultHostId": d.defaultHost(thread)}
}

func (d *db) originHost(thread, taskID, requested string) (pairedHost, error) {
	id := requested
	if taskID != "" {
		t, ok := d.Local[taskID]
		if !ok || t.Origin != thread || t.HostID == "" || (id != "" && id != t.HostID) {
			return pairedHost{}, errAccess
		}
		id = t.HostID
	} else if id == "" {
		id = d.defaultHost(thread)
	}
	if h, ok := d.Hosts[id]; ok {
		return h, nil
	}
	if len(d.Hosts) == 0 {
		return pairedHost{}, errors.New("此电脑尚未配对主机")
	}
	if id == "" {
		return pairedHost{}, errors.New("此聊天有多个可用主机，请用 hosts 查看，再用 hostId 指定本次任务或设置聊天默认主机")
	}
	return pairedHost{}, errors.New("未知主机，请用 hosts 查看已配对主机")
}

func validHostName(name string) bool {
	return len(name) <= 128 && utf8.ValidString(name) && strings.IndexFunc(name, unicode.IsControl) < 0
}
