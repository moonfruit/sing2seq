package traffic

import (
	"fmt"
	"net"
	"path"
	"strings"
	"time"

	api "github.com/moonfruit/sing2seq/internal/boxapi"
	"golang.org/x/net/publicsuffix"
)

type row map[string]any

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
func host(s string) string {
	if h, _, err := net.SplitHostPort(s); err == nil {
		return h
	}
	return s
}
func app(p *api.ProcessInfo) string {
	if p == nil {
		return "unknown"
	}
	if len(p.PackageNames) > 0 && p.PackageNames[0] != "" {
		return p.PackageNames[0]
	}
	if p.ProcessPath == "" {
		return "unknown"
	}
	name := strings.ReplaceAll(p.ProcessPath, "\\", "/")
	if prefix, _, found := strings.Cut(name, ".app/"); found {
		return path.Base(prefix)
	}
	return path.Base(name)
}
func (m *meter) gap(at time.Time, reason string, count int64) {
	m.rows = append(m.rows, row{"@t": stamp(at), "@mt": "Traffic collection gap {Reason} ({Count})", "Source": "sing2seq", "EventID": "collector_gap", "Instance": m.instance, "Reason": reason, "Count": count})
}
func (m *meter) segment(s *track, at time.Time, kind string) row {
	c := s.Conn
	target := strings.ToLower(strings.TrimSuffix(c.Domain, "."))
	if target == "" {
		target = strings.ToLower(strings.TrimSuffix(c.GetSniffHost(), "."))
	}
	if target == "" {
		target = host(c.Destination)
	}
	if target == "" {
		target = "unknown"
	}
	root := target
	if net.ParseIP(target) == nil {
		if domain, err := publicsuffix.EffectiveTLDPlusOne(target); err == nil {
			root = domain
		}
	}
	route := c.Outbound
	if len(c.ChainList) > 0 {
		route = c.ChainList[len(c.ChainList)-1]
	}
	rule := c.Rule
	if rule == "" {
		rule = "final"
	}
	key := fmt.Sprintf("%s/%d/%s/%s", m.instance, m.epoch, c.Id, kind)
	if kind == "traffic_minute" {
		key += "/" + stamp(at)
	}
	r := row{
		"@t": stamp(at), "@mt": "{EventID} {App} → {Target} via {Outbound} ↑{UploadDelta} ↓{DownloadDelta}",
		"Source": "sing-box-traffic", "SchemaVersion": 1, "EventID": kind, "EventKey": key,
		"Instance": m.instance, "ServiceStartedAt": m.epoch, "TrackerId": c.Id,
		"UploadDelta": s.Pending.Up, "DownloadDelta": s.Pending.Down,
		"App": app(c.ProcessInfo), "SourceIP": host(c.Source), "Target": target, "RootDomain": root,
		"Rule": rule, "RouteOutbound": route, "Outbound": c.Outbound, "OutboundType": c.OutboundType,
		"Inbound": c.Inbound, "Network": c.Network, "Protocol": c.Protocol,
	}
	if c.LogId != nil {
		r["ConnectionId"] = *c.LogId
	}
	if c.LogCreatedAt != nil {
		r["LogCreatedAt"] = stamp(time.UnixMilli(*c.LogCreatedAt))
	}
	if c.SniffHost != nil {
		r["SniffHost"] = *c.SniffHost
	}
	if kind == "connection_closed" {
		r["CreatedAt"], r["ClosedAt"] = stamp(time.UnixMilli(c.CreatedAt)), stamp(at)
		r["DurationMs"] = max(int64(0), at.UnixMilli()-c.CreatedAt)
		r["Domain"], r["Destination"], r["Chain"] = c.Domain, c.Destination, c.ChainList
		r["SourceAddress"] = c.Source
		if m.details {
			r["User"] = c.User
			if p := c.ProcessInfo; p != nil {
				r["ProcessPath"], r["UserId"], r["UserName"] = p.ProcessPath, p.UserId, p.UserName
			}
		}
		if p := c.ProcessInfo; p != nil {
			r["ProcessId"] = p.ProcessId
			r["PackageNames"] = p.PackageNames
		}
	}
	return r
}
