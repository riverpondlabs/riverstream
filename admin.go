package riverstream

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/internal/metrics"
)

// The operations endpoint's pages: whether the broker is well, what it has
// done, and what it holds. They are read from the broker as it serves, and
// hold nothing up but the storage's answer to a ping.
const (
	healthPath  = "/healthz"
	livePath    = "/livez"
	readyPath   = "/readyz"
	statsPath   = "/stats"
	metricsPath = "/metrics"
)

// adminHandler is the operations endpoint.
func (b *Broker) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+healthPath, b.serveHealth)
	mux.HandleFunc("GET "+livePath, b.serveLive)
	mux.HandleFunc("GET "+readyPath, b.serveHealth)
	mux.HandleFunc("GET "+statsPath, b.serveStats)
	mux.HandleFunc("GET "+metricsPath, b.serveMetrics)
	if b.cfg.Admin.Token == "" {
		return mux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !adminTokenMatches(r, b.cfg.Admin.Token) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="riverstream"`)
			http.Error(w, "the operations endpoint needs its token", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// adminTokenMatches says whether the request carries the token, in either of
// the two forms the endpoint takes. The comparison is constant-time, and
// hashes both sides so that it does not tell their lengths apart.
func adminTokenMatches(r *http.Request, token string) bool {
	provided := r.Header.Get("X-Admin-Token")
	if provided == "" {
		if bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
			provided = bearer
		}
	}
	want, got := sha256.Sum256([]byte(token)), sha256.Sum256([]byte(provided))
	return subtle.ConstantTimeCompare(want[:], got[:]) == 1
}

// loopbackAddr says whether the address binds only the local machine. An
// address that cannot be parsed is not taken as loopback.
func loopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "" {
		return false
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return strings.EqualFold(host, "localhost")
	}
	return ip.IsLoopback()
}

// serveLive says the process is up. It asks nothing of the storage, so a
// supervisor can tell a live broker from a ready one.
func (b *Broker) serveLive(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok\n"))
}

// serveHealth says whether the broker can serve: its storage answers. It is
// the readiness check, and the older name for it.
func (b *Broker) serveHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := b.store.Ping(ctx); err != nil {
		http.Error(w, "the storage cannot be reached: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok\n"))
}

// serveMetrics writes what the broker has counted, as Prometheus reads it.
func (b *Broker) serveMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if err := b.metrics.WritePrometheus(w); err != nil {
		// The client is gone: nothing more can be said to it.
		b.logger.Debug("the metrics were not written", "err", err)
	}
}

// listenerStat is a listener as the stats tell of it.
type listenerStat struct {
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
	Addr     string `json:"addr"`
	TLS      bool   `json:"tls"`
	Auth     bool   `json:"auth"`
}

// stats are the broker as it stands: what it is, what it serves, and what it
// holds.
type stats struct {
	Version    string         `json:"version"`
	ClusterID  string         `json:"cluster_id"`
	NodeID     int32          `json:"node_id"`
	Storage    string         `json:"storage"`
	Listeners  []listenerStat `json:"listeners"`
	Streams    int            `json:"streams"`
	Partitions int32          `json:"partitions"`
	Groups     int            `json:"groups"`
	// Maintenance is what the retention/compaction loop has done.
	Maintenance engine.MaintenanceStats `json:"maintenance"`
	metrics.Stats
}

// serveStats writes the broker's state and counts as JSON.
func (b *Broker) serveStats(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	out := stats{
		Version:   VersionString(),
		ClusterID: b.clusterID,
		NodeID:    b.cfg.nodeID(),
		Storage:   b.cfg.Storage.URL,
		Stats:     b.metrics.Snapshot(),
	}
	for _, l := range b.listeners {
		out.Listeners = append(out.Listeners, listenerStat{Name: l.cfg.Name, Protocol: l.cfg.Protocol, Addr: l.addr, TLS: l.cfg.TLS != nil, Auth: l.cfg.Auth != nil})
	}
	// What the broker holds is the engine's to say, and may fail: it is
	// told of as not known rather than not had.
	streams, err := b.engine.ListStreams(ctx, nil)
	if err != nil {
		http.Error(w, "the streams cannot be listed: "+err.Error(), http.StatusInternalServerError)
		return
	}
	out.Streams = len(streams)
	for _, s := range streams {
		out.Partitions += s.Partitions
	}
	groups, err := b.engine.Coordinator().List(ctx, nil)
	if err != nil {
		http.Error(w, "the consumer groups cannot be listed: "+err.Error(), http.StatusInternalServerError)
		return
	}
	out.Groups = len(groups)
	out.Maintenance = b.engine.Maintenance()
	w.Header().Set("Content-Type", "application/json")
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(out); err != nil {
		b.logger.Debug("the stats were not written", "err", err)
	}
}
