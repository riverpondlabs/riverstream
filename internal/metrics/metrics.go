// Package metrics keeps count of what a broker does, and writes it as
// Prometheus reads. The counts are kept in atomics, so that counting never
// holds up what is counted, and can be read at any time.
package metrics

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Registry keeps the broker's counts. It is what the Kafka protocol is told
// to, and is safe for any number of goroutines at once.
type Registry struct {
	started     time.Time
	connections atomic.Int64
	open        atomic.Int64

	mu   sync.Mutex
	apis map[string]*api

	// gauges are the broker's state at a moment, which is set as it is
	// read rather than counted.
	gaugeMu sync.Mutex
	gauges  map[string]gauge
}

// gauge is one of the broker's values at a moment, with what it means.
type gauge struct {
	help  string
	value float64
}

// api is the count of one API's requests.
type api struct {
	requests  atomic.Int64
	failed    atomic.Int64
	read      atomic.Int64
	written   atomic.Int64
	tookNanos atomic.Int64
}

// New returns a registry that counts from now.
func New() *Registry {
	return &Registry{started: time.Now(), apis: map[string]*api{}}
}

// Uptime is how long the broker has been counting.
func (r *Registry) Uptime() time.Duration { return time.Since(r.started) }

// ConnectionOpened says a connection was taken.
func (r *Registry) ConnectionOpened() {
	r.connections.Add(1)
	r.open.Add(1)
}

// ConnectionClosed says a connection was let go.
func (r *Registry) ConnectionClosed() {
	r.open.Add(-1)
}

// Request says a request of the API was answered, with as many bytes read as
// it took, as many written as its answer did, how long it took, and whether
// it could not be answered.
func (r *Registry) Request(name string, read, written int, took time.Duration, failed bool) {
	a := r.of(name)
	a.requests.Add(1)
	if failed {
		a.failed.Add(1)
	}
	a.read.Add(int64(read))
	a.written.Add(int64(written))
	a.tookNanos.Add(took.Nanoseconds())
}

// SetGauge records one of the broker's values at a moment, with the line that
// says what it is. A value read again replaces the last.
func (r *Registry) SetGauge(name, help string, value float64) {
	r.gaugeMu.Lock()
	defer r.gaugeMu.Unlock()
	if r.gauges == nil {
		r.gauges = map[string]gauge{}
	}
	r.gauges[name] = gauge{help: help, value: value}
}

// Gauge returns the value of a gauge, and whether it was set.
func (r *Registry) Gauge(name string) (float64, bool) {
	r.gaugeMu.Lock()
	defer r.gaugeMu.Unlock()
	g, ok := r.gauges[name]
	return g.value, ok
}

// of is the API's count, made the first time the API is seen of.
func (r *Registry) of(name string) *api {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.apis[name]
	if !ok {
		a = &api{}
		r.apis[name] = a
	}
	return a
}

// APIStat is one API's counts at a moment.
type APIStat struct {
	// API is the protocol's name for the kind of request.
	API          string `json:"api"`
	Requests     int64  `json:"requests"`
	Failed       int64  `json:"failed"`
	BytesRead    int64  `json:"bytes_read"`
	BytesWritten int64  `json:"bytes_written"`
	// TookNanos is the total time spent answering the API's requests.
	TookNanos int64 `json:"took_nanos"`
}

// Stats are the broker's counts at a moment, for a status endpoint.
type Stats struct {
	// Connections is how many connections were taken since the broker
	// started, and Open how many are being served now.
	Connections int64 `json:"connections_total"`
	Open        int64 `json:"connections_open"`
	// Requests is every request answered, Failed those that could not be,
	// and BytesRead and BytesWritten what they and their answers came to.
	Requests      int64     `json:"requests_total"`
	Failed        int64     `json:"requests_failed_total"`
	BytesRead     int64     `json:"bytes_read_total"`
	BytesWritten  int64     `json:"bytes_written_total"`
	UptimeSeconds float64   `json:"uptime_seconds"`
	APIs          []APIStat `json:"apis"`
	// Gauges are the broker's values at the moment, by name.
	Gauges map[string]float64 `json:"gauges,omitempty"`
}

// Snapshot is the counts at the moment, with the APIs by name.
func (r *Registry) Snapshot() Stats {
	r.mu.Lock()
	names := slices.Sorted(maps.Keys(r.apis))
	counts := make([]*api, len(names))
	for i, name := range names {
		counts[i] = r.apis[name]
	}
	r.mu.Unlock()
	out := Stats{
		Connections:   r.connections.Load(),
		Open:          r.open.Load(),
		UptimeSeconds: r.Uptime().Seconds(),
	}
	r.gaugeMu.Lock()
	if len(r.gauges) > 0 {
		out.Gauges = make(map[string]float64, len(r.gauges))
		for name, g := range r.gauges {
			out.Gauges[name] = g.value
		}
	}
	r.gaugeMu.Unlock()
	for i, name := range names {
		a := APIStat{
			API:          name,
			Requests:     counts[i].requests.Load(),
			Failed:       counts[i].failed.Load(),
			BytesRead:    counts[i].read.Load(),
			BytesWritten: counts[i].written.Load(),
			TookNanos:    counts[i].tookNanos.Load(),
		}
		out.APIs = append(out.APIs, a)
		out.Requests += a.Requests
		out.Failed += a.Failed
		out.BytesRead += a.BytesRead
		out.BytesWritten += a.BytesWritten
	}
	return out
}

// WritePrometheus writes the counts in the text format Prometheus reads.
func (r *Registry) WritePrometheus(w io.Writer) error {
	s := r.Snapshot()
	_, err := fmt.Fprintf(w, `# HELP riverstream_connections_total Connections taken since the broker started.
# TYPE riverstream_connections_total counter
riverstream_connections_total %d
# HELP riverstream_connections_open Connections being served now.
# TYPE riverstream_connections_open gauge
riverstream_connections_open %d
# HELP riverstream_requests_total Requests answered since the broker started, by API.
# TYPE riverstream_requests_total counter
`, s.Connections, s.Open)
	if err != nil {
		return err
	}
	for _, a := range s.APIs {
		if _, err := fmt.Fprintf(w, "riverstream_requests_total{api=%q} %d\n", a.API, a.Requests); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(w, `# HELP riverstream_request_errors_total Requests of an API that could not be answered.
# TYPE riverstream_request_errors_total counter
`); err != nil {
		return err
	}
	for _, a := range s.APIs {
		if _, err := fmt.Fprintf(w, "riverstream_request_errors_total{api=%q} %d\n", a.API, a.Failed); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(w, `# HELP riverstream_request_duration_seconds Time spent answering requests, by API.
# TYPE riverstream_request_duration_seconds summary
`); err != nil {
		return err
	}
	for _, a := range s.APIs {
		if _, err := fmt.Fprintf(w, "riverstream_request_duration_seconds_sum{api=%q} %g\nriverstream_request_duration_seconds_count{api=%q} %d\n",
			a.API, float64(a.TookNanos)/float64(time.Second), a.API, a.Requests); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(w, `# HELP riverstream_request_bytes_total Bytes of requests read and of answers written since the broker started, by API.
# TYPE riverstream_request_bytes_total counter
`); err != nil {
		return err
	}
	for _, a := range s.APIs {
		_, err := fmt.Fprintf(w, "riverstream_request_bytes_total{api=%q,direction=%q} %d\nriverstream_request_bytes_total{api=%q,direction=%q} %d\n",
			a.API, "read", a.BytesRead, a.API, "written", a.BytesWritten)
		if err != nil {
			return err
		}
	}
	r.gaugeMu.Lock()
	names := slices.Sorted(maps.Keys(r.gauges))
	gauges := make(map[string]gauge, len(r.gauges))
	maps.Copy(gauges, r.gauges)
	r.gaugeMu.Unlock()
	for _, name := range names {
		g := gauges[name]
		if _, err := fmt.Fprintf(w, "# HELP riverstream_%s %s\n# TYPE riverstream_%s gauge\nriverstream_%s %g\n",
			name, g.help, name, name, g.value); err != nil {
			return err
		}
	}
	return nil
}
