package metrics

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRegistryCounts(t *testing.T) {
	r := New()
	// What the protocol tells, from many connections at once.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.ConnectionOpened()
			for range 10 {
				r.Request("Produce", 100, 20, time.Millisecond, false)
				r.Request("Fetch", 10, 1000, 2*time.Millisecond, i == 0)
			}
			if i%2 == 0 {
				r.ConnectionClosed()
			}
		}()
	}
	wg.Wait()
	s := r.Snapshot()
	if s.Connections != 8 || s.Open != 4 || s.Requests != 160 || s.BytesRead != 8*(10*110) || s.BytesWritten != 8*(10*1020) {
		t.Errorf("the counts are %+v", s)
	}
	if len(s.APIs) != 2 || s.APIs[0].API != "Fetch" || s.APIs[1].Requests != 80 || s.APIs[0].Failed != 10 || s.Failed != 10 {
		t.Errorf("the APIs are %+v, want Fetch then Produce with 80 each and ten failed", s.APIs)
	}
	if s.APIs[0].TookNanos != int64(80*2*time.Millisecond) || s.APIs[1].TookNanos != int64(80*time.Millisecond) {
		t.Errorf("the API durations are %d and %d", s.APIs[0].TookNanos, s.APIs[1].TookNanos)
	}
	if s.UptimeSeconds < 0 || s.UptimeSeconds > time.Since(r.started).Seconds()+1 {
		t.Errorf("the uptime is %f seconds", s.UptimeSeconds)
	}
}

func TestGauges(t *testing.T) {
	r := New()
	r.SetGauge("streams", "Streams the broker holds.", 3)
	r.SetGauge("streams", "Streams the broker holds.", 4)
	if v, ok := r.Gauge("streams"); !ok || v != 4 {
		t.Errorf("Gauge(streams) = %v, %t; want 4, true", v, ok)
	}
	if _, ok := r.Gauge("nothing"); ok {
		t.Errorf("a gauge that was never set is there")
	}
	if s := r.Snapshot(); s.Gauges["streams"] != 4 {
		t.Errorf("the snapshot has gauges %v", s.Gauges)
	}
	var out bytes.Buffer
	if err := r.WritePrometheus(&out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"# HELP riverstream_streams Streams the broker holds.",
		"# TYPE riverstream_streams gauge",
		"riverstream_streams 4",
	} {
		if !strings.Contains(out.String(), want+"\n") {
			t.Errorf("the output lacks %q:\n%s", want, out.String())
		}
	}
}

func TestWritePrometheus(t *testing.T) {
	r := New()
	r.ConnectionOpened()
	r.ConnectionClosed()
	r.Request("ApiVersions", 30, 90, time.Millisecond, false)
	var out bytes.Buffer
	if err := r.WritePrometheus(&out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"# TYPE riverstream_connections_total counter",
		"riverstream_connections_total 1",
		"# TYPE riverstream_connections_open gauge",
		"riverstream_connections_open 0",
		`riverstream_requests_total{api="ApiVersions"} 1`,
		`riverstream_request_bytes_total{api="ApiVersions",direction="read"} 30`,
		`riverstream_request_bytes_total{api="ApiVersions",direction="written"} 90`,
		`riverstream_request_errors_total{api="ApiVersions"} 0`,
		`riverstream_request_duration_seconds_sum{api="ApiVersions"} 0.001`,
		`riverstream_request_duration_seconds_count{api="ApiVersions"} 1`,
	} {
		if !strings.Contains(out.String(), want+"\n") {
			t.Errorf("the output lacks %q:\n%s", want, out.String())
		}
	}
	// Every line is a comment or a metric: Prometheus would refuse the rest.
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if !strings.HasPrefix(line, "#") && !strings.HasPrefix(line, "riverstream_") {
			t.Errorf("the line %q is neither", line)
		}
	}
}
