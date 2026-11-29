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
				r.Request("Produce", 100, 20)
				r.Request("Fetch", 10, 1000)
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
	if len(s.APIs) != 2 || s.APIs[0].API != "Fetch" || s.APIs[1].Requests != 80 {
		t.Errorf("the APIs are %+v, want Fetch then Produce with 80 each", s.APIs)
	}
	if s.UptimeSeconds < 0 || s.UptimeSeconds > time.Since(r.started).Seconds()+1 {
		t.Errorf("the uptime is %f seconds", s.UptimeSeconds)
	}
}

func TestWritePrometheus(t *testing.T) {
	r := New()
	r.ConnectionOpened()
	r.ConnectionClosed()
	r.Request("ApiVersions", 30, 90)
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
