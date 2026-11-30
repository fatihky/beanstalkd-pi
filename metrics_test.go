package main

import (
	"reflect"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestHistogramObserveAndRender exercises Histogram/writeHistogram in
// isolation, without a server: bucket placement, cumulative rendering,
// and sum/count.
func TestHistogramObserveAndRender(t *testing.T) {
	var h Histogram
	h.Observe(30 * time.Millisecond)  // falls in the 0.05 bucket
	h.Observe(400 * time.Millisecond) // falls in the 0.5 bucket
	h.Observe(2 * time.Hour)          // beyond the largest bound -> +Inf only

	snap := []tubeSnapshot{{name: "default", stat: TubeStats{WaitHist: h}}}

	var sb strings.Builder
	writeHistogram(&sb, "beanstalkd_tube_ready_wait_seconds", "help text", snap,
		func(st TubeStats) Histogram { return st.WaitHist })
	out := sb.String()

	// Bucket counts are cumulative, so the two smallest observations
	// are already reflected in the 0.5s bucket, but not 0.25s or below.
	assertBucket(t, out, "0.05", 1)
	assertBucket(t, out, "0.25", 1)
	assertBucket(t, out, "0.5", 2)
	assertBucket(t, out, "3600", 2) // the 2h sample hasn't landed yet
	assertBucket(t, out, "+Inf", 3)

	if !strings.Contains(out, `beanstalkd_tube_ready_wait_seconds_count{tube="default"} 3`) {
		t.Errorf("missing/wrong _count line:\n%s", out)
	}
}

// assertBucket checks the value of one le=... series for tube "default"
// in a rendered histogram.
func assertBucket(t *testing.T, out, le string, want uint64) {
	t.Helper()
	prefix := `beanstalkd_tube_ready_wait_seconds_bucket{tube="default",le="` + le + `"} `
	idx := strings.Index(out, prefix)
	if idx < 0 {
		t.Fatalf("missing bucket le=%q in:\n%s", le, out)
	}
	rest := out[idx+len(prefix):]
	if end := strings.IndexByte(rest, '\n'); end >= 0 {
		rest = rest[:end]
	}
	if rest != strconv.FormatUint(want, 10) {
		t.Errorf("bucket le=%q: got %s, want %d", le, rest, want)
	}
}

// TestReadyWaitHistogramRecordsReserveLatency drives a real put+reserve
// over the wire protocol and checks that the resulting wait sample shows
// up in /metrics' per-tube histogram for the tube the job was reserved
// from - the end-to-end path from Tube.Stat.WaitHist through
// snapshotStats to writeMetrics.
func TestReadyWaitHistogramRecordsReserveLatency(t *testing.T) {
	srv, addr := runTestServer(t, nil)
	t.Cleanup(func() {
		close(srv.closeCh)
		srv.listener.Close()
	})

	c := dial(t, addr)
	c.sendJob("put 0 0 60 5", "hello")
	line := c.readLine()
	if !strings.HasPrefix(line, "INSERTED ") {
		t.Fatalf("expected INSERTED, got %q", line)
	}

	time.Sleep(150 * time.Millisecond)

	c.send("reserve")
	line = c.readLine()
	if !strings.HasPrefix(line, "RESERVED ") {
		t.Fatalf("expected RESERVED, got %q", line)
	}
	c.readBody(5)

	snap := srv.snapshotStats()
	var sb strings.Builder
	writeMetrics(&sb, snap)
	out := sb.String()

	if !strings.Contains(out, `beanstalkd_tube_ready_wait_seconds_count{tube="default"} 1`) {
		t.Fatalf("expected one ready-wait sample for tube \"default\", got:\n%s", out)
	}
	// The job sat ready for >=150ms, so buckets below 0.1s must still be 0.
	assertBucket(t, out, "0.05", 0)
	assertBucket(t, out, "+Inf", 1)
}

// TestCmdCountersCoverGlobalStats guards against a new Cmd* counter being
// added to GlobalStats but forgotten in cmdCounters, which would silently
// leave it out of beanstalkd_commands_total. Every Cmd* field gets a
// distinct value, and each must show up exactly once, under the label
// derived from its field name (CmdPutAt -> "put_at").
func TestCmdCountersCoverGlobalStats(t *testing.T) {
	var gs GlobalStats
	v := reflect.ValueOf(&gs).Elem()
	want := map[uint64]string{} // value -> expected command label
	for i := 0; i < v.NumField(); i++ {
		name := v.Type().Field(i).Name
		if !strings.HasPrefix(name, "Cmd") {
			continue
		}
		val := uint64(i + 1)
		v.Field(i).SetUint(val)
		want[val] = snakeCase(strings.TrimPrefix(name, "Cmd"))
	}

	got := cmdCounters(gs)
	seen := map[string]bool{}
	for _, c := range got {
		if seen[c.name] {
			t.Errorf("command %q listed more than once", c.name)
		}
		seen[c.name] = true
		label, ok := want[c.value]
		if !ok {
			t.Errorf("command %q does not read a distinct Cmd* field (value %d)", c.name, c.value)
			continue
		}
		if c.name != label {
			t.Errorf("command label %q reads the field for %q", c.name, label)
		}
		delete(want, c.value)
	}
	for _, label := range want {
		t.Errorf("GlobalStats counter for %q is missing from cmdCounters", label)
	}
}

// snakeCase turns a Go identifier like "ReserveWithTimeout" into
// "reserve_with_timeout".
func snakeCase(s string) string {
	var b strings.Builder
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('_')
			}
			r += 'a' - 'A'
		}
		b.WriteRune(r)
	}
	return b.String()
}

// TestRuntimeMetricsRendered checks that every runtime/metrics source
// in runtimeMetrics exists in this Go version (an unknown name reads as
// KindBad and would be silently dropped from /metrics), and that the
// rendered output carries each series plus the hand-built ones.
func TestRuntimeMetricsRendered(t *testing.T) {
	supported := map[string]bool{}
	for _, d := range metrics.All() {
		supported[d.Name] = true
	}
	seen := map[string]bool{}
	for _, m := range runtimeMetrics {
		if !supported[m.source] {
			t.Errorf("runtime/metrics has no %q (for %s)", m.source, m.name)
		}
		if seen[m.name] {
			t.Errorf("metric %s listed more than once", m.name)
		}
		seen[m.name] = true
	}

	var sb strings.Builder
	writeRuntimeMetrics(&sb)
	out := sb.String()

	names := []string{"go_threads", "go_info", "go_gc_duration_seconds", "go_memstats_last_gc_time_seconds"}
	for _, m := range runtimeMetrics {
		names = append(names, m.name)
	}
	for _, name := range names {
		if !strings.Contains(out, "# TYPE "+name+" ") {
			t.Errorf("missing # TYPE line for %s", name)
		}
	}
	if !strings.Contains(out, `go_info{version="`+runtime.Version()+`"} 1`) {
		t.Errorf("missing go_info series:\n%s", out)
	}
	if !strings.Contains(out, `go_gc_duration_seconds{quantile="0.5"} `) {
		t.Errorf("missing go_gc_duration_seconds quantile series:\n%s", out)
	}
}
