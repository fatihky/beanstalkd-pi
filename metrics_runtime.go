package main

import (
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"time"
)

// runtimeMetric maps one runtime/metrics sample onto a Prometheus
// series. Names follow prometheus/client_golang's Go collector where it
// has an equivalent, so existing Go runtime dashboards work unchanged.
type runtimeMetric struct {
	source string // runtime/metrics name, e.g. "/sched/goroutines:goroutines"
	name   string // Prometheus metric name
	typ    string // "gauge" or "counter"
	help   string
}

var runtimeMetrics = []runtimeMetric{
	{"/sched/goroutines:goroutines", "go_goroutines", "gauge", "Number of goroutines that currently exist."},
	{"/sched/gomaxprocs:threads", "go_sched_gomaxprocs_threads", "gauge", "Current GOMAXPROCS setting."},
	{"/memory/classes/total:bytes", "go_memstats_sys_bytes", "gauge", "Total bytes of memory mapped by the Go runtime."},
	{"/memory/classes/heap/objects:bytes", "go_memstats_heap_alloc_bytes", "gauge", "Bytes occupied by live and not-yet-swept heap objects."},
	{"/memory/classes/heap/stacks:bytes", "go_memstats_stack_inuse_bytes", "gauge", "Bytes of memory in use by goroutine stacks."},
	{"/gc/heap/objects:objects", "go_memstats_heap_objects", "gauge", "Number of live and not-yet-swept heap objects."},
	{"/gc/heap/goal:bytes", "go_memstats_next_gc_bytes", "gauge", "Heap size target for the end of the next GC cycle."},
	{"/gc/heap/allocs:bytes", "go_memstats_alloc_bytes_total", "counter", "Total bytes allocated on the heap."},
	{"/gc/heap/allocs:objects", "go_memstats_mallocs_total", "counter", "Total number of heap objects allocated."},
	{"/gc/heap/frees:objects", "go_memstats_frees_total", "counter", "Total number of heap objects freed."},
	{"/gc/cycles/total:gc-cycles", "go_gc_cycles_total", "counter", "Total number of completed GC cycles."},
	{"/gc/gogc:percent", "go_gc_gogc_percent", "gauge", "GOGC setting (heap growth percentage that triggers a GC)."},
	{"/gc/gomemlimit:bytes", "go_gc_gomemlimit_bytes", "gauge", "GOMEMLIMIT setting (soft memory limit)."},
}

// writeRuntimeMetrics renders Go runtime metrics in Prometheus text
// exposition format. It reads runtime/metrics and debug.ReadGCStats,
// neither of which stops the world (unlike runtime.ReadMemStats), and
// touches no Server state, so it runs without Server.mu.
func writeRuntimeMetrics(w io.Writer) {
	samples := make([]metrics.Sample, len(runtimeMetrics))
	for i, m := range runtimeMetrics {
		samples[i].Name = m.source
	}
	metrics.Read(samples)

	for i, m := range runtimeMetrics {
		var value string
		switch samples[i].Value.Kind() {
		case metrics.KindUint64:
			value = fmt.Sprintf("%d", samples[i].Value.Uint64())
		case metrics.KindFloat64:
			value = formatBound(samples[i].Value.Float64())
		default:
			continue // not supported by this Go version
		}
		fmt.Fprintf(w, "# HELP %s %s\n", m.name, m.help)
		fmt.Fprintf(w, "# TYPE %s %s\n", m.name, m.typ)
		fmt.Fprintf(w, "%s %s\n", m.name, value)
	}

	threads, _ := runtime.ThreadCreateProfile(nil)
	fmt.Fprintf(w, "# HELP go_threads Number of OS threads created.\n")
	fmt.Fprintf(w, "# TYPE go_threads gauge\n")
	fmt.Fprintf(w, "go_threads %d\n", threads)

	fmt.Fprintf(w, "# HELP go_info Information about the Go environment, always 1.\n")
	fmt.Fprintf(w, "# TYPE go_info gauge\n")
	fmt.Fprintf(w, "go_info{version=%q} 1\n", runtime.Version())

	// GC pause quantiles, the same summary client_golang exports:
	// PauseQuantiles of length 5 yields min, 25%, 50%, 75%, max.
	gc := debug.GCStats{PauseQuantiles: make([]time.Duration, 5)}
	debug.ReadGCStats(&gc)
	fmt.Fprintf(w, "# HELP go_gc_duration_seconds A summary of the wall-time pause (stop-the-world) duration in garbage collection cycles.\n")
	fmt.Fprintf(w, "# TYPE go_gc_duration_seconds summary\n")
	for i, q := range []string{"0", "0.25", "0.5", "0.75", "1"} {
		fmt.Fprintf(w, "go_gc_duration_seconds{quantile=%q} %s\n", q, formatBound(gc.PauseQuantiles[i].Seconds()))
	}
	fmt.Fprintf(w, "go_gc_duration_seconds_sum %s\n", formatBound(gc.PauseTotal.Seconds()))
	fmt.Fprintf(w, "go_gc_duration_seconds_count %d\n", gc.NumGC)

	var lastGC float64
	if !gc.LastGC.IsZero() {
		lastGC = float64(gc.LastGC.UnixNano()) / 1e9
	}
	fmt.Fprintf(w, "# HELP go_memstats_last_gc_time_seconds Unix time of the last garbage collection, 0 if none yet.\n")
	fmt.Fprintf(w, "# TYPE go_memstats_last_gc_time_seconds gauge\n")
	fmt.Fprintf(w, "go_memstats_last_gc_time_seconds %s\n", formatBound(lastGC))
}
