package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/microfaults/atropos-go/internal/wire"
)

func cpuBurn(durationMs int64) wire.FaultRequest {
	return wire.FaultRequest{Category: "resource", FaultType: "cpu", DurationMs: durationMs,
		Params: json.RawMessage(`{"target_load":0.2,"window":"20ms"}`)}
}

// TestStartBurn_PlacesChildBeforeItRunsAndDeliversResult: the child's pid
// lands in the target cgroup while the child is parked, and the existing
// cpu stress runs to completion with the capacity the parent supplied.
func TestStartBurn_PlacesChildBeforeItRunsAndDeliversResult(t *testing.T) {
	dir := cgroupDir(t, map[string]string{"cgroup.procs": ""})
	b, err := StartBurn(context.Background(), os.Args[0], dir, cpuBurn(200), Capacity{CPUs: 1, MemoryBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	procs, _ := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
	if strings.TrimSpace(string(procs)) != strconv.Itoa(b.pid) {
		t.Fatalf("cgroup.procs = %q, want the child's pid %d", procs, b.pid)
	}
	select {
	case res := <-b.Done():
		if res.Error != "" || res.ActualDurationMs < 150 {
			t.Fatalf("result = %+v", res)
		}
		detail, _ := res.Detail.(map[string]any)
		if detail["AvailableCPUs"] != 1.0 {
			t.Fatalf("child must plan from the supplied capacity, detail=%v", res.Detail)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no result from the stress child")
	}
}

func TestStartBurn_StopEndsTheChildEarly(t *testing.T) {
	dir := cgroupDir(t, map[string]string{"cgroup.procs": ""})
	b, err := StartBurn(context.Background(), os.Args[0], dir, cpuBurn(10000), Capacity{CPUs: 1})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	b.Stop()
	select {
	case res := <-b.Done():
		if time.Since(start) > 5*time.Second || res.ActualDurationMs > 5000 {
			t.Fatalf("stop was not prompt: %+v after %v", res, time.Since(start))
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stopped child did not report")
	}
}

// TestStartBurn_StopLeavesTheResultForDone: Stop's kill timer must not take
// the result. Nobody reads Done until the child has been reaped, so a timer
// that received from done would always win and the caller would get nothing.
func TestStartBurn_StopLeavesTheResultForDone(t *testing.T) {
	dir := cgroupDir(t, map[string]string{"cgroup.procs": ""})
	b, err := StartBurn(context.Background(), os.Args[0], dir, cpuBurn(10000), Capacity{CPUs: 1})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // let the child start the stress
	b.Stop()
	select {
	case <-b.exited:
	case <-time.After(10 * time.Second):
		t.Fatal("stopped child was not reaped")
	}
	// Give a timer that wrongly receives from done the chance to run.
	time.Sleep(50 * time.Millisecond)
	select {
	case res := <-b.Done():
		// A stopped stress reports context.Canceled; anything else, or no
		// detail, means the child's own result line never arrived.
		if res.Error != "context canceled" || res.Detail == nil {
			t.Fatalf("result = %+v, want the child's own stopped result", res)
		}
	default:
		t.Fatal("the stop timer took the child's result from Done")
	}
}

func TestStartBurn_FailsWhenPlacementFails(t *testing.T) {
	if _, err := StartBurn(context.Background(), os.Args[0], t.TempDir(), cpuBurn(200), Capacity{CPUs: 1}); err == nil {
		t.Fatal("a child that cannot be placed must not run")
	}
}
