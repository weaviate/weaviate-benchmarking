package cmd

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestIndexingTimesSums(t *testing.T) {
	times := IndexingTimes{Load: 10 * time.Second, QueueReady: 5 * time.Second, Background: 3 * time.Second, BackgroundAfterQueries: 7 * time.Second}
	if got := times.Import(); got != 15*time.Second {
		t.Fatalf("Import() = %s, want 15s", got)
	}
	// The wait between sweeps is reported apart, not in the total.
	if got := times.Total(); got != 18*time.Second {
		t.Fatalf("Total() = %s, want 18s", got)
	}
	if got := times.add(times); got.Total() != 36*time.Second || got.BackgroundAfterQueries != 14*time.Second {
		t.Fatalf("add() = %+v", got)
	}
}

func TestWaitBackgroundDoneWaitsForHealToDrain(t *testing.T) {
	defer func(d time.Duration) { backgroundPollInterval = d }(backgroundPollInterval)
	backgroundPollInterval = 10 * time.Millisecond

	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		left := 3 - polls.Add(1) // 2, 1, 0, 0, ...
		if left < 0 {
			left = 0
		}
		fmt.Fprintf(w, "vector_index_pending_background_operations{class_name=\"Bench\",operation=\"heal\",shard_name=\"s1\"} %d\n", left)
	}))
	defer srv.Close()

	cfg := &Config{MetricsEndpoint: srv.URL, ClassName: "Bench", IndexType: "postingedge", WaitForBackground: true}
	waited := waitBackgroundDone(cfg, time.Minute)
	if polls.Load() != 3 {
		t.Fatalf("polled %d times, want 3 (two pending pages, then 0)", polls.Load())
	}
	if waited < 2*backgroundPollInterval {
		t.Fatalf("waited %s, want at least two poll intervals", waited)
	}
}

func TestWaitsForBackgroundOnlyForBackgroundIndexes(t *testing.T) {
	for _, tc := range []struct {
		indexType string
		flag      bool
		want      bool
	}{
		{"hfresh", true, true},
		{"postingedge", true, true},
		{"postingedge", false, false},
		{"hnsw", true, false},
	} {
		if got := waitsForBackground(&Config{IndexType: tc.indexType, WaitForBackground: tc.flag}); got != tc.want {
			t.Errorf("%s waitForBackground=%v: got %v, want %v", tc.indexType, tc.flag, got, tc.want)
		}
	}
}
