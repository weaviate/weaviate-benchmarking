package cmd

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReadHFreshMetricsSumsPendingWork(t *testing.T) {
	const page = `# TYPE vector_index_pending_background_operations gauge
vector_index_pending_background_operations{class_name="Bench",operation="split",shard_name="s1"} 2
vector_index_pending_background_operations{class_name="Bench",operation="split",shard_name="s2"} 3
vector_index_pending_background_operations{class_name="Bench",operation="heal",shard_name="s1"} 4
vector_index_pending_background_operations{class_name="Bench",operation="heal",shard_name="s2"} 1
# TYPE queue_size gauge
queue_size{class_name="Bench",shard_name="s1"} 7
queue_size{class_name="Other",shard_name="o1"} 100
`
	tests := []struct {
		name     string
		page     string
		want     HFreshPendingMetrics
		wantDone bool
	}{
		{
			name: "sums shards, counts heal and only this class's queue",
			page: page,
			want: HFreshPendingMetrics{
				PendingSplitOperations: 5,
				PendingHealOperations:  5,
				PendingQueuedVectors:   7,
			},
		},
		{
			name: "only heal pending is not done",
			page: `# TYPE vector_index_pending_background_operations gauge
vector_index_pending_background_operations{class_name="Bench",operation="heal",shard_name="s1"} 1
`,
			want: HFreshPendingMetrics{PendingHealOperations: 1},
		},
		{
			name: "untyped queue sample still counts",
			page: `queue_size{class_name="Bench",shard_name="s1"} 1
`,
			want: HFreshPendingMetrics{PendingQueuedVectors: 1},
		},
		{
			name: "all zero is done",
			page: `vector_index_pending_background_operations{class_name="Bench",operation="heal",shard_name="s1"} 0
queue_size{class_name="Bench",shard_name="s1"} 0
queue_size{class_name="Other",shard_name="o1"} 9
`,
			want:     HFreshPendingMetrics{},
			wantDone: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(tt.page))
			}))
			defer srv.Close()

			got, err := readHFreshMetrics(&Config{MetricsEndpoint: srv.URL, ClassName: "Bench"})
			if err != nil {
				t.Fatalf("readHFreshMetrics: %v", err)
			}
			if *got != tt.want {
				t.Fatalf("got %+v, want %+v", *got, tt.want)
			}
			if got.done() != tt.wantDone {
				t.Fatalf("done() = %v, want %v", got.done(), tt.wantDone)
			}
		})
	}
}
