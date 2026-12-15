package cmd

import (
	"fmt"
	"io/ioutil"
	"net/http"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/rs/zerolog/log"
)

type Memstats struct {
	HeapAllocBytes float64 `json:"heap_alloc_bytes"`
	HeapInuseBytes float64 `json:"heap_inuse_bytes"`
	HeapSysBytes   float64 `json:"heap_sys_bytes"`
}

func readMemoryMetrics(cfg *Config) (*Memstats, error) {
	prometheusURL := cfg.MetricsEndpoint
	response, err := http.Get(prometheusURL)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP request failed with status code %d", response.StatusCode)
	}

	body, err := ioutil.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}

	bodyReader := strings.NewReader(string(body))
	parser := expfmt.TextParser{}
	metrics, err := parser.TextToMetricFamilies(bodyReader)
	if err != nil {
		return nil, err
	}

	var memstats Memstats

	if metric, ok := metrics["go_memstats_heap_alloc_bytes"]; ok {
		memstats.HeapAllocBytes = metric.Metric[0].GetGauge().GetValue()
	}

	if metric, ok := metrics["go_memstats_heap_inuse_bytes"]; ok {
		memstats.HeapInuseBytes = metric.Metric[0].GetGauge().GetValue()
	}

	if metric, ok := metrics["go_memstats_heap_sys_bytes"]; ok {
		memstats.HeapSysBytes = metric.Metric[0].GetGauge().GetValue()
	}

	return &memstats, nil
}

// HFreshPendingMetrics is the background work still pending in the server, summed over
// all shards: HFresh's split/merge/reassign, posting-edge's heal, and the vectors still
// waiting in the class's async indexing queues.
type HFreshPendingMetrics struct {
	PendingAnalyzeOperations  int `json:"pending_analyze_operations"`
	PendingSplitOperations    int `json:"pending_split_operations"`
	PendingMergeOperations    int `json:"pending_merge_operations"`
	PendingReassignOperations int `json:"pending_reassign_operations"`
	PendingHealOperations     int `json:"pending_heal_operations"`
	PendingQueuedVectors      int `json:"pending_queued_vectors"`
	// HealSeriesSeen is whether the page had any heal series for the class. A
	// posting-edge build that does not heal by blocks sets none, and then a heal
	// count of 0 says nothing about the healing.
	HealSeriesSeen bool `json:"heal_series_seen"`
}

// sampleValue reads a gauge sample, or an untyped one (a page without its # TYPE line).
func sampleValue(m *dto.Metric) float64 {
	if g := m.GetGauge(); g != nil {
		return g.GetValue()
	}
	return m.GetUntyped().GetValue()
}

// done reports whether no background work is left that can still change the index.
func (m *HFreshPendingMetrics) done() bool {
	return m.PendingAnalyzeOperations == 0 &&
		m.PendingSplitOperations == 0 &&
		m.PendingMergeOperations == 0 &&
		m.PendingReassignOperations == 0 &&
		m.PendingHealOperations == 0 &&
		m.PendingQueuedVectors == 0
}

func readHFreshMetrics(cfg *Config) (*HFreshPendingMetrics, error) {
	prometheusURL := cfg.MetricsEndpoint
	response, err := http.Get(prometheusURL)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP request failed with status code %d", response.StatusCode)
	}

	body, err := ioutil.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}

	bodyReader := strings.NewReader(string(body))
	parser := expfmt.TextParser{}
	metrics, err := parser.TextToMetricFamilies(bodyReader)
	if err != nil {
		return nil, err
	}

	var hfreshMetrics HFreshPendingMetrics

	if metric, ok := metrics["vector_index_pending_background_operations"]; ok {
		for _, m := range metric.Metric {
			var op, class string
			for _, lbl := range m.GetLabel() {
				switch lbl.GetName() {
				case "operation":
					op = lbl.GetValue()
				case "class_name":
					class = lbl.GetValue()
				}
			}
			// Other classes' series are not this benchmark's work. With
			// PROMETHEUS_MONITORING_GROUP the labels are "n/a" and every
			// series counts.
			if class != "" && class != "n/a" && class != cfg.ClassName {
				continue
			}

			value := int(sampleValue(m))
			// += sums the shards: one series per shard (and per index).
			switch op {
			case "analyze":
				hfreshMetrics.PendingAnalyzeOperations += value
			case "split":
				hfreshMetrics.PendingSplitOperations += value
			case "merge":
				hfreshMetrics.PendingMergeOperations += value
			case "reassign":
				hfreshMetrics.PendingReassignOperations += value
			case "heal":
				hfreshMetrics.PendingHealOperations += value
				hfreshMetrics.HealSeriesSeen = true
			}
		}
	}

	// Vectors still in the class's async indexing queues (absent with ASYNC_INDEXING off).
	// No index counts them as pending yet.
	if metric, ok := metrics["queue_size"]; ok {
		for _, m := range metric.Metric {
			for _, lbl := range m.GetLabel() {
				if lbl.GetName() == "class_name" && lbl.GetValue() == cfg.ClassName {
					hfreshMetrics.PendingQueuedVectors += int(sampleValue(m))
				}
			}
		}
	}

	return &hfreshMetrics, nil
}

func waitTombstonesEmpty(cfg *Config) error {

	prometheusURL := cfg.MetricsEndpoint
	metricName := "vector_index_tombstones"

	log.Info().Msg("Waiting to allow for tombstone cleanup")

	start := time.Now()

	for {
		response, err := http.Get(prometheusURL)
		if err != nil {
			return err
		}
		defer response.Body.Close()

		if response.StatusCode != http.StatusOK {
			return fmt.Errorf("HTTP request failed with status code %d", response.StatusCode)
		}

		body, err := ioutil.ReadAll(response.Body)
		if err != nil {
			return err
		}
		bodyReader := strings.NewReader(string(body))

		parser := expfmt.TextParser{}
		metrics, err := parser.TextToMetricFamilies(bodyReader)
		if err != nil {
			return err
		}

		var totalSum float64 = 0
		if vectorMetric, ok := metrics[metricName]; ok {
			for _, m := range vectorMetric.Metric {
				value := m.GetGauge().GetValue()
				totalSum += value
			}
		}

		if totalSum == 0 {
			break
		}

		time.Sleep(time.Second * 10)
	}

	log.Info().Stringer("duration", time.Since(start)).Msg("Tombstones empty")

	return nil
}
