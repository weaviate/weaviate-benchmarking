package cmd

import (
	"time"

	"github.com/rs/zerolog/log"
)

// IndexingTimes splits the time from the first batch to an index whose query
// results are final into the phases the benchmarker waits for:
//
//   - Load: the batch import itself, until the last object is acknowledged.
//   - QueueReady: after the import, until the async indexing queues are empty
//     and no shard is INDEXING (waitReady).
//   - Background: after that, until the index reports no pending background
//     work (--waitForBackground with hfresh or postingedge): HFresh's analyze,
//     split, merge and reassign, posting-edge's heal.
//   - BackgroundAfterQueries: the time spent waiting again between query
//     sweeps, for background work the queries themselves started (HFresh
//     merges). It is not part of Total.
type IndexingTimes struct {
	Load                   time.Duration
	QueueReady             time.Duration
	Background             time.Duration
	BackgroundAfterQueries time.Duration
}

// Import is the legacy importTime: load plus queue ready.
func (t IndexingTimes) Import() time.Duration { return t.Load + t.QueueReady }

// Total is the time until the index is final without queries: load, queue
// ready and background.
func (t IndexingTimes) Total() time.Duration { return t.Load + t.QueueReady + t.Background }

func (t IndexingTimes) add(o IndexingTimes) IndexingTimes {
	return IndexingTimes{
		Load:                   t.Load + o.Load,
		QueueReady:             t.QueueReady + o.QueueReady,
		Background:             t.Background + o.Background,
		BackgroundAfterQueries: t.BackgroundAfterQueries + o.BackgroundAfterQueries,
	}
}

func (t IndexingTimes) log(msg string) {
	log.Info().
		Stringer("load", t.Load).
		Stringer("queueReady", t.QueueReady).
		Stringer("background", t.Background).
		Stringer("total", t.Total()).
		Msg(msg)
}

// waitsForBackground is whether --waitForBackground applies to this index type.
func waitsForBackground(cfg *Config) bool {
	return cfg.WaitForBackground && (cfg.IndexType == "hfresh" || cfg.IndexType == "postingedge")
}

// backgroundPollInterval is how often waitBackgroundDone reads the metrics.
var backgroundPollInterval = 5 * time.Second

// waitBackgroundDone polls the metrics endpoint, without querying, until no
// background work is pending, and returns how long that took. It gives up after
// timeout, and returns early with a warning if the endpoint can't be read: a
// benchmark without metrics still runs, its background time is then not known.
func waitBackgroundDone(cfg *Config, timeout time.Duration) time.Duration {
	start := time.Now()
	warnedNoHeal := false
	for polls := 0; ; polls++ {
		m, err := readHFreshMetrics(cfg)
		if err != nil {
			log.Warn().Err(err).Str("endpoint", cfg.MetricsEndpoint).
				Msg("Can't read the background operations metrics, not waiting for background work")
			return time.Since(start)
		}
		if cfg.IndexType == "postingedge" && !m.HealSeriesSeen && !warnedNoHeal {
			warnedNoHeal = true
			log.Warn().Msg("No vector_index_pending_background_operations{operation=\"heal\"} series: " +
				"this build doesn't report its healing, so the background time doesn't cover it")
		}
		if m.done() {
			elapsed := time.Since(start)
			log.Info().Stringer("duration", elapsed).Msg("Background operations complete")
			return elapsed
		}
		if time.Since(start) > timeout {
			log.Fatal().Msgf("Background operations still pending after %s: %+v", timeout, *m)
		}
		if polls%12 == 0 {
			log.Info().
				Int("pendingAnalyzeOperations", m.PendingAnalyzeOperations).
				Int("pendingSplitOperations", m.PendingSplitOperations).
				Int("pendingMergeOperations", m.PendingMergeOperations).
				Int("pendingReassignOperations", m.PendingReassignOperations).
				Int("pendingHealOperations", m.PendingHealOperations).
				Int("pendingQueuedVectors", m.PendingQueuedVectors).
				Stringer("elapsed", time.Since(start)).
				Msg("Waiting for background operations")
		}
		time.Sleep(backgroundPollInterval)
	}
}
