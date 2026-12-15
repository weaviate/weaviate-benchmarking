package cmd

import (
	"context"
	"crypto/tls"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/retry"
	"github.com/weaviate/weaviate-go-client/v6"
	weaviategrpc "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func loadTrainData(ds Dataset, cfg *Config, offset uint, maxRows uint, updatePercent float32) {
	chunks := make(chan Batch, 10)
	go func() {
		ds.StreamTrainData(chunks, cfg.BatchSize, int(offset), int(maxRows))
		close(chunks)
	}()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			// Import workers will primary use the direct gRPC client
			// If triggering deletes before import, we need to use the normal go client
			grpcCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			httpOption := grpc.WithInsecure()
			if cfg.HttpScheme == "https" {
				creds := credentials.NewTLS(&tls.Config{
					InsecureSkipVerify: true,
				})
				httpOption = grpc.WithTransportCredentials(creds)
			}
			defer cancel()
			opts := []retry.CallOption{
				retry.WithBackoff(retry.BackoffExponential(100 * time.Millisecond)),
			}
			grpcConn, err := grpc.DialContext(grpcCtx, cfg.Origin, httpOption, grpc.WithUnaryInterceptor(retry.UnaryClientInterceptor(opts...)))
			if err != nil {
				log.Fatal().Msgf("Did not connect: %v", err)
			}
			defer grpcConn.Close()
			grpcClient := weaviategrpc.NewWeaviateClient(grpcConn)
			weaviateClient := createClient(cfg)

			for chunk := range chunks {
				if updatePercent > 0 {
					if rand.Float32() < updatePercent {
						// Always deleting and then inserting the same chunk of
						// vectors seems like a special case. Would it be more
						// natural to select vectors to be inserted and deleted
						// at random and independently from the dataset?
						deleteChunk(&chunk, weaviateClient, cfg)
						writeChunk(&chunk, &grpcClient, cfg)
					}
				} else {
					writeChunk(&chunk, &grpcClient, cfg)
				}
			}
		}()
	}

	wg.Wait()
}

func getCompressionType(cfg *Config) CompressionType {
	if cfg.PQ == "enabled" {
		return CompressionTypePQ
	}
	if cfg.SQ == "enabled" {
		return CompressionTypeSQ
	}
	if cfg.RQ == "enabled" {
		return CompressionTypeRQ
	}
	return CompressionTypeUncompressed
}

// Load into Weaviate a dataset in the format of ann-benchmarks.com.
// Returns how long each indexing phase took (see IndexingTimes).
func loadANNBenchmarksData(ds Dataset, cfg *Config, client *weaviate.Client, maxRows uint) IndexingTimes {
	addTenantIfNeeded(cfg, client)
	startTime := time.Now()
	compressionType := getCompressionType(cfg)
	switch compressionType {
	case CompressionTypePQ, CompressionTypeSQ, CompressionTypeRQ:
		// Load the first TrainingLimit rows of the dataset before enabling
		// compression and loading the remaining rows.
		loadTrainData(ds, cfg, 0, uint(cfg.TrainingLimit), 0)
		log.Info().Msg("Pausing to enable compression")
		enableCompression(cfg, client, uint(ds.Dimension()), compressionType)
		loadTrainData(ds, cfg, uint(cfg.TrainingLimit), 0, 0)
	case CompressionTypeUncompressed:
		loadTrainData(ds, cfg, 0, maxRows, 0)
	}
	loadEnd := time.Now()
	times := IndexingTimes{Load: loadEnd.Sub(startTime)}
	log.Info().Stringer("duration", times.Load).Msg("Total load time")
	if !cfg.SkipAsyncReady {
		times.QueueReady = waitReady(cfg, client, startTime, cfg.QueueTimeout).Sub(loadEnd)
	}
	if waitsForBackground(cfg) {
		times.Background = waitBackgroundDone(cfg, cfg.QueueTimeout)
	}
	times.log("Indexing phases")
	return times
}

// Load a dataset multiple time with different tenants
func loadANNBenchmarksDataMultiTenant(ds Dataset, cfg *Config, client *weaviate.Client) IndexingTimes {
	startTime := time.Now()
	var times IndexingTimes

	for i := 0; i < cfg.NumTenants; i++ {
		cfg.Tenant = fmt.Sprintf("%d", i)
		times = times.add(loadANNBenchmarksData(ds, cfg, client, 0))
	}

	endTime := time.Now()
	log.Info().Stringer("duration", endTime.Sub(startTime)).Msg("Multi-tenant load time")
	return times
}
