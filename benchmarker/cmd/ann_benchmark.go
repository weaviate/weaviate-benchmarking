package cmd

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
	"golang.org/x/exp/constraints"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"github.com/weaviate/weaviate-go-client/v6"
	"github.com/weaviate/weaviate-go-client/v6/cluster"
	"github.com/weaviate/weaviate-go-client/v6/collections"
	"github.com/weaviate/weaviate-go-client/v6/collections/vectorindex"
	"github.com/weaviate/weaviate-go-client/v6/modules/selfprovided"
	"github.com/weaviate/weaviate-go-client/v6/tenant"
	weaviategrpc "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/byteops"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
)

type CompressionType byte

const (
	CompressionTypePQ           CompressionType = 0
	CompressionTypeSQ           CompressionType = 1
	CompressionTypeRQ           CompressionType = 2
	CompressionTypeUncompressed CompressionType = 255
)

// Batch of vectors and offset for writing to Weaviate
type Batch struct {
	Vectors [][]float32
	Offset  int
	Filters []int
}

// Weaviate https://github.com/weaviate/weaviate-chaos-engineering/tree/main/apps/ann-benchmarks style format
// mixed camel / snake case for compatibility
type ResultsJSONBenchmark struct {
	Api              string  `json:"api"`
	Ef               int     `json:"ef,omitempty"`
	RescoreLimit     int     `json:"rescoreLimit,omitempty"`
	SearchProbe      int     `json:"searchProbe,omitempty"`
	EfConstruction   int     `json:"efConstruction"`
	MaxConnections   int     `json:"maxConnections"`
	Mean             float64 `json:"meanLatency"`
	P99Latency       float64 `json:"p99Latency"`
	QueriesPerSecond float64 `json:"qps"`
	Shards           int     `json:"shards"`
	Parallelization  int     `json:"parallelization"`
	Limit            int     `json:"limit"`
	ImportTime       float64 `json:"importTime"`
	// The indexing phases (IndexingTimes), in seconds. importTime is
	// loadTime + queueReadyTime.
	LoadTime                   float64 `json:"loadTime"`
	QueueReadyTime             float64 `json:"queueReadyTime"`
	BackgroundTime             float64 `json:"backgroundTime"`
	TotalIndexingTime          float64 `json:"totalIndexingTime"`
	BackgroundAfterQueriesTime float64 `json:"backgroundAfterQueriesTime"`
	RunID                      string  `json:"run_id"`
	IterationRunID             string  `json:"iteration"`
	Dataset                    string  `json:"dataset_file"`
	Recall                     float64 `json:"recall"`
	NDCG                       float64 `json:"ndcg"`
	HeapAllocBytes             float64 `json:"heap_alloc_bytes"`
	HeapInuseBytes             float64 `json:"heap_inuse_bytes"`
	HeapSysBytes               float64 `json:"heap_sys_bytes"`
	Timestamp                  string  `json:"timestamp"`
}

// Convert an int to a uuid formatted string
func uuidFromInt(val int) string {
	bytes := make([]byte, 16)
	binary.BigEndian.PutUint64(bytes[8:], uint64(val))
	id, err := uuid.FromBytes(bytes)
	if err != nil {
		panic(err)
	}

	return id.String()
}

// Convert a uuid formatted string to an int
func intFromUUID(uuidStr string) int {
	id, err := uuid.Parse(uuidStr)
	if err != nil {
		panic(err)
	}
	val := binary.BigEndian.Uint64(id[8:])
	return int(val)
}

// Writes a single batch of vectors to Weaviate using gRPC
const payloadAlphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 "

// randomPayload returns a pseudo-random string of n bytes, used to simulate
// non-vector data so the objects-bucket value is dominated by properties.
func randomPayload(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = payloadAlphabet[rand.Intn(len(payloadAlphabet))]
	}
	return string(b)
}

func writeChunk(chunk *Batch, client *weaviategrpc.WeaviateClient, cfg *Config) {
	objects := make([]*weaviategrpc.BatchObject, len(chunk.Vectors))

	for i, vector := range chunk.Vectors {
		objects[i] = &weaviategrpc.BatchObject{
			Uuid:       uuidFromInt(i + chunk.Offset + cfg.Offset),
			Collection: cfg.ClassName,
		}
		if cfg.Tenant != "" {
			objects[i].Tenant = cfg.Tenant
		}
		if cfg.MultiVectorDimensions > 0 {
			if len(vector)%cfg.MultiVectorDimensions != 0 {
				log.Fatal().Msgf("Vector length %d is not a multiple of dimensions %d",
					len(vector), cfg.MultiVectorDimensions)
			}
			rows := len(vector) / cfg.MultiVectorDimensions

			multiVec := make([][]float32, rows)
			for i := 0; i < rows; i++ {
				start := i * cfg.MultiVectorDimensions
				end := start + cfg.MultiVectorDimensions
				multiVec[i] = vector[start:end]
			}
			name := "multivector"
			if cfg.NamedVector != "" {
				name = cfg.NamedVector
			}
			objects[i].Vectors = []*weaviategrpc.Vectors{{
				Name:        name,
				VectorBytes: byteops.Fp32SliceOfSlicesToBytes(multiVec),
				Type:        weaviategrpc.Vectors_VECTOR_TYPE_MULTI_FP32,
			}}
		} else if cfg.NamedVector != "" {
			objects[i].Vectors = []*weaviategrpc.Vectors{{
				Name:        cfg.NamedVector,
				VectorBytes: encodeVector(vector),
			}}
		} else {
			objects[i].VectorBytes = encodeVector(vector)
		}
		if cfg.Filter || cfg.PayloadBytes > 0 || cfg.catalog != nil {
			props := map[string]interface{}{}
			if cfg.Filter {
				props["category"] = strconv.Itoa(chunk.Filters[i])
			}
			if cfg.PayloadBytes > 0 {
				props["payload"] = randomPayload(cfg.PayloadBytes)
			}
			if cfg.catalog != nil {
				cfg.catalog.addProps(props, i+chunk.Offset)
			}
			nonRefProperties, err := structpb.NewStruct(props)
			if err != nil {
				log.Fatal().Msgf("Error creating properties struct: %v", err)
			}
			objects[i].Properties = &weaviategrpc.BatchObject_Properties{
				NonRefProperties: nonRefProperties,
			}
		}
	}

	batchRequest := &weaviategrpc.BatchObjectsRequest{
		Objects: objects,
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*300)
	defer cancel()

	if cfg.HttpAuth != "" {
		md := metadata.Pairs(
			"Authorization", fmt.Sprintf("Bearer %s", cfg.HttpAuth),
		)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}

	response, err := (*client).BatchObjects(ctx, batchRequest)
	if err != nil {
		log.Fatal().Msgf("could not send batch: %v", err)
	}

	for _, result := range response.GetErrors() {
		if result.Error != "" {
			log.Error().Int32("index", result.Index).Str("err", result.Error).Msg("Batch object error")
		} else {
			log.Info().Int32("index", result.Index).Msg("Successfully processed object")
		}
	}
}

func splitOrigin(origin, defaultPort string) (host, port string) {
	host, port, err := net.SplitHostPort(origin)
	if err != nil {
		return origin, defaultPort
	}
	return host, port
}

func createClient(cfg *Config) *weaviate.Client {
	httpHost, httpPort := splitOrigin(cfg.HttpOrigin, "8080")
	grpcHost, grpcPort := splitOrigin(cfg.Origin, "50051")
	opts := []weaviate.Option{
		weaviate.WithScheme(cfg.HttpScheme),
		weaviate.WithHTTPHost(httpHost),
		weaviate.WithHTTPPort(httpPort),
		weaviate.WithGRPCHost(grpcHost),
		weaviate.WithGRPCPort(grpcPort),
		weaviate.WithTimeout(5 * time.Minute),
	}
	if cfg.HttpAuth != "" {
		opts = append(opts, weaviate.WithAPIKey(cfg.HttpAuth))
	}
	// v6 does not wait for Weaviate to come up (a single failed /v1/meta
	// request fails NewClient), so poll like the v4 startupTimeout did.
	startupTimeout := 60 * time.Second
	start := time.Now()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), startupTimeout)
		client, err := weaviate.NewClient(ctx, opts...)
		cancel()
		if err == nil {
			return client
		}
		if time.Since(start) > startupTimeout {
			log.Fatal().Msgf("Error creating client: %v", err)
		}
		log.Info().Str("httpOrigin", cfg.HttpOrigin).Err(err).Msg("Waiting for Weaviate")
		time.Sleep(time.Second)
	}
}

// vectorName is the named vector the benchmark collection is created with.
// The go client only creates named vectors; Weaviate also resolves "default"
// to a legacy (unnamed) vector, so existing collections keep working.
func (c *Config) vectorName() string {
	if c.NamedVector != "" {
		return c.NamedVector
	}
	if c.MultiVectorDimensions > 0 {
		return "multivector"
	}
	return "default"
}

// rawVectorIndex passes the vectorIndexConfig map through the go client as-is
// (compression included), so options can be used before the client models them.
type rawVectorIndex struct {
	indexType string
	config    map[string]interface{}
}

func (r rawVectorIndex) Name() vectorindex.Type                     { return vectorindex.Type(r.indexType) }
func (r rawVectorIndex) EncodeMap() (map[string]interface{}, error) { return r.config, nil }

func vectorConfigFor(indexType string, config map[string]interface{}) collections.VectorConfig {
	return collections.VectorConfig{
		Vectorizer: selfprovided.Vectorizer,
		Index:      rawVectorIndex{indexType: indexType, config: config},
	}
}

// Collection updates are done on the raw JSON of the collection: the go client
// re-encodes it through its typed structs, which drops options it does not model.
func schemaRequest(cfg *Config, method string, body []byte) ([]byte, error) {
	url := fmt.Sprintf("%s://%s/v1/schema/%s", cfg.HttpScheme, cfg.HttpOrigin, cfg.ClassName)
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("content-type", "application/json")
	if cfg.HttpAuth != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.HttpAuth)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	out, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return nil, fmt.Errorf("%s %s: status %d: %s", method, url, res.StatusCode, out)
	}
	return out, nil
}

func getClassJSON(cfg *Config) map[string]interface{} {
	body, err := schemaRequest(cfg, http.MethodGet, nil)
	if err != nil {
		panic(err)
	}
	var class map[string]interface{}
	if err := json.Unmarshal(body, &class); err != nil {
		panic(err)
	}
	return class
}

func putClassJSON(cfg *Config, class map[string]interface{}) {
	body, err := json.Marshal(class)
	if err != nil {
		panic(err)
	}
	if _, err := schemaRequest(cfg, http.MethodPut, body); err != nil {
		panic(err)
	}
}

// vectorIndexConfigOf returns the (mutable) vectorIndexConfig of the benchmark
// vector, falling back to a legacy class level vector index.
func vectorIndexConfigOf(cfg *Config, class map[string]interface{}) map[string]interface{} {
	if vectors, ok := class["vectorConfig"].(map[string]interface{}); ok {
		if vc, ok := vectors[cfg.vectorName()].(map[string]interface{}); ok {
			return vc["vectorIndexConfig"].(map[string]interface{})
		}
	}
	return class["vectorIndexConfig"].(map[string]interface{})
}

func applyRQCentering(rqConfig map[string]interface{}, centering bool, trainingLimit int) {
	if centering {
		rqConfig["centering"] = true
		rqConfig["trainingLimit"] = trainingLimit
	}
}

// Re/create Weaviate schema
func createSchema(cfg *Config, client *weaviate.Client) {
	err := client.Collections.Delete(context.Background(), cfg.ClassName)
	if err != nil {
		log.Fatal().Msgf("Error deleting class: %v", err)
	}

	multiTenancyEnabled := false
	if cfg.NumTenants > 0 {
		multiTenancyEnabled = true
	}

	var classProperties []collections.Property
	if cfg.PayloadBytes > 0 {
		indexInverted := false
		classProperties = append(classProperties, collections.Property{
			Name:            "payload",
			DataType:        collections.DataTypeText,
			IndexFilterable: &indexInverted,
			IndexSearchable: &indexInverted,
		})
	}

	if cfg.catalog != nil {
		classProperties = append(classProperties, cfg.catalog.schemaProperties()...)
	}

	classObj := collections.Collection{
		Name:         cfg.ClassName,
		Properties:   classProperties,
		Description:  fmt.Sprintf("Created by the Weaviate Benchmarker at %s", time.Now().String()),
		MultiTenancy: &collections.MultiTenancyConfig{Enabled: multiTenancyEnabled},
	}
	if cfg.catalog != nil {
		// per_query catalog filters are stored inverted and queried with IsNull
		classObj.InvertedIndex = &collections.InvertedIndexConfig{IndexNullState: true}
	}

	if cfg.Shards > 1 {
		// the client sends all three fields, so pass the server default explicitly
		classObj.Sharding = &collections.ShardingConfig{
			DesiredCount:        cfg.Shards,
			VirtualPerPhysical:  128,
			DesiredVirtualCount: cfg.Shards * 128,
		}
	}

	var vectorIndexConfig map[string]interface{}

	if cfg.IndexType == "hnsw" {
		vectorIndexConfig = map[string]interface{}{
			"distance":               cfg.DistanceMetric,
			"efConstruction":         float64(cfg.EfConstruction),
			"maxConnections":         float64(cfg.MaxConnections),
			"cleanupIntervalSeconds": cfg.CleanupIntervalSeconds,
			"flatSearchCutoff":       cfg.FlatSearchCutoff,
		}
		if cfg.PQ == "auto" {
			pqConfig := map[string]interface{}{
				"enabled":       true,
				"segments":      cfg.PQSegments,
				"trainingLimit": cfg.TrainingLimit,
			}
			if cfg.RescoreLimit > -1 {
				pqConfig["rescoreLimit"] = cfg.RescoreLimit
			}
			vectorIndexConfig["pq"] = pqConfig
		} else if cfg.BQ {
			bqConfig := map[string]interface{}{
				"enabled": true,
			}
			if cfg.RescoreLimit > -1 {
				bqConfig["rescoreLimit"] = cfg.RescoreLimit
			}
			vectorIndexConfig["bq"] = bqConfig
		} else if cfg.SQ == "auto" {
			vectorIndexConfig = map[string]interface{}{
				"distance":               cfg.DistanceMetric,
				"efConstruction":         float64(cfg.EfConstruction),
				"maxConnections":         float64(cfg.MaxConnections),
				"cleanupIntervalSeconds": cfg.CleanupIntervalSeconds,
				"flatSearchCutoff":       cfg.FlatSearchCutoff,
				"sq": map[string]interface{}{
					"enabled":       true,
					"trainingLimit": cfg.TrainingLimit,
				},
			}
		} else if cfg.RQ == "auto" {
			rqConfig := map[string]interface{}{
				"enabled": true,
				"bits":    cfg.RQBits,
			}
			if cfg.RescoreLimit > -1 {
				rqConfig["rescoreLimit"] = cfg.RescoreLimit
			}
			applyRQCentering(rqConfig, cfg.RQCentering, cfg.TrainingLimit)
			vectorIndexConfig = map[string]interface{}{
				"distance":               cfg.DistanceMetric,
				"efConstruction":         float64(cfg.EfConstruction),
				"maxConnections":         float64(cfg.MaxConnections),
				"cleanupIntervalSeconds": cfg.CleanupIntervalSeconds,
				"flatSearchCutoff":       cfg.FlatSearchCutoff,
				"rq":                     rqConfig,
			}
		}
	} else if cfg.IndexType == "flat" {
		// Validate that BQ and RQ are not both enabled
		if cfg.BQ && cfg.RQ == "auto" {
			log.Fatal().Msgf("Cannot enable both BQ and RQ on flat index type")
		}

		vectorIndexConfig = map[string]interface{}{
			"distance": cfg.DistanceMetric,
		}
		if cfg.BQ {
			bqConfig := map[string]interface{}{
				"enabled": true,
				"cache":   cfg.Cache,
			}
			if cfg.RescoreLimit > -1 {
				bqConfig["rescoreLimit"] = cfg.RescoreLimit
			}
			vectorIndexConfig["bq"] = bqConfig
		} else if cfg.RQ == "auto" {
			rqConfig := map[string]interface{}{
				"enabled": true,
				"bits":    cfg.RQBits,
				"cache":   cfg.Cache,
			}
			if cfg.RescoreLimit > -1 {
				rqConfig["rescoreLimit"] = cfg.RescoreLimit
			}
			vectorIndexConfig["rq"] = rqConfig
			log.Info().Uint("bits", cfg.RQBits).Str("indexType", "flat").Msg("Enabled RQ on flat index type")
		}
	} else if cfg.IndexType == "dynamic" {
		log.Info().Int("threshold", cfg.DynamicThreshold).Msg("Building dynamic vector index")
		vectorIndexConfig = map[string]interface{}{
			"distance":  cfg.DistanceMetric,
			"threshold": cfg.DynamicThreshold,
			"hnsw": map[string]interface{}{
				"efConstruction":         float64(cfg.EfConstruction),
				"maxConnections":         float64(cfg.MaxConnections),
				"cleanupIntervalSeconds": cfg.CleanupIntervalSeconds,
				"flatSearchCutoff":       cfg.FlatSearchCutoff,
			},
			"flat": map[string]interface{}{},
		}
		if cfg.PQ == "auto" {
			pqConfig := map[string]interface{}{
				"enabled":       true,
				"segments":      cfg.PQSegments,
				"trainingLimit": cfg.TrainingLimit,
			}
			if cfg.RescoreLimit > -1 {
				pqConfig["rescoreLimit"] = cfg.RescoreLimit
			}
			vectorIndexConfig["hnsw"].(map[string]interface{})["pq"] = pqConfig
		} else if cfg.BQ {
			bqConfig := map[string]interface{}{
				"enabled": true,
				"cache":   true,
			}
			if cfg.RescoreLimit > -1 {
				bqConfig["rescoreLimit"] = cfg.RescoreLimit
			}
			vectorIndexConfig["hnsw"].(map[string]interface{})["bq"] = bqConfig
		} else if cfg.RQ == "auto" {
			vectorIndexConfig["flat"].(map[string]interface{})["rq"] = map[string]interface{}{
				"enabled": true,
				"bits":    cfg.RQBits,
			}
			vectorIndexConfig["hnsw"].(map[string]interface{})["rq"] = map[string]interface{}{
				"enabled": true,
				"bits":    cfg.RQBits,
			}
		}
	} else if cfg.IndexType == "hfresh" {
		vectorIndexConfig = map[string]interface{}{
			"distance":         cfg.DistanceMetric,
			"maxPostingSizeKB": cfg.MaxPostingSizeKB,
			"replicas":         cfg.Replicas,
			"rngFactor":        cfg.RngFactor,
			"rq": map[string]interface{}{
				"rescoreLimit": cfg.RescoreLimit,
			},
		}
	} else if cfg.IndexType == "postingedge" {
		vectorIndexConfig = postingEdgeIndexConfig(cfg)
	} else {
		log.Fatal().Msgf("Unknown index type %s", cfg.IndexType)
	}

	vectorIndexConfig["filterStrategy"] = cfg.FilterStrategy

	if cfg.CacheSize > 0 {
		vectorIndexConfig["vectorCacheMaxObjects"] = cfg.CacheSize
	}

	if cfg.NamedVector != "" {
		if cfg.MultiVectorDimensions > 0 {
			vectorIndexConfig["multivector"] = map[string]interface{}{
				"enabled": true,
				"muvera": map[string]interface{}{
					"enabled":      cfg.MuveraEnabled,
					"ksim":         cfg.MuveraKSim,
					"dprojections": cfg.MuveraDProjections,
					"repetition":   cfg.MuveraRepetition,
				},
			}
		}
		classObj.Vectors = map[string]collections.VectorConfig{
			cfg.NamedVector: vectorConfigFor(cfg.IndexType, vectorIndexConfig),
		}
	} else {
		if cfg.MultiVectorDimensions > 0 {
			vectorIndexConfig = map[string]interface{}{}
			if cfg.PQ == "auto" {
				pqConfig := map[string]interface{}{
					"enabled":       true,
					"segments":      cfg.PQSegments,
					"trainingLimit": cfg.TrainingLimit,
				}
				if cfg.RescoreLimit > -1 {
					pqConfig["rescoreLimit"] = cfg.RescoreLimit
				}
				vectorIndexConfig["pq"] = pqConfig
			} else if cfg.BQ {
				bqConfig := map[string]interface{}{
					"enabled": true,
					"cache":   true,
				}
				if cfg.RescoreLimit > -1 {
					bqConfig["rescoreLimit"] = cfg.RescoreLimit
				}
				vectorIndexConfig["bq"] = bqConfig
			} else if cfg.SQ == "auto" {
				vectorIndexConfig = map[string]interface{}{
					"distance":               cfg.DistanceMetric,
					"efConstruction":         float64(cfg.EfConstruction),
					"maxConnections":         float64(cfg.MaxConnections),
					"cleanupIntervalSeconds": cfg.CleanupIntervalSeconds,
					"sq": map[string]interface{}{
						"enabled":       true,
						"trainingLimit": cfg.TrainingLimit,
					},
				}
			} else if cfg.RQ == "auto" {
				rqConfig := map[string]interface{}{
					"enabled": true,
					"bits":    cfg.RQBits,
				}
				if cfg.RescoreLimit > -1 {
					rqConfig["rescoreLimit"] = cfg.RescoreLimit
				}
				applyRQCentering(rqConfig, cfg.RQCentering, cfg.TrainingLimit)

				vectorIndexConfig = map[string]interface{}{
					"distance":               cfg.DistanceMetric,
					"efConstruction":         float64(cfg.EfConstruction),
					"maxConnections":         float64(cfg.MaxConnections),
					"cleanupIntervalSeconds": cfg.CleanupIntervalSeconds,
					"rq":                     rqConfig,
				}
			}
			vectorIndexConfig["multivector"] = map[string]interface{}{
				"enabled": true,
				"muvera": map[string]interface{}{
					"enabled":      cfg.MuveraEnabled,
					"ksim":         cfg.MuveraKSim,
					"dprojections": cfg.MuveraDProjections,
					"repetition":   cfg.MuveraRepetition,
				},
			}

			classObj.Vectors = map[string]collections.VectorConfig{
				"multivector": vectorConfigFor(cfg.IndexType, vectorIndexConfig),
			}
		} else {
			// the go client cannot create a legacy (unnamed) vector index
			classObj.Vectors = map[string]collections.VectorConfig{
				"default": vectorConfigFor(cfg.IndexType, vectorIndexConfig),
			}
		}
	}

	if cfg.ReplicationFactor > 1 {
		classObj.Replication = &collections.ReplicationConfig{Factor: cfg.ReplicationFactor}
	}

	_, err = client.Collections.Create(context.Background(), classObj)
	if err != nil {
		panic(err)
	}
	if cfg.AsyncReplicationEnabled {
		// not supported by the go client (yet)
		class := getClassJSON(cfg)
		class["replicationConfig"].(map[string]interface{})["asyncEnabled"] = true
		putClassJSON(cfg, class)
	}
	log.Info().Str("class", cfg.ClassName).Msg("Created class")
}

func deleteChunk(chunk *Batch, client *weaviate.Client, cfg *Config) {
	log.Debug().Int("vectors", len(chunk.Vectors)).Int("offset", chunk.Offset).Msg("Deleting chunk")
	for i := range chunk.Vectors {
		id := uuid.MustParse(uuidFromInt(i + chunk.Offset + cfg.Offset))
		err := client.Collections.Use(cfg.ClassName).Data.Delete(context.Background(), id)
		if err != nil {
			log.Fatal().Msgf("Error deleting object: %v", err)
		}
	}
}

func deleteUuidSlice(cfg *Config, client *weaviate.Client, slice []int) {
	log.Info().Int("length", len(slice)).Str("class", cfg.ClassName).Msg("Deleting objects to trigger tombstone operations")
	for _, i := range slice {
		err := client.Collections.Use(cfg.ClassName).Data.Delete(context.Background(), uuid.MustParse(uuidFromInt(i)))
		if err != nil {
			log.Fatal().Msgf("Error deleting object: %v", err)
		}
	}
	log.Info().Int("length", len(slice)).Str("class", cfg.ClassName).Msg("Completed deletes")
}

func deleteUuidRange(cfg *Config, client *weaviate.Client, start int, end int) {
	var slice []int
	for i := start; i < end; i++ {
		slice = append(slice, i)
	}
	deleteUuidSlice(cfg, client, slice)
}

func addTenantIfNeeded(cfg *Config, client *weaviate.Client) {
	if cfg.Tenant == "" {
		return
	}
	err := client.Collections.Use(cfg.ClassName).Tenants.Create(context.Background(), tenant.Tenant{Name: cfg.Tenant})
	if err != nil {
		log.Warn().Err(err).Msg("Error adding tenant, retrying in 1 second")
		time.Sleep(1 * time.Second)
		addTenantIfNeeded(cfg, client)
	}
}

// Update ef parameter on the Weaviate schema
func updateEf(ef int, cfg *Config, client *weaviate.Client) {
	classConfig := getClassJSON(cfg)
	vectorIndexConfig := vectorIndexConfigOf(cfg, classConfig)

	switch cfg.IndexType {
	case "hnsw":
		vectorIndexConfig["ef"] = ef
	case "flat":
		if bq, exists := vectorIndexConfig["bq"]; exists && cfg.BQ {
			bqConfig := bq.(map[string]interface{})
			bqConfig["rescoreLimit"] = ef
		} else if rq, exists := vectorIndexConfig["rq"]; exists {
			rqConfig := rq.(map[string]interface{})
			rqConfig["rescoreLimit"] = ef
		}
	case "dynamic":
		hnswConfig := vectorIndexConfig["hnsw"].(map[string]interface{})
		hnswConfig["ef"] = ef
		flatConfig := vectorIndexConfig["flat"].(map[string]interface{})
		if bq, exists := flatConfig["bq"]; exists && cfg.BQ {
			bqConfig := bq.(map[string]interface{})
			bqConfig["rescoreLimit"] = ef
		} else if rq, exists := flatConfig["rq"]; exists {
			rqConfig := rq.(map[string]interface{})
			rqConfig["rescoreLimit"] = ef
		}
	case "hfresh":
		vectorIndexConfig["searchProbe"] = ef
	case "postingedge":
		vectorIndexConfig["ef"] = ef
	}

	putClassJSON(cfg, classConfig)
}

// postingEdgeIndexConfig is the vectorIndexConfig of a postingedge class. An
// option the run did not set is left to Weaviate: efConstruction and
// maxPostingSizeKB go in only when their flags were given, constructionPostings
// only when it is above 0, since the flags'
// defaults are those of HNSW and HFresh, and rq.rescoreLimit only when it is
// not -1, which is automatic in the index as well.
func postingEdgeIndexConfig(cfg *Config) map[string]interface{} {
	rq := map[string]interface{}{
		"cacheMode": cfg.CacheMode,
	}
	if cfg.RescoreLimit > -1 {
		rq["rescoreLimit"] = cfg.RescoreLimit
	}
	config := map[string]interface{}{
		"distance": cfg.DistanceMetric,
		"rq":       rq,
	}
	if cfg.EfConstructionSet {
		config["efConstruction"] = cfg.EfConstruction
	}
	if cfg.MaxPostingSizeKBSet {
		config["maxPostingSizeKB"] = cfg.MaxPostingSizeKB
	}
	if cfg.ConstructionPostings > 0 {
		config["constructionPostings"] = cfg.ConstructionPostings
	}
	return config
}

// indexingProgress returns the queued vectors and INDEXING shards of className.
func indexingProgress(nodes []cluster.Node, className string) (queued int64, indexingShards int) {
	for _, n := range nodes {
		for _, s := range n.Shards {
			if s.Collection != className {
				continue
			}
			queued += s.VectorQueueLength
			if s.VectorIndexingStatus == "INDEXING" {
				indexingShards++
			}
		}
	}
	return queued, indexingShards
}

// waitReady blocks until the collection's queue is empty and no shard is INDEXING.
func waitReady(cfg *Config, client *weaviate.Client, indexStart time.Time, maxDuration time.Duration) time.Time {
	start := time.Now()
	current := time.Now()

	log.Info().Str("collection", cfg.ClassName).Msg("Waiting for queue to be empty")
	for polls := 0; current.Sub(start) < maxDuration; polls++ {
		nodes, err := client.Cluster.ListNodes(context.Background(), cluster.ListNodesOptions{Verbose: true})
		if err != nil {
			panic(err)
		}
		queued, indexing := indexingProgress(nodes, cfg.ClassName)
		if queued == 0 && indexing == 0 {
			log.Info().Stringer("duration", current.Sub(start)).Msg("Queue ready")
			log.Info().Stringer("duration", current.Sub(indexStart)).Msg("Total load and queue ready")
			return current
		}
		if polls%15 == 0 {
			log.Info().Int64("queued", queued).Int("indexingShards", indexing).Stringer("elapsed", current.Sub(start)).Msg("Still indexing")
		}
		time.Sleep(2 * time.Second)
		current = time.Now()
	}
	log.Fatal().Msgf("Queue wasn't ready in %s\n", maxDuration)
	return current
}

// Update ef parameter on the Weaviate schema
func enableCompression(cfg *Config, client *weaviate.Client, dimensions uint, compressionType CompressionType) {
	classConfig := getClassJSON(cfg)
	vectorIndexConfig := vectorIndexConfigOf(cfg, classConfig)

	var segments uint

	switch compressionType {
	case CompressionTypePQ:
		if dimensions%cfg.PQRatio != 0 {
			log.Fatal().Msgf("PQ ratio of %d and dimensions of %d incompatible", cfg.PQRatio, dimensions)
		}
		if !cfg.MuveraEnabled {
			segments = dimensions / cfg.PQRatio
		} else {
			segments = uint(math.Pow(2, float64(cfg.MuveraKSim))*float64(cfg.MuveraDProjections)*float64(cfg.MuveraRepetition)) / cfg.PQRatio
		}

		pqConfig := map[string]interface{}{
			"enabled":       true,
			"segments":      segments,
			"trainingLimit": cfg.TrainingLimit,
		}
		if cfg.RescoreLimit > -1 {
			pqConfig["rescoreLimit"] = cfg.RescoreLimit
		}
		vectorIndexConfig["pq"] = pqConfig
	case CompressionTypeSQ:
		sqConfig := map[string]interface{}{
			"enabled":       true,
			"trainingLimit": cfg.TrainingLimit,
		}
		if cfg.RescoreLimit > -1 {
			sqConfig["rescoreLimit"] = cfg.RescoreLimit
		}
		vectorIndexConfig["sq"] = sqConfig
	case CompressionTypeRQ:
		rqConfig := map[string]interface{}{
			"enabled": true,
			"bits":    cfg.RQBits,
		}
		if cfg.RescoreLimit > -1 {
			rqConfig["rescoreLimit"] = cfg.RescoreLimit
		}
		applyRQCentering(rqConfig, cfg.RQCentering, cfg.TrainingLimit)
		vectorIndexConfig["rq"] = rqConfig
	}

	putClassJSON(cfg, classConfig)
	switch compressionType {
	case CompressionTypePQ:
		log.Info().Uint("segments", segments).Uint("dimensions", dimensions).Msg("Enabled PQ. Waiting for shard ready.")
	case CompressionTypeSQ:
		log.Info().Msg("Enabled SQ. Waiting for shard ready.")
	}

	start := time.Now()

	for {
		time.Sleep(3 * time.Second)
		diff := time.Since(start)
		if diff.Minutes() > 50 {
			log.Fatal().Msgf("Shard still not ready after 50 minutes, exiting..\n")
		}
		shards, err := client.Collections.Use(cfg.ClassName).Config.ListShards(context.Background())
		if err != nil || len(shards) == 0 {
			log.Warn().Err(err).Msg("Error getting schema")
			continue
		}
		ready := true
		for _, shard := range shards {
			for _, status := range shard.PerNodeStatus {
				if status != "READY" {
					ready = false
				}
			}
		}
		if ready {
			break
		}
	}

	endTime := time.Now()
	switch compressionType {
	case CompressionTypePQ:
		log.Info().Stringer("duration", endTime.Sub(start)).Uint("segments", segments).Uint("dimensions", dimensions).Msg("PQ completed")
	case CompressionTypeSQ:
		log.Info().Stringer("duration", endTime.Sub(start)).Msg("SQ completed")
	case CompressionTypeRQ:
		log.Info().Stringer("duration", endTime.Sub(start)).Msg("RQ completed")
	}
}

func parseEfValues(s string) ([]int, error) {
	strs := strings.Split(s, ",")
	nums := make([]int, len(strs))
	for i, str := range strs {
		num, err := strconv.Atoi(str)
		if err != nil {
			return nil, fmt.Errorf("error converting efArray '%s' to integer: %v", str, err)
		}
		nums[i] = num
	}
	return nums, nil
}

func runQueries(cfg *Config, times IndexingTimes, testData [][]float32, neighbors [][]int, filters []int) {
	runID := strconv.FormatInt(time.Now().Unix(), 10)

	efCandidates, err := parseEfValues(cfg.EfArray)
	if err != nil {
		log.Fatal().Msgf("Error parsing efArray, expected commas separated format \"16,32,64\" but:%v\n", err)
	}

	// Read once at this point (after import and compaction delay) to get accurate memory stats
	memstats := &Memstats{}
	if !cfg.SkipMemoryStats {
		memstats, err = readMemoryMetrics(cfg)
		if err != nil {
			log.Warn().Err(err).Msg("Error reading memory stats")
			memstats = &Memstats{}
		}
	}

	client := createClient(cfg)
	os.Mkdir("./results", 0o755)

	iteration := 0
	for {
		shouldStop, waited := shouldStopRunQueries(iteration, cfg)
		times.BackgroundAfterQueries += waited
		if cfg.WaitForBackground && shouldStop {
			// todo
			break
		}

		iteration++
		iterationRunID := fmt.Sprintf("%d", iteration)
		isFinalIteration := !cfg.WaitForBackground || shouldStop

		benchmarkResultsMap := make([]map[string]interface{}, 0, len(efCandidates))
		for _, ef := range efCandidates {
			updateEf(ef, cfg, client)

			var result Results

			if cfg.QueryDuration > 0 {
				result = benchmarkANNDuration(*cfg, testData, neighbors, filters)
			} else {
				result = benchmarkANN(*cfg, testData, neighbors, filters)
			}

			if cfg.IndexType == "hnsw" || cfg.IndexType == "dynamic" || cfg.IndexType == "postingedge" {
				log.Info().Stringer("mean", result.Mean).Float64("qps", result.QueriesPerSecond).Float64("recall", result.Recall).Float64("ndcg", result.NDCG).Int("parallel", cfg.Parallel).Int("limit", cfg.Limit).Str("api", cfg.API).Int("ef", ef).Int("count", result.Total).Int("failed", result.Failed).Msg("Benchmark result")
			} else if cfg.IndexType == "hfresh" {
				log.Info().Stringer("mean", result.Mean).Float64("qps", result.QueriesPerSecond).Float64("recall", result.Recall).Float64("ndcg", result.NDCG).Int("parallel", cfg.Parallel).Int("limit", cfg.Limit).Str("api", cfg.API).Int("searchProbe", ef).Int("count", result.Total).Int("failed", result.Failed).Msg("Benchmark result")
			} else {
				log.Info().Stringer("mean", result.Mean).Float64("qps", result.QueriesPerSecond).Float64("recall", result.Recall).Float64("ndcg", result.NDCG).Int("parallel", cfg.Parallel).Int("limit", cfg.Limit).Str("api", cfg.API).Int("rescoreLimit", ef).Int("count", result.Total).Int("failed", result.Failed).Msg("Benchmark result")
			}

			dataset := filepath.Base(cfg.BenchmarkFile)

			var resultMap map[string]interface{}

			benchResult := ResultsJSONBenchmark{
				Api:                        cfg.API,
				EfConstruction:             cfg.EfConstruction,
				MaxConnections:             cfg.MaxConnections,
				Mean:                       result.Mean.Seconds(),
				P99Latency:                 result.Percentiles[len(result.Percentiles)-1].Seconds(),
				QueriesPerSecond:           result.QueriesPerSecond,
				Shards:                     cfg.Shards,
				Parallelization:            cfg.Parallel,
				Limit:                      cfg.Limit,
				ImportTime:                 times.Import().Seconds(),
				LoadTime:                   times.Load.Seconds(),
				QueueReadyTime:             times.QueueReady.Seconds(),
				BackgroundTime:             times.Background.Seconds(),
				TotalIndexingTime:          times.Total().Seconds(),
				BackgroundAfterQueriesTime: times.BackgroundAfterQueries.Seconds(),
				RunID:                      runID,
				IterationRunID:             iterationRunID,
				Dataset:                    dataset,
				NDCG:                       result.NDCG,
				Recall:                     result.Recall,
				HeapAllocBytes:             memstats.HeapAllocBytes,
				HeapInuseBytes:             memstats.HeapInuseBytes,
				HeapSysBytes:               memstats.HeapSysBytes,
				Timestamp:                  time.Now().Format(time.RFC3339),
			}
			switch cfg.IndexType {
			case "flat":
				benchResult.RescoreLimit = ef
			case "hnsw", "dynamic", "postingedge":
				benchResult.Ef = ef
			case "hfresh":
				benchResult.SearchProbe = ef
			}

			jsonData, err := json.Marshal(benchResult)
			if err != nil {
				log.Fatal().Msgf("Error converting result to json")
			}

			if err := json.Unmarshal(jsonData, &resultMap); err != nil {
				log.Fatal().Msgf("Error converting json to map")
			}

			if cfg.LabelMap != nil {
				for key, value := range cfg.LabelMap {
					resultMap[key] = value
				}
			}

			if isFinalIteration {
				resultMap["finalIteration"] = true
			}

			benchmarkResultsMap = append(benchmarkResultsMap, resultMap)

		}

		data, err := json.MarshalIndent(benchmarkResultsMap, "", "    ")
		if err != nil {
			log.Fatal().Msgf("Error marshaling benchmark results: %v", err)
		}

		err = os.WriteFile(fmt.Sprintf("./results/%s.json", runID), data, 0o644)
		if err != nil {
			log.Fatal().Msgf("Error writing benchmark results to file: %v", err)
		}

		if !cfg.WaitForBackground {
			break
		}

	}
}

// shouldStopRunQueries reports whether the query sweeps can stop, and how long
// it waited for background work the last sweep started.
func shouldStopRunQueries(iteration int, cfg *Config) (bool, time.Duration) {
	if cfg.IndexType != "hfresh" && cfg.IndexType != "postingedge" {
		return true, 0
	}
	if iteration == 0 { // we want to trigger merge operations
		return false, 0
	}
	start := time.Now()

	metrics, err := readHFreshMetrics(cfg)
	if err != nil {
		log.Warn().Err(err).Msg("Failed to read HFresh pending operations metrics")
		return false, 0
	}

	if metrics.done() {
		log.Info().Int("iteration", iteration).Msg("All HFresh background operations complete")
		return true, 0
	}

	secs := 30

	for {
		metrics, err := readHFreshMetrics(cfg)
		if err != nil {
			log.Warn().Err(err).Msg("Failed to read HFresh pending operations metrics")
			return false, time.Since(start)
		}

		log.Info().Stringer("checkAgainIn", time.Duration(secs)*time.Second).Int("iteration", iteration).Int("pendingSplitOperations", metrics.PendingSplitOperations).Int("pendingMergeOperations", metrics.PendingMergeOperations).Int("pendingReassignOperations", metrics.PendingReassignOperations).Int("pendingHealOperations", metrics.PendingHealOperations).Int("pendingQueuedVectors", metrics.PendingQueuedVectors).Msg("HFresh background operations still running")
		if metrics.done() {
			break
		}
		time.Sleep(time.Duration(secs) * time.Second)
	}

	return false, time.Since(start)
}

var annBenchmarkCommand = &cobra.Command{
	Use:   "ann-benchmark",
	Short: "Benchmark ANN Benchmark style datasets",
	Long:  `Run a gRPC benchmark on an hdf5 file in the format of ann-benchmarks.com`,
	Run: func(cmd *cobra.Command, args []string) {
		cfg := globalConfig
		cfg.Mode = "ann-benchmark"
		cfg.EfConstructionSet = cmd.Flags().Changed("efConstruction")
		cfg.MaxPostingSizeKBSet = cmd.Flags().Changed("maxPostingSizeKB")

		if err := cfg.Validate(); err != nil {
			fatal(err)
		}

		cfg.parseLabels()

		memoryMonitor := NewMemoryMonitor(&cfg)
		memoryMonitor.Start()
		defer memoryMonitor.Stop()

		var dataset Dataset
		if len(cfg.DatasetRepo) > 0 {
			dataset = NewParquetDataset(cfg.DatasetRepo, cfg.Dataset, cfg.MultiVectorDimensions, cfg.Filter)
			// dataset = NewParquetDataset("tobias-weaviate/ann-datasets", "dbpedia-openai-ada002-1536-float32-angular-100k", cfg.MultiVectorDimensions, cfg.Filter)
		} else {
			dataset = NewHdf5Dataset(cfg.BenchmarkFile, cfg.MultiVectorDimensions, cfg.Filter)
		}
		defer dataset.Close()

		if cfg.FilterCatalog != "" {
			h5, ok := dataset.(*Hdf5Dataset)
			if !ok {
				log.Fatal().Msgf("--filterCatalog requires an hdf5 dataset")
			}
			cfg.catalog = loadFilterCatalog(cfg.FilterCatalog, h5, !cfg.QueryOnly)
		}

		client := createClient(&cfg)

		var times IndexingTimes

		if !cfg.QueryOnly {

			if !cfg.ExistingSchema {
				createSchema(&cfg, client)
			}

			log.Info().Str("index", cfg.IndexType).Int("efC", cfg.EfConstruction).Int("m", cfg.MaxConnections).Int("shards", cfg.Shards).Str("distance", cfg.DistanceMetric).Str("dataset", cfg.BenchmarkFile).Msg("Starting import")

			if cfg.NumTenants > 0 {
				times = loadANNBenchmarksDataMultiTenant(dataset, &cfg, client)
			} else {
				times = loadANNBenchmarksData(dataset, &cfg, client, uint(cfg.TrainRows))
			}

			sleepDuration := time.Duration(cfg.QueryDelaySeconds) * time.Second
			log.Info().Stringer("duration", sleepDuration).Msg("Waiting to allow for compaction etc")
			time.Sleep(sleepDuration)
		}

		log.Info().Str("index", cfg.IndexType).Int("efC", cfg.EfConstruction).Int("m", cfg.MaxConnections).Int("shards", cfg.Shards).Str("distance", cfg.DistanceMetric).Str("dataset", cfg.BenchmarkFile).Msg("Benchmark configuration")

		if cfg.SkipQuery {
			return
		}

		var neighbors [][]int
		var testData [][]float32
		var testFilters []int
		if cfg.catalog != nil {
			if cfg.FilterSelect == "" {
				log.Fatal().Msgf("--filterCatalog queries need --filterSelect (or --skipQuery)")
			}
			testData, neighbors, cfg.catalogQueryFilters = cfg.catalog.selectQueries(cfg.FilterSelect, dataset.(*Hdf5Dataset))
			cfg.LabelMap["filter_select"] = cfg.FilterSelect
		} else {
			neighbors = dataset.Neighbors()
			testData = dataset.TestVectors()
			testFilters = dataset.TestFilters()
		}

		runQueries(&cfg, times, testData, neighbors, testFilters)

		if cfg.performUpdates() {

			totalRowCount := dataset.NumTrainVectors()
			updateRowCount := uint(math.Floor(float64(totalRowCount) * cfg.UpdatePercentage))

			log.Info().Int("iterations", cfg.UpdateIterations).Msg("Performing update iterations")

			for i := 0; i < cfg.UpdateIterations; i++ {

				startTime := time.Now()

				if cfg.UpdateRandomized {
					loadTrainData(dataset, &cfg, 0, 0, float32(cfg.UpdatePercentage))
				} else {
					deleteUuidRange(&cfg, client, 0, int(updateRowCount))
					loadTrainData(dataset, &cfg, 0, updateRowCount, 0)
				}

				log.Info().Stringer("duration", time.Since(startTime)).Msg("Total delete and update time")

				if !cfg.SkipTombstonesEmpty {
					err := waitTombstonesEmpty(&cfg)
					if err != nil {
						log.Fatal().Msgf("Error waiting for tombstones to be empty: %v", err)
					}
				}
				if !cfg.SkipAsyncReady {
					startTime := time.Now()
					waitReady(&cfg, client, startTime, 30*time.Minute)
				}

				runQueries(&cfg, times, testData, neighbors, testFilters)

			}

		}
	},
}

func initAnnBenchmark() {
	rootCmd.AddCommand(annBenchmarkCommand)

	numCPU := runtime.NumCPU()

	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.Labels,
		"labels", "", "Labels of format key1=value1,key2=value2,...")
	annBenchmarkCommand.PersistentFlags().StringVarP(&globalConfig.BenchmarkFile,
		"vectors", "v", "", "Path to the hdf5 file containing the vectors")
	annBenchmarkCommand.PersistentFlags().StringVarP(&globalConfig.ClassName,
		"className", "c", "Vector", "Class name for testing")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.NamedVector,
		"namedVector", "", "Named vector")
	annBenchmarkCommand.PersistentFlags().StringVarP(&globalConfig.DistanceMetric,
		"distance", "d", "", "Set distance metric (mandatory)")
	annBenchmarkCommand.PersistentFlags().BoolVarP(&globalConfig.QueryOnly,
		"query", "q", false, "Do not import data and only run query tests")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.QueryDuration,
		"queryDuration", 0, "Instead of querying the test dataset once, query for the specified duration in seconds (default 0)")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.BQ,
		"bq", false, "Set BQ")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.PayloadBytes,
		"payloadBytes", 0, "Attach an incompressible text property of approximately this many bytes to every object, to simulate non-vector data (default 0)")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.Cache,
		"cache", false, "Set cache")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.WaitForBackground,
		"waitForBackground", false, "hfresh and postingedge: after the queue is ready, wait until no background operation is pending "+
			"(vector_index_pending_background_operations: analyze/split/merge/reassign, heal) and report it as backgroundTime; "+
			"then repeat the query sweeps until the sweeps start no more background work")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.RescoreLimit,
		"rescoreLimit", -1, "Rescore limit. If not set, it will be set by Weaviate automatically when rescoring is enabled")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.PQ,
		"pq", "disabled", "Set PQ (disabled, auto, or enabled) (default disabled)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.SQ,
		"sq", "disabled", "Set SQ (disabled, auto, or enabled) (default disabled)")
	annBenchmarkCommand.PersistentFlags().UintVar(&globalConfig.PQRatio,
		"pqRatio", 4, "Set PQ segments = dimensions / ratio (must divide evenly default 4)")
	annBenchmarkCommand.PersistentFlags().UintVar(&globalConfig.PQSegments,
		"pqSegments", 256, "Set PQ segments")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.RQ,
		"rq", "disabled", "Set RQ (disabled, auto, or enabled) (default disabled)")
	annBenchmarkCommand.PersistentFlags().UintVar(&globalConfig.RQBits,
		"rqBits", 8, "Set RQ bits: 1, 4 or 8; 4 requires indexType hnsw (default 8)")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.RQCentering,
		"rqCentering", false, "Enable RQ centering (requires rqBits=4)")
	annBenchmarkCommand.PersistentFlags().IntVarP(&globalConfig.MultiVectorDimensions,
		"multiVector", "m", 0, "Enable multi-dimensional vectors with the specified number of dimensions")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.MuveraEnabled,
		"muveraEnabled", false, "Enable muvera")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.MuveraKSim,
		"muveraKSim", 4, "Set muvera ksim parameter")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.MuveraDProjections,
		"muveraDProjections", 16, "Set muvera dprojections parameter")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.MuveraRepetition,
		"muveraRepetition", 20, "Set muvera repetition parameter")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.SkipQuery,
		"skipQuery", false, "Only import data and skip query tests")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.SkipAsyncReady,
		"skipAsyncReady", false, "Skip async ready (default false)")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.SkipMemoryStats,
		"skipMemoryStats", false, "Skip memory stats (default false)")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.SkipTombstonesEmpty,
		"skipTombstonesEmpty", false, "Skip waiting for tombstone to be empty after update (default false)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.TrainingLimit,
		"trainingLimit", 0, "Set compression trainingLimit (default 10000 for 4-bit RQ, 100000 otherwise)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.EfConstruction,
		"efConstruction", 256, "Set Weaviate efConstruction parameter (default 256)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.EfArray,
		"efArray", "16,24,32,48,64,96,128,256,512", "Array of ef parameters as comma separated list")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.IndexType,
		"indexType", "hnsw", "Index type (hnsw, flat, hfresh or postingedge)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.MaxConnections,
		"maxConnections", 16, "Set Weaviate efConstruction parameter (default 16)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.CacheSize,
		"cacheSize", 0, "Set vectorCacheMaxObjects in vectorIndexConfig (0 means use Weaviate default)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.Shards,
		"shards", 1, "Set number of Weaviate shards")
	annBenchmarkCommand.PersistentFlags().IntVarP(&globalConfig.BatchSize,
		"batchSize", "b", 1000, "Batch size for insert operations")
	annBenchmarkCommand.PersistentFlags().IntVarP(&globalConfig.Parallel,
		"parallel", "p", numCPU, "Set the number of parallel threads which send queries")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.ExistingSchema,
		"existingSchema", false, "Leave the schema as-is (default false)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.NumTenants,
		"numTenants", 0, "Number of tenants to use (default 0)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.StartTenantNum,
		"startTenant", 0, "Tenant # to start at if using multiple tenants (default 0)")
	annBenchmarkCommand.PersistentFlags().StringVarP(&globalConfig.API,
		"api", "a", "grpc", "The API to use on benchmarks")
	annBenchmarkCommand.PersistentFlags().StringVarP(&globalConfig.Origin,
		"grpcOrigin", "u", "localhost:50051", "The gRPC origin that Weaviate is running at")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.HttpOrigin,
		"httpOrigin", "localhost:8080", "The http origin for Weaviate (only used if grpc enabled)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.HttpScheme,
		"httpScheme", "http", "The http scheme (http or https)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.MetricsEndpoint,
		"metricsEndpoint", "http://localhost:2112/metrics", "The metrics endpoint for Weaviate(default http://localhost:2112/metrics)")
	annBenchmarkCommand.PersistentFlags().StringVarP(&globalConfig.OutputFormat,
		"format", "f", "text", "Output format, one of [text, json]")
	annBenchmarkCommand.PersistentFlags().IntVarP(&globalConfig.Limit,
		"limit", "l", 10, "Set the query limit / k (default 10)")
	annBenchmarkCommand.PersistentFlags().Float64Var(&globalConfig.UpdatePercentage,
		"updatePercentage", 0.0, "After loading the dataset, update the specified percentage of vectors")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.UpdateRandomized,
		"updateRandomized", false, "Whether to randomize which vectors are updated (default false)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.UpdateIterations,
		"updateIterations", 1, "Number of iterations to update the dataset if updatePercentage is set")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.CleanupIntervalSeconds,
		"cleanupIntervalSeconds", 300, "HNSW cleanup interval seconds (default 300)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.QueryDelaySeconds,
		"queryDelaySeconds", 30, "How long to wait before querying (default 30)")
	annBenchmarkCommand.PersistentFlags().DurationVar(&globalConfig.QueueTimeout,
		"queueTimeout", 4*time.Hour, "How long to wait after the import for the indexing queue to empty before giving up")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.Offset,
		"offset", 0, "Offset for uuids (useful to load the same dataset multiple times)")
	annBenchmarkCommand.PersistentFlags().StringVarP(&globalConfig.OutputFile,
		"output", "o", "", "Filename for an output file. If none provided, output to stdout only")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.DynamicThreshold,
		"dynamicThreshold", 10_000, "Threshold to trigger the update in the dynamic index (default 10 000)")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.Filter,
		"filter", false, "Whether to use filtering for the dataset (default false)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.FlatSearchCutoff,
		"flatSearchCutoff", 40000, "Flat search cut off (default 40 000)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.FilterCatalog,
		"filterCatalog", "", "Path to a filter-catalog manifest JSON; imports one boolean property per catalog filter (see filter_catalog.go)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.FilterSelect,
		"filterSelect", "", "Catalog filter(s) to query: global:<name> or per_query:<name-suffix>")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.TrainRows,
		"trainRows", 0, "Import only the first N train rows (0 = all)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.FilterStrategy,
		"filterStrategy", "sweeping", "Use a different filter strategy (options are sweeping or acorn)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.ReplicationFactor,
		"replicationFactor", 1, "Replication factor (default 1)")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.AsyncReplicationEnabled,
		"asyncReplicationEnabled", false, "Enable asynchronous replication (default false)")
	annBenchmarkCommand.PersistentFlags().BoolVar(&globalConfig.MemoryMonitoringEnabled,
		"memoryMonitoringEnabled", false, "Enable continuous memory monitoring (default false)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.MemoryMonitoringInterval,
		"memoryMonitoringInterval", 5, "Memory monitoring interval in seconds (default 5)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.MemoryMonitoringFile,
		"memoryMonitoringFile", "", "Memory monitoring output file name (default: memory_metrics_<timestamp>.json)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.DatasetRepo,
		"datasetRepo", "", "Hugging Face dataset repo e.g. weaviate/ann-datasets")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.Dataset,
		"dataset", "", "Dataset name e.g. dbpedia-openai-ada002-1536-float32-angular-100k")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.MaxPostingSizeKB,
		"maxPostingSizeKB", 48, "Max posting size for HFresh index (default 48); a postingedge index takes it only when given, and is automatic otherwise")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.Replicas,
		"replicas", 4, "Number of replicas for HFresh index (default 4)")
	annBenchmarkCommand.PersistentFlags().Float64Var(&globalConfig.RngFactor,
		"rngFactor", 10.0, "RNG factor for HFresh index (default 10.0)")
	annBenchmarkCommand.PersistentFlags().StringVar(&globalConfig.CacheMode,
		"cacheMode", "routing", "rq.cacheMode of a postingedge index: routing (the codes the postings are ranked by stay in memory) or none (no code in memory)")
	annBenchmarkCommand.PersistentFlags().IntVar(&globalConfig.ConstructionPostings,
		"constructionPostings", 0, "constructionPostings of a postingedge index: postings a block of the healing crosses at once, 2 to 32 (0 = Weaviate's default)")
}

func benchmarkANN(cfg Config, queries Queries, neighbors Neighbors, filters []int) Results {
	cfg.Queries = len(queries)

	i := 0
	return benchmark(cfg, func(className string) QueryWithNeighbors {
		defer func() { i++ }()

		tenant := ""
		if cfg.NumTenants > 0 {
			tenant = fmt.Sprint(rand.Intn(cfg.NumTenants))
		}
		filter := -1
		if cfg.Filter {
			filter = filters[i]
		}
		if cfg.catalogQueryFilters != nil {
			return QueryWithNeighbors{
				Query:     nearVectorQueryGrpcCatalog(&cfg, queries[i], tenant, cfg.catalogQueryFilters[i]),
				Neighbors: neighbors[i],
			}
		}

		return QueryWithNeighbors{
			Query:     nearVectorQueryGrpc(&cfg, queries[i], tenant, filter),
			Neighbors: neighbors[i],
		}
	})
}

type Number interface {
	constraints.Float | constraints.Integer
}

func median[T Number](data []T) float64 {
	dataCopy := make([]T, len(data))
	copy(dataCopy, data)

	slices.Sort(dataCopy)

	var median float64
	l := len(dataCopy)
	if l == 0 {
		return 0
	} else if l%2 == 0 {
		median = float64((dataCopy[l/2-1] + dataCopy[l/2]) / 2.0)
	} else {
		median = float64(dataCopy[l/2])
	}

	return median
}

type sampledResults struct {
	Min              []time.Duration
	Max              []time.Duration
	Mean             []time.Duration
	Took             []time.Duration
	QueriesPerSecond []float64
	Recall           []float64
	NDCG             []float64
	Results          []Results
}

func benchmarkANNDuration(cfg Config, queries Queries, neighbors Neighbors, filters []int) Results {
	cfg.Queries = len(queries)

	var samples sampledResults

	startTime := time.Now()

	var results Results

	for time.Since(startTime) < time.Duration(cfg.QueryDuration)*time.Second {
		results = benchmarkANN(cfg, queries, neighbors, filters)
		samples.Min = append(samples.Min, results.Min)
		samples.Max = append(samples.Max, results.Max)
		samples.Mean = append(samples.Mean, results.Mean)
		samples.Took = append(samples.Took, results.Took)
		samples.QueriesPerSecond = append(samples.QueriesPerSecond, results.QueriesPerSecond)
		samples.NDCG = append(samples.NDCG, results.NDCG)
		samples.Recall = append(samples.Recall, results.Recall)
		samples.Results = append(samples.Results, results)
	}

	var medianResult Results

	medianResult.Min = time.Duration(median(samples.Min))
	medianResult.Max = time.Duration(median(samples.Max))
	medianResult.Mean = time.Duration(median(samples.Mean))
	medianResult.Took = time.Duration(median(samples.Took))
	medianResult.QueriesPerSecond = median(samples.QueriesPerSecond)
	medianResult.Percentiles = results.Percentiles
	medianResult.PercentilesLabels = results.PercentilesLabels
	medianResult.Total = results.Total
	medianResult.Successful = results.Successful
	medianResult.Failed = results.Failed
	medianResult.Parallelization = cfg.Parallel
	medianResult.Recall = median(samples.Recall)
	medianResult.NDCG = median(samples.NDCG)

	return medianResult
}
