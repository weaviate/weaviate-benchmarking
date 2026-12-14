package cmd

import (
	"os"
	"strings"
	"time"

	"github.com/pkg/errors"
)

type Config struct {
	Mode                     string
	Origin                   string
	Queries                  int
	QueriesFile              string
	Parallel                 int
	Limit                    int
	ClassName                string
	NamedVector              string
	IndexType                string
	ReplicationFactor        int
	API                      string
	HttpAuth                 string
	Dimensions               int
	MultiVectorDimensions    int
	MuveraEnabled            bool
	MuveraKSim               int
	MuveraDProjections       int
	MuveraRepetition         int
	DB                       string
	WhereFilter              string
	OutputFormat             string
	OutputFile               string
	BenchmarkFile            string
	BatchSize                int
	Shards                   int
	DistanceMetric           string
	MaxConnections           int
	CacheSize                int
	Labels                   string
	LabelMap                 map[string]string
	EfConstruction           int
	EfArray                  string
	QueryOnly                bool
	QueryDuration            int
	BQ                       bool
	Cache                    bool
	RescoreLimit             int
	PQ                       string
	SQ                       string
	RQ                       string
	RQBits                   uint
	RQCentering              bool
	SkipQuery                bool
	SkipAsyncReady           bool
	SkipTombstonesEmpty      bool
	SkipMemoryStats          bool
	WaitForBackground        bool
	PQRatio                  uint
	PQSegments               uint
	TrainingLimit            int
	Tenant                   string
	StartTenantNum           int
	NumTenants               int
	ExistingSchema           bool
	MetricsEndpoint          string
	HttpOrigin               string
	HttpScheme               string
	UpdatePercentage         float64
	UpdateRandomized         bool
	UpdateIterations         int
	Offset                   int
	CleanupIntervalSeconds   int
	QueryDelaySeconds        int
	QueueTimeout             time.Duration
	DynamicThreshold         int
	Filter                   bool
	FlatSearchCutoff         int
	FilterStrategy           string
	AsyncReplicationEnabled  bool
	MemoryMonitoringEnabled  bool
	MemoryMonitoringInterval int
	MemoryMonitoringFile     string
	DatasetRepo              string
	Dataset                  string
	MaxPostingSizeKB         int
	Replicas                 int
	RngFactor                float64
	CacheMode                string // rq.cacheMode of a postingedge index: routing or none
	// ConstructionPostings is the constructionPostings of a postingedge
	// index: how many postings a block of its healing crosses at once. 0
	// leaves it to Weaviate's default.
	ConstructionPostings int
	// EfConstructionSet and MaxPostingSizeKBSet tell whether those flags were
	// given. The defaults of the flags are HNSW's and HFresh's; a postingedge
	// class takes Weaviate's own when they were not.
	EfConstructionSet   bool
	MaxPostingSizeKBSet bool
	PayloadBytes        int
	FilterCatalog       string // path to a filter-catalog manifest (see filter_catalog.go)
	FilterSelect        string // which catalog filter(s) to query
	TrainRows           int    // import only the first N train rows (0 = all)

	catalog             *filterCatalog
	catalogQueryFilters []*catalogFilter
}

func (c *Config) Validate() error {
	if err := c.validateCommon(); err != nil {
		return err
	}

	// validate specific
	switch c.Mode {
	case "random-vectors":
		return c.validateRandomVectors()
	case "random-text":
		return c.validateRandomText()
	case "dataset":
		return c.validateDataset()
	case "ann-benchmark":
		return c.validateANN()
	default:
		return errors.Errorf("unrecognized mode %q", c.Mode)
	}
}

func (c *Config) performUpdates() bool {
	return c.UpdatePercentage > 0 && c.UpdatePercentage <= 1 && c.UpdateIterations > 0
}

func (c *Config) validateCommon() error {
	if c.Origin == "" {
		return errors.Errorf("origin must be set")
	}

	if c.QueueTimeout < 0 {
		return errors.Errorf("queueTimeout must not be negative, got %s", c.QueueTimeout)
	}

	// Match the name Weaviate stores (first letter uppercased).
	c.ClassName = canonicalClassName(c.ClassName)

	switch c.API {
	case "graphql", "grpc":
	default:
		return errors.Errorf("unsupported API %q", c.API)
	}

	switch c.OutputFormat {
	case "text", "":
		c.OutputFormat = "text"
	case "json":
	default:
		return errors.Errorf("unsupported output format %q, must be one of [text, json]",
			c.OutputFormat)

	}

	httpAuth, httpAuthPresent := os.LookupEnv("HTTP_AUTH")
	if httpAuthPresent {
		c.HttpAuth = httpAuth
	}

	if c.API == "grpc" && c.WhereFilter != "" {
		return errors.Errorf("where parameter is not yet supported on grpc")
	}

	return nil
}

func (c Config) validateRandomText() error {
	return nil
}

func (c Config) validateRandomVectors() error {
	return nil
}

func (c Config) validateDataset() error {
	if c.QueriesFile == "" {
		return errors.Errorf("a queries input file must be provided")
	}

	return nil
}

func (c *Config) parseLabels() {
	result := make(map[string]string)
	pairs := strings.Split(c.Labels, ",")

	for _, pair := range pairs {
		kv := strings.SplitN(pair, "=", 2) // SplitN to make sure we only split on the first "="
		if len(kv) == 2 {
			result[kv[0]] = kv[1]
		}
	}

	c.LabelMap = result
}

func (c *Config) validateANN() error {
	if c.BenchmarkFile == "" && c.DatasetRepo == "" {
		return errors.Errorf("a vector benchmark file or a dataset repository and dataset must be provided")
	}

	if c.BenchmarkFile == "" && !(c.DatasetRepo != "" && c.Dataset != "") {
		return errors.Errorf("if a vector benchmark file is not provided both a dataset repo and a dataset must be provided")
	}

	if c.API != "grpc" {
		return errors.Errorf("only grpc is supported for ann-benchmark")
	}

	if c.DistanceMetric == "" {
		return errors.Errorf("distance metric must be set")
	}

	if c.RQ != "disabled" {
		switch c.RQBits {
		case 1, 4, 8:
		default:
			return errors.Errorf("rqBits must be 1, 4 or 8, got %d", c.RQBits)
		}
		if c.RQBits == 4 && c.IndexType != "hnsw" {
			return errors.Errorf("rqBits=4 is only supported with indexType hnsw, got %q", c.IndexType)
		}
		if c.RQCentering && c.RQBits != 4 {
			return errors.Errorf("rqCentering requires rqBits=4, got %d", c.RQBits)
		}
	}

	if c.IndexType == "postingedge" {
		if err := c.validatePostingEdge(); err != nil {
			return err
		}
	}

	if err := c.validateFilterCatalog(); err != nil {
		return err
	}

	if c.TrainingLimit == 0 {
		if c.RQ != "disabled" && c.RQBits == 4 {
			c.TrainingLimit = 10000
		} else {
			c.TrainingLimit = 100000
		}
	}

	return nil
}

// validatePostingEdge checks the options of a postingedge index. Its codes are
// always its own 1-bit RQ, so the compression flags of the other indexes do not
// apply; what is left is rq.rescoreLimit (--rescoreLimit) and rq.cacheMode
// (--cacheMode). Its first version only supports cosine and a single vector.
func (c *Config) validatePostingEdge() error {
	if c.DistanceMetric != "cosine" {
		return errors.Errorf("indexType postingedge only supports distance cosine, got %q", c.DistanceMetric)
	}
	if c.PQ != "disabled" || c.BQ || c.SQ != "disabled" || c.RQ != "disabled" {
		return errors.Errorf("indexType postingedge always uses its own 1-bit RQ codes: " +
			"leave --pq, --bq, --sq and --rq unset, and use --rescoreLimit and --cacheMode")
	}
	if c.MultiVectorDimensions > 0 {
		return errors.Errorf("indexType postingedge does not support multi-vectors")
	}
	switch c.CacheMode {
	case "routing", "none":
	default:
		return errors.Errorf("cacheMode must be routing or none, got %q", c.CacheMode)
	}
	if c.ConstructionPostings != 0 && (c.ConstructionPostings < 2 || c.ConstructionPostings > 32) {
		return errors.Errorf("constructionPostings must be between 2 and 32 (or 0 for Weaviate's default), got %d", c.ConstructionPostings)
	}
	return nil
}

// canonicalClassName mirrors Weaviate's schema.UppercaseClassName.
func canonicalClassName(name string) string {
	if ns, cls, ok := strings.Cut(name, ":"); ok {
		return ns + ":" + uppercaseFirst(cls)
	}
	return uppercaseFirst(name)
}

func uppercaseFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
