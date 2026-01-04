package proxyconfig

import (
	"fmt"
	"os"

	"github.com/prometheus/exporter-toolkit/web"
	"github.com/prometheus/prometheus/config"
	yaml "gopkg.in/yaml.v2"

	"github.com/jacksontj/promxy/pkg/servergroup"
)

// DefaultPromxyConfig is the default promxy config that the config file
// is loaded into
var DefaultPromxyConfig = PromxyConfig{}

// ConfigFromFile loads a config file at path
func ConfigFromFile(path string) (*Config, error) {
	// load the config file
	cfg := &Config{
		PromConfig:   config.DefaultConfig,
		PromxyConfig: DefaultPromxyConfig,
	}
	configBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("error loading config: %v", err)
	}
	err = yaml.Unmarshal([]byte(configBytes), &cfg)
	if err != nil {
		return nil, fmt.Errorf("error unmarshaling config: %v", err)
	}

	return cfg, nil
}

// Config is the entire config file. This includes both the Prometheus Config
// as well as the Promxy config. This is done by "inline-ing" the promxy
// config into the prometheus config under the "promxy" key
type Config struct {
	// Prometheus configs -- this includes configurations for
	// recording rules, alerting rules, etc.
	PromConfig config.Config `yaml:",inline"`

	// Promxy specific configuration -- under its own namespace
	PromxyConfig `yaml:"promxy"`

	WebConfig web.TLSStruct `yaml:"tls_server_config"`
}

func (c *Config) String() string {
	b, err := yaml.Marshal(c)
	if err != nil {
		return fmt.Sprintf("<error creating config string: %s>", err)
	}
	return string(b)
}

// PromxyConfig is the configuration for Promxy itself
type PromxyConfig struct {
	// Config for each of the server groups promxy is configured to aggregate
	ServerGroups []*servergroup.Config `yaml:"server_groups"`

	// QueryLimits contains configuration for limiting query resource usage
	QueryLimits QueryLimitsConfig `yaml:"query_limits"`
}

// QueryLimitsConfig contains settings to limit query resource usage and prevent
// memory exhaustion from problematic queries
type QueryLimitsConfig struct {
	// MaxSeries limits the maximum number of series a single query can return.
	// Queries returning more series than this limit will be rejected with an error.
	// Default: 0 (no limit)
	MaxSeries int `yaml:"max_series"`

	// MaxSamplesPerSeries limits the maximum number of samples per series.
	// This helps prevent queries with very long time ranges from consuming too much memory.
	// Default: 0 (no limit)
	MaxSamplesPerSeries int `yaml:"max_samples_per_series"`

	// MaxLabelValues limits the maximum number of label values returned by label_values queries.
	// Default: 0 (no limit)
	MaxLabelValues int `yaml:"max_label_values"`

	// MaxLabelNames limits the maximum number of label names returned by label_names queries.
	// Default: 0 (no limit)
	MaxLabelNames int `yaml:"max_label_names"`

	// MaxConcurrentUpstreams limits how many upstream servers can be queried concurrently
	// for a single request. This helps control memory usage when there are many server groups.
	// Default: 0 (no limit - query all upstreams concurrently)
	MaxConcurrentUpstreams int `yaml:"max_concurrent_upstreams"`

	// MaxResponseSizeBytes limits the maximum size of aggregated response data in bytes.
	// This is an estimate based on series count and sample count. Queries exceeding this
	// limit will be rejected with an error.
	// Default: 0 (no limit)
	MaxResponseSizeBytes int64 `yaml:"max_response_size_bytes"`
}
