package sampler

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
)

// Config controls the listener, the upstream collector, and the tail
// sampling window.
type Config struct {
	Listen         string       `json:"listen"`
	Upstream       string       `json:"upstream"`
	DecisionWaitMs int64        `json:"decision_wait_ms"`
	MaxTraces      int          `json:"max_traces"`
	Policy         PolicyConfig `json:"policy"`
}

// DefaultConfig returns sane defaults; the upstream URL still has to be
// supplied by the caller or the config file.
func DefaultConfig() Config {
	return Config{
		Listen:         ":4318",
		DecisionWaitMs: 2000,
		MaxTraces:      50000,
		Policy: PolicyConfig{
			KeepErrors:    true,
			SamplePercent: 100,
		},
	}
}

// LoadConfig reads a JSON config file on top of DefaultConfig.
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read %s: %w", path, err)
	}
	cfg := DefaultConfig()
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks every field before the proxy starts serving.
func (c Config) Validate() error {
	if c.Listen == "" {
		return errors.New("listen must not be empty")
	}
	if c.Upstream == "" {
		return errors.New("upstream must not be empty")
	}
	u, err := url.Parse(c.Upstream)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("upstream %q must be an absolute http or https URL", c.Upstream)
	}
	if c.DecisionWaitMs <= 0 {
		return errors.New("decision_wait_ms must be greater than zero")
	}
	if c.MaxTraces <= 0 {
		return errors.New("max_traces must be greater than zero")
	}
	if c.Policy.MinDurationMs < 0 {
		return errors.New("policy.min_duration_ms must not be negative")
	}
	if c.Policy.SamplePercent < 0 || c.Policy.SamplePercent > 100 {
		return errors.New("policy.sample_percent must be between 0 and 100")
	}
	return nil
}
