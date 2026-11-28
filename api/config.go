package api

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"podweave/model"
	"podweave/queue"
	"podweave/state"
)

type Config struct {
	APIVersion          string         `json:"apiVersion"`
	Listen              string         `json:"listen"`
	StateDirectory      string         `json:"stateDirectory"`
	EventRetention      int            `json:"eventRetention"`
	SchedulerIntervalMS int            `json:"schedulerIntervalMs"`
	DefaultSlots        int            `json:"defaultSlots"`
	NamespaceSlots      map[string]int `json:"namespaceSlots,omitempty"`
	Resources           []string       `json:"resources,omitempty"`
	ClaimLeaseMS        int            `json:"claimLeaseMs"`
	QueueBackoffMS      int            `json:"queueBackoffMs"`
	QueueMaxBackoffMS   int            `json:"queueMaxBackoffMs"`
}

func DefaultConfig() Config {
	return Config{
		APIVersion: model.Version, Listen: "127.0.0.1:8090", StateDirectory: "var/podweave",
		EventRetention: 256, SchedulerIntervalMS: 150, DefaultSlots: 2,
		Resources: model.LegacyResources(), ClaimLeaseMS: 15000,
		QueueBackoffMS: 1000, QueueMaxBackoffMS: 10000,
	}
}

// ResourceDimensions returns the configured discrete resource set, falling
// back to the three v1 legacy dimensions for configurations that omit it.
func (c Config) ResourceDimensions() []string {
	if len(c.Resources) == 0 {
		return model.LegacyResources()
	}
	return append([]string(nil), c.Resources...)
}

func Load(path string) (Config, error) {
	if path == "" {
		return DefaultConfig(), nil
	}
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	var cfg Config
	if err = state.Decode(f, &cfg); err != nil {
		return cfg, err
	}
	return cfg, cfg.Validate()
}

func (c Config) QueuePolicy() queue.Policy {
	return queue.Policy{
		DefaultSlots: c.DefaultSlots, NamespaceSlots: c.NamespaceSlots,
		Lease:      time.Duration(c.ClaimLeaseMS) * time.Millisecond,
		Backoff:    time.Duration(c.QueueBackoffMS) * time.Millisecond,
		MaxBackoff: time.Duration(c.QueueMaxBackoffMS) * time.Millisecond,
	}
}

func loopback(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	number, err := strconv.Atoi(port)
	return ip != nil && ip.IsLoopback() && err == nil && number >= 0 && number <= 65535
}

func (c Config) Validate() error {
	if c.APIVersion != model.Version || !loopback(c.Listen) || c.StateDirectory == "" {
		return model.Invalid("configuration API version, local address or state directory")
	}
	if c.EventRetention < 2 || c.EventRetention > 100000 ||
		c.SchedulerIntervalMS < 10 || c.SchedulerIntervalMS > 60000 ||
		c.ClaimLeaseMS < 1 || c.ClaimLeaseMS > 3600000 ||
		c.QueueBackoffMS < 1 || c.QueueMaxBackoffMS < 1 || c.QueueMaxBackoffMS > 3600000 {
		return model.Invalid("configuration queue and timing bounds")
	}
	if len(c.Resources) > 32 {
		return model.Invalid("configuration defines too many resource dimensions")
	}
	seen := map[string]bool{}
	for _, name := range c.Resources {
		if !model.Token(name) || seen[name] {
			return model.Invalid("configuration resource dimensions must be unique named tokens")
		}
		seen[name] = true
	}
	if err := c.QueuePolicy().Validate(); err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	return nil
}
