package controller

import (
	"sync"
	"time"
)

type ManualClock struct {
	mu sync.RWMutex
	at time.Time
}

func NewManualClock(at time.Time) *ManualClock { return &ManualClock{at: at.UTC()} }

func (c *ManualClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.at
}

func (c *ManualClock) Advance(by time.Duration) time.Time {
	if by < 0 {
		panic("manual clock cannot move backwards")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(by)
	return c.at
}
