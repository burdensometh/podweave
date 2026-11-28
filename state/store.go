package state

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"podweave/model"
)

type Hooks struct {
	BeforeAppend func(model.Event) error
	AfterSync    func(model.Event) error
}

type Options struct {
	Retention int
	Hooks     Hooks
}

type Store struct {
	mu        sync.RWMutex
	path      string
	world     model.World
	head      string
	events    []model.Event
	deltas    []VersionDelta
	changed   chan struct{}
	wal       *os.File
	lease     *os.File
	retention int
	hooks     Hooks
	stopped   error
}

// VersionDelta is the table change committed at one global version. Readers
// that keep their own derived index use it to move from the previous watermark
// to this one without copying or rescanning the whole world.
type VersionDelta struct {
	Version uint64 `json:"version"`
	Delta   Delta  `json:"delta"`
}

func Open(path string, options Options) (_ *Store, result error) {
	if options.Retention == 0 {
		options.Retention = 256
	}
	lease, err := lock(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if result != nil {
			_ = lease.Close()
		}
	}()
	image, offset, err := Replay(path, options.Retention)
	if err != nil {
		return nil, fmt.Errorf("read v1 state: %w", err)
	}
	wal, err := openWAL(filepath.Join(path, walName))
	if err != nil {
		return nil, err
	}
	defer func() {
		if result != nil {
			_ = wal.Close()
		}
	}()
	info, err := wal.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != offset {
		if err = wal.Truncate(offset); err != nil {
			return nil, err
		}
		if err = wal.Sync(); err != nil {
			return nil, err
		}
	}
	if _, err := wal.Seek(offset, io.SeekStart); err != nil {
		return nil, err
	}
	return &Store{
		path: path, world: image.World, head: image.Head, events: image.Events, changed: make(chan struct{}),
		wal: wal, lease: lease, retention: options.Retention, hooks: options.Hooks,
		// A reopened store has no in-memory delta window; readers rebuild once.
	}, nil
}

type Command struct {
	ID       string
	Kind     string
	Subject  string
	Value    any
	Expected *uint64
}

type Result struct {
	Event     model.Event `json:"event"`
	Duplicate bool        `json:"duplicate"`
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wal == nil {
		return nil
	}
	err := errors.Join(s.wal.Close(), s.lease.Close())
	s.wal = nil
	s.fail(model.ErrUnavailable)
	return err
}

func (s *Store) signal() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *Store) fail(reason error) {
	s.stopped = reason
	s.signal()
}

func (s *Store) Snapshot() (model.World, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stopped != nil {
		return model.World{}, s.stopped
	}
	return s.world.Clone(), nil
}

// Deltas returns the committed changes after a watermark together with the
// store's current version. The caller applies them in order when its derived
// index sits exactly on the watermark; a zero watermark means no history is
// guaranteed and the index must rebuild from a snapshot.
func (s *Store) Deltas(after uint64) ([]VersionDelta, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stopped != nil {
		return nil, 0, s.stopped
	}
	latest := s.world.Version
	if after == 0 || after > latest {
		return nil, latest, nil
	}
	if len(s.deltas) == 0 || s.deltas[0].Version > after+1 {
		return nil, latest, nil
	}
	first := int(after + 1 - s.deltas[0].Version)
	if first >= len(s.deltas) || s.deltas[first].Version != after+1 || s.deltas[len(s.deltas)-1].Version != latest {
		return nil, latest, nil
	}
	out := make([]VersionDelta, latest-after)
	copy(out, s.deltas[first:])
	return out, latest, nil
}

func (s *Store) Receipt(id string) (model.LedgerEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stopped != nil {
		return model.LedgerEntry{}, s.stopped
	}
	entry, found := s.world.Operations[id]
	if !found {
		return model.LedgerEntry{}, model.ErrNotFound
	}
	return entry, nil
}

func (s *Store) Commit(ctx context.Context, cmd Command, apply func(*model.World, *model.Event) error) (Result, error) {
	if !model.Token(cmd.ID) || !model.Token(cmd.Kind) || !model.Token(cmd.Subject) {
		return Result{}, model.Invalid("command identity")
	}
	fingerprint, err := Digest(struct {
		Kind    string
		Subject string
		Value   any
	}{cmd.Kind, cmd.Subject, cmd.Value})
	if err != nil {
		return Result{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if s.stopped != nil {
		return Result{}, s.stopped
	}
	if previous, found := s.world.Operations[cmd.ID]; found {
		if fingerprint != previous.Fingerprint {
			return Result{}, model.Conflict("operation ID has a different request")
		}
		return Result{Event: previous.Event, Duplicate: true}, nil
	}
	if cmd.Expected != nil && *cmd.Expected != s.world.Version {
		return Result{}, model.Conflict("snapshot changed")
	}
	if s.world.Version == ^uint64(0) {
		return Result{}, model.ErrUnavailable
	}
	next := s.world.Clone()
	next.Version++
	event := model.Event{Version: next.Version, Operation: cmd.ID, Kind: cmd.Kind, Subject: cmd.Subject}
	if err := apply(&next, &event); err != nil {
		return Result{}, err
	}
	if event.Version != next.Version || event.Operation != cmd.ID || event.Kind != cmd.Kind || event.Subject != cmd.Subject {
		return Result{}, model.Invalid("mutation changed command identity")
	}
	entry := model.LedgerEntry{Event: event, Fingerprint: fingerprint}
	next.Operations[cmd.ID] = entry
	if err := Validate(next); err != nil {
		return Result{}, err
	}
	delta := diff(s.world, next)
	if err := ValidateDelta(s.world, delta, event); err != nil {
		return Result{}, err
	}
	frame := Frame{APIVersion: model.Version, Previous: s.head, Entry: entry, Delta: delta}
	frame.Digest, err = frameDigest(frame)
	if err != nil {
		return Result{}, err
	}
	if err := s.append(ctx, frame); err != nil {
		return Result{}, err
	}
	s.world, s.head = next, frame.Digest
	s.events = appendTail(s.events, event, s.retention)
	s.deltas = appendDelta(s.deltas, VersionDelta{Version: event.Version, Delta: delta}, s.retention)
	s.signal()
	if s.hooks.AfterSync != nil {
		if err := s.hooks.AfterSync(event); err != nil {
			return Result{}, err
		}
	}
	return Result{Event: event}, nil
}

func (s *Store) append(ctx context.Context, frame Frame) error {
	if s.hooks.BeforeAppend != nil {
		if err := s.hooks.BeforeAppend(frame.Entry.Event); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var data bytes.Buffer
	if err := json.NewEncoder(&data).Encode(frame); err != nil {
		return err
	}
	if data.Len() > maxRecordBytes {
		return model.Invalid("transaction exceeds WAL size limit")
	}
	n, err := s.wal.Write(data.Bytes())
	if n != data.Len() && err == nil {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = s.wal.Sync()
	}
	if err != nil {
		s.fail(fmt.Errorf("%w: WAL may have committed: %v", model.ErrUnavailable, err))
	}
	return err
}

func (s *Store) Checkpoint() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		return s.stopped
	}
	image := Image{APIVersion: model.Version, World: s.world, Head: s.head, Events: slices.Clone(s.events)}
	hash, err := imageDigest(image)
	if err != nil {
		return err
	}
	image.Digest = hash
	if err := writeImage(filepath.Join(s.path, checkpointName), image); err != nil {
		return err
	}
	if err := s.wal.Truncate(0); err != nil {
		// The new checkpoint and the old log are replayable together.
		return err
	}
	if _, err := s.wal.Seek(0, io.SeekStart); err != nil {
		s.fail(err)
		return err
	}
	if err := s.wal.Sync(); err != nil {
		s.fail(err)
		return err
	}
	return nil
}
