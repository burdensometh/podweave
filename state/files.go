package state

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"podweave/model"
)

const walName = "transactions.v1.ndjson"
const checkpointName = "checkpoint.v1.json"

func lock(directory string) (*os.File, error) {
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(directory, "writer.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("acquire state writer lock: %w", err)
	}
	return file, nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func writeImage(path string, image Image) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".checkpoint-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err = json.NewEncoder(tmp).Encode(image); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = errors.Join(tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func readImage(path string) (Image, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return Image{APIVersion: model.Version, World: model.Empty()}, nil
	}
	if err != nil {
		return Image{}, err
	}
	defer f.Close()
	var image Image
	if err := Decode(f, &image); err != nil {
		return Image{}, err
	}
	if err := validateImage(image); err != nil {
		return Image{}, err
	}
	return image, nil
}

func openWAL(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err = syncDir(filepath.Dir(path)); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func readLine(reader *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		part, err := reader.ReadSlice('\n')
		if len(part)+len(line) > maxRecordBytes {
			return nil, model.Invalid("WAL frame exceeds replay size limit")
		}
		line = append(line, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

func Replay(directory string, retention int) (Image, int64, error) {
	if retention < 1 || retention > 100000 {
		return Image{}, 0, model.Invalid("event retention")
	}
	image, err := readImage(filepath.Join(directory, checkpointName))
	if err != nil {
		return Image{}, 0, err
	}
	image.Events = tail(image.Events, retention)
	file, err := os.Open(filepath.Join(directory, walName))
	if errors.Is(err, os.ErrNotExist) {
		return image, 0, nil
	}
	if err != nil {
		return Image{}, 0, err
	}
	defer file.Close()
	reader := bufio.NewReaderSize(file, 64<<10)
	var offset int64
	var prior Frame
	for {
		line, err := readLine(reader)
		if errors.Is(err, io.EOF) {
			return image, offset, nil
		}
		if err != nil {
			return Image{}, 0, err
		}
		var frame Frame
		if err := Decode(bytes.NewReader(line), &frame); err != nil {
			return Image{}, 0, fmt.Errorf("WAL offset %d: %w", offset, err)
		}
		if err := validateFrame(frame); err != nil {
			return Image{}, 0, fmt.Errorf("WAL offset %d: %w", offset, err)
		}
		ev := frame.Entry.Event
		if prior.Entry.Event.Version > 0 && (ev.Version != prior.Entry.Event.Version+1 || frame.Previous != prior.Digest) {
			return Image{}, 0, model.Invalid("discontinuous WAL chain")
		}
		offset += int64(len(line))
		prior = frame
		if ev.Version <= image.World.Version {
			if image.World.Operations[ev.Operation] != frame.Entry || ev.Version == image.World.Version && image.Head != frame.Digest {
				return Image{}, 0, model.Invalid("WAL history conflicts with checkpoint")
			}
			continue
		}
		if ev.Version != image.World.Version+1 || frame.Previous != image.Head {
			return Image{}, 0, model.Invalid("WAL does not extend checkpoint")
		}
		if _, found := image.World.Operations[ev.Operation]; found {
			return Image{}, 0, model.Conflict("duplicate WAL operation")
		}
		if err := ValidateDelta(image.World, frame.Delta, ev); err != nil {
			return Image{}, 0, fmt.Errorf("WAL version %d: %w", ev.Version, err)
		}
		frame.Delta.Apply(&image.World)
		image.World.Version = ev.Version
		image.World.Operations[ev.Operation] = frame.Entry
		if err := Validate(image.World); err != nil {
			return Image{}, 0, fmt.Errorf("WAL version %d: %w", ev.Version, err)
		}
		image.Head = frame.Digest
		image.Events = appendTail(image.Events, ev, retention)
	}
}

func tail(events []model.Event, n int) []model.Event {
	if len(events) > n {
		return events[len(events)-n:]
	}
	return events
}

func appendTail(events []model.Event, event model.Event, n int) []model.Event {
	if len(events) == n {
		copy(events, events[1:])
		events[len(events)-1] = event
		return events
	}
	return append(events, event)
}

// appendDelta keeps a bounded contiguous window so a lagging derived index can
// catch up or, past the window, rebuild from a snapshot.
func appendDelta(deltas []VersionDelta, next VersionDelta, limit int) []VersionDelta {
	if len(deltas) == 0 || deltas[len(deltas)-1].Version+1 != next.Version {
		deltas = deltas[:0]
	}
	deltas = append(deltas, next)
	if len(deltas) > limit {
		copy(deltas, deltas[len(deltas)-limit:])
		deltas = deltas[:limit]
	}
	return deltas
}
