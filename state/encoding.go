package state

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"regexp"

	"podweave/model"
)

const maxRecordBytes = 128 << 20

var hashPattern = regexp.MustCompile("^[0-9a-f]{64}$")

type Frame struct {
	APIVersion string            `json:"apiVersion"`
	Previous   string            `json:"previous,omitempty"`
	Entry      model.LedgerEntry `json:"entry"`
	Delta      Delta             `json:"delta"`
	Digest     string            `json:"digest"`
}

type Image struct {
	APIVersion string        `json:"apiVersion"`
	Head       string        `json:"head,omitempty"`
	World      model.World   `json:"world"`
	Events     []model.Event `json:"events"`
	Digest     string        `json:"digest"`
}

func Digest(v any) (string, error) {
	content, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:]), nil
}

func Decode(reader io.Reader, dst any) error {
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return model.Invalid(fmt.Sprintf("read v1: %v", err))
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return model.Invalid("trailing data in v1 value")
	}
	return nil
}

func frameDigest(frame Frame) (string, error) {
	frame.Digest = ""
	return Digest(frame)
}

func imageDigest(image Image) (string, error) {
	image.Digest = ""
	return Digest(image)
}

func validateFrame(frame Frame) error {
	ev := frame.Entry.Event
	if frame.APIVersion != model.Version || ev.Version == 0 || !model.Token(ev.Operation) ||
		!model.Token(ev.Kind) || !model.Token(ev.Subject) || !hashPattern.MatchString(frame.Entry.Fingerprint) {
		return model.Invalid("WAL frame identity")
	}
	if ev.Version == 1 && frame.Previous != "" || ev.Version > 1 && !hashPattern.MatchString(frame.Previous) {
		return model.Invalid("WAL previous digest")
	}
	calculated, err := frameDigest(frame)
	if err != nil {
		return err
	}
	if calculated != frame.Digest {
		return model.Invalid("WAL frame digest does not match")
	}
	return nil
}

func validateImage(image Image) error {
	if image.APIVersion != model.Version ||
		image.World.Version == 0 && image.Head != "" ||
		image.World.Version > 0 && !hashPattern.MatchString(image.Head) {
		return model.Invalid("checkpoint version or head")
	}
	hash, err := imageDigest(image)
	if err != nil {
		return err
	}
	if hash != image.Digest {
		return model.Invalid("checkpoint digest does not match")
	}
	if err := Validate(image.World); err != nil {
		return err
	}
	if uint64(len(image.Events)) > image.World.Version || len(image.Events) == 0 && image.World.Version > 0 {
		return model.Invalid("checkpoint event window")
	}
	for i, e := range image.Events {
		entry, found := image.World.Operations[e.Operation]
		if !found || entry.Event != e || e.Version != image.World.Version-uint64(len(image.Events))+uint64(i)+1 {
			return model.Invalid("checkpoint event sequence")
		}
	}
	return nil
}
