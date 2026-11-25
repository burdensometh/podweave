package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"podweave/api"
	"podweave/model"
)

type Watch struct {
	input   io.ReadCloser
	decoder *json.Decoder
	after   uint64
}

func (c *Client) Watch(ctx context.Context, after uint64) (*Watch, error) {
	response, err := c.request(ctx, http.MethodGet, "/v1/watch?after="+strconv.FormatUint(after, 10), nil)
	if err != nil {
		return nil, err
	}
	in := json.NewDecoder(response.Body)
	in.DisallowUnknownFields()
	return &Watch{input: response.Body, decoder: in, after: after}, nil
}

func (w *Watch) Next() (model.Event, error) {
	var frame api.WatchFrame
	if err := w.decoder.Decode(&frame); err != nil {
		return model.Event{}, err
	}
	switch frame.Type {
	case "RESET":
		return model.Event{}, HTTPError{Problem: api.Problem{
			Code: http.StatusGone, OldestCursor: frame.OldestCursor, Message: "watch cursor compacted",
		}}
	case "EVENT":
		if frame.Event != nil && frame.Event.Version == w.after+1 {
			w.after = frame.Event.Version
			return *frame.Event, nil
		}
	}
	return model.Event{}, fmt.Errorf("%w: unexpected watch frame at %d", model.ErrConflict, w.after)
}

func (w *Watch) Close() error { return w.input.Close() }
