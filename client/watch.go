package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"podweave/api"
	"podweave/model"
	"podweave/state"
)

type Watch struct {
	input    io.ReadCloser
	decoder  *json.Decoder
	after    uint64
	filtered bool
}

func watchPath(after uint64, filter state.Filter) string {
	query := url.Values{}
	query.Set("after", strconv.FormatUint(after, 10))
	if filter.Namespace != "" {
		query.Set("namespace", filter.Namespace)
	}
	if len(filter.Kinds) > 0 {
		query.Set("kinds", strings.Join(filter.Kinds, ","))
	}
	return "/v1/watch?" + query.Encode()
}

// Watch opens the unfiltered v1 event stream. Its framing is unchanged: every
// committed version produces exactly one EVENT frame.
func (c *Client) Watch(ctx context.Context, after uint64) (*Watch, error) {
	return c.openWatch(ctx, watchPath(after, state.Filter{}), false)
}

// WatchFiltered opens an inventory-scoped stream. Matching EVENT frames are
// delivered in global order; BOOKMARK frames advance the resumable cursor over
// commits that changed nothing inside the scope.
func (c *Client) WatchFiltered(ctx context.Context, after uint64, filter state.Filter) (*Watch, error) {
	return c.openWatch(ctx, watchPath(after, filter), true)
}

func (c *Client) openWatch(ctx context.Context, path string, filtered bool) (*Watch, error) {
	response, err := c.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	in := json.NewDecoder(response.Body)
	in.DisallowUnknownFields()
	after, _ := strconv.ParseUint(response.Request.URL.Query().Get("after"), 10, 64)
	return &Watch{input: response.Body, decoder: in, after: after, filtered: filtered}, nil
}

// Next returns the next EVENT frame, transparently consuming BOOKMARK frames
// and advancing the stream cursor. A RESET frame means the cursor has left the
// server retention window and the caller must relist before continuing.
func (w *Watch) Next() (model.Event, error) {
	for {
		var frame api.WatchFrame
		if err := w.decoder.Decode(&frame); err != nil {
			return model.Event{}, err
		}
		switch frame.Type {
		case "BOOKMARK":
			if frame.ResourceVersion > w.after {
				w.after = frame.ResourceVersion
			}
			continue
		case "RESET":
			return model.Event{}, HTTPError{Problem: api.Problem{
				Code: http.StatusGone, OldestCursor: frame.OldestCursor, Message: "watch cursor compacted",
			}}
		case "EVENT":
			if frame.Event == nil {
				break
			}
			// Unfiltered streams are dense: versions must be consecutive. A
			// filtered stream skips non-matching commits, so each EVENT only
			// has to move the global cursor strictly forward.
			ordered := frame.Event.Version == w.after+1
			if w.filtered {
				ordered = frame.Event.Version > w.after
			}
			if ordered {
				w.after = frame.Event.Version
				return *frame.Event, nil
			}
		}
		return model.Event{}, fmt.Errorf("%w: unexpected watch frame at %d", model.ErrConflict, w.after)
	}
}

// Cursor reports the latest global watermark acknowledged by the stream,
// including watermarks learned from bookmark frames.
func (w *Watch) Cursor() uint64 { return w.after }

func (w *Watch) Close() error { return w.input.Close() }
