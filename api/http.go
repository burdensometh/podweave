package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"podweave/model"
	"podweave/state"
)

type WriteRequest[T any] struct {
	APIVersion string `json:"apiVersion"`
	Operation  string `json:"operation"`
	Object     T      `json:"object"`
}

type Problem struct {
	APIVersion   string `json:"apiVersion"`
	Code         int    `json:"code"`
	Message      string `json:"message"`
	OldestCursor uint64 `json:"oldestCursor,omitempty"`
}

func (a *App) Handler() http.Handler {
	router := http.NewServeMux()
	router.HandleFunc("GET /healthz", a.health)
	router.HandleFunc("GET /v1/inventory", a.inventory)
	router.HandleFunc("PUT /v1/nodes", write(a.Inventory.ApplyNode))
	router.HandleFunc("POST /v1/nodes/retire", write(a.Inventory.Retire))
	router.HandleFunc("PUT /v1/pods", write(a.Inventory.ApplyPod))
	router.HandleFunc("PUT /v1/pdbs", write(a.Inventory.ApplyPDB))
	router.HandleFunc("GET /v1/pdbs", a.budgets)
	router.HandleFunc("GET /v1/queue", a.queueStatus)
	router.HandleFunc("GET /v1/plan/{pod}", a.plan)
	router.HandleFunc("GET /v1/bindings", a.bindings)
	router.HandleFunc("GET /v1/capacity/{node}", a.capacity)
	router.HandleFunc("GET /v1/nominations", a.nominations)
	router.HandleFunc("POST /v1/nominations/cancel", write(a.cancel))
	router.HandleFunc("POST /v1/drains", write(a.startDrain))
	router.HandleFunc("GET /v1/drains/{node}", a.drain)
	router.HandleFunc("GET /v1/evictions", a.evictions)
	router.HandleFunc("GET /v1/evictions/{id}", a.explainEviction)
	router.HandleFunc("GET /v1/nodes/{node}/work", a.work)
	router.HandleFunc("POST /v1/agents/dispatch", write(a.dispatch))
	router.HandleFunc("POST /v1/agents/report", write(a.Binder.Confirm))
	router.HandleFunc("GET /v1/events", a.events)
	router.HandleFunc("GET /v1/watch", a.watch)
	router.HandleFunc("GET /v1/operations/{id}", a.operation)
	router.HandleFunc("POST /v1/checkpoint", a.checkpoint)
	return router
}

func write[T any](apply func(context.Context, string, T) (state.Result, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reader := http.MaxBytesReader(w, r.Body, 1<<20)
		var cmd WriteRequest[T]
		if err := state.Decode(reader, &cmd); err != nil {
			problem(w, err, 0)
			return
		}
		if cmd.APIVersion != model.Version {
			problem(w, model.Invalid("unsupported API version"), 0)
			return
		}
		result, err := apply(r.Context(), cmd.Operation, cmd.Object)
		if errors.Is(err, model.ErrNoChange) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if err != nil {
			problem(w, err, 0)
			return
		}
		jsonResponse(w, http.StatusOK, result)
	}
}

func jsonResponse(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

func problem(w http.ResponseWriter, err error, old uint64) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, model.ErrInvalid):
		code = http.StatusBadRequest
	case errors.Is(err, model.ErrConflict):
		code = http.StatusConflict
	case errors.Is(err, model.ErrExpired):
		code = http.StatusGone
	case errors.Is(err, model.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, model.ErrUnavailable), errors.Is(err, context.Canceled):
		code = http.StatusServiceUnavailable
	}
	message := err.Error()
	if code == http.StatusInternalServerError {
		message = "state transaction failed"
	}
	jsonResponse(w, code, Problem{APIVersion: model.Version, Code: code, Message: message, OldestCursor: old})
}

func respond(w http.ResponseWriter, value any, err error) {
	if err != nil {
		problem(w, err, 0)
		return
	}
	jsonResponse(w, http.StatusOK, value)
}

func bounded(value string, otherwise uint64) (uint64, error) {
	if value == "" {
		return otherwise, nil
	}
	n, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, model.Invalid("numeric cursor or limit")
	}
	return n, nil
}

func (a *App) health(w http.ResponseWriter, _ *http.Request) {
	world, err := a.Store.Snapshot()
	respond(w, struct {
		APIVersion string `json:"apiVersion"`
		Version    uint64 `json:"resourceVersion"`
	}{model.Version, world.Version}, err)
}

func (a *App) events(w http.ResponseWriter, r *http.Request) {
	after, err := bounded(r.URL.Query().Get("after"), 0)
	if err != nil {
		problem(w, err, 0)
		return
	}
	limit, err := bounded(r.URL.Query().Get("limit"), 100)
	if err != nil || limit < 1 || limit > 1000 {
		problem(w, model.Invalid("event limit"), 0)
		return
	}
	filter, err := parseScope(r)
	if err != nil {
		problem(w, err, 0)
		return
	}
	if filter.Namespace == "" && filter.All() {
		page, err := a.Store.Events(after, int(limit))
		if err != nil {
			problem(w, err, page.OldestCursor)
			return
		}
		jsonResponse(w, http.StatusOK, page)
		return
	}
	page, err := a.Store.EventsFiltered(after, int(limit), filter)
	if err != nil {
		problem(w, err, page.OldestCursor)
		return
	}
	jsonResponse(w, http.StatusOK, page)
}

type WatchFrame struct {
	Type            string       `json:"type"`
	Event           *model.Event `json:"event,omitempty"`
	OldestCursor    uint64       `json:"oldestCursor,omitempty"`
	ResourceVersion uint64       `json:"resourceVersion,omitempty"`
}

// parseScope reads the optional inventory selection shared by LIST, paged
// events and watch streams. Absent parameters preserve the unfiltered v1 view.
func parseScope(r *http.Request) (state.Filter, error) {
	raw := r.URL.Query()["kinds"]
	var kinds []string
	for _, group := range raw {
		for _, kind := range strings.Split(group, ",") {
			if kind = strings.TrimSpace(kind); kind != "" {
				kinds = append(kinds, kind)
			}
		}
	}
	return state.ParseFilter(r.URL.Query().Get("namespace"), kinds)
}

func (a *App) watch(w http.ResponseWriter, r *http.Request) {
	after, err := bounded(r.URL.Query().Get("after"), 0)
	if err != nil {
		problem(w, err, 0)
		return
	}
	filter, err := parseScope(r)
	if err != nil {
		problem(w, err, 0)
		return
	}
	flush, ok := w.(http.Flusher)
	if !ok {
		problem(w, model.ErrUnavailable, 0)
		return
	}
	filtered := filter.Namespace != "" || !filter.All()
	// Validate the cursor against retention before committing to the stream so
	// an already-compacted cursor fails with 410 instead of an open NDJSON body.
	if !filtered {
		if page, err := a.Store.Events(after, 100); err != nil {
			problem(w, err, page.OldestCursor)
			return
		}
	} else {
		if page, err := a.Store.EventsFiltered(after, 100, filter); err != nil {
			problem(w, err, page.OldestCursor)
			return
		}
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	flush.Flush()
	writer := json.NewEncoder(w)
	if !filtered {
		a.streamEvents(r.Context(), writer, flush, after)
		return
	}
	a.streamFiltered(r.Context(), writer, flush, after, filter)
}

func encodeFrame(writer *json.Encoder, flush http.Flusher, frame WatchFrame) bool {
	if err := writer.Encode(frame); err != nil {
		return false
	}
	flush.Flush()
	return true
}

// streamEvents keeps the original unfiltered v1 watch framing: one EVENT frame
// per committed version and a RESET frame once the cursor leaves retention.
func (a *App) streamEvents(ctx context.Context, writer *json.Encoder, flush http.Flusher, after uint64) {
	page, err := a.Store.Events(after, 100)
	if err != nil {
		return
	}
	for {
		for _, ev := range page.Events {
			if !encodeFrame(writer, flush, WatchFrame{Type: "EVENT", Event: &ev}) {
				return
			}
		}
		after = page.Through
		page, err = a.Store.Wait(ctx, after)
		if errors.Is(err, model.ErrExpired) {
			_ = writer.Encode(WatchFrame{Type: "RESET", OldestCursor: page.OldestCursor})
			flush.Flush()
		}
		if err != nil {
			return
		}
	}
}

// streamFiltered emits only matching EVENT frames. BOOKMARK frames carry the
// global watermark past commits that had no matching change, so reconnects
// resume at the latest safe cursor even through long filtered-idle intervals.
// A RESET frame is sent once retention compaction overtakes the stream.
func (a *App) streamFiltered(ctx context.Context, writer *json.Encoder, flush http.Flusher, after uint64, filter state.Filter) {
	cursor := after
	page, err := a.Store.EventsFiltered(cursor, 100, filter)
	if err != nil {
		return
	}
	parkedFloor := page.OldestCursor
	for {
		for _, ev := range page.Events {
			if !encodeFrame(writer, flush, WatchFrame{Type: "EVENT", Event: &ev}) {
				return
			}
		}
		cursor = page.Through
		if !encodeFrame(writer, flush, WatchFrame{Type: "BOOKMARK", ResourceVersion: cursor}) {
			return
		}
		// The floor baseline advances only with a delivered page, so a floor
		// jump observed after parking means history compacted while waiting.
		parkedFloor = page.OldestCursor
		page, err = a.Store.AwaitFiltered(ctx, cursor, parkedFloor, filter)
		if errors.Is(err, model.ErrExpired) {
			// Retention compacted while the stream was parked; the missing
			// history cannot be replayed, so the client must relist at scope.
			if !encodeFrame(writer, flush, WatchFrame{Type: "RESET", OldestCursor: page.OldestCursor}) {
				return
			}
			return
		}
		if err != nil {
			return
		}
	}
}

func (a *App) operation(w http.ResponseWriter, r *http.Request) {
	entry, err := a.Store.Receipt(r.PathValue("id"))
	respond(w, entry, err)
}

func (a *App) checkpoint(w http.ResponseWriter, _ *http.Request) {
	if err := a.Store.Checkpoint(); err != nil {
		problem(w, err, 0)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
