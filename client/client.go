package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"podweave/api"
	"podweave/model"
	"podweave/state"
)

type Client struct {
	origin string
	http   *http.Client
}

func New(origin string) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Port() == "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, model.Invalid("client requires a local HTTP origin with port")
	}
	ip := net.ParseIP(u.Hostname())
	if ip == nil || !ip.IsLoopback() {
		return nil, model.Invalid("client origin must be numeric loopback")
	}
	transport := &http.Transport{
		DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, ResponseHeaderTimeout: 5 * time.Second,
		IdleConnTimeout: 10 * time.Second, MaxIdleConnsPerHost: 8,
	}
	return &Client{origin: strings.TrimRight(origin, "/"), http: &http.Client{Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) Close() { c.http.CloseIdleConnections() }

type HTTPError struct {
	Problem api.Problem
}

func (e HTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.Problem.Code, e.Problem.Message)
}

func (e HTTPError) Unwrap() error {
	switch e.Problem.Code {
	case http.StatusBadRequest:
		return model.ErrInvalid
	case http.StatusNotFound:
		return model.ErrNotFound
	case http.StatusConflict:
		return model.ErrConflict
	case http.StatusGone:
		return model.ErrExpired
	default:
		return model.ErrUnavailable
	}
}

func (c *Client) request(ctx context.Context, method, path string, value any) (*http.Response, error) {
	var payload []byte
	if value != nil {
		var err error
		payload, err = json.Marshal(value)
		if err != nil {
			return nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.origin+path, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	if value != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	switch response.StatusCode {
	case http.StatusOK, http.StatusNoContent:
		return response, nil
	default:
		defer response.Body.Close()
		var issue api.Problem
		if err := state.Decode(http.MaxBytesReader(nil, response.Body, 1<<20), &issue); err != nil {
			issue.Message = "controller returned an unreadable response"
		}
		issue.Code = response.StatusCode
		return nil, HTTPError{Problem: issue}
	}
}

func Get[T any](ctx context.Context, c *Client, path string) (T, error) {
	var value T
	response, err := c.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return value, err
	}
	defer response.Body.Close()
	err = state.Decode(http.MaxBytesReader(nil, response.Body, 64<<20), &value)
	return value, err
}

func Write[T any](ctx context.Context, c *Client, method, path, op string, value T) (state.Result, error) {
	response, err := c.request(ctx, method, path, api.WriteRequest[T]{APIVersion: model.Version, Operation: op, Object: value})
	if err != nil {
		return state.Result{}, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNoContent {
		return state.Result{}, nil
	}
	var result state.Result
	err = state.Decode(http.MaxBytesReader(nil, response.Body, 1<<20), &result)
	return result, err
}

func (c *Client) Checkpoint(ctx context.Context) error {
	r, err := c.request(ctx, http.MethodPost, "/v1/checkpoint", nil)
	if err == nil {
		return r.Body.Close()
	}
	return err
}

func (c *Client) Work(ctx context.Context, node string) (api.Work, error) {
	return Get[api.Work](ctx, c, "/v1/nodes/"+url.PathEscape(node)+"/work")
}
