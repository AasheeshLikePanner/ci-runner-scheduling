// Package nomadwatch consumes Nomad notifications as invalidations, never as
// grants of capacity. A caller must re-read state and submit through Nomad.
package nomadwatch

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Config struct {
	Address, Token, Namespace, Region           string
	Poll, MinRefresh, Reconnect, StreamLifetime time.Duration
}
type Client struct {
	base url.URL
	cfg  Config
	http *http.Client
}

func New(cfg Config) (*Client, error) {
	u, err := url.Parse(cfg.Address)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("invalid Nomad address")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback()))) {
		return nil, errors.New("Nomad requires HTTPS except for loopback")
	}
	if cfg.Namespace == "" {
		cfg.Namespace = "default"
	}
	if strings.ContainsAny(cfg.Token, "\r\n") || cfg.Poll <= 0 || cfg.MinRefresh <= 0 || cfg.MinRefresh > cfg.Poll || cfg.Reconnect <= 0 || cfg.StreamLifetime <= 0 {
		return nil, errors.New("invalid watcher configuration")
	}
	tr := &http.Transport{DialContext: (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext, TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 10 * time.Second, IdleConnTimeout: 30 * time.Second, MaxIdleConnsPerHost: 2}
	return &Client{base: *u, cfg: cfg, http: &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *Client) Close() { c.http.CloseIdleConnections() }
func (c *Client) get(ctx context.Context, path string, q url.Values) (*http.Response, error) {
	u := c.base
	u.Path = path
	if c.cfg.Region != "" {
		q.Set("region", c.cfg.Region)
	}
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("invalid Nomad request")
	}
	if c.cfg.Token != "" {
		req.Header.Set("X-Nomad-Token", c.cfg.Token)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("Nomad transport error")
	}
	if res.StatusCode != http.StatusOK {
		res.Body.Close()
		return nil, fmt.Errorf("Nomad HTTP status %d", res.StatusCode)
	}
	return res, nil
}

// Inventory is diagnostic only: eligible nodes need not have free resources,
// and allocation counts cover only the explicitly configured namespace(s).
// The two endpoint reads are not an atomic cluster snapshot.
type Inventory struct{ Nodes, EligibleNodes, PendingAllocations, RunningAllocations int }

func (c *Client) Inventory(ctx context.Context) (Inventory, error) {
	type node struct {
		ID, Status, SchedulingEligibility string
		Drain                             bool
	}
	type alloc struct{ ID, ClientStatus string }
	var nodes []node
	var allocs []alloc
	if err := c.list(ctx, "/v1/nodes", url.Values{}, &nodes); err != nil {
		return Inventory{}, err
	}
	if err := c.list(ctx, "/v1/allocations", url.Values{"namespace": {c.cfg.Namespace}, "task_states": {"false"}}, &allocs); err != nil {
		return Inventory{}, err
	}
	if nodes == nil || allocs == nil {
		return Inventory{}, errors.New("null Nomad inventory")
	}
	out := Inventory{Nodes: len(nodes)}
	seen := map[string]bool{}
	for _, n := range nodes {
		if n.ID == "" || seen[n.ID] {
			return Inventory{}, errors.New("invalid node inventory")
		}
		seen[n.ID] = true
		if n.Status == "ready" && n.SchedulingEligibility == "eligible" && !n.Drain {
			out.EligibleNodes++
		}
	}
	clear(seen)
	for _, a := range allocs {
		if a.ID == "" || seen[a.ID] {
			return Inventory{}, errors.New("invalid allocation inventory")
		}
		seen[a.ID] = true
		switch a.ClientStatus {
		case "pending":
			out.PendingAllocations++
		case "running":
			out.RunningAllocations++
		}
	}
	return out, nil
}
func (c *Client) list(ctx context.Context, path string, q url.Values, dst any) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	res, err := c.get(ctx, path, q)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.Header.Get("X-Nomad-NextToken") != "" {
		return errors.New("unexpected paginated inventory")
	}
	const maxBytes = 32 << 20
	limited := &io.LimitedReader{R: res.Body, N: maxBytes + 1}
	d := json.NewDecoder(limited)
	if d.Decode(dst) != nil || d.Decode(new(any)) != io.EOF || limited.N <= 0 {
		return errors.New("invalid or oversized Nomad inventory")
	}
	return nil
}

// stream ignores payloads, including potentially sensitive job and node data.
// Every reconnect invalidates cached state, even if no events arrive. Index 0
// is intentional: no attempt to infer a complete history from filtered indexes.
func (c *Client) stream(ctx context.Context, signal func()) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.StreamLifetime)
	defer cancel()
	res, err := c.get(ctx, "/v1/event/stream", url.Values{"topic": {"Node", "Allocation"}, "namespace": {c.cfg.Namespace}, "index": {"0"}})
	if err != nil {
		return err
	}
	defer res.Body.Close()
	signal()
	scan := bufio.NewScanner(res.Body)
	scan.Buffer(make([]byte, 32<<10), 8<<20)
	for scan.Scan() {
		if len(bytes.TrimSpace(scan.Bytes())) == 0 {
			continue
		}
		var frame struct {
			Index  uint64
			Events []struct{ Topic string }
		}
		if json.Unmarshal(scan.Bytes(), &frame) != nil {
			return errors.New("invalid Nomad event frame")
		}
		for _, e := range frame.Events {
			if e.Topic == "Node" || e.Topic == "Allocation" {
				signal()
				break
			}
		}
	}
	return errors.New("Nomad stream ended")
}

// Run serializes refreshes and coalesces bursts using one pending notification.
// Initial, periodic, disconnect and reconnect refreshes cover lost events.
// Reconcile must honor context cancellation; it must not use the stream as a
// capacity authority. Errors are retried on the next bounded refresh interval.
func (c *Client) Run(ctx context.Context, reconcile func(context.Context) error, onError func(error)) error {
	if reconcile == nil {
		return errors.New("missing reconciliation callback")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	dirty := make(chan struct{}, 1)
	done := make(chan struct{})
	signal := func() {
		select {
		case dirty <- struct{}{}:
		default:
		}
	}
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			_ = c.stream(ctx, signal)
			signal()
			timer := time.NewTimer(c.cfg.Reconnect)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
	defer func() { cancel(); <-done }()
	tick := time.NewTicker(c.cfg.Poll)
	defer tick.Stop()
	signal()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		case <-dirty:
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := reconcile(ctx); err != nil && onError != nil {
			onError(err)
		}
		timer := time.NewTimer(c.cfg.MinRefresh)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
