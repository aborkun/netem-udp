// SPDX-License-Identifier: MIT

package netem

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Route maps one client-facing UDP listen address to one upstream UDP target
// address. Multiple routes inside a single Emulator share the same uplink and
// downlink rate limiters, queue depth, and timed schedule.
type Route struct {
	ListenAddr string
	TargetAddr string
}

// ParseRoute parses a "listen=target" route specification (for example,
// "127.0.0.1:14431=127.0.0.1:4431").
func ParseRoute(spec string) (Route, error) {
	listen, target, ok := strings.Cut(spec, "=")
	listen = strings.TrimSpace(listen)
	target = strings.TrimSpace(target)
	if !ok || listen == "" || target == "" {
		return Route{}, fmt.Errorf("invalid route %q: want listen=target", spec)
	}
	return Route{ListenAddr: listen, TargetAddr: target}, nil
}

// PathStep describes a mid-run change to link parameters scheduled at At after
// Start (or applied immediately via Emulator.Apply / SimLink.Apply). Nil
// pointer fields leave the current parameter unchanged.
//
// Loss values are in [0, 1], where 1.0 produces a deterministic 100% blackout.
// Symmetric fields (LossCorr, QueueDepth, RateMode, BurstBytes) apply to both
// directions unless overridden by the corresponding Up* / Down* field.
type PathStep struct {
	At             time.Duration
	UpDelay        *time.Duration
	DownDelay      *time.Duration
	UpJitter       *time.Duration
	DownJitter     *time.Duration
	UpLoss         *float64
	DownLoss       *float64
	LossCorr       *float64
	UpLossCorr     *float64
	DownLossCorr   *float64
	UpMbps         *float64
	DownMbps       *float64
	QueueDepth     *time.Duration
	UpQueueDepth   *time.Duration
	DownQueueDepth *time.Duration
	RateMode       *RateMode
	UpRateMode     *RateMode
	DownRateMode   *RateMode
	BurstBytes     *int
	UpBurstBytes   *int
	DownBurstBytes *int
	DropFirst      *bool
}

// Validate checks bounds on all non-nil fields in PathStep.
func (s PathStep) Validate() error {
	if s.At < 0 || s.At > maxDurationArg {
		return fmt.Errorf("netem: step At out of range: %v", s.At)
	}
	if s.UpDelay != nil && (*s.UpDelay < 0 || *s.UpDelay > maxDurationArg) {
		return fmt.Errorf("netem: step UpDelay out of range: %v", *s.UpDelay)
	}
	if s.DownDelay != nil && (*s.DownDelay < 0 || *s.DownDelay > maxDurationArg) {
		return fmt.Errorf("netem: step DownDelay out of range: %v", *s.DownDelay)
	}
	if s.UpJitter != nil && (*s.UpJitter < 0 || *s.UpJitter > maxDurationArg) {
		return fmt.Errorf("netem: step UpJitter out of range: %v", *s.UpJitter)
	}
	if s.DownJitter != nil && (*s.DownJitter < 0 || *s.DownJitter > maxDurationArg) {
		return fmt.Errorf("netem: step DownJitter out of range: %v", *s.DownJitter)
	}
	if s.UpLoss != nil && (math.IsNaN(*s.UpLoss) || *s.UpLoss < 0 || *s.UpLoss > 1) {
		return fmt.Errorf("netem: step UpLoss must be in [0, 1], got %v", *s.UpLoss)
	}
	if s.DownLoss != nil && (math.IsNaN(*s.DownLoss) || *s.DownLoss < 0 || *s.DownLoss > 1) {
		return fmt.Errorf("netem: step DownLoss must be in [0, 1], got %v", *s.DownLoss)
	}
	if s.LossCorr != nil && (math.IsNaN(*s.LossCorr) || *s.LossCorr < 0 || *s.LossCorr > 0.99) {
		return fmt.Errorf("netem: step LossCorr must be in [0, 0.99], got %v", *s.LossCorr)
	}
	if s.UpLossCorr != nil && (math.IsNaN(*s.UpLossCorr) || *s.UpLossCorr < 0 || *s.UpLossCorr > 0.99) {
		return fmt.Errorf("netem: step UpLossCorr must be in [0, 0.99], got %v", *s.UpLossCorr)
	}
	if s.DownLossCorr != nil && (math.IsNaN(*s.DownLossCorr) || *s.DownLossCorr < 0 || *s.DownLossCorr > 0.99) {
		return fmt.Errorf("netem: step DownLossCorr must be in [0, 0.99], got %v", *s.DownLossCorr)
	}
	if s.UpMbps != nil && (math.IsNaN(*s.UpMbps) || math.IsInf(*s.UpMbps, 0) || *s.UpMbps < 0) {
		return fmt.Errorf("netem: step UpMbps must be finite and >= 0, got %v", *s.UpMbps)
	}
	if s.DownMbps != nil && (math.IsNaN(*s.DownMbps) || math.IsInf(*s.DownMbps, 0) || *s.DownMbps < 0) {
		return fmt.Errorf("netem: step DownMbps must be finite and >= 0, got %v", *s.DownMbps)
	}
	if s.QueueDepth != nil && (*s.QueueDepth <= 0 || *s.QueueDepth > maxDurationArg) {
		return fmt.Errorf("netem: step QueueDepth must be > 0, got %v", *s.QueueDepth)
	}
	if s.UpQueueDepth != nil && (*s.UpQueueDepth <= 0 || *s.UpQueueDepth > maxDurationArg) {
		return fmt.Errorf("netem: step UpQueueDepth must be > 0, got %v", *s.UpQueueDepth)
	}
	if s.DownQueueDepth != nil && (*s.DownQueueDepth <= 0 || *s.DownQueueDepth > maxDurationArg) {
		return fmt.Errorf("netem: step DownQueueDepth must be > 0, got %v", *s.DownQueueDepth)
	}
	if s.RateMode != nil {
		if _, err := normalizeRateMode(*s.RateMode); err != nil {
			return err
		}
	}
	if s.UpRateMode != nil {
		if _, err := normalizeRateMode(*s.UpRateMode); err != nil {
			return err
		}
	}
	if s.DownRateMode != nil {
		if _, err := normalizeRateMode(*s.DownRateMode); err != nil {
			return err
		}
	}
	if s.BurstBytes != nil && *s.BurstBytes < 0 {
		return fmt.Errorf("netem: step BurstBytes must be >= 0, got %d", *s.BurstBytes)
	}
	if s.UpBurstBytes != nil && *s.UpBurstBytes < 0 {
		return fmt.Errorf("netem: step UpBurstBytes must be >= 0, got %d", *s.UpBurstBytes)
	}
	if s.DownBurstBytes != nil && *s.DownBurstBytes < 0 {
		return fmt.Errorf("netem: step DownBurstBytes must be >= 0, got %d", *s.DownBurstBytes)
	}
	return nil
}

// String renders a concise human-readable summary of the step.
func (s PathStep) String() string {
	var parts []string
	if s.UpDelay != nil {
		parts = append(parts, fmt.Sprintf("up-delay=%v", *s.UpDelay))
	}
	if s.DownDelay != nil {
		parts = append(parts, fmt.Sprintf("down-delay=%v", *s.DownDelay))
	}
	if s.UpJitter != nil {
		parts = append(parts, fmt.Sprintf("up-jitter=%v", *s.UpJitter))
	}
	if s.DownJitter != nil {
		parts = append(parts, fmt.Sprintf("down-jitter=%v", *s.DownJitter))
	}
	if s.UpLoss != nil {
		parts = append(parts, fmt.Sprintf("up-loss=%.4g", *s.UpLoss))
	}
	if s.DownLoss != nil {
		parts = append(parts, fmt.Sprintf("down-loss=%.4g", *s.DownLoss))
	}
	if s.LossCorr != nil {
		parts = append(parts, fmt.Sprintf("loss-corr=%.4g", *s.LossCorr))
	}
	if s.UpLossCorr != nil {
		parts = append(parts, fmt.Sprintf("up-loss-corr=%.4g", *s.UpLossCorr))
	}
	if s.DownLossCorr != nil {
		parts = append(parts, fmt.Sprintf("down-loss-corr=%.4g", *s.DownLossCorr))
	}
	if s.UpMbps != nil {
		parts = append(parts, fmt.Sprintf("up-mbps=%.4g", *s.UpMbps))
	}
	if s.DownMbps != nil {
		parts = append(parts, fmt.Sprintf("down-mbps=%.4g", *s.DownMbps))
	}
	if s.QueueDepth != nil {
		parts = append(parts, fmt.Sprintf("queue-ms=%d", s.QueueDepth.Milliseconds()))
	}
	if s.UpQueueDepth != nil {
		parts = append(parts, fmt.Sprintf("up-queue-ms=%d", s.UpQueueDepth.Milliseconds()))
	}
	if s.DownQueueDepth != nil {
		parts = append(parts, fmt.Sprintf("down-queue-ms=%d", s.DownQueueDepth.Milliseconds()))
	}
	if s.RateMode != nil {
		parts = append(parts, fmt.Sprintf("rate-mode=%s", *s.RateMode))
	}
	if s.UpRateMode != nil {
		parts = append(parts, fmt.Sprintf("up-rate-mode=%s", *s.UpRateMode))
	}
	if s.DownRateMode != nil {
		parts = append(parts, fmt.Sprintf("down-rate-mode=%s", *s.DownRateMode))
	}
	if s.BurstBytes != nil {
		parts = append(parts, fmt.Sprintf("burst-bytes=%d", *s.BurstBytes))
	}
	if s.UpBurstBytes != nil {
		parts = append(parts, fmt.Sprintf("up-burst-bytes=%d", *s.UpBurstBytes))
	}
	if s.DownBurstBytes != nil {
		parts = append(parts, fmt.Sprintf("down-burst-bytes=%d", *s.DownBurstBytes))
	}
	if s.DropFirst != nil {
		parts = append(parts, fmt.Sprintf("drop-first=%v", *s.DropFirst))
	}
	return fmt.Sprintf("at=%v %s", s.At, strings.Join(parts, ","))
}

// ParseStep parses a single timed path-change specification of the form:
//
//	<duration>:<key>=<val>[,<key>=<val>...]
//
// Supported symmetric keys (applied to both directions, overridable by later
// directional keys in the same step): delay, jitter, loss, loss-corr, mbps
// (or rate), queue-ms, rate-mode, burst-bytes, and drop-first.
//
// Supported directional keys: up-delay, down-delay, up-jitter, down-jitter,
// up-loss, down-loss, up-loss-corr, down-loss-corr, up-mbps (or up-rate),
// down-mbps (or down-rate), up-queue-ms, down-queue-ms, up-rate-mode,
// down-rate-mode, up-burst-bytes, down-burst-bytes.
func ParseStep(spec string) (PathStep, error) {
	atStr, kvs, ok := strings.Cut(spec, ":")
	if !ok {
		return PathStep{}, fmt.Errorf("invalid step %q: want <duration>:<key>=<val>[,...]", spec)
	}
	at, err := time.ParseDuration(strings.TrimSpace(atStr))
	if err != nil {
		return PathStep{}, fmt.Errorf("invalid step duration %q: %w", atStr, err)
	}
	step := PathStep{At: at}
	entries := strings.Split(kvs, ",")
	applied := 0
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, v, hasEq := strings.Cut(entry, "=")
		if !hasEq {
			return PathStep{}, fmt.Errorf("invalid step field %q: want key=val", entry)
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		switch k {
		case "delay":
			d, err := time.ParseDuration(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			u, dn := d, d
			step.UpDelay = &u
			step.DownDelay = &dn
		case "up-delay":
			d, err := time.ParseDuration(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.UpDelay = &d
		case "down-delay":
			d, err := time.ParseDuration(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.DownDelay = &d
		case "jitter":
			d, err := time.ParseDuration(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			u, dn := d, d
			step.UpJitter = &u
			step.DownJitter = &dn
		case "up-jitter":
			d, err := time.ParseDuration(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.UpJitter = &d
		case "down-jitter":
			d, err := time.ParseDuration(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.DownJitter = &d
		case "loss":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			u, dn := f, f
			step.UpLoss = &u
			step.DownLoss = &dn
		case "up-loss":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.UpLoss = &f
		case "down-loss":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.DownLoss = &f
		case "loss-corr":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.LossCorr = &f
		case "up-loss-corr":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.UpLossCorr = &f
		case "down-loss-corr":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.DownLossCorr = &f
		case "mbps", "rate":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			u, dn := f, f
			step.UpMbps = &u
			step.DownMbps = &dn
		case "up-mbps", "up-rate":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.UpMbps = &f
		case "down-mbps", "down-rate":
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.DownMbps = &f
		case "queue-ms":
			ms, err := strconv.Atoi(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			d := time.Duration(ms) * time.Millisecond
			step.QueueDepth = &d
		case "up-queue-ms":
			ms, err := strconv.Atoi(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			d := time.Duration(ms) * time.Millisecond
			step.UpQueueDepth = &d
		case "down-queue-ms":
			ms, err := strconv.Atoi(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			d := time.Duration(ms) * time.Millisecond
			step.DownQueueDepth = &d
		case "rate-mode":
			m, err := normalizeRateMode(RateMode(v))
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.RateMode = &m
		case "up-rate-mode":
			m, err := normalizeRateMode(RateMode(v))
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.UpRateMode = &m
		case "down-rate-mode":
			m, err := normalizeRateMode(RateMode(v))
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.DownRateMode = &m
		case "burst-bytes":
			b, err := strconv.Atoi(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.BurstBytes = &b
		case "up-burst-bytes":
			b, err := strconv.Atoi(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.UpBurstBytes = &b
		case "down-burst-bytes":
			b, err := strconv.Atoi(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.DownBurstBytes = &b
		case "drop-first":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return PathStep{}, fmt.Errorf("invalid %s %q: %w", k, v, err)
			}
			step.DropFirst = &b
		default:
			return PathStep{}, fmt.Errorf("unknown step key %q", k)
		}
		applied++
	}
	if applied == 0 {
		return PathStep{}, errors.New("netem: step must set at least one parameter")
	}
	if err := step.Validate(); err != nil {
		return PathStep{}, err
	}
	return step, nil
}

// ParseSteps parses one or more timed path-change specifications. Multiple
// steps may be separated by ";" or by "," whenever the next token begins with
// "<duration>:" (for example, "3s:loss=1,4s:loss=0" or "3s:loss=1;4s:loss=0").
func ParseSteps(spec string) ([]PathStep, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, errors.New("netem: empty step specification")
	}
	var chunks []string
	for _, semi := range strings.Split(spec, ";") {
		semi = strings.TrimSpace(semi)
		if semi == "" {
			continue
		}
		parts := strings.Split(semi, ",")
		cur := parts[0]
		for _, tok := range parts[1:] {
			trimmed := strings.TrimSpace(tok)
			if startsNewStep(trimmed) {
				chunks = append(chunks, cur)
				cur = trimmed
			} else {
				cur += "," + tok
			}
		}
		chunks = append(chunks, cur)
	}
	if len(chunks) == 0 {
		return nil, errors.New("netem: empty step specification")
	}
	out := make([]PathStep, 0, len(chunks))
	for _, ch := range chunks {
		st, err := ParseStep(ch)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, nil
}

func startsNewStep(tok string) bool {
	colon := strings.IndexByte(tok, ':')
	if colon < 0 {
		return false
	}
	eq := strings.IndexByte(tok, '=')
	return eq < 0 || colon < eq
}
