// Package faults injects scheduled cluster failures and then recovers them.
package faults

import (
	"fmt"
	"time"
)

// Target is the cluster surface faults are allowed to touch.
type Target interface {
	KillWorker(uint32) error
	ReviveWorker(uint32) error
	RestartWorkerEmpty(uint32) error
	DisconnectWorker(uint32) error
	ReconnectWorker(uint32) error
	StallWorker(uint32, bool) error
	SetDropEvents(bool, float64)
	RestartRouter() error
	MutateWorker(uint32, int) error
	WaitReady() error
	WaitRepair() error
}

// Fault is one injectable failure. Recover restores the cluster so later
// requests can complete.
type Fault interface {
	Name() string
	Inject(cluster Target) error
	Recover(cluster Target) error
}

type Spec struct {
	Type         string
	Worker       uint32
	At           time.Duration
	RecoverAfter time.Duration
	DropPct      float64
	Mutations    int
}

func New(spec Spec) (Fault, error) {
	if spec.Worker == 0 {
		spec.Worker = 1
	}
	if spec.RecoverAfter == 0 {
		spec.RecoverAfter = 200 * time.Millisecond
	}
	switch spec.Type {
	case "kill_worker":
		return &killWorker{id: spec.Worker}, nil
	case "restart_worker_empty":
		return &restartWorker{id: spec.Worker}, nil
	case "drop_events":
		pct := spec.DropPct
		if pct == 0 {
			pct = 0.5
		}
		return &dropEvents{pct: pct}, nil
	case "long_disconnect":
		n := spec.Mutations
		if n == 0 {
			n = 12
		}
		return &longDisconnect{id: spec.Worker, mutations: n}, nil
	case "stall_prefill":
		return &stallPrefill{id: spec.Worker}, nil
	case "restart_router":
		return &restartRouter{}, nil
	default:
		return nil, fmt.Errorf("unknown fault %q", spec.Type)
	}
}
