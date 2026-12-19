package faults

import (
	"context"
	"time"
)

type Scheduled struct {
	Fault Fault
	Spec  Spec
}

func Run(ctx context.Context, cluster Target, items []Scheduled) error {
	for _, item := range items {
		if err := wait(ctx, item.Spec.At); err != nil {
			return err
		}
		if err := item.Fault.Inject(cluster); err != nil {
			return err
		}
		if err := wait(ctx, item.Spec.RecoverAfter); err != nil {
			return err
		}
		if err := item.Fault.Recover(cluster); err != nil {
			return err
		}
	}
	return nil
}

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
