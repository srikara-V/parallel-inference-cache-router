package faults

type dropEvents struct{ pct float64 }

func (f *dropEvents) Name() string { return "drop_events" }

func (f *dropEvents) Inject(cluster Target) error {
	cluster.SetDropEvents(true, f.pct)
	return nil
}

func (f *dropEvents) Recover(cluster Target) error {
	cluster.SetDropEvents(false, f.pct)
	return cluster.WaitRepair()
}
