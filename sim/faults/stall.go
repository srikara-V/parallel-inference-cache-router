package faults

type stallPrefill struct{ id uint32 }

func (f *stallPrefill) Name() string { return "stall_prefill" }

func (f *stallPrefill) Inject(cluster Target) error {
	return cluster.StallWorker(f.id, true)
}

func (f *stallPrefill) Recover(cluster Target) error {
	return cluster.StallWorker(f.id, false)
}
