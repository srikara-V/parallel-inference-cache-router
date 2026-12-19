package faults

type killWorker struct{ id uint32 }

func (f *killWorker) Name() string { return "kill_worker" }

func (f *killWorker) Inject(cluster Target) error {
	return cluster.KillWorker(f.id)
}

func (f *killWorker) Recover(cluster Target) error {
	return cluster.ReviveWorker(f.id)
}
