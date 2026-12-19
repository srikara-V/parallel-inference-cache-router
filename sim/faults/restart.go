package faults

type restartWorker struct{ id uint32 }

func (f *restartWorker) Name() string { return "restart_worker_empty" }

func (f *restartWorker) Inject(cluster Target) error {
	return cluster.RestartWorkerEmpty(f.id)
}

func (f *restartWorker) Recover(cluster Target) error {
	return cluster.WaitReady()
}

type restartRouter struct{}

func (f *restartRouter) Name() string { return "restart_router" }

func (f *restartRouter) Inject(cluster Target) error {
	return cluster.RestartRouter()
}

func (f *restartRouter) Recover(cluster Target) error {
	return cluster.WaitReady()
}
