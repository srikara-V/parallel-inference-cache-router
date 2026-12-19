package faults

type longDisconnect struct {
	id        uint32
	mutations int
}

func (f *longDisconnect) Name() string { return "long_disconnect" }

func (f *longDisconnect) Inject(cluster Target) error {
	if err := cluster.DisconnectWorker(f.id); err != nil {
		return err
	}
	return cluster.MutateWorker(f.id, f.mutations)
}

func (f *longDisconnect) Recover(cluster Target) error {
	return cluster.ReconnectWorker(f.id)
}
