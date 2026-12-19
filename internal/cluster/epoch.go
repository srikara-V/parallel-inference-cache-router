// Package cluster manages worker incarnations across process restarts.
package cluster

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// NextEpoch needs a stable, per-worker path on persistent storage.
func NextEpoch(path string) (uint64, error) {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return 0, err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return 0, err
	}
	var epoch uint64
	data, err := os.ReadFile(path)
	if err == nil {
		epoch, err = strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
		if err != nil {
			return 0, err
		}
	} else if !os.IsNotExist(err) {
		return 0, err
	}
	if epoch == ^uint64(0) {
		return 0, fmt.Errorf("epoch exhausted")
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return 0, err
	}
	defer dir.Close()
	temp, err := os.CreateTemp(filepath.Dir(path), ".epoch-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(temp.Name())
	defer temp.Close()
	epoch++
	if _, err = fmt.Fprintln(temp, epoch); err != nil {
		return 0, err
	}
	if err = temp.Sync(); err != nil {
		return 0, err
	}
	if err = os.Rename(temp.Name(), path); err != nil {
		return 0, err
	}
	return epoch, dir.Sync()
}
