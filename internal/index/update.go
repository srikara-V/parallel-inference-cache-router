package index

func (tree *Tree) InsertPrefix(worker uint32, path []ID) {
	tree.root.update(worker, path, 0, func(m membership) membership {
		m.resident = true
		return m
	})
}

// EvictSuffix removes membership after keep blocks on a leaf path.
// Callers remove descendants before their ancestors.
func (tree *Tree) EvictSuffix(worker uint32, path []ID, keep int) {
	tree.root.update(worker, path, keep, func(m membership) membership {
		m.resident = false
		return m
	})
}

// Reserve counts overlapping attempts independently of residency.
func (tree *Tree) Reserve(worker uint32, path []ID, delta int) {
	tree.root.update(worker, path, 0, func(m membership) membership {
		m.attempts += delta
		return m
	})
}

func (parent *node) update(worker uint32, path []ID, skip int, change func(membership) membership) {
	if len(path) == 0 {
		return
	}
	segment := path
	if skip > 0 {
		segment = path[:skip]
	}
	child := parent.descend(segment)
	if skip == 0 {
		m := change(child.workers[worker])
		if m == (membership{}) {
			delete(child.workers, worker)
		} else {
			child.workers[worker] = m
		}
	}
	n := len(child.edge)
	child.update(worker, path[n:], max(0, skip-n), change)
	parent.compact(path[0])
}

func (tree *Tree) RemoveWorker(worker uint32) {
	tree.root.remove(worker)
}

func (parent *node) remove(worker uint32) {
	for key, child := range parent.children {
		if _, ok := child.workers[worker]; !ok {
			continue
		}
		delete(child.workers, worker)
		child.remove(worker)
		parent.compact(key)
	}
}
