package cache

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"cs426.yale.edu/kv/api/proto"
)

type BlockID [sha256.Size]byte

type Record struct {
	Namespace, Parent, ID BlockID
	Depth                 uint32
}

type Records map[BlockID]Record

func Blocks(request *proto.InferRequest, size int) []Record {
	ns := request.GetNamespace()
	key := binary.BigEndian.AppendUint32(nil, uint32(size))
	for _, field := range []string{ns.GetModelRevision(), ns.GetCacheConfig(), ns.GetDomain()} {
		key = binary.BigEndian.AppendUint64(key, uint64(len(field)))
		key = append(key, field...)
	}
	namespace := sha256.Sum256(key)
	var parent BlockID
	tokens := request.Tokens
	path := make([]Record, 0, len(tokens)/size)
	if len(tokens) < size {
		return path
	}
	buf := make([]byte, 64+4*size)
	copy(buf, namespace[:])
	for len(tokens) >= size {
		copy(buf[32:], parent[:])
		for i, token := range tokens[:size] {
			binary.BigEndian.PutUint32(buf[64+4*i:], token)
		}
		id := sha256.Sum256(buf)
		path = append(path, Record{namespace, parent, id, uint32(len(path) + 1)})
		parent = id
		tokens = tokens[size:]
	}
	return path
}

func (r Record) Wire() *proto.Record {
	return &proto.Record{NamespaceId: r.Namespace[:], Parent: r.Parent[:], Id: r.ID[:], Depth: r.Depth}
}

func Parse(r *proto.Record) (Record, error) {
	if len(r.GetNamespaceId()) != 32 || len(r.Parent) != 32 || len(r.Id) != 32 || r.Depth == 0 {
		return Record{}, errors.New("malformed block")
	}
	return Record{BlockID(r.NamespaceId), BlockID(r.Parent), BlockID(r.Id), r.Depth}, nil
}

func (records Records) Connected(r Record) bool {
	if r.Depth == 1 {
		return r.Parent == BlockID{}
	}
	parent, ok := records[r.Parent]
	return ok && parent.Namespace == r.Namespace && parent.Depth+1 == r.Depth
}

// Path returns the root-to-block chain of an already validated record.
func (records Records) Path(id BlockID) []BlockID {
	path := make([]BlockID, records[id].Depth)
	for i := len(path) - 1; i >= 0; i-- {
		path[i] = id
		id = records[id].Parent
	}
	return path
}
