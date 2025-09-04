package orderedmap

import "sync"

type node struct {
	key   string
	value string
	prev  *node
	next  *node
}

type Pair struct {
	Key   string
	Value string
}

type OrderedMap struct {
	idx  map[string]*node
	head *node
	tail *node

	idxMu  sync.RWMutex
	listMu sync.RWMutex
}

func New() *OrderedMap {
	return &OrderedMap{idx: make(map[string]*node)}
}

func (m *OrderedMap) Add(key, value string) {
	m.idxMu.RLock()
	n, ok := m.idx[key]
	m.idxMu.RUnlock()
	if ok {
		m.idxMu.Lock()
		n.value = value
		m.idxMu.Unlock()
		return
	}

	newNode := &node{key: key, value: value}

	m.listMu.Lock()
	if m.tail == nil {
		m.head = newNode
		m.tail = newNode
	} else {
		newNode.prev = m.tail
		m.tail.next = newNode
		m.tail = newNode
	}
	m.listMu.Unlock()

	m.idxMu.Lock()
	m.idx[key] = newNode
	m.idxMu.Unlock()
}

func (m *OrderedMap) Get(key string) (string, bool) {
	m.idxMu.RLock()
	n, ok := m.idx[key]
	m.idxMu.RUnlock()
	if !ok || n == nil {
		return "", false
	}
	m.idxMu.RLock()
	val := n.value
	m.idxMu.RUnlock()
	return val, true
}

func (m *OrderedMap) Delete(key string) bool {
	m.idxMu.Lock()
	n, ok := m.idx[key]
	if !ok {
		m.idxMu.Unlock()
		return false
	}
	delete(m.idx, key)
	m.idxMu.Unlock()

	m.listMu.Lock()
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		m.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		m.tail = n.prev
	}
	n.prev, n.next = nil, nil
	m.listMu.Unlock()
	return true
}

func (m *OrderedMap) Items() []Pair {
	m.listMu.RLock()
	defer m.listMu.RUnlock()
	res := make([]Pair, 0)
	for cur := m.head; cur != nil; cur = cur.next {
		m.idxMu.RLock()
		val := cur.value
		m.idxMu.RUnlock()
		res = append(res, Pair{Key: cur.key, Value: val})
	}
	return res
}

func (m *OrderedMap) Len() int {
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()
	return len(m.idx)
}
