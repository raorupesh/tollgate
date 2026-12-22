package pipeline

import (
	"container/list"
	"time"

	"github.com/raorupesh/tollgate/internal/spans"
)

// decisionCache remembers recent sampling decisions so that spans arriving
// after their trace was decided follow the same decision. It is bounded in
// size (FIFO eviction) and entries expire after ttl. Not safe for
// concurrent use; the sampler's mutex guards it.
type decisionCache struct {
	max int
	ttl time.Duration
	m   map[spans.TraceID]*list.Element
	l   *list.List // front = oldest
}

type cacheEntry struct {
	id   spans.TraceID
	keep bool
	exp  time.Time
}

func newDecisionCache(max int, ttl time.Duration) *decisionCache {
	return &decisionCache{max: max, ttl: ttl, m: make(map[spans.TraceID]*list.Element), l: list.New()}
}

func (c *decisionCache) get(id spans.TraceID, now time.Time) (keep, ok bool) {
	el, ok := c.m[id]
	if !ok {
		return false, false
	}
	e := el.Value.(*cacheEntry)
	if now.After(e.exp) {
		c.l.Remove(el)
		delete(c.m, id)
		return false, false
	}
	return e.keep, true
}

func (c *decisionCache) put(id spans.TraceID, keep bool, now time.Time) {
	if el, ok := c.m[id]; ok {
		c.l.Remove(el)
	}
	c.m[id] = c.l.PushBack(&cacheEntry{id: id, keep: keep, exp: now.Add(c.ttl)})
	c.trim()
}

func (c *decisionCache) resize(max int, ttl time.Duration) {
	c.max, c.ttl = max, ttl
	c.trim()
}

func (c *decisionCache) trim() {
	for c.l.Len() > c.max {
		el := c.l.Front()
		c.l.Remove(el)
		delete(c.m, el.Value.(*cacheEntry).id)
	}
}
