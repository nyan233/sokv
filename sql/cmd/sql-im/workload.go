package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

const operations = 7

var opNames = [operations]string{"contacts_page", "conversation_list", "message_point", "history_page", "latest_messages", "send_message", "mark_read"}

type workload struct {
	l                                                                          layout
	read, write                                                                *sql.DB
	contacts, conversations, point, history, conversation, insert, update, ack *sql.Stmt
	mu                                                                         sync.Mutex
	sent                                                                       map[int64]witness
}

// A worker uses at most one connection at a time. Independent pools with one
// slot per worker prevent writer connection queues from consuming read slots.
func prepare(ctx context.Context, kv *sokv.DB, l layout, readers, writers int) (*workload, error) {
	w := &workload{l: l, read: sql.OpenDB(sokvsql.NewConnector(kv)), write: sql.OpenDB(sokvsql.NewConnector(kv)), sent: make(map[int64]witness)}
	w.read.SetMaxOpenConns(readers)
	w.read.SetMaxIdleConns(readers)
	w.write.SetMaxOpenConns(max(1, writers))
	w.write.SetMaxIdleConns(max(1, writers))
	for _, s := range []struct {
		db    *sql.DB
		dst   **sql.Stmt
		query string
	}{
		{w.read, &w.contacts, contactPageSQL}, {w.read, &w.conversations, conversationSQL}, {w.read, &w.point, messagePointSQL}, {w.read, &w.history, messagePageSQL},
		{w.write, &w.conversation, conversationPointSQL}, {w.write, &w.insert, sendSQL}, {w.write, &w.update, updateConversationSQL}, {w.write, &w.ack, ackSQL},
	} {
		var err error
		*s.dst, err = s.db.PrepareContext(ctx, s.query)
		if err != nil {
			w.close()
			return nil, err
		}
	}
	return w, nil
}
func (w *workload) close() error {
	var err error
	for _, stmt := range []*sql.Stmt{w.contacts, w.conversations, w.point, w.history, w.conversation, w.insert, w.update, w.ack} {
		if stmt != nil {
			err = errors.Join(err, stmt.Close())
		}
	}
	return errors.Join(err, w.read.Close(), w.write.Close())
}

func (w *workload) plans(ctx context.Context) (map[string][2]string, error) {
	out := make(map[string][2]string)
	for _, q := range []struct {
		name, query, want string
		args              []any
	}{
		{"contacts", contactPageSQL, "index ordered scan", []any{1, 1, 51}},
		{"conversations", conversationSQL, "index range", []any{1}},
		{"point", messagePointSQL, "primary lookup", []any{1}},
		{"history", messagePageSQL, "index reverse scan", []any{1, 1, messageID(w.l, 1, 51)}},
	} {
		var access string
		var index sql.NullString
		if err := w.read.QueryRowContext(ctx, "EXPLAIN "+q.query, q.args...).Scan(&access, &index); err != nil {
			return nil, err
		}
		if access != q.want {
			return nil, fmt.Errorf("%s unexpectedly uses %s", q.name, access)
		}
		out[q.name] = [2]string{access, index.String}
	}
	return out, nil
}

type request struct {
	kind                      int
	owner, conv, seq, contact int64
}

func choose(r *rand.Rand, l layout, locality string, writer bool) request {
	owners := l.Owners
	if locality == "hot" && r.IntN(100) < 80 {
		owners = max(1, owners/100)
	}
	q := request{owner: r.Int64N(owners) + 1, seq: r.Int64N(l.Messages) + 1, contact: r.Int64N(l.Contacts) + 1}
	q.conv = (q.owner-1)*l.Conversations + r.Int64N(l.Conversations) + 1
	if writer {
		q.kind = 5
		if r.IntN(100) >= 80 {
			q.kind = 6
		}
		return q
	}
	n := r.IntN(100)
	switch {
	case n < 15:
		q.kind = 0
	case n < 30:
		q.kind = 1
	case n < 50:
		q.kind = 2
	case n < 80:
		q.kind = 3
	default:
		q.kind = 4
	}
	return q
}

func (w *workload) execute(ctx context.Context, q request) (int64, error) {
	switch q.kind {
	case 0:
		first := (q.owner-1)*w.l.Contacts + q.contact
		end := min(first+50, q.owner*w.l.Contacts+1)
		rows, err := w.contacts.QueryContext(ctx, q.owner, first, end)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		var count int64
		for rows.Next() {
			var id, owner, peer int64
			var name string
			if err := rows.Scan(&id, &owner, &peer, &name); err != nil {
				return count, err
			}
			if id != first+count || owner != q.owner || peer != (id-1)%w.l.Contacts+1 || name != fmt.Sprintf("contact-%d", peer) {
				return count, errors.New("contact page mismatch")
			}
			count++
		}
		if err := rows.Err(); err != nil {
			return count, err
		}
		if count != end-first {
			return count, errors.New("contact page incomplete")
		}
		return count, nil
	case 1:
		rows, err := w.conversations.QueryContext(ctx, q.owner)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		var count, last int64
		seen := make(map[int64]bool)
		for rows.Next() {
			var id, owner, seq, unread, at int64
			if err := rows.Scan(&id, &owner, &seq, &unread, &at); err != nil {
				return count, err
			}
			if owner != q.owner || (id-1)/w.l.Conversations+1 != owner || seq < w.l.Messages || unread < 0 || at != seq || count > 0 && at > last || seen[id] {
				return count, errors.New("conversation list mismatch")
			}
			seen[id] = true
			last = at
			count++
		}
		if err := rows.Err(); err != nil {
			return count, err
		}
		if count != w.l.Conversations {
			return count, errors.New("conversation list incomplete")
		}
		return count, nil
	case 2:
		id := messageID(w.l, q.conv, q.seq)
		var got, conv, crc int64
		var body string
		if err := w.point.QueryRowContext(ctx, id).Scan(&got, &conv, &crc, &body); err != nil {
			return 0, err
		}
		if got != id {
			return 0, errors.New("wrong point message")
		}
		return 1, checkMessage(w.l, got, conv, crc, body)
	case 3:
		end := max(int64(50), q.seq)
		return w.page(ctx, w.history, q.conv, end)
	case 4:
		tx, err := w.read.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return 0, err
		}
		defer tx.Rollback()
		var seq, unread int64
		if err := tx.QueryRowContext(ctx, conversationPointSQL, q.conv).Scan(&seq, &unread); err != nil {
			return 0, err
		}
		stmt := tx.StmtContext(ctx, w.history)
		defer stmt.Close()
		n, err := w.page(ctx, stmt, q.conv, seq)
		if err != nil {
			return n, err
		}
		return n, tx.Commit()
	case 5:
		return w.send(ctx, q.conv)
	case 6:
		return 1, execRows(ctx, w.ack, 1, q.conv)
	}
	return 0, errors.New("unknown operation")
}

func (w *workload) page(ctx context.Context, stmt *sql.Stmt, conv, end int64) (int64, error) {
	first := max(int64(1), end-49)
	rows, err := stmt.QueryContext(ctx, conv, messageID(w.l, conv, first), messageID(w.l, conv, end+1))
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var count int64
	for rows.Next() {
		var id, c, crc int64
		var body string
		if err := rows.Scan(&id, &c, &crc, &body); err != nil {
			return count, err
		}
		if c != conv || id != messageID(w.l, conv, end-count) {
			return count, errors.New("message page order or membership mismatch")
		}
		if err := checkMessage(w.l, id, c, crc, body); err != nil {
			return count, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return count, err
	}
	if count != end-first+1 {
		return count, fmt.Errorf("message page incomplete: got %d expected %d", count, end-first+1)
	}
	return count, nil
}

func (w *workload) send(ctx context.Context, conv int64) (int64, error) {
	tx, err := w.write.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var seq, unread int64
	if err := tx.StmtContext(ctx, w.conversation).QueryRowContext(ctx, conv).Scan(&seq, &unread); err != nil {
		return 0, err
	}
	id := messageID(w.l, conv, seq+1)
	if err := execRows(ctx, tx.StmtContext(ctx, w.insert), 1, messageArgs(w.l, id)...); err != nil {
		return 0, err
	}
	if err := execRows(ctx, tx.StmtContext(ctx, w.update), 1, seq+1, seq+1, conv); err != nil {
		return 0, err
	}
	// Verify read-your-writes before commit without borrowing a read connection.
	var got, gotConv, crc int64
	var body string
	if err := tx.QueryRowContext(ctx, messagePointSQL, id).Scan(&got, &gotConv, &crc, &body); err != nil {
		return 0, err
	}
	if got != id {
		return 0, errors.New("read-your-writes returned a different message")
	}
	if err := checkMessage(w.l, got, gotConv, crc, body); err != nil {
		return 0, err
	}
	var afterSeq, afterUnread int64
	if err := tx.StmtContext(ctx, w.conversation).QueryRowContext(ctx, conv).Scan(&afterSeq, &afterUnread); err != nil {
		return 0, err
	}
	if afterSeq != seq+1 || afterUnread != unread+1 {
		return 0, errors.New("send did not atomically update conversation")
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	w.mu.Lock()
	entry := w.sent[conv]
	if entry.Sent == 0 || seq < entry.Initial {
		entry.Initial = seq
	}
	entry.Sent++
	w.sent[conv] = entry
	w.mu.Unlock()
	return 2, nil
}

type metric struct {
	Requests     int64   `json:"requests"`
	Success      int64   `json:"success"`
	Rows         int64   `json:"rows"`
	Attempts     int64   `json:"attempts"`
	Conflicts    int64   `json:"conflicts"`
	Retries      int64   `json:"retries"`
	Exhausted    int64   `json:"conflict_exhausted"`
	Errors       int64   `json:"unexpected_errors"`
	P50          float64 `json:"p50_ms"`
	P95          float64 `json:"p95_ms"`
	P99          float64 `json:"p99_ms"`
	Max          float64 `json:"max_ms"`
	GuardSeconds float64 `json:"guard_seconds"`
	latency      []time.Duration
}

func (m *metric) add(n metric) {
	m.Requests += n.Requests
	m.Success += n.Success
	m.Rows += n.Rows
	m.Attempts += n.Attempts
	m.Conflicts += n.Conflicts
	m.Retries += n.Retries
	m.Exhausted += n.Exhausted
	m.Errors += n.Errors
	m.GuardSeconds += n.GuardSeconds
	m.latency = append(m.latency, n.latency...)
}
func (m *metric) summarize() {
	slices.Sort(m.latency)
	if len(m.latency) > 0 {
		at := func(p int) float64 { return float64(m.latency[(len(m.latency)-1)*p/100]) / float64(time.Millisecond) }
		m.P50 = at(50)
		m.P95 = at(95)
		m.P99 = at(99)
		m.Max = float64(m.latency[len(m.latency)-1]) / float64(time.Millisecond)
	}
}

type poolWait struct {
	Count   int64   `json:"wait_count"`
	Seconds float64 `json:"wait_seconds"`
	Max     int     `json:"max_connections"`
}

func waitDelta(a, b sql.DBStats) poolWait {
	return poolWait{b.WaitCount - a.WaitCount, (b.WaitDuration - a.WaitDuration).Seconds(), b.MaxOpenConnections}
}

type phaseResult struct {
	Seconds     float64           `json:"seconds"`
	ReadRate    float64           `json:"reads_per_second"`
	WriteRate   float64           `json:"commits_per_second"`
	Read        metric            `json:"read"`
	Write       metric            `json:"write"`
	Operations  map[string]metric `json:"operations"`
	ReadPool    poolWait          `json:"read_pool"`
	WritePool   poolWait          `json:"write_pool"`
	CacheHits   uint64            `json:"cache_hits"`
	CacheMisses uint64            `json:"cache_misses"`
	WALBefore   uint64            `json:"wal_generation_before"`
	WALAfter    uint64            `json:"wal_generation_after"`
}

func phase(parent context.Context, kv *sokv.DB, w *workload, c config, g *budgetGuard, counts [2]int, duration time.Duration, seed uint64) (phaseResult, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	samples := make([][operations]metric, counts[0]+counts[1])
	var wg sync.WaitGroup
	ready := make(chan struct{})
	readBefore, writeBefore, statsBefore := w.read.Stats(), w.write.Stats(), kv.Stats()
	var deadline time.Time
	for worker := range samples {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(worker+1)))
			<-ready
			for time.Now().Before(deadline) && ctx.Err() == nil {
				q := choose(r, w.l, c.locality, worker >= counts[0])
				m := &samples[worker][q.kind]
				begin := time.Now()
				m.Requests++
				for attempt := 0; ; attempt++ {
					var release func()
					if q.kind >= 5 {
						beg := time.Now()
						_, rel, err := g.reserveCached(4 * MiB)
						m.GuardSeconds += time.Since(beg).Seconds()
						if err != nil {
							m.Errors++
							cancel(err)
							break
						}
						release = rel
					}
					m.Attempts++
					rows, err := w.execute(ctx, q)
					if release != nil {
						g.performedWrites(1)
						release()
					}
					if err == nil {
						m.Success++
						m.Rows += rows
						break
					}
					if !errors.Is(err, sokv.ErrConflict) || q.kind < 5 {
						m.Errors++
						cancel(fmt.Errorf("%s: %w", opNames[q.kind], err))
						break
					}
					m.Conflicts++
					if attempt >= c.retries {
						m.Exhausted++
						break
					}
					m.Retries++
					backoff := 100*time.Microsecond*time.Duration(1<<min(attempt, 7)) + time.Duration(r.IntN(200))*time.Microsecond
					select {
					case <-time.After(backoff):
					case <-ctx.Done():
					}
				}
				m.latency = append(m.latency, time.Since(begin))
			}
		}()
	}
	start := time.Now()
	deadline = start.Add(duration)
	close(ready)
	wg.Wait()
	seconds := time.Since(start).Seconds()
	result := phaseResult{Seconds: seconds, Operations: make(map[string]metric), ReadPool: waitDelta(readBefore, w.read.Stats()), WritePool: waitDelta(writeBefore, w.write.Stats())}
	for op, name := range opNames {
		var combined metric
		for _, client := range samples {
			combined.add(client[op])
		}
		combined.summarize()
		result.Operations[name] = combined
		if op < 5 {
			result.Read.add(combined)
		} else {
			result.Write.add(combined)
		}
	}
	result.Read.summarize()
	result.Write.summarize()
	result.ReadRate = float64(result.Read.Success) / seconds
	result.WriteRate = float64(result.Write.Success) / seconds
	after := kv.Stats()
	result.CacheHits = after.CacheHits - statsBefore.CacheHits
	result.CacheMisses = after.CacheMisses - statsBefore.CacheMisses
	result.WALBefore = statsBefore.WALGeneration
	result.WALAfter = after.WALGeneration
	if result.ReadPool.Count != 0 || result.WritePool.Count != 0 {
		return result, errors.Join(context.Cause(ctx), errors.New("unexpected connection-pool queueing"))
	}
	return result, context.Cause(ctx)
}
