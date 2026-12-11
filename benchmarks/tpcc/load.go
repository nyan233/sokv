package tpcc

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
)

const seedTimestamp = 1735689600000000 // microseconds since Unix epoch, fixed for repeatable loads

type loader struct {
	ctx   context.Context
	store Store
	tx    Tx
	batch int
	count int
}

func (l *loader) insert(table Table, key Key, row Row) error {
	if l.tx == nil {
		tx, err := l.store.Begin(l.ctx, false)
		if err != nil {
			return err
		}
		l.tx = tx
	}
	if err := l.tx.Insert(table, key, row); err != nil {
		return fmt.Errorf("load %s %d: %w", Schema[table].Name, key, err)
	}
	l.count++
	if l.count == l.batch {
		return l.commit()
	}
	return nil
}

func (l *loader) commit() error {
	if l.tx == nil {
		return nil
	}
	err := l.tx.Commit()
	if err != nil {
		err = errors.Join(err, l.tx.Rollback())
	}
	l.tx, l.count = nil, 0
	return err
}

func appendAddress(row Row, r *rand.Rand) Row {
	return append(row, alpha(r, 10, 20), alpha(r, 10, 20), alpha(r, 10, 20), stringBetween(r, "ABCDEFGHIJKLMNOPQRSTUVWXYZ", 2, 2), digits(r, 4)+"11111")
}

func selectTenth(r *rand.Rand, count int64) map[int64]bool {
	selected := make(map[int64]bool, count/10)
	for _, i := range r.Perm(int(count))[:count/10] {
		selected[int64(i)+1] = true
	}
	return selected
}

func itemData(r *rand.Rand, original bool) string {
	value := alpha(r, 26, 50)
	if original {
		pos := r.IntN(len(value) - len("ORIGINAL") + 1)
		value = value[:pos] + "ORIGINAL" + value[pos+len("ORIGINAL"):]
	}
	return value
}

// Load creates and populates an empty Store in bounded durable transactions.
func Load(ctx context.Context, store Store, scale Scale, seed uint64, batch int) (err error) {
	if err := scale.check(); err != nil {
		return err
	}
	if batch < 1 {
		return errors.New("load batch must be positive")
	}
	if err := store.Create(ctx); err != nil {
		return err
	}
	l := loader{ctx: ctx, store: store, batch: batch}
	defer func() {
		if l.tx != nil {
			err = errors.Join(err, l.tx.Rollback())
		}
	}()
	r := rand.New(rand.NewPCG(seed, 0x5eed))
	original := selectTenth(r, scale.Items)
	for i := int64(1); i <= scale.Items; i++ {
		if err := l.insert(Item, i, Row{uniform(r, 1, 10000), uniform(r, 100, 10000), alpha(r, 14, 24), itemData(r, original[i])}); err != nil {
			return err
		}
	}
	lst := constants(seed).loadLast
	for w := int64(1); w <= scale.Warehouses; w++ {
		warehouse := appendAddress(Row{uniform(r, 0, 2000), 1000 * scale.Customers * scale.Districts, alpha(r, 6, 10)}, r)
		if err := l.insert(Warehouse, w, warehouse); err != nil {
			return err
		}
		if err := l.loadStock(r, scale, w); err != nil {
			return err
		}
		for d := int64(1); d <= scale.Districts; d++ {
			if err := l.loadDistrict(r, scale, w, d, lst); err != nil {
				return err
			}
		}
	}
	return l.commit()
}

func (l *loader) loadStock(r *rand.Rand, scale Scale, w int64) error {
	original := selectTenth(r, scale.Items)
	for i := int64(1); i <= scale.Items; i++ {
		row := Row{w, i, uniform(r, 10, 100), int64(0), int64(0), int64(0)}
		for range 10 {
			row = append(row, alpha(r, 24, 24))
		}
		row = append(row, itemData(r, original[i]))
		if err := l.insert(Stock, StockKey(w, i), row); err != nil {
			return err
		}
	}
	return nil
}

func (l *loader) loadDistrict(r *rand.Rand, s Scale, w, d, loadLast int64) error {
	district := appendAddress(Row{w, d, uniform(r, 0, 2000), 1000 * s.Customers, s.Customers + 1, alpha(r, 6, 10)}, r)
	if err := l.insert(District, DistrictKey(w, d), district); err != nil {
		return err
	}
	badCredit := selectTenth(r, s.Customers)
	for c := int64(1); c <= s.Customers; c++ {
		last := c - 1
		if c > 1000 {
			last = nurand(r, 255, 0, 999, loadLast)
		}
		credit := "GC"
		if badCredit[c] {
			credit = "BC"
		}
		customer := appendAddress(Row{w, d, c, int64(seedTimestamp), int64(5000000), uniform(r, 0, 5000), int64(-1000), int64(1000), int64(1), int64(0), alpha(r, 8, 16), "OE", lastName(last)}, r)
		customer = append(customer, digits(r, 16), credit, alpha(r, 300, 500))
		key := DistrictRecordKey(w, d, c)
		if err := l.insert(Customer, key, customer); err != nil {
			return err
		}
		if err := l.insert(History, key, Row{w, d, c, w, d, int64(seedTimestamp), int64(1000), alpha(r, 12, 24)}); err != nil {
			return err
		}
	}
	for i, customer := range r.Perm(int(s.Customers)) {
		o := int64(i) + 1
		if err := l.loadOrder(r, s, w, d, o, int64(customer)+1); err != nil {
			return err
		}
	}
	return nil
}

func (l *loader) loadOrder(r *rand.Rand, s Scale, w, d, o, c int64) error {
	key := DistrictRecordKey(w, d, o)
	entry, carrier, delivered := int64(seedTimestamp)+o, int64(0), int64(0)
	count := uniform(r, 5, 15)
	if o <= s.Customers-s.PendingOrders {
		carrier, delivered = uniform(r, 1, 10), entry
	}
	if err := l.insert(Orders, key, Row{w, d, o, c, entry, carrier, count, int64(1)}); err != nil {
		return err
	}
	if carrier == 0 {
		if err := l.insert(NewOrder, key, Row{w, d, o}); err != nil {
			return err
		}
	}
	for line := int64(1); line <= count; line++ {
		amount := int64(0)
		if delivered == 0 {
			amount = uniform(r, 1, 999999)
		}
		item := uniform(r, 1, s.Items)
		if err := l.insert(OrderLine, OrderLineKey(w, d, o, line), Row{w, d, o, line, item, w, delivered, int64(5), amount, alpha(r, 24, 24)}); err != nil {
			return err
		}
	}
	return nil
}
