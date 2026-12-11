package tpcc

import (
	"errors"
	"math/rand/v2"
	"strings"
)

type Scale struct {
	Warehouses    int64 `json:"warehouses"`
	Items         int64 `json:"items"`
	Districts     int64 `json:"districts"`
	Customers     int64 `json:"customers"` // Also the initial order count per district.
	PendingOrders int64 `json:"pending_orders"`
}

var StandardScale = Scale{Warehouses: 1, Items: 100000, Districts: 10, Customers: 3000, PendingOrders: 900}

func (s Scale) check() error {
	if s.Warehouses < 1 || s.Warehouses > 65535 || s.Items < 15 || s.Items > 100000 ||
		s.Districts < 1 || s.Districts > 10 || s.Customers < 1 || s.Customers > 3000 ||
		s.PendingOrders < 0 || s.PendingOrders >= s.Customers {
		return errors.New("scale requires warehouses 1–65535, items 15–100000, districts 1–10, customers 1–3000 and 0 <= pending orders < customers")
	}
	return nil
}

type Kind uint8

const (
	NewOrderTxn Kind = iota
	PaymentTxn
	OrderStatusTxn
	DeliveryTxn
	StockLevelTxn
	Kinds
)

var KindNames = [Kinds]string{"new_order", "payment", "order_status", "delivery", "stock_level"}

type LineInput struct {
	Item, SupplyWarehouse, Quantity int64
}

type Request struct {
	Kind                                                         Kind
	Warehouse, District, Customer                                int64
	CustomerWarehouse, CustomerDistrict                          int64
	Last                                                         string
	ByLast, InvalidItem                                          bool
	Amount, Carrier, Threshold, Timestamp, HistoryKey, Districts int64
	Lines                                                        []LineInput
}

type nurandConstants struct{ loadLast, runLast, customer, item int64 }

func constants(seed uint64) nurandConstants {
	r := rand.New(rand.NewPCG(seed, 0xba11ce))
	c := nurandConstants{loadLast: uniform(r, 0, 255), customer: uniform(r, 0, 1023), item: uniform(r, 0, 8191)}
	for {
		c.runLast = uniform(r, 0, 255)
		delta := max(c.runLast-c.loadLast, c.loadLast-c.runLast)
		if delta >= 65 && delta <= 119 && delta != 96 && delta != 112 {
			return c
		}
	}
}

func uniform(r *rand.Rand, lo, hi int64) int64 { return lo + r.Int64N(hi-lo+1) }

func nurand(r *rand.Rand, a, lo, hi, c int64) int64 {
	return ((uniform(r, 0, a)|uniform(r, lo, hi))+c)%(hi-lo+1) + lo
}

func lastName(n int64) string {
	syllables := [...]string{"BAR", "OUGHT", "ABLE", "PRI", "PRES", "ESE", "ANTI", "CALLY", "ATION", "EING"}
	return syllables[n/100] + syllables[n/10%10] + syllables[n%10]
}

func stringBetween(r *rand.Rand, alphabet string, lo, hi int64) string {
	var b strings.Builder
	n := int(uniform(r, lo, hi))
	b.Grow(n)
	for range n {
		b.WriteByte(alphabet[r.IntN(len(alphabet))])
	}
	return b.String()
}

func alpha(r *rand.Rand, lo, hi int64) string {
	return stringBetween(r, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz", lo, hi)
}

func digits(r *rand.Rand, n int64) string { return stringBetween(r, "0123456789", n, n) }

func otherWarehouse(r *rand.Rand, scale Scale, home int64) int64 {
	w := uniform(r, 1, scale.Warehouses-1)
	if w >= home {
		w++
	}
	return w
}

type Generator struct {
	scale     Scale
	r         *rand.Rand
	constants nurandConstants
	warehouse int64
	district  int64
	history   int64
	timestamp int64
	sequence  int64
}

// NewGenerator gives one client a stable stream. Warm-up and measurement are
// separate streams with disjoint History keys. Each call to Next consumes one
// logical request regardless of how often execution retries it.
func NewGenerator(scale Scale, seed uint64, runID, client int, warmup bool) *Generator {
	phase := int64(0)
	timeSlot := int64(1 << 31)
	if warmup {
		phase = 1 << 31
		timeSlot = 0
	}
	return &Generator{
		scale: scale, r: rand.New(rand.NewPCG(seed, uint64(runID)<<48|uint64(client)<<32|uint64(phase)|1)), constants: constants(seed),
		warehouse: int64(client)%scale.Warehouses + 1,
		district:  int64(client)/scale.Warehouses%scale.Districts + 1,
		history:   1<<62 | int64(runID)<<48 | int64(client)<<32 | phase,
		timestamp: seedTimestamp + 1_000_000 + int64(runID)<<32 + timeSlot,
	}
}

func (g *Generator) Next() Request {
	g.sequence++
	r, s, c := g.r, g.scale, g.constants
	w, d := g.warehouse, uniform(r, 1, s.Districts)
	q := Request{Warehouse: w, District: d, CustomerWarehouse: w, CustomerDistrict: d, Districts: s.Districts,
		HistoryKey: g.history + g.sequence, Timestamp: g.timestamp + g.sequence}
	roll := uniform(r, 1, 100)
	switch {
	case roll <= 45:
		q.Kind = NewOrderTxn
		q.Customer = nurand(r, 1023, 1, s.Customers, c.customer)
		q.Lines = make([]LineInput, uniform(r, 5, 15))
		for i := range q.Lines {
			item := nurand(r, 8191, 1, s.Items, c.item)
			supply := w
			if s.Warehouses > 1 && uniform(r, 1, 100) == 1 {
				supply = otherWarehouse(r, s, w)
			}
			q.Lines[i] = LineInput{item, supply, uniform(r, 1, 10)}
		}
		if uniform(r, 1, 100) == 1 {
			q.InvalidItem = true
			q.Lines[len(q.Lines)-1].Item = s.Items + 1
		}
	case roll <= 88:
		q.Kind = PaymentTxn
		q.Amount = uniform(r, 100, 500000)
		if s.Warehouses > 1 && uniform(r, 1, 100) <= 15 {
			q.CustomerWarehouse = otherWarehouse(r, s, w)
			q.CustomerDistrict = uniform(r, 1, s.Districts)
		}
		g.customer(&q)
	case roll <= 92:
		q.Kind = OrderStatusTxn
		g.customer(&q)
	case roll <= 96:
		q.Kind = DeliveryTxn
		q.Carrier = uniform(r, 1, 10)
	default:
		q.Kind = StockLevelTxn
		q.District = g.district
		q.Threshold = uniform(r, 10, 20)
	}
	return q
}

func (g *Generator) customer(q *Request) {
	q.ByLast = uniform(g.r, 1, 100) <= 60
	if q.ByLast {
		q.Last = lastName(nurand(g.r, 255, 0, min(999, g.scale.Customers-1), g.constants.runLast))
	} else {
		q.Customer = nurand(g.r, 1023, 1, g.scale.Customers, g.constants.customer)
	}
}
