package sqladapter

import (
	"context"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/nyan233/sokv/benchmarks/tpcc"
)

type replayBackend struct {
	name   string
	config Config
	store  *Store
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func fixtureConfig(t testing.TB, backend string) Config {
	t.Helper()
	dir, err := os.MkdirTemp("", "sokv-sqlite-tpcc-test-")
	must(t, err)
	t.Logf("retained artifacts: %s", dir)
	return Config{Backend: backend, Dir: dir, Name: "tpcc", CachePages: 256, Clients: 4, IOWorkers: 2, QueueDepth: 256}
}

func TestValidateRejectsInconsistentRows(t *testing.T) {
	ctx := context.Background()
	s, err := Open(fixtureConfig(t, "sokv"))
	must(t, err)
	defer func() { must(t, s.Close()) }()
	scale := tpcc.Scale{Warehouses: 1, Districts: 1, Items: 15, Customers: 3, PendingOrders: 1}
	must(t, tpcc.Load(ctx, s, scale, 37, 128))
	tx, err := s.Begin(ctx, false)
	must(t, err)
	defer func() { must(t, tx.Rollback()) }()
	warehouse, found, err := tx.Get(tpcc.Warehouse, 1)
	must(t, err)
	if !found {
		t.Fatal("missing seed warehouse")
	}
	ytd := fieldOffset(tpcc.Warehouse, "ytd")
	warehouse[ytd] = warehouse[ytd].(int64) + 1
	must(t, tx.Update(tpcc.Warehouse, 1, warehouse))
	must(t, tx.Commit())
	if _, err := tpcc.Validate(ctx, s, scale); err == nil || !strings.Contains(err.Error(), "YTD differs from its districts") {
		t.Fatalf("validation accepted an inconsistent warehouse balance or returned an unexpected error: %v", err)
	}
}

func readFixtureRow(t *testing.T, ctx context.Context, backend tpcc.Store, table tpcc.Table, key tpcc.Key) tpcc.Row {
	t.Helper()
	tx, err := backend.Begin(ctx, true)
	must(t, err)
	defer func() { must(t, tx.Rollback()) }()
	row, found, err := tx.Get(table, key)
	must(t, err)
	if !found {
		t.Fatalf("%s key %d is missing", tpcc.Schema[table].Name, key)
	}
	return row
}

func fieldOffset(table tpcc.Table, name string) int {
	for i, column := range tpcc.Schema[table].Columns {
		if column.Name == name {
			return i
		}
	}
	panic("test references a missing TPC-C column: " + name)
}

func forceSurnameMedian(t *testing.T, ctx context.Context, s tpcc.Store) {
	t.Helper()
	tx, err := s.Begin(ctx, false)
	must(t, err)
	defer func() { must(t, tx.Rollback()) }()
	for i, first := range []string{"Delta", "Beta", "Alpha", "Gamma"} {
		key := tpcc.DistrictRecordKey(2, 2, int64(i+1))
		customer, found, err := tx.Get(tpcc.Customer, key)
		must(t, err)
		if !found {
			t.Fatal("surname fixture customer is missing")
		}
		customer[fieldOffset(tpcc.Customer, "first")] = first
		customer[fieldOffset(tpcc.Customer, "last")] = "REPLAY"
		if first == "Beta" {
			customer[fieldOffset(tpcc.Customer, "credit")] = "BC"
		}
		must(t, tx.Update(tpcc.Customer, key, customer))
	}
	must(t, tx.Commit())
}

func TestTPCCTwoBackendsReplay(t *testing.T) {
	ctx := context.Background()
	scale := tpcc.Scale{Warehouses: 2, Districts: 2, Items: 32, Customers: 12, PendingOrders: 3}
	backends := []replayBackend{
		{name: "sokv"},
		{name: "sqlite"},
	}
	for i := range backends {
		b := &backends[i]
		b.config = fixtureConfig(t, b.name)
		var err error
		b.store, err = Open(b.config)
		must(t, err)
		t.Cleanup(func() { must(t, b.store.Close()) })
		must(t, tpcc.Load(ctx, b.store, scale, 67, 128))
		forceSurnameMedian(t, ctx, b.store)
	}
	checkState := func() tpcc.Validation {
		t.Helper()
		kv, err := tpcc.Validate(ctx, backends[0].store, scale)
		must(t, err)
		sql, err := tpcc.Validate(ctx, backends[1].store, scale)
		must(t, err)
		if !reflect.DeepEqual(kv, sql) {
			t.Fatalf("different logical database states\nsokv:  %+v\nSQLite: %+v", kv, sql)
		}
		return kv
	}
	state := checkState()

	newOrder := tpcc.Request{Kind: tpcc.NewOrderTxn, Warehouse: 1, District: 1, Customer: 1, Timestamp: 1_700_001_001,
		Lines: []tpcc.LineInput{
			{Item: 1, SupplyWarehouse: 2, Quantity: 3}, {Item: 2, SupplyWarehouse: 1, Quantity: 2},
			{Item: 3, SupplyWarehouse: 1, Quantity: 2}, {Item: 4, SupplyWarehouse: 1, Quantity: 2},
			{Item: 5, SupplyWarehouse: 1, Quantity: 2},
		}}
	invalid := newOrder
	invalid.Lines = slices.Clone(newOrder.Lines)
	invalid.Lines[len(invalid.Lines)-1].Item = scale.Items + 1
	invalid.InvalidItem = true

	sqlStore := backends[1].store
	remoteStock := tpcc.StockKey(2, 1)
	stockBefore := readFixtureRow(t, ctx, sqlStore, tpcc.Stock, remoteStock)
	remoteCustomer := tpcc.DistrictRecordKey(2, 2, 2)
	customerBefore := readFixtureRow(t, ctx, sqlStore, tpcc.Customer, remoteCustomer)

	for _, request := range []tpcc.Request{
		newOrder,
		invalid,
		{Kind: tpcc.PaymentTxn, Warehouse: 1, District: 1, CustomerWarehouse: 2, CustomerDistrict: 2, ByLast: true,
			Last: "REPLAY", Amount: 2_500, Timestamp: 1_700_001_003, HistoryKey: 1 << 62},
		{Kind: tpcc.OrderStatusTxn, Warehouse: 2, District: 2, CustomerWarehouse: 2, CustomerDistrict: 2, ByLast: true, Last: "REPLAY"},
		{Kind: tpcc.OrderStatusTxn, Warehouse: 1, District: 1, CustomerWarehouse: 1, CustomerDistrict: 1, Customer: 1},
		{Kind: tpcc.DeliveryTxn, Warehouse: 1, Districts: scale.Districts, Carrier: 7, Timestamp: 1_700_001_004},
		{Kind: tpcc.StockLevelTxn, Warehouse: 1, District: 1, Threshold: 17},
	} {
		var outcomes []tpcc.Outcome
		for _, b := range backends {
			outcome, err := tpcc.ExecuteResult(ctx, b.store, request)
			if request.InvalidItem {
				if !errors.Is(err, tpcc.ErrInvalidItem) {
					t.Fatalf("%s invalid final item: %v", b.name, err)
				}
			} else if err != nil {
				t.Fatalf("%s %s: %v", b.name, tpcc.KindNames[request.Kind], err)
			}
			outcomes = append(outcomes, outcome)
		}
		if !reflect.DeepEqual(outcomes[0], outcomes[1]) {
			t.Fatalf("%s produced different outcomes: sokv %+v, SQLite %+v", tpcc.KindNames[request.Kind], outcomes[0], outcomes[1])
		}
		outcome := outcomes[1]
		if request.ByLast && outcome.CustomerID != 2 {
			t.Fatalf("four matches should select customer 2 at the lower median: %+v", outcome)
		}
		if request.Kind == tpcc.OrderStatusTxn && request.Customer == 1 && outcome.OrderID != scale.Customers+1 {
			t.Fatalf("order-status missed the newly inserted order: %+v", outcome)
		}
		if request.Kind == tpcc.DeliveryTxn && outcome.DeliveredOrders != scale.Districts {
			t.Fatalf("delivery should consume one pending order per district: %+v", outcome)
		}
		nextState := checkState()
		if (request.InvalidItem || request.Kind == tpcc.OrderStatusTxn || request.Kind == tpcc.StockLevelTxn) && !reflect.DeepEqual(state, nextState) {
			t.Fatalf("%s changed state during an abort or read-only transaction", tpcc.KindNames[request.Kind])
		}
		state = nextState
	}

	stockAfter := readFixtureRow(t, ctx, sqlStore, tpcc.Stock, remoteStock)
	remoteCount := fieldOffset(tpcc.Stock, "remote_count")
	stockYTD := fieldOffset(tpcc.Stock, "ytd")
	if stockAfter[remoteCount].(int64) != stockBefore[remoteCount].(int64)+1 || stockAfter[stockYTD].(int64) != stockBefore[stockYTD].(int64)+3 {
		t.Fatalf("remote stock was not updated exactly once: before %v, after %v", stockBefore, stockAfter)
	}
	customerAfter := readFixtureRow(t, ctx, sqlStore, tpcc.Customer, remoteCustomer)
	paymentCount := fieldOffset(tpcc.Customer, "payment_count")
	paymentTotal := fieldOffset(tpcc.Customer, "ytd_payment")
	data := fieldOffset(tpcc.Customer, "data")
	if customerAfter[paymentCount].(int64) != customerBefore[paymentCount].(int64)+1 ||
		customerAfter[paymentTotal].(int64) != customerBefore[paymentTotal].(int64)+2_500 ||
		customerAfter[data] == customerBefore[data] {
		t.Fatalf("remote bad-credit payment did not update its customer: before %v, after %v", customerBefore, customerAfter)
	}

	for i := range backends {
		b := &backends[i]
		must(t, b.store.Close())
		var err error
		b.store, err = Open(b.config)
		must(t, err)
	}
	if reopened := checkState(); !reflect.DeepEqual(state, reopened) {
		t.Fatalf("reopen changed the logical database: before %+v, after %+v", state, reopened)
	}
}

func TestConcurrentLedgerValidation(t *testing.T) {
	for _, backend := range []string{"sokv", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			cfg := fixtureConfig(t, backend)
			cfg.Clients = 8
			s, err := Open(cfg)
			must(t, err)
			scale := tpcc.Scale{Warehouses: 2, Districts: 3, Items: 300, Customers: 32, PendingOrders: 10}
			must(t, tpcc.Load(context.Background(), s, scale, 91, 128))
			report, err := tpcc.Run(context.Background(), s, tpcc.RunConfig{Scale: scale, Seed: 42, Clients: 8, RunID: 1, MaxRetries: 1000, Operations: 100})
			must(t, err)
			if report.Totals.UnexpectedErrors != 0 || report.Totals.Commits+report.Totals.ExpectedAborts != 800 {
				t.Fatalf("invalid counts: %+v", report.Totals)
			}
			must(t, s.Close())
			s, err = Open(cfg)
			must(t, err)
			defer func() { must(t, s.Close()) }()
			_, err = tpcc.Validate(context.Background(), s, scale)
			must(t, err)
		})
	}
}
