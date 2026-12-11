package tpcc

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"math"
	"unicode/utf8"
)

// Validation describes one read-only snapshot of all nine business tables.
type Validation struct {
	Rows              map[string]int64 `json:"rows"`
	Digest            string           `json:"digest"`
	InvariantsChecked []string         `json:"invariants_checked"`
}

type districtLedger struct {
	ytd, payments, nextOrder, orders int64
	hasPending                       bool
}

type customerLedger struct {
	balance, paymentYTD, paymentCount, deliveryCount  int64
	paid, paidCount, deliveredAmount, deliveredOrders int64
	initialOrder                                      bool
}

type orderLedger struct {
	customer         Key
	lineCount, seen  int64
	deliveryDate     int64
	pending, queued  bool
	allLocal, remote bool
}

type stockTotals struct {
	quantity, orders, remote int64
}

type validator struct {
	ctx       context.Context
	tx        Tx
	scale     Scale
	digest    hash.Hash
	scratch   []byte
	rows      map[string]int64
	warehouse map[Key]int64
	district  map[Key]*districtLedger
	customer  map[Key]*customerLedger
	order     map[Key]*orderLedger
	stock     map[Key]stockTotals
	prices    []int64
}

// Validate checks the logical dataset and hashes every typed field in key
// order. The digest is independent of the adapter's physical representation.
func Validate(ctx context.Context, store Store, scale Scale) (result Validation, err error) {
	if err := scale.check(); err != nil {
		return result, err
	}
	tx, err := store.Begin(ctx, true)
	if err != nil {
		return result, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, tx.Rollback())
		}
	}()
	v := &validator{
		ctx: ctx, tx: tx, scale: scale, digest: sha256.New(), rows: make(map[string]int64, Tables),
		warehouse: make(map[Key]int64), district: make(map[Key]*districtLedger),
		customer: make(map[Key]*customerLedger), order: make(map[Key]*orderLedger),
		stock: make(map[Key]stockTotals), prices: make([]int64, scale.Items+1),
	}
	for _, scan := range []struct {
		table Table
		row   func(Key, Row) error
	}{
		{Warehouse, v.readWarehouse}, {District, v.readDistrict}, {Customer, v.readCustomer}, {Item, v.readItem},
		{Orders, v.readOrder}, {NewOrder, v.readPending}, {OrderLine, v.readLine}, {History, v.readHistory}, {Stock, v.readStock},
	} {
		if err := v.scan(scan.table, scan.row); err != nil {
			return result, err
		}
	}
	if err := v.reconcile(); err != nil {
		return result, err
	}
	if err := tx.Commit(); err != nil {
		return result, err
	}
	return Validation{
		Rows: v.rows, Digest: hex.EncodeToString(v.digest.Sum(nil)),
		InvariantsChecked: []string{
			"typed_rows_and_primary_keys", "entity_counts_and_references", "warehouse_district_history_totals",
			"customer_balances_and_counters", "order_ids_and_pending_queue", "order_lines_carriers_and_supply", "stock_totals",
		},
	}, nil
}

func (v *validator) scan(table Table, consume func(Key, Row) error) error {
	name := Schema[table].Name
	v.rows[name] = 0
	v.digest.Write([]byte{0, byte(table)})
	start := Key(math.MinInt64)
	chunk := func(end Key) error {
		rows, err := v.tx.Scan(table, start, end)
		if err != nil {
			return fmt.Errorf("scan %s: %w", name, err)
		}
		for i, record := range rows {
			if err := v.ctx.Err(); err != nil {
				return err
			}
			if record.Key < start || record.Key >= end || i > 0 && record.Key <= rows[i-1].Key {
				return fmt.Errorf("%s scan returned a key outside its ordered range: %d", name, record.Key)
			}
			if err := v.hashRow(table, record); err != nil {
				return fmt.Errorf("%s %d: %w", name, record.Key, err)
			}
			if err := consume(record.Key, record.Row); err != nil {
				return fmt.Errorf("%s %d: %w", name, record.Key, err)
			}
		}
		v.rows[name] += int64(len(rows))
		start = end
		return nil
	}
	switch table {
	case Customer, Orders, NewOrder, OrderLine:
		for w := int64(1); w <= v.scale.Warehouses; w++ {
			for d := int64(1); d <= v.scale.Districts; d++ {
				end := DistrictRecordKey(w, d+1, 0)
				if table == OrderLine {
					end = OrderLineKey(w, d+1, 0, 0)
				}
				if err := chunk(end); err != nil {
					return err
				}
			}
		}
	case Item, Stock:
		const batch = 8192
		for w := int64(1); w <= v.scale.Warehouses; w++ {
			for item := int64(1); item <= v.scale.Items; item += batch {
				end := min(v.scale.Items+1, item+batch)
				if table == Stock {
					end = StockKey(w, end)
				}
				if err := chunk(end); err != nil {
					return err
				}
			}
			if table == Item {
				break
			}
		}
	}
	if err := chunk(LastPrimaryKey); err != nil {
		return err
	}
	_, found, err := v.tx.Get(table, LastPrimaryKey)
	if err != nil {
		return fmt.Errorf("check %s key limit: %w", name, err)
	}
	if found {
		return fmt.Errorf("%s contains the reserved terminal key", name)
	}
	return nil
}

func (v *validator) hashRow(table Table, record Record) error {
	columns := Schema[table].Columns
	if len(record.Row) != len(columns) {
		return fmt.Errorf("got %d fields, want %d", len(record.Row), len(columns))
	}
	data := append(v.scratch[:0], 1)
	data = binary.LittleEndian.AppendUint64(data, uint64(record.Key))
	for i, col := range columns {
		switch col.Type {
		case Integer:
			n, ok := record.Row[i].(int64)
			if !ok {
				return fmt.Errorf("field %q expects INTEGER, got %T", col.Name, record.Row[i])
			}
			data = binary.LittleEndian.AppendUint64(data, uint64(n))
		case Text:
			s, ok := record.Row[i].(string)
			if !ok {
				return fmt.Errorf("field %q expects TEXT, got %T", col.Name, record.Row[i])
			}
			if !utf8.ValidString(s) {
				return fmt.Errorf("field %q contains invalid UTF-8", col.Name)
			}
			data = binary.AppendUvarint(data, uint64(len(s)))
			data = append(data, s...)
		}
	}
	v.digest.Write(data)
	v.scratch = data
	return nil
}

func between(value, min, max int64) bool { return min <= value && value <= max }

func (v *validator) districtExists(w, d int64) bool {
	return between(w, 1, v.scale.Warehouses) && between(d, 1, v.scale.Districts)
}

func (v *validator) readWarehouse(key Key, row Row) error {
	if !between(key, 1, v.scale.Warehouses) || !between(number(row, wTax), 0, 2000) {
		return errors.New("invalid warehouse ID or tax")
	}
	v.warehouse[key] = number(row, wYTD)
	return nil
}

func (v *validator) readDistrict(key Key, row Row) error {
	w, d := number(row, dWarehouse), number(row, dNumber)
	next := number(row, dNextOrder)
	if !v.districtExists(w, d) || key != DistrictKey(w, d) || !between(number(row, dTax), 0, 2000) ||
		!between(next, v.scale.Customers+1, 1<<partitionBits-1) {
		return errors.New("invalid district identity, tax or next order")
	}
	v.district[key] = &districtLedger{ytd: number(row, dYTD), nextOrder: next}
	v.warehouse[w] -= number(row, dYTD)
	return nil
}

func (v *validator) readCustomer(key Key, row Row) error {
	w, d, c := number(row, cWarehouse), number(row, cDistrict), number(row, cID)
	if !v.districtExists(w, d) || !between(c, 1, v.scale.Customers) || key != DistrictRecordKey(w, d, c) ||
		!between(number(row, cDiscount), 0, 5000) {
		return errors.New("invalid customer identity or discount")
	}
	v.customer[key] = &customerLedger{
		balance: number(row, cBalance), paymentYTD: number(row, cYTDPayment),
		paymentCount: number(row, cPaymentCount), deliveryCount: number(row, cDeliveryCount),
	}
	return nil
}

func (v *validator) readItem(key Key, row Row) error {
	price := number(row, iPrice)
	if !between(key, 1, v.scale.Items) || !between(price, 100, 10000) {
		return errors.New("invalid item identity or price")
	}
	v.prices[key] = price
	return nil
}

func (v *validator) readOrder(key Key, row Row) error {
	w, d, o, c := number(row, oWarehouse), number(row, oDistrict), number(row, oID), number(row, oCustomer)
	carrier, lines, local := number(row, oCarrier), number(row, oLineCount), number(row, oAllLocal)
	district := v.district[DistrictKey(w, d)]
	customerKey := DistrictRecordKey(w, d, c)
	customer := v.customer[customerKey]
	if !v.districtExists(w, d) || !between(c, 1, v.scale.Customers) || district == nil || customer == nil ||
		o != district.orders+1 || o >= district.nextOrder || key != DistrictRecordKey(w, d, o) {
		return errors.New("invalid order reference or noncontiguous order ID")
	}
	if !between(carrier, 0, 10) || !between(lines, 5, 15) || !between(local, 0, 1) || number(row, oEntryDate) <= 0 {
		return errors.New("invalid carrier, line count, local flag or date")
	}
	pending := carrier == 0
	initiallyDelivered := o <= v.scale.Customers-v.scale.PendingOrders
	if pending && initiallyDelivered || !pending && district.hasPending {
		return errors.New("pending orders must form a trailing suffix after the initial deliveries")
	}
	if o <= v.scale.Customers {
		if customer.initialOrder {
			return errors.New("customer has multiple initial orders")
		}
		customer.initialOrder = true
	}
	if !pending && !initiallyDelivered {
		customer.deliveredOrders++
	}
	district.orders++
	district.hasPending = pending
	v.order[key] = &orderLedger{customer: customerKey, lineCount: lines, pending: pending, allLocal: local == 1}
	return nil
}

func (v *validator) readPending(key Key, row Row) error {
	w, d, o := number(row, oWarehouse), number(row, oDistrict), number(row, oID)
	order := v.order[key]
	if !v.districtExists(w, d) || !between(o, 1, 1<<partitionBits-1) || key != DistrictRecordKey(w, d, o) || order == nil || !order.pending {
		return errors.New("pending entry lacks a matching order with no carrier")
	}
	order.queued = true
	return nil
}

func (v *validator) readLine(key Key, row Row) error {
	w, d, o, n := number(row, olWarehouse), number(row, olDistrict), number(row, olOrder), number(row, olNumber)
	item, supply, quantity := number(row, olItem), number(row, olSupplyWarehouse), number(row, olQuantity)
	amount, date := number(row, olAmount), number(row, olDeliveryDate)
	order := v.order[DistrictRecordKey(w, d, o)]
	if !v.districtExists(w, d) || !between(o, 1, 1<<partitionBits-1) || order == nil ||
		n != order.seen+1 || n > order.lineCount || key != OrderLineKey(w, d, o, n) {
		return errors.New("invalid order line reference or noncontiguous line number")
	}
	if !between(item, 1, v.scale.Items) || v.prices[item] == 0 || !between(supply, 1, v.scale.Warehouses) ||
		!between(quantity, 1, 10) || amount < 0 || date < 0 || order.pending != (date == 0) ||
		order.seen != 0 && date != order.deliveryDate {
		return errors.New("invalid item, supply warehouse, quantity, amount or delivery date")
	}
	if o > v.scale.Customers {
		if amount != quantity*v.prices[item] {
			return errors.New("order line amount differs from quantity times item price")
		}
		stock := StockKey(supply, item)
		total := v.stock[stock]
		total.quantity += quantity
		total.orders++
		if supply != w {
			total.remote++
		}
		v.stock[stock] = total
	} else if o <= v.scale.Customers-v.scale.PendingOrders && amount != 0 {
		return errors.New("initially delivered order line must have zero amount")
	}
	order.seen++
	order.deliveryDate = date
	order.remote = order.remote || supply != w
	if !order.pending {
		v.customer[order.customer].deliveredAmount += amount
	}
	return nil
}

func (v *validator) readHistory(key Key, row Row) error {
	w, d := number(row, hWarehouse), number(row, hDistrict)
	cw, cd, c := number(row, hCustomerWarehouse), number(row, hCustomerDistrict), number(row, hCustomer)
	district, customer := v.district[DistrictKey(w, d)], v.customer[DistrictRecordKey(cw, cd, c)]
	amount := number(row, hAmount)
	if key <= 0 || !v.districtExists(w, d) || !v.districtExists(cw, cd) || !between(c, 1, v.scale.Customers) ||
		district == nil || customer == nil || !between(amount, 100, 500000) || number(row, hDate) <= 0 {
		return errors.New("invalid payment amount, date or district/customer reference")
	}
	district.payments += amount
	customer.paid += amount
	customer.paidCount++
	return nil
}

func (v *validator) readStock(key Key, row Row) error {
	w, item := number(row, sWarehouse), number(row, sItem)
	if !between(w, 1, v.scale.Warehouses) || !between(item, 1, v.scale.Items) || key != StockKey(w, item) ||
		!between(number(row, sQuantity), 10, 100) {
		return errors.New("invalid stock identity or quantity")
	}
	got := stockTotals{number(row, sYTD), number(row, sOrderCount), number(row, sRemoteCount)}
	if want := v.stock[key]; got != want {
		return fmt.Errorf("stock totals %+v differ from order lines %+v", got, want)
	}
	return nil
}

func (v *validator) reconcile() error {
	s := v.scale
	for _, count := range []struct {
		table Table
		want  int64
	}{
		{Warehouse, s.Warehouses}, {District, s.Warehouses * s.Districts},
		{Customer, s.Warehouses * s.Districts * s.Customers}, {Item, s.Items}, {Stock, s.Warehouses * s.Items},
	} {
		name := Schema[count.table].Name
		if got := v.rows[name]; got != count.want {
			return fmt.Errorf("%s has %d rows, want %d", name, got, count.want)
		}
	}
	for key, remainder := range v.warehouse {
		if remainder != 0 {
			return fmt.Errorf("warehouse %d YTD differs from its districts by %d cents", key, remainder)
		}
	}
	for key, district := range v.district {
		if district.ytd != district.payments || district.nextOrder != district.orders+1 {
			return fmt.Errorf("district %d YTD or next order differs from history/orders", key)
		}
	}
	for key, customer := range v.customer {
		if !customer.initialOrder || customer.paidCount == 0 || customer.paymentYTD != customer.paid ||
			customer.paymentCount != customer.paidCount || customer.balance != customer.deliveredAmount-customer.paid ||
			customer.deliveryCount != customer.deliveredOrders {
			return fmt.Errorf("customer %d ledger differs from history or deliveries", key)
		}
	}
	for key, order := range v.order {
		if order.pending != order.queued || order.seen != order.lineCount || order.allLocal == order.remote {
			return fmt.Errorf("order %d disagrees with its pending entry, line count or supply warehouses", key)
		}
	}
	return nil
}
