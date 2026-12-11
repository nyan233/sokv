package tpcc

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

var ErrInvalidItem = errors.New("new order rolled back for an invalid item")

type Outcome struct {
	CustomerID, OrderID, OrderTotal, DeliveredOrders, LowStock int64
	Lines                                                      []Record
	Brands                                                     []byte // 'B' when both the item and stock are marked ORIGINAL, otherwise 'G'.
}

func Execute(ctx context.Context, store Store, request Request) error {
	_, err := ExecuteResult(ctx, store, request)
	return err
}

// ExecuteResult runs all the reads and writes of one request within one transaction.
func ExecuteResult(ctx context.Context, store Store, q Request) (result Outcome, err error) {
	if q.Kind >= Kinds {
		return Outcome{}, fmt.Errorf("unknown transaction kind %d", q.Kind)
	}
	readOnly := q.Kind == OrderStatusTxn || q.Kind == StockLevelTxn
	tx, err := store.Begin(ctx, readOnly)
	if err != nil {
		return Outcome{}, err
	}
	defer func() {
		if err != nil {
			if rollback := tx.Rollback(); rollback != nil {
				// A failed rollback is neither an expected abort nor a safe retry.
				err = fmt.Errorf("rollback failed following %v: %v", err, rollback)
			}
		}
	}()
	switch q.Kind {
	case NewOrderTxn:
		result, err = executeNewOrder(tx, q)
	case PaymentTxn:
		result, err = executePayment(tx, q)
	case OrderStatusTxn:
		result, err = executeOrderStatus(tx, q)
	case DeliveryTxn:
		result, err = executeDelivery(tx, q)
	case StockLevelTxn:
		result, err = executeStockLevel(tx, q)
	}
	if err != nil {
		return Outcome{}, err
	}
	return result, tx.Commit()
}

func required(tx Tx, table Table, key Key) (Row, error) {
	row, found, err := tx.Get(table, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("missing %s key %d", Schema[table].Name, key)
	}
	return row, nil
}

func executeNewOrder(tx Tx, q Request) (Outcome, error) {
	w, d := q.Warehouse, q.District
	if d < 1 || d > 10 || len(q.Lines) < 5 || len(q.Lines) > 15 {
		return Outcome{}, errors.New("new order requires district 1–10 and 5–15 order lines")
	}
	warehouse, err := required(tx, Warehouse, w)
	if err != nil {
		return Outcome{}, err
	}
	district, err := required(tx, District, DistrictKey(w, d))
	if err != nil {
		return Outcome{}, err
	}
	customer, err := required(tx, Customer, DistrictRecordKey(w, d, q.Customer))
	if err != nil {
		return Outcome{}, err
	}
	o := number(district, dNextOrder)
	if o < 1 || o >= 1<<partitionBits-1 {
		return Outcome{}, errors.New("order ID exceeds its primary key partition")
	}
	district[dNextOrder] = o + 1
	if err := tx.Update(District, DistrictKey(w, d), district); err != nil {
		return Outcome{}, err
	}
	allLocal := int64(1)
	for _, line := range q.Lines {
		if line.SupplyWarehouse != w {
			allLocal = 0
		}
	}
	key := DistrictRecordKey(w, d, o)
	if err := tx.Insert(Orders, key, Row{w, d, o, q.Customer, q.Timestamp, int64(0), int64(len(q.Lines)), allLocal}); err != nil {
		return Outcome{}, err
	}
	if err := tx.Insert(NewOrder, key, Row{w, d, o}); err != nil {
		return Outcome{}, err
	}
	var subtotal int64
	brands := make([]byte, len(q.Lines))
	for i, line := range q.Lines {
		item, found, err := tx.Get(Item, line.Item)
		if err != nil {
			return Outcome{}, err
		}
		if !found {
			if q.InvalidItem && i == len(q.Lines)-1 {
				return Outcome{}, ErrInvalidItem
			}
			return Outcome{}, fmt.Errorf("missing item %d", line.Item)
		}
		stockKey := StockKey(line.SupplyWarehouse, line.Item)
		stock, err := required(tx, Stock, stockKey)
		if err != nil {
			return Outcome{}, err
		}
		brands[i] = 'G'
		if strings.Contains(text(item, iData), "ORIGINAL") && strings.Contains(text(stock, sDist1+10), "ORIGINAL") {
			brands[i] = 'B'
		}
		onHand := number(stock, sQuantity) - line.Quantity
		if onHand < 10 {
			onHand += 91
		}
		stock[sQuantity] = onHand
		stock[sYTD] = number(stock, sYTD) + line.Quantity
		stock[sOrderCount] = number(stock, sOrderCount) + 1
		if line.SupplyWarehouse != w {
			stock[sRemoteCount] = number(stock, sRemoteCount) + 1
		}
		if err := tx.Update(Stock, stockKey, stock); err != nil {
			return Outcome{}, err
		}
		amount := line.Quantity * number(item, iPrice)
		subtotal += amount
		n := int64(i + 1)
		if err := tx.Insert(OrderLine, OrderLineKey(w, d, o, n), Row{w, d, o, n, line.Item, line.SupplyWarehouse, int64(0), line.Quantity, amount, text(stock, sDist1+int(d)-1)}); err != nil {
			return Outcome{}, err
		}
	}
	if q.InvalidItem {
		return Outcome{}, errors.New("invalid-item request did not encounter an absent final item")
	}
	const rates = 10000
	total := (subtotal*(rates-number(customer, cDiscount))*(rates+number(warehouse, wTax)+number(district, dTax)) + rates*rates/2) / (rates * rates)
	return Outcome{CustomerID: q.Customer, OrderID: o, OrderTotal: total, Brands: brands}, nil
}

func selectedCustomer(tx Tx, q Request) (Record, error) {
	w, d := q.CustomerWarehouse, q.CustomerDistrict
	if w == 0 {
		w = q.Warehouse
	}
	if d == 0 {
		d = q.District
	}
	if !q.ByLast {
		key := DistrictRecordKey(w, d, q.Customer)
		row, err := required(tx, Customer, key)
		return Record{key, row}, err
	}
	rows, err := tx.CustomersByLast(w, d, q.Last)
	if err != nil {
		return Record{}, err
	}
	if len(rows) == 0 {
		return Record{}, fmt.Errorf("no customers named %q at warehouse %d district %d", q.Last, w, d)
	}
	return rows[(len(rows)-1)/2], nil
}

func executePayment(tx Tx, q Request) (Outcome, error) {
	w, d := q.Warehouse, q.District
	warehouse, err := required(tx, Warehouse, w)
	if err != nil {
		return Outcome{}, err
	}
	warehouse[wYTD] = number(warehouse, wYTD) + q.Amount
	if err := tx.Update(Warehouse, w, warehouse); err != nil {
		return Outcome{}, err
	}
	district, err := required(tx, District, DistrictKey(w, d))
	if err != nil {
		return Outcome{}, err
	}
	district[dYTD] = number(district, dYTD) + q.Amount
	if err := tx.Update(District, DistrictKey(w, d), district); err != nil {
		return Outcome{}, err
	}
	customer, err := selectedCustomer(tx, q)
	if err != nil {
		return Outcome{}, err
	}
	row := customer.Row
	cw, cd, c := number(row, cWarehouse), number(row, cDistrict), number(row, cID)
	row[cBalance] = number(row, cBalance) - q.Amount
	row[cYTDPayment] = number(row, cYTDPayment) + q.Amount
	row[cPaymentCount] = number(row, cPaymentCount) + 1
	if text(row, cCredit) == "BC" {
		data := fmt.Sprintf("%d %d %d %d %d %d.%02d | %s", c, cd, cw, d, w, q.Amount/100, q.Amount%100, text(row, cData))
		row[cData] = data[:min(500, len(data))]
	}
	if err := tx.Update(Customer, customer.Key, row); err != nil {
		return Outcome{}, err
	}
	if err := tx.Insert(History, q.HistoryKey, Row{cw, cd, c, w, d, q.Timestamp, q.Amount, text(warehouse, wName) + "    " + text(district, dName)}); err != nil {
		return Outcome{}, err
	}
	return Outcome{CustomerID: c}, nil
}

func orderLines(tx Tx, w, d, o int64) ([]Record, error) {
	return tx.Scan(OrderLine, OrderLineKey(w, d, o, 0), OrderLineKey(w, d, o+1, 0))
}

func executeOrderStatus(tx Tx, q Request) (Outcome, error) {
	customer, err := selectedCustomer(tx, q)
	if err != nil {
		return Outcome{}, err
	}
	w, d, c := number(customer.Row, cWarehouse), number(customer.Row, cDistrict), number(customer.Row, cID)
	order, found, err := tx.LatestOrder(w, d, c)
	if err != nil {
		return Outcome{}, err
	}
	if !found {
		return Outcome{}, fmt.Errorf("no order for customer %d at warehouse %d district %d", c, w, d)
	}
	o := number(order.Row, oID)
	lines, err := orderLines(tx, w, d, o)
	if err != nil {
		return Outcome{}, err
	}
	if int64(len(lines)) != number(order.Row, oLineCount) {
		return Outcome{}, fmt.Errorf("order %d has %d lines, want %d", order.Key, len(lines), number(order.Row, oLineCount))
	}
	return Outcome{CustomerID: c, OrderID: o, Lines: lines}, nil
}

func executeDelivery(tx Tx, q Request) (Outcome, error) {
	if q.Districts < 1 || q.Districts > 10 || q.Carrier < 1 || q.Carrier > 10 || q.Timestamp <= 0 {
		return Outcome{}, errors.New("delivery requires 1–10 districts, carrier 1–10 and a positive timestamp")
	}
	var delivered int64
	for d := int64(1); d <= q.Districts; d++ {
		w := q.Warehouse
		pending, found, err := tx.FirstPending(w, d)
		if err != nil {
			return Outcome{}, err
		}
		if !found {
			continue
		}
		if err := deliverOrder(tx, pending.Key, q.Carrier, q.Timestamp); err != nil {
			return Outcome{}, err
		}
		delivered++
	}
	return Outcome{DeliveredOrders: delivered}, nil
}

func deliverOrder(tx Tx, key Key, carrier, timestamp int64) error {
	order, err := required(tx, Orders, key)
	if err != nil {
		return err
	}
	if err := tx.Delete(NewOrder, key); err != nil {
		return err
	}
	order[oCarrier] = carrier
	if err := tx.Update(Orders, key, order); err != nil {
		return err
	}
	w, d, o := number(order, oWarehouse), number(order, oDistrict), number(order, oID)
	lines, err := orderLines(tx, w, d, o)
	if err != nil {
		return err
	}
	if int64(len(lines)) != number(order, oLineCount) {
		return fmt.Errorf("pending order %d has %d lines, want %d", key, len(lines), number(order, oLineCount))
	}
	var total int64
	for _, line := range lines {
		total += number(line.Row, olAmount)
		line.Row[olDeliveryDate] = timestamp
		if err := tx.Update(OrderLine, line.Key, line.Row); err != nil {
			return err
		}
	}
	key = DistrictRecordKey(w, d, number(order, oCustomer))
	customer, err := required(tx, Customer, key)
	if err != nil {
		return err
	}
	customer[cBalance] = number(customer, cBalance) + total
	customer[cDeliveryCount] = number(customer, cDeliveryCount) + 1
	return tx.Update(Customer, key, customer)
}

func executeStockLevel(tx Tx, q Request) (Outcome, error) {
	w, d := q.Warehouse, q.District
	district, err := required(tx, District, DistrictKey(w, d))
	if err != nil {
		return Outcome{}, err
	}
	next := number(district, dNextOrder)
	lines, err := tx.Scan(OrderLine, OrderLineKey(w, d, max(1, next-20), 0), OrderLineKey(w, d, next, 0))
	if err != nil {
		return Outcome{}, err
	}
	seen := make(map[int64]bool)
	var count int64
	for _, line := range lines {
		item := number(line.Row, olItem)
		if seen[item] {
			continue
		}
		seen[item] = true
		stock, err := required(tx, Stock, StockKey(w, item))
		if err != nil {
			return Outcome{}, err
		}
		if number(stock, sQuantity) < q.Threshold {
			count++
		}
	}
	return Outcome{LowStock: count}, nil
}
