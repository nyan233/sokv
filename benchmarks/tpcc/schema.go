// Package tpcc implements a repeatable TPC-C-derived workload for sokv stores.
package tpcc

import "context"

type Table uint8

const (
	Warehouse Table = iota
	District
	Customer
	History
	NewOrder
	Orders
	OrderLine
	Item
	Stock
	Tables
)

type Key = int64
type Row []any

type Record struct {
	Key Key
	Row Row
}

type ColumnType uint8

const (
	Integer ColumnType = iota
	Text
)

type Column struct {
	Name string
	Type ColumnType
}

type TableSchema struct {
	Name    string
	Columns []Column // Row order, excluding the integer primary key pk.
}

func columns(integer, text []string) []Column {
	fields := make([]Column, 0, len(integer)+len(text))
	for _, name := range integer {
		fields = append(fields, Column{name, Integer})
	}
	for _, name := range text {
		fields = append(fields, Column{name, Text})
	}
	return fields
}

// Schema describes the same nine relations and column types in both backends.
// A date or carrier ID of zero represents a pending order line or order.
var Schema = [Tables]TableSchema{
	Warehouse: {"warehouse", columns([]string{"tax", "ytd"}, []string{"name", "street_1", "street_2", "city", "state", "zip"})},
	District:  {"district", columns([]string{"warehouse_id", "district_id", "tax", "ytd", "next_order_id"}, []string{"name", "street_1", "street_2", "city", "state", "zip"})},
	Customer:  {"customer", columns([]string{"warehouse_id", "district_id", "customer_id", "since", "credit_limit", "discount", "balance", "ytd_payment", "payment_count", "delivery_count"}, []string{"first", "middle", "last", "street_1", "street_2", "city", "state", "zip", "phone", "credit", "data"})},
	History:   {"history", columns([]string{"customer_warehouse_id", "customer_district_id", "customer_id", "warehouse_id", "district_id", "date", "amount"}, []string{"data"})},
	NewOrder:  {"new_order", columns([]string{"warehouse_id", "district_id", "order_id"}, nil)},
	Orders:    {"orders", columns([]string{"warehouse_id", "district_id", "order_id", "customer_id", "entry_date", "carrier_id", "line_count", "all_local"}, nil)},
	OrderLine: {"order_line", columns([]string{"warehouse_id", "district_id", "order_id", "line_number", "item_id", "supply_warehouse_id", "delivery_date", "quantity", "amount"}, []string{"dist_info"})},
	Item:      {"item", columns([]string{"image_id", "price"}, []string{"name", "data"})},
	Stock:     {"stock", columns([]string{"warehouse_id", "item_id", "quantity", "ytd", "order_count", "remote_count"}, []string{"dist_01", "dist_02", "dist_03", "dist_04", "dist_05", "dist_06", "dist_07", "dist_08", "dist_09", "dist_10", "data"})},
}

// Store owns its database. Create creates the schema in an empty database.
// Begin uses a consistent snapshot and detects conflicting writes at update or commit.
type Store interface {
	Create(context.Context) error
	Begin(ctx context.Context, readOnly bool) (Tx, error)
	Close() error
	Retryable(error) bool
}

type Tx interface {
	Get(Table, Key) (Row, bool, error)
	Insert(Table, Key, Row) error
	Update(Table, Key, Row) error
	Delete(Table, Key) error
	Scan(table Table, start, end Key) ([]Record, error)        // [start, end), ordered by primary key.
	CustomersByLast(w, d int64, last string) ([]Record, error) // Ordered by first name, then customer ID.
	LatestOrder(w, d, c int64) (Record, bool, error)
	FirstPending(w, d int64) (Record, bool, error)
	Commit() error
	Rollback() error
}

const (
	partitionBits      = 32
	lineBits           = 4
	DistrictSlots      = 16
	LastPrimaryKey Key = 1<<63 - 1
)

func DistrictKey(w, d int64) Key { return w*DistrictSlots + d }
func DistrictRecordKey(w, d, id int64) Key {
	return DistrictKey(w, d)<<partitionBits | id
}
func OrderLineKey(w, d, order, line int64) Key {
	return DistrictRecordKey(w, d, order)<<lineBits | line
}
func StockKey(w, item int64) Key { return w<<partitionBits | item }

// Column offsets keep shared workload logic independent of storage encoding.
const (
	wTax = iota
	wYTD
	wName
)
const (
	dWarehouse = iota
	dNumber
	dTax
	dYTD
	dNextOrder
	dName
)
const (
	cWarehouse = iota
	cDistrict
	cID
	cSince
	cCreditLimit
	cDiscount
	cBalance
	cYTDPayment
	cPaymentCount
	cDeliveryCount
	cFirst
	cMiddle
	cLast
	cStreet1
	cStreet2
	cCity
	cState
	cZip
	cPhone
	cCredit
	cData
)
const (
	hCustomerWarehouse = iota
	hCustomerDistrict
	hCustomer
	hWarehouse
	hDistrict
	hDate
	hAmount
	hData
)
const (
	oWarehouse = iota
	oDistrict
	oID
	oCustomer
	oEntryDate
	oCarrier
	oLineCount
	oAllLocal
)
const (
	olWarehouse = iota
	olDistrict
	olOrder
	olNumber
	olItem
	olSupplyWarehouse
	olDeliveryDate
	olQuantity
	olAmount
	olDistInfo
)
const (
	iImage = iota
	iPrice
	iName
	iData
)
const (
	sWarehouse = iota
	sItem
	sQuantity
	sYTD
	sOrderCount
	sRemoteCount
	sDist1
)

func number(row Row, column int) int64 { return row[column].(int64) }
func text(row Row, column int) string  { return row[column].(string) }
