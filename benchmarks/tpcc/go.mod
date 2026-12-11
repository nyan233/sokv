module github.com/nyan233/sokv/benchmarks/tpcc

go 1.23.0

require (
	github.com/mattn/go-sqlite3 v1.14.53
	github.com/nyan233/sokv v0.0.0
	github.com/nyan233/sokv/sql v0.0.0
)

require (
	github.com/pingcap/errors v0.11.5-0.20240311024730-e056997136bb // indirect
	github.com/pingcap/failpoint v0.0.0-20240528011301-b51a646c7c86 // indirect
	github.com/pingcap/log v1.1.0 // indirect
	github.com/pingcap/tidb/pkg/parser v0.0.0-20251126154744-e4e814fdc0af // indirect
	go.uber.org/atomic v1.11.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.27.0 // indirect
	golang.org/x/sys v0.35.0 // indirect
	golang.org/x/text v0.20.0 // indirect
	gopkg.in/natefinch/lumberjack.v2 v2.2.1 // indirect
)

replace github.com/nyan233/sokv => ../..

replace github.com/nyan233/sokv/sql => ../../sql
