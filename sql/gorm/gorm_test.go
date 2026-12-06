package sokvgorm_test

import (
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvgorm "github.com/nyan233/sokv/sql/gorm"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func open(t *testing.T) *gorm.DB {
	t.Helper()
	dir, err := os.MkdirTemp("", "sokv-gorm-test-")
	check(t, err)
	t.Logf("retained artifacts: %s", dir)
	kv, err := sokv.Open(sokv.Config{RootDir: dir, Name: "gorm", BufferPoolPages: 64, VacuumInterval: -1, FlushInterval: time.Hour})
	check(t, err)
	db, err := gorm.Open(sokvgorm.Open(kv), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent), DisableForeignKeyConstraintWhenMigrating: true})
	check(t, err)
	pool, err := db.DB()
	check(t, err)
	t.Cleanup(func() { check(t, pool.Close()); check(t, kv.Close()) })
	return db
}

type user struct {
	gorm.Model
	Email string `gorm:"uniqueIndex"`
	Name  string
	Score int
}

func TestModelCRUDTimeSoftDeleteAndPrepare(t *testing.T) {
	db := open(t).Session(&gorm.Session{PrepareStmt: true})
	check(t, db.AutoMigrate(&user{}))
	check(t, db.AutoMigrate(&user{}))
	u := user{Email: "a", Name: "one", Score: 1}
	check(t, db.Create(&u).Error)
	if u.ID == 0 || u.CreatedAt.IsZero() || u.UpdatedAt.IsZero() {
		t.Fatal(u)
	}
	var got user
	check(t, db.First(&got, u.ID).Error)
	if !got.CreatedAt.Equal(u.CreatedAt) {
		t.Fatal(got.CreatedAt, u.CreatedAt)
	}
	check(t, db.Model(&u).Updates(map[string]any{"name": "changed", "score": 2}).Error)
	check(t, db.Delete(&u).Error)
	if err := db.First(&got, u.ID).Error; !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatal(err)
	}
	check(t, db.Unscoped().First(&got, u.ID).Error)
	if !got.DeletedAt.Valid || got.Name != "changed" || got.Score != 2 {
		t.Fatal(got)
	}
	check(t, db.Unscoped().Delete(&got).Error)
}

func TestCreateIDsBatchesAndUpserts(t *testing.T) {
	db := open(t)
	check(t, db.AutoMigrate(&user{}))
	batch := []user{{Email: "a"}, {Model: gorm.Model{ID: 1000}, Email: "b"}, {Email: "c"}}
	check(t, db.Create(&batch).Error)
	if batch[0].ID != 1 || batch[1].ID != 1000 || batch[2].ID != 1001 {
		t.Fatal(batch)
	}
	manual := user{Model: gorm.Model{ID: 20}, Email: "manual"}
	check(t, db.Create(&manual).Error)
	allAuto := []user{{Email: "d"}, {Email: "e"}}
	check(t, db.Create(&allAuto).Error)
	if allAuto[0].ID != 1002 || allAuto[1].ID != 1003 {
		t.Fatal(allAuto)
	}
	upserts := []user{{Email: "a", Name: "updated"}, {Email: "new", Name: "inserted"}}
	check(t, db.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "email"}}, DoUpdates: clause.AssignmentColumns([]string{"name"})}).Create(&upserts).Error)
	if upserts[0].ID != 1 || upserts[1].ID <= 1003 {
		t.Fatal(upserts)
	}
	ignore := []user{{Email: "a", Name: "ignored"}, {Email: "another"}}
	r := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&ignore)
	check(t, r.Error)
	if r.RowsAffected != 1 || ignore[0].ID != 0 || ignore[1].ID == 0 {
		t.Fatal(r.RowsAffected, ignore)
	}
	var got user
	check(t, db.First(&got, 1).Error)
	if got.Name != "updated" {
		t.Fatal(got)
	}
	missing := user{Model: gorm.Model{ID: 9000}, Email: "save", Name: "created"}
	check(t, db.Save(&missing).Error)
	var count int64
	check(t, db.Model(&user{}).Where("id IN ?", []uint{1, 20, 9000}).Count(&count).Error)
	if count != 3 {
		t.Fatal(count)
	}
	check(t, db.Transaction(func(tx *gorm.DB) error {
		rows := []user{{Email: "tx-a"}, {Model: gorm.Model{ID: 20000}, Email: "tx-b"}, {Email: "tx-c"}}
		if err := tx.Create(&rows).Error; err != nil {
			return err
		}
		if rows[2].ID != 20001 {
			t.Fatal(rows)
		}
		return nil
	}))
}

type onlyID struct{ ID uint }
type textKey struct {
	ID    string `gorm:"primaryKey"`
	Value string
}

func TestEmptyInsertTextKeyAndRollback(t *testing.T) {
	db := open(t)
	check(t, db.AutoMigrate(&onlyID{}, &textKey{}, &user{}))
	ids := make([]onlyID, 3)
	check(t, db.Create(&ids).Error)
	if ids[0].ID != 1 || ids[2].ID != 3 {
		t.Fatal(ids)
	}
	txt := textKey{ID: "key", Value: "value"}
	check(t, db.Create(&txt).Error)
	var got textKey
	check(t, db.First(&got, "id = ?", "key").Error)
	if got != txt {
		t.Fatal(got)
	}
	rollback := errors.New("rollback")
	err := db.Transaction(func(tx *gorm.DB) error {
		u := user{Email: "rolled"}
		if err := tx.Create(&u).Error; err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	var n int64
	check(t, db.Model(&user{}).Count(&n).Error)
	if n != 0 {
		t.Fatal(n)
	}
	bad := []user{{Email: "duplicate"}, {Model: gorm.Model{ID: 500}, Email: "duplicate"}}
	if err = db.Session(&gorm.Session{SkipDefaultTransaction: true}).Create(&bad).Error; err == nil {
		t.Fatal("accepted duplicate")
	}
	check(t, db.Model(&user{}).Count(&n).Error)
	if n != 0 {
		t.Fatal("split batch committed partially", n)
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		return tx.Transaction(func(*gorm.DB) error { t.Fatal("nested callback ran"); return nil })
	})
	if !errors.Is(err, gorm.ErrUnsupportedDriver) {
		t.Fatalf("nested transaction: %v", err)
	}
}

type tableV1 struct {
	ID    uint
	Name  string
	Value int
}

func (tableV1) TableName() string { return "evolving" }

type tableV2 struct {
	ID    uint
	Name  string
	Value float64
	State string `gorm:"not null;default:active;index"`
}

func (tableV2) TableName() string { return "evolving" }
func TestMigrationsAndIntrospection(t *testing.T) {
	db := open(t)
	check(t, db.AutoMigrate(&tableV1{}))
	check(t, db.Create(&tableV1{Name: "old", Value: 42}).Error)
	check(t, db.AutoMigrate(&tableV2{}))
	check(t, db.AutoMigrate(&tableV2{}))
	var row tableV2
	check(t, db.First(&row).Error)
	if row.Value != 42 || row.State != "active" {
		t.Fatal(row)
	}
	m := db.Migrator()
	if !m.HasTable(&tableV2{}) || !m.HasColumn(&tableV2{}, "State") || !m.HasIndex(&tableV2{}, "idx_evolving_state") {
		t.Fatal("missing metadata")
	}
	cols, err := m.ColumnTypes(&tableV2{})
	check(t, err)
	if len(cols) != 4 {
		t.Fatal(cols)
	}
	check(t, m.RenameColumn(&tableV2{}, "Name", "label"))
	check(t, m.DropColumn(&tableV2{}, "label"))
	check(t, m.RenameIndex(&tableV2{}, "idx_evolving_state", "by_state"))
	check(t, m.RenameTable("evolving", "renamed"))
	tables, err := m.GetTables()
	check(t, err)
	if !reflect.DeepEqual(tables, []string{"renamed"}) {
		t.Fatal(tables)
	}
}

type parent struct {
	ID       uint
	Name     string
	Children []child
}
type child struct {
	ID       uint
	ParentID uint
	Name     string
}

func TestAssociationsAndPreload(t *testing.T) {
	db := open(t)
	check(t, db.AutoMigrate(&parent{}, &child{}))
	parents := []parent{{Name: "one", Children: []child{{Name: "a"}, {Name: "b"}}}, {Name: "two", Children: []child{{Name: "c"}}}}
	check(t, db.Create(&parents).Error)
	var got []parent
	check(t, db.Preload("Children").Order("id").Find(&got).Error)
	if len(got) != 2 || len(got[0].Children) != 2 || len(got[1].Children) != 1 {
		t.Fatal(got)
	}
}

func TestMapCreationAndUniqueConstraintMigration(t *testing.T) {
	db := open(t)
	check(t, db.AutoMigrate(&user{}))
	rows := []map[string]any{{"email": "map-one"}, {"id": uint(200), "email": "map-two"}, {"email": "map-three"}}
	check(t, db.Model(&user{}).Create(&rows).Error)
	var ids []uint
	check(t, db.Model(&user{}).Order("id").Pluck("id", &ids).Error)
	if !reflect.DeepEqual(ids, []uint{1, 200, 201}) {
		t.Fatal(ids)
	}
	for i, want := range []uint{1, 200, 201} {
		switch id := rows[i]["id"].(type) {
		case int64:
			if uint(id) != want {
				t.Fatal(rows)
			}
		case uint:
			if id != want {
				t.Fatal(rows)
			}
		default:
			t.Fatalf("id type: %T", id)
		}
	}
	type uniqueModel struct {
		ID   uint
		Code string `gorm:"unique"`
	}
	check(t, db.AutoMigrate(&uniqueModel{}))
	check(t, db.AutoMigrate(&uniqueModel{}))
	check(t, db.Create(&uniqueModel{Code: "same"}).Error)
	if err := db.Create(&uniqueModel{Code: "same"}).Error; err == nil {
		t.Fatal("unique tag not enforced")
	}
}

func TestUpsertReturnsNegativeExistingID(t *testing.T) {
	db := open(t)
	type signed struct {
		ID    int64
		Email string `gorm:"uniqueIndex"`
		Name  string
	}
	check(t, db.AutoMigrate(&signed{}))
	check(t, db.Create(&signed{ID: -7, Email: "old"}).Error)
	on := clause.OnConflict{DoUpdates: clause.AssignmentColumns([]string{"name"})}
	row := signed{Email: "old", Name: "struct"}
	check(t, db.Clauses(on).Create(&row).Error)
	if row.ID != -7 {
		t.Fatal(row)
	}
	values := []map[string]any{{"email": "old", "name": "map"}, {"email": "new", "name": "insert"}}
	check(t, db.Model(&signed{}).Clauses(on).Create(&values).Error)
	if values[0]["id"] != int64(-7) || values[1]["id"].(int64) <= 0 {
		t.Fatal(values)
	}
}
