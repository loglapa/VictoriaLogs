package internalinsert

import (
	"reflect"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

type testInsertRowProcessor struct {
	rows [][]logstorage.Field
}

func (tp *testInsertRowProcessor) AddInsertRow(r *logstorage.InsertRow) {
	tp.rows = append(tp.rows, append([]logstorage.Field{}, r.Fields...))
}

func TestParseData(t *testing.T) {
	f := func(rows [][]logstorage.Field, isRerouted bool, rowsExpected [][]logstorage.Field) {
		t.Helper()

		var data []byte
		for _, fields := range rows {
			r := &logstorage.InsertRow{
				Timestamp: 1,
				Fields:    fields,
			}
			data = r.Marshal(data)
		}

		var tp testInsertRowProcessor
		if err := parseData(&tp, data, isRerouted); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if !reflect.DeepEqual(tp.rows, rowsExpected) {
			t.Fatalf("unexpected rows\ngot\n%v\nwant\n%v", tp.rows, rowsExpected)
		}
	}

	rows := [][]logstorage.Field{
		{{Name: "foo", Value: "bar"}},
		{{Name: "baz", Value: "x"}, {Name: "_rerouted", Value: "1"}},
	}

	f(rows, false, [][]logstorage.Field{
		{{Name: "foo", Value: "bar"}},
		{{Name: "baz", Value: "x"}, {Name: "_rerouted", Value: "1"}},
	})
	f(rows, true, [][]logstorage.Field{
		{{Name: "foo", Value: "bar"}, {Name: "_rerouted", Value: "1"}},
		{{Name: "baz", Value: "x"}, {Name: "_rerouted", Value: "1"}},
	})
}
