package netselect

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/httpserver"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promauth"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

func TestGetFirstError(t *testing.T) {
	errUnavailable := &errUnavailableBackend{
		err: errors.New("cannot connect to storage node"),
	}
	errResponse := errors.New("unexpected response status code")

	f := func(errs []error, allowPartialResponse bool, errExpected error) {
		t.Helper()

		err := getFirstError(errs, allowPartialResponse)
		if errExpected == nil {
			if err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			return
		}

		if !errors.Is(err, errExpected) {
			t.Fatalf("unexpected error\ngot\n%v\nwant the error wrapping\n%v", err, errExpected)
		}
		esc, ok := errors.AsType[*httpserver.ErrorWithStatusCode](err)
		if !ok || esc.StatusCode != http.StatusBadGateway {
			t.Fatalf("expecting %d status code for the error %v", http.StatusBadGateway, err)
		}
	}

	// partial responses are disallowed
	f([]error{nil, nil}, false, nil)
	f([]error{nil, errUnavailable}, false, errUnavailable)

	// partial responses are allowed
	f([]error{nil, nil}, true, nil)
	f([]error{nil, errUnavailable}, true, nil)
	f([]error{errUnavailable, errUnavailable}, true, errUnavailable)
	f([]error{errUnavailable, errResponse}, true, errResponse)
	f([]error{errResponse, nil}, true, errResponse)

	// handleError() returns nil for the query canceled because of an error at another backend.
	// See https://github.com/VictoriaMetrics/VictoriaLogs/issues/1935
	f([]error{nil, errResponse}, true, errResponse)
}

func TestStorageRunQueryColocatedFields(t *testing.T) {
	f := func(colocatedFields [][]string, rerouted bool, qStr string, queriesExpected []string) {
		t.Helper()

		var mu sync.Mutex
		var queries []string
		var addrs []string
		for range 2 {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				query := r.FormValue("query")
				mu.Lock()
				queries = append(queries, query)
				mu.Unlock()

				var b []byte
				if rerouted && strings.Contains(query, logstorage.ReroutedFieldName) {
					var db logstorage.DataBlock
					db.SetColumns([]logstorage.BlockColumn{{Name: logstorage.ReroutedFieldName, Values: []string{"1"}}})
					b = append(b, 0)
					b = db.Marshal(b)
				}
				qs := &logstorage.QueryStats{
					QueryCompleteness: logstorage.QueryCompletenessComplete,
				}
				b = append(b, 1)
				b = qs.CreateDataBlock(0).Marshal(b)
				w.Write(encoding.MarshalUint64(nil, uint64(len(b))))
				w.Write(b)
			}))
			defer srv.Close()
			addrs = append(addrs, strings.TrimPrefix(srv.URL, "http://"))
		}

		ac, err := (&promauth.Options{}).NewConfig()
		if err != nil {
			t.Fatalf("cannot create auth config: %s", err)
		}
		s := NewStorage(addrs, []*promauth.Config{ac, ac}, []bool{false, false}, true, colocatedFields)
		defer s.MustStop()

		q, err := logstorage.ParseQueryAtTimestamp(qStr, 1e18)
		if err != nil {
			t.Fatalf("cannot parse query: %s", err)
		}
		var qs logstorage.QueryStats
		qctx := logstorage.NewQueryContext(context.Background(), &qs, []logstorage.TenantID{{}}, q, false, nil)
		if err := s.RunQuery(qctx, func(_ uint, _ *logstorage.DataBlock) {}); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}

		var uniqQueries []string
		for _, query := range queries {
			if !slices.Contains(uniqQueries, query) {
				uniqQueries = append(uniqQueries, query)
			}
		}
		if !reflect.DeepEqual(uniqQueries, queriesExpected) {
			t.Fatalf("unexpected queries\ngot\n%q\nwant\n%q", uniqQueries, queriesExpected)
		}
	}

	f(nil, false, "* | stats by (a) count() x", []string{
		"* | stats_remote by (a) count(*) as x",
	})
	f([][]string{{"a"}}, false, "* | stats by (a) count() x", []string{
		"_rerouted:=1 | limit 1",
		"* | stats by (a) count(*) as x",
	})
	f([][]string{{"a"}}, true, "* | stats by (a) count() x", []string{
		"_rerouted:=1 | limit 1",
		"* | stats_remote by (a) count(*) as x",
	})
	f([][]string{{"b"}}, false, "* | stats by (a) count() x", []string{
		"* | stats_remote by (a) count(*) as x",
	})
}
