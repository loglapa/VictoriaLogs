package logstorage

import (
	"context"
	"math"
	"sync/atomic"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
)

// RunNetQueryFunc must run qctx and pass the query results to writeBlock.
type RunNetQueryFunc func(qctx *QueryContext, writeBlock WriteDataBlockFunc) error

// NetQueryRunner is a runner for distributed query.
type NetQueryRunner struct {
	// qctx is the query context.
	qctx *QueryContext

	// runQuery is used for executing subqueries.
	runQuery runQueryFunc

	// qRemote is the query to execute at remote storage nodes.
	qRemote *Query

	// pipesLocal are pipes to execute locally after receiving the data from remote storage nodes.
	pipesLocal []pipe

	// writeBlock is the function for writing the resulting data block.
	writeBlock writeBlockResultFunc

	// colocatedFields describes how logs are distributed among remote storage nodes.
	colocatedFields *colocatedFields

	// misplacedLogsFilter matches logs, which may be stored at storage nodes not matching colocatedFields.
	misplacedLogsFilter *Filter
}

// SetColocatedFields allows executing query parts at remote storage nodes in full
// if all the logs with the same value of any field from a single item in groups are stored at a single storage node.
//
// The query is executed in the usual way if misplacedLogsFilter matches logs on the query time range.
// Queries, which rely on groups, are sent to remote storage nodes with Query.IsColocated set.
func (nqr *NetQueryRunner) SetColocatedFields(groups [][]string, misplacedLogsFilter *Filter) {
	nqr.colocatedFields = newColocatedFields(groups)
	nqr.misplacedLogsFilter = misplacedLogsFilter
}

// NewNetQueryRunner creates a new NetQueryRunner for the given qctx.
//
// runNetQuery is used for running distributed query.
// qctx results are sent to writeNetBlock.
func NewNetQueryRunner(qctx *QueryContext, runNetQuery RunNetQueryFunc, writeNetBlock WriteDataBlockFunc) *NetQueryRunner {
	runQuery := func(qctx *QueryContext, writeBlock writeBlockResultFunc) error {
		writeNetBlock := writeBlock.newDataBlockWriter()
		return runNetQuery(qctx, writeNetBlock)
	}

	writeBlock := writeNetBlock.newBlockResultWriter()

	nqr := &NetQueryRunner{
		qctx:       qctx,
		runQuery:   runQuery,
		writeBlock: writeBlock,
	}
	return nqr
}

// Run runs the nqr query.
//
// The concurrency limits the number of concurrent goroutines, which process the query results at the local host.
//
// netSearch must execute the given query q at remote storage nodes and pass results to writeBlock.
func (nqr *NetQueryRunner) Run(ctx context.Context, concurrency int, netSearch func(stopCh <-chan struct{}, q *Query, writeBlock WriteDataBlockFunc) error) error {
	qctx := nqr.qctx.WithContext(ctx)

	nqr.initRemoteAndLocalQueries(qctx)

	var mem queryMemoryReservation
	defer mem.release()

	// Eagerly execute all the subqueries for the remote query
	// and replace them with the query results directly in qRemote.
	// This is needed for proper propagation subquery results to remote storage nodes.
	qctxRemote := qctx.WithQuery(nqr.qRemote)
	qRemote, err := initSubqueries(qctxRemote, nqr.runQuery, true, nqr.colocatedFields, &mem)
	if err != nil {
		return err
	}
	qRemote.isColocated = nqr.colocatedFields != nil || nqr.qctx.Query.isColocated

	// Initialize subqueries inside local parts.
	// There is no need in eager execution of all the subqueries such as union (...)
	// since it is OK to execute them lazily.
	qLocal, err := ParseQuery("*")
	if err != nil {
		logger.Panicf("BUG: cannot parse '*' query: %s", err)
	}
	qLocal.pipes = nqr.pipesLocal
	qctxLocal := qctx.WithQuery(qLocal)
	qLocal, err = initSubqueries(qctxLocal, nqr.runQuery, false, nil, &mem)
	if err != nil {
		return err
	}

	search := func(stopCh <-chan struct{}, writeBlockToPipes writeBlockResultFunc) error {
		writeNetBlock := writeBlockToPipes.newDataBlockWriter()
		return netSearch(stopCh, qRemote, writeNetBlock)
	}

	return runPipes(qctx, qLocal.pipes, search, nqr.writeBlock, concurrency)
}

func (nqr *NetQueryRunner) initRemoteAndLocalQueries(qctx *QueryContext) {
	q := nqr.qctx.Query
	cf := nqr.colocatedFields
	if cf != nil && !isQueryChangedByColocatedFields(q, cf) {
		cf = nil
	}
	if cf != nil && nqr.misplacedLogsFilter != nil && !nqr.hasNoMisplacedLogs(qctx) {
		cf = nil
	}
	nqr.colocatedFields = cf
	nqr.qRemote, nqr.pipesLocal = splitQueryToRemoteAndLocal(q, cf)
}

// isQueryChangedByColocatedFields returns true if cf may change the execution of q at remote storage nodes.
//
// It doesn't marshal the q filters, since they may contain big lists of values received from subqueries at upper levels.
func isQueryChangedByColocatedFields(q *Query, cf *colocatedFields) bool {
	if hasFilterInWithQueryRecursive(q) {
		return true
	}

	qPipes := q.cloneShallow()
	qPipes.f = &filterNoop{}
	qPipes.opts.globalFilter = nil

	pipesRemote, pipesLocal := getRemoteAndLocalPipes(qPipes.Clone(q.GetTimestamp()), nil)
	pipesRemoteColocated, pipesLocalColocated := getRemoteAndLocalPipes(qPipes.Clone(q.GetTimestamp()), cf)
	return !arePipesEqual(pipesRemote, pipesRemoteColocated) || !arePipesEqual(pipesLocal, pipesLocalColocated)
}

func arePipesEqual(a, b []pipe) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].String() != b[i].String() {
			return false
		}
	}
	return true
}

func (nqr *NetQueryRunner) hasNoMisplacedLogs(qctx *QueryContext) bool {
	minTimestamp := int64(math.MaxInt64)
	maxTimestamp := int64(math.MinInt64)
	qctx.Query.visitSubqueries(func(q *Query) {
		start, end := q.GetFilterTimeRange()
		minTimestamp = min(minTimestamp, start)
		maxTimestamp = max(maxTimestamp, end)
	})

	qCheck, err := ParseQuery("*")
	if err != nil {
		logger.Panicf("BUG: cannot parse '*' query: %s", err)
	}
	qCheck.f = nqr.misplacedLogsFilter.f
	if minTimestamp != math.MinInt64 || maxTimestamp != math.MaxInt64 {
		qCheck.f = addTimeFilter(qCheck.f, minTimestamp, maxTimestamp, 0)
	}
	qCheck.pipes = []pipe{&pipeLimit{limit: 1}}
	qCheck.isColocated = true

	var qs QueryStats
	qctxCheck := newQueryContext(qctx.Context, &qs, qctx.TenantIDs, qCheck, qctx.AllowPartialResponse, qctx.HiddenFieldsFilters, qctx.startTime)

	var found atomic.Bool
	err = nqr.runQuery(qctxCheck, func(_ uint, br *blockResult) {
		if br.rowsLen > 0 {
			found.Store(true)
		}
	})
	isComplete := qs.GetQueryCompleteness() == QueryCompletenessComplete
	qs.QueryCompleteness = QueryCompletenessNotSet
	qctx.QueryStats.UpdateAtomic(&qs)

	return err == nil && isComplete && !found.Load()
}

func hasFilterInWithQueryRecursive(q *Query) bool {
	found := false
	q.visitSubqueries(func(q *Query) {
		if hasFilterInWithQueryForFilter(q.opts.globalFilter) || hasFilterInWithQueryForFilter(q.f) || hasFilterInWithQueryForPipes(q.pipes) {
			found = true
		}
	})
	return found
}

// splitQueryToRemoteAndLocal splits q into remotely executed query and into locally executed pipes.
//
// cf describes colocated fields at remote storage nodes. It may be nil.
func splitQueryToRemoteAndLocal(q *Query, cf *colocatedFields) (*Query, []pipe) {
	timestamp := q.GetTimestamp()
	qRemote := q.Clone(timestamp)
	qRemote.enablePrintOptions()

	pipesRemote, pipesLocal := getRemoteAndLocalPipes(qRemote, cf)
	qRemote.DropAllPipes()
	qRemote.pipes = pipesRemote

	if !qRemote.IsFixedOutputFieldsOrder() {
		// Limit fields to select at the remote storage if the output fields aren't fixed.
		pf := getNeededColumns(pipesLocal)
		qRemote.addFieldsFilters(pf)
	}

	return qRemote, pipesLocal
}

func getRemoteAndLocalPipes(q *Query, cf *colocatedFields) ([]pipe, []pipe) {
	timestamp := q.GetTimestamp()

	var pipesRemote []pipe
	var pipesLocal []pipe

	for i, p := range q.pipes {
		var pRemote pipe
		var psLocal []pipe
		pRemote, psLocal, cf = p.splitToRemoteAndLocal(timestamp, cf, q.pipes[i+1:])
		if pRemote != nil {
			pipesRemote = append(pipesRemote, pRemote)
			if len(psLocal) == 0 {
				continue
			}
		}

		if len(psLocal) == 0 {
			logger.Panicf("BUG: psLocal must be non non-empty here")
		}

		pipesLocal = append(pipesLocal, psLocal...)
		pipesLocal = append(pipesLocal, q.pipes[i+1:]...)
		break
	}

	return pipesRemote, pipesLocal
}
