package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/dal-go/record"
)

const maxGetMultiConcurrency = 32

type readResult struct {
	raw json.RawMessage
	err error
}

type readJob struct {
	path   string
	result chan<- readResult
}

// specscore:implements https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#req:bounded-parallel-getmulti
func (d *database) getMultiParallel(ctx context.Context, records []record.Record) error {
	limit := min(d.getMultiConcurrency, len(records))
	readCtx, cancel := context.WithCancel(ctx)
	jobs := make(chan readJob, limit)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		close(jobs)
		workers.Wait()
	}()
	for range limit {
		workers.Go(func() {
			for job := range jobs {
				raw, err := d.read(readCtx, job.path)
				job.result <- readResult{raw, err}
			}
		})
	}

	// Refill a slot only after applying its previous result. A slow earlier
	// read therefore bounds how many later responses can wait in memory.
	slots := make([]chan readResult, limit)
	canQueue := true
	enqueue := func(index int, slot chan readResult) {
		if !canQueue || index >= len(records) {
			return
		}
		path, err := recordPath(records[index])
		if err != nil {
			slot <- readResult{err: err}
			canQueue = false
			return
		}
		jobs <- readJob{path: path, result: slot}
	}
	for index := range slots {
		slots[index] = make(chan readResult, 1)
		enqueue(index, slots[index])
	}
	for index, r := range records {
		slot := slots[index%limit]
		result := <-slot
		if err := applyRead(r, result.raw, result.err); err != nil && !record.IsNotFound(err) {
			return err
		}
		enqueue(index+limit, slot)
	}
	return ctx.Err()
}
