package domain

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"

	m "gooze.dev/pkg/gooze/internal/model"
	pkg "gooze.dev/pkg/gooze/pkg"
	rpt "gooze.dev/pkg/gooze/pkg/report"
)

// maxActivePackages caps how many packages are buffered concurrently during
// interleaved dispatch, bounding both open spill files and /tmp schemata
// binaries.
const maxActivePackages = 32

var errStreamStopped = errors.New("mutation stream stopped")

// packageReadiness tracks packages whose one-time setup (baseline check,
// coverage mapping, and schemata compile) has completed, waking the dispatcher
// so idle workers immediately run ready packages instead of stalling behind
// another package's sync.Once.
type packageReadiness struct {
	mu    sync.Mutex
	ready map[string]bool
	sig   chan struct{}
}

func packageReadinessFor(threads int, multiPkg bool) *packageReadiness {
	if threads <= 1 || !multiPkg {
		return nil
	}

	return newPackageReadiness()
}

func newPackageReadiness() *packageReadiness {
	return &packageReadiness{
		ready: map[string]bool{},
		sig:   make(chan struct{}, 1),
	}
}

func (r *packageReadiness) markReady(dir string) {
	if r == nil {
		return
	}

	r.mu.Lock()
	if !r.ready[dir] {
		r.ready[dir] = true

		select {
		case r.sig <- struct{}{}:
		default:
		}
	}
	r.mu.Unlock()
}

func (r *packageReadiness) isReady(dir string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.ready[dir]
}

// hasMultiplePackages reports whether sources spans at least two distinct
// package directories.
func hasMultiplePackages(sources pkg.FileSpill[rpt.Source]) bool {
	if sources == nil {
		return false
	}

	first := ""
	multi := false

	_ = sources.Range(func(_ uint64, source rpt.Source) error {
		if multi || source.Origin == nil {
			return nil
		}

		dir := filepath.Dir(source.Origin.FullPath)
		if first == "" {
			first = dir
			return nil
		}

		if dir != first {
			multi = true
		}

		return nil
	})

	return multi
}

// handleImmediate handles a mutation that does not need a worker (skipped by
// fail-fast or decided without running tests).
func handleImmediate(
	ctx context.Context,
	mutation m.Mutation,
	gate *CoverageIndex,
	watch *failFastWatch,
	results chan<- mutationOutcome,
) (bool, error) {
	if watch.skips(mutation.Source.Key()) {
		return true, nil
	}

	result, ok := resultWithoutRun(mutation, gate)
	if !ok {
		return false, nil
	}

	mutation.MutatedCode = nil

	if err := sendOutcome(ctx, results, mutationOutcome{mutation: mutation, result: result}); err != nil {
		return true, err
	}

	watch.record(mutation, result)

	return true, nil
}

func dispatchSequential(
	ctx context.Context,
	mutations pkg.FileSpill[m.Mutation],
	gate *CoverageIndex,
	watch *failFastWatch,
	queues []chan m.Mutation,
	results chan<- mutationOutcome,
) error {
	return mutations.Range(func(_ uint64, mutation m.Mutation) error {
		handled, err := handleImmediate(ctx, mutation, gate, watch, results)
		if handled || err != nil {
			return err
		}

		return dispatch(ctx, queues, mutation)
	})
}

// dispatchInterleaved sends one scout mutation per active package (up to
// min(len(queues), maxActivePackages)) so workers compile and baseline packages
// in parallel, then drains each package as soon as its setup completes.
func dispatchInterleaved(
	ctx context.Context,
	mutations pkg.FileSpill[m.Mutation],
	gate *CoverageIndex,
	watch *failFastWatch,
	queues []chan m.Mutation,
	readiness *packageReadiness,
	results chan<- mutationOutcome,
) error {
	streamCtx, cancelStream := context.WithCancel(ctx)
	stream := make(chan m.Mutation, 1)
	streamErr := make(chan error, 1)

	go func() {
		defer close(stream)

		err := mutations.Range(func(_ uint64, mutation m.Mutation) error {
			select {
			case stream <- mutation:
				return nil
			case <-streamCtx.Done():
				return errStreamStopped
			}
		})
		if errors.Is(err, errStreamStopped) {
			err = nil
		}

		streamErr <- err
	}()

	d := &pkgDispatcher{
		gate:      gate,
		watch:     watch,
		queues:    queues,
		results:   results,
		readiness: readiness,
		maxActive: min(len(queues), maxActivePackages),
		stream:    stream,
		byDir:     map[string]*pkgQueue{},
	}

	err := d.run(ctx)

	cancelStream()

	readErr := <-streamErr

	return cmp.Or(err, readErr)
}

type pkgQueue struct {
	dir     string
	pending pkg.FileSpill[m.Mutation]
}

func (q *pkgQueue) append(mut m.Mutation) error {
	if q.pending == nil {
		spill, err := pkg.NewFileSpill[m.Mutation]()
		if err != nil {
			return fmt.Errorf("create package mutations spill: %w", err)
		}

		q.pending = spill
	}

	return q.pending.Append(mut)
}

type pkgDispatcher struct {
	gate      *CoverageIndex
	watch     *failFastWatch
	queues    []chan m.Mutation
	results   chan<- mutationOutcome
	readiness *packageReadiness
	maxActive int

	stream <-chan m.Mutation
	peeked *m.Mutation
	eof    bool

	active []*pkgQueue
	byDir  map[string]*pkgQueue
}

func (d *pkgDispatcher) run(ctx context.Context) error {
	defer d.closeActive()

	for {
		if err := d.fillWindow(ctx); err != nil {
			return err
		}

		if len(d.active) == 0 {
			return nil
		}

		readyIdx, err := d.waitReady(ctx)
		if err != nil {
			return err
		}

		pq := d.removeActive(readyIdx)
		if err := d.drainPackage(ctx, pq); err != nil {
			return err
		}
	}
}

func (d *pkgDispatcher) nextMutation(ctx context.Context) (m.Mutation, bool, error) {
	if d.peeked != nil {
		mut := *d.peeked
		d.peeked = nil

		return mut, true, nil
	}

	if d.eof {
		return m.Mutation{}, false, nil
	}

	select {
	case mut, ok := <-d.stream:
		if !ok {
			d.eof = true
			return m.Mutation{}, false, nil
		}

		return mut, true, nil
	case <-ctx.Done():
		return m.Mutation{}, false, ctx.Err()
	}
}

func (d *pkgDispatcher) fillWindow(ctx context.Context) error {
	for !d.eof || d.peeked != nil {
		mut, ok, err := d.nextMutation(ctx)
		if err != nil || !ok {
			return err
		}

		handled, err := handleImmediate(ctx, mut, d.gate, d.watch, d.results)
		if err != nil {
			return err
		}

		if handled {
			continue
		}

		full, err := d.admitMutation(ctx, mut)
		if full || err != nil {
			return err
		}
	}

	return nil
}

func (d *pkgDispatcher) admitMutation(ctx context.Context, mut m.Mutation) (bool, error) {
	dir := packageDir(mut)

	if pq, exists := d.byDir[dir]; exists {
		return false, pq.append(mut)
	}

	if len(d.active) >= d.maxActive {
		d.peeked = &mut
		return true, nil
	}

	pq := &pkgQueue{dir: dir}
	d.active = append(d.active, pq)
	d.byDir[dir] = pq

	return false, dispatch(ctx, d.queues, mut)
}

func (d *pkgDispatcher) waitReady(ctx context.Context) (int, error) {
	for {
		for i, pq := range d.active {
			if d.readiness.isReady(pq.dir) {
				return i, nil
			}
		}

		select {
		case <-d.readiness.sig:
		case <-ctx.Done():
			return -1, ctx.Err()
		}
	}
}

func (d *pkgDispatcher) removeActive(idx int) *pkgQueue {
	pq := d.active[idx]
	d.active = slices.Delete(d.active, idx, idx+1)
	delete(d.byDir, pq.dir)

	return pq
}

func (d *pkgDispatcher) drainPackage(ctx context.Context, pq *pkgQueue) error {
	if pq.pending == nil {
		return nil
	}

	defer closeSpill("package mutations", pq.pending)

	return pq.pending.Range(func(_ uint64, mut m.Mutation) error {
		if d.watch.skips(mut.Source.Key()) {
			return nil
		}

		return dispatch(ctx, d.queues, mut)
	})
}

func (d *pkgDispatcher) closeActive() {
	for _, pq := range d.active {
		closeSpill("package mutations", pq.pending)
	}

	d.active = nil
	clear(d.byDir)
}
