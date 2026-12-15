package domain

import (
	"context"
	"fmt"
	"slices"
	"sync"

	m "gooze.dev/pkg/gooze/internal/model"
	pkg "gooze.dev/pkg/gooze/pkg"
)

// maxActivePackages caps how many packages are buffered concurrently during
// interleaved dispatch, bounding both open spill files and /tmp schemata
// binaries.
const maxActivePackages = 32

// pkgDispatchState tracks the dispatch lifecycle of one package during
// interleaved multi-package runs:
//
//	pkgUnseen ──(scout sent)──► pkgPreparing ──(setup done)──► pkgReady ──(drained)──► pkgDrained
type pkgDispatchState int

const (
	pkgUnseen    pkgDispatchState = iota // not yet seen; first mutant dispatches as scout
	pkgPreparing                         // scout running setup; later mutants buffer on disk
	pkgReady                             // setup complete; waiting to drain buffered mutants
	pkgDrained                           // drained; any later non-contiguous mutants dispatch directly
)

// packageStates synchronizes pkgDispatchState transitions between the
// dispatcher and worker goroutines.
type packageStates struct {
	mu     sync.Mutex
	states map[string]pkgDispatchState
	sig    chan struct{}
}

func newPackageStates() *packageStates {
	return &packageStates{
		states: map[string]pkgDispatchState{},
		sig:    make(chan struct{}, 1),
	}
}

func (s *packageStates) state(dir string) pkgDispatchState {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.states[dir]
}

// startPreparing transitions dir from pkgUnseen to pkgPreparing.
func (s *packageStates) startPreparing(dir string) {
	s.mu.Lock()

	switch s.states[dir] {
	case pkgUnseen:
		s.states[dir] = pkgPreparing
	case pkgPreparing, pkgReady, pkgDrained:
	}

	s.mu.Unlock()
}

// markReady transitions dir from pkgPreparing to pkgReady after its one-time
// package setup completes, waking the dispatcher.
func (s *packageStates) markReady(dir string) {
	if s == nil {
		return
	}

	s.mu.Lock()

	switch s.states[dir] {
	case pkgPreparing:
		s.states[dir] = pkgReady

		select {
		case s.sig <- struct{}{}:
		default:
		}
	case pkgUnseen, pkgReady, pkgDrained:
	}

	s.mu.Unlock()
}

// markDrained transitions dir from pkgReady to pkgDrained.
func (s *packageStates) markDrained(dir string) {
	s.mu.Lock()

	switch s.states[dir] {
	case pkgReady:
		s.states[dir] = pkgDrained
	case pkgUnseen, pkgPreparing, pkgDrained:
	}

	s.mu.Unlock()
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
	states *packageStates,
	results chan<- mutationOutcome,
) error {
	d := &pkgDispatcher{
		watch:     watch,
		queues:    queues,
		states:    states,
		maxActive: min(len(queues), maxActivePackages),
		byDir:     map[string]*pkgQueue{},
	}
	defer d.closeActive()

	err := mutations.Range(func(_ uint64, mut m.Mutation) error {
		handled, err := handleImmediate(ctx, mut, gate, watch, results)
		if handled || err != nil {
			return err
		}

		return d.push(ctx, mut)
	})
	if err != nil {
		return err
	}

	for len(d.active) > 0 {
		if err := d.drainOne(ctx); err != nil {
			return err
		}
	}

	return nil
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
	watch     *failFastWatch
	queues    []chan m.Mutation
	states    *packageStates
	maxActive int

	active []*pkgQueue
	byDir  map[string]*pkgQueue
}

func (d *pkgDispatcher) push(ctx context.Context, mut m.Mutation) error {
	dir := packageDir(mut)

	switch d.states.state(dir) {
	case pkgDrained:
		return dispatch(ctx, d.queues, mut)
	case pkgPreparing, pkgReady:
		return d.byDir[dir].append(mut)
	case pkgUnseen:
		if len(d.active) >= d.maxActive {
			if err := d.drainOne(ctx); err != nil {
				return err
			}
		}

		pq := &pkgQueue{dir: dir}
		d.active = append(d.active, pq)
		d.byDir[dir] = pq
		d.states.startPreparing(dir)

		return dispatch(ctx, d.queues, mut)
	default:
		return nil
	}
}

func (d *pkgDispatcher) drainOne(ctx context.Context) error {
	idx, err := d.waitReady(ctx)
	if err != nil {
		return err
	}

	pq := d.active[idx]
	d.active = slices.Delete(d.active, idx, idx+1)
	delete(d.byDir, pq.dir)
	d.states.markDrained(pq.dir)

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

func (d *pkgDispatcher) waitReady(ctx context.Context) (int, error) {
	for {
		for i, pq := range d.active {
			if d.states.state(pq.dir) == pkgReady {
				return i, nil
			}
		}

		select {
		case <-d.states.sig:
		case <-ctx.Done():
			return -1, ctx.Err()
		}
	}
}

func (d *pkgDispatcher) closeActive() {
	for _, pq := range d.active {
		closeSpill("package mutations", pq.pending)
	}

	d.active = nil
	clear(d.byDir)
}
