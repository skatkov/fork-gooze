package domain

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	m "gooze.dev/pkg/gooze/internal/model"
	pkg "gooze.dev/pkg/gooze/pkg"
	mgen "gooze.dev/pkg/gooze/pkg/mutagen"
	rpt "gooze.dev/pkg/gooze/pkg/report"
)

func TestPackageStates(t *testing.T) {
	var nilStates *packageStates
	nilStates.markReady("/repo/a")

	s := newPackageStates()
	assert.Equal(t, pkgUnseen, s.state("/repo/a"))

	// Out-of-order transitions are ignored.
	s.markReady("/repo/a")
	assert.Equal(t, pkgUnseen, s.state("/repo/a"))
	s.markDrained("/repo/a")
	assert.Equal(t, pkgUnseen, s.state("/repo/a"))

	// Valid lifecycle: unseen -> preparing -> ready -> drained.
	s.startPreparing("/repo/a")
	assert.Equal(t, pkgPreparing, s.state("/repo/a"))
	s.markDrained("/repo/a")
	assert.Equal(t, pkgPreparing, s.state("/repo/a"))

	s.markReady("/repo/a")
	assert.Equal(t, pkgReady, s.state("/repo/a"))

	// Idempotent markReady / startPreparing do not regress or block.
	s.markReady("/repo/a")
	s.startPreparing("/repo/a")
	assert.Equal(t, pkgReady, s.state("/repo/a"))

	s.startPreparing("/repo/b")
	s.markReady("/repo/b")
	assert.Equal(t, pkgReady, s.state("/repo/b"))

	select {
	case <-s.sig:
	default:
		t.Fatal("expected readiness signal")
	}

	s.markDrained("/repo/a")
	assert.Equal(t, pkgDrained, s.state("/repo/a"))
	s.markReady("/repo/a")
	s.startPreparing("/repo/a")
	assert.Equal(t, pkgDrained, s.state("/repo/a"))
}

func dispatchMut(pkgName, file, id string) m.Mutation {
	dir := filepath.Join("/repo", pkgName)

	return m.Mutation{
		ID:          id,
		Type:        mgen.Arithmetic,
		Line:        3,
		MutatedCode: []byte("code-" + id),
		Source: rpt.Source{
			Origin: &rpt.File{FullPath: filepath.Join(dir, file), ShortPath: pkgName + "/" + file},
			Test:   &rpt.File{FullPath: filepath.Join(dir, "a_test.go"), ShortPath: pkgName + "/a_test.go"},
		},
	}
}

func TestDispatchInterleaved_ScoutsPackagesInParallel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 3 packages x 3 mutants each; all 3 scouts must enter setup simultaneously
	// before any of them can finish. Serial per-package dispatch would deadlock.
	muts := []m.Mutation{
		dispatchMut("a", "a.go", "a1"), dispatchMut("a", "a.go", "a2"), dispatchMut("a", "a.go", "a3"),
		dispatchMut("b", "b.go", "b1"), dispatchMut("b", "b.go", "b2"), dispatchMut("b", "b.go", "b3"),
		dispatchMut("c", "c.go", "c1"), dispatchMut("c", "c.go", "c2"), dispatchMut("c", "c.go", "c3"),
	}
	spill, err := pkg.FromSlice(muts)
	require.NoError(t, err)
	defer spill.Close()

	queues := makeQueues(3)
	results := make(chan mutationOutcome, len(muts))
	states := newPackageStates()

	var (
		scoutsArrived atomic.Int32
		allScoutsIn   = make(chan struct{})
		seenMu        sync.Mutex
		seen          []string
		wg            sync.WaitGroup
	)

	for _, q := range queues {
		wg.Add(1)

		go func(q <-chan m.Mutation) {
			defer wg.Done()

			for mut := range q {
				dir := packageDir(mut)
				if states.state(dir) == pkgPreparing {
					if scoutsArrived.Add(1) == 3 {
						close(allScoutsIn)
					}

					select {
					case <-allScoutsIn:
					case <-ctx.Done():
						return
					}

					states.markReady(dir)
				}

				seenMu.Lock()
				seen = append(seen, mut.ID)
				seenMu.Unlock()
			}
		}(q)
	}

	err = dispatchInterleaved(ctx, spill, nil, nil, queues, states, results)
	closeQueues(queues)
	wg.Wait()

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"a1", "a2", "a3", "b1", "b2", "b3", "c1", "c2", "c3"}, seen)
}

func TestDispatchInterleaved_IdleWorkersSwarmFastPackageWhileSlowCompiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// slow appears first in the spill, but blocks in setup until all 4 mutants
	// of fast have completed. Idle workers must swarm fast without waiting.
	muts := []m.Mutation{
		dispatchMut("slow", "s.go", "s1"), dispatchMut("slow", "s.go", "s2"),
		dispatchMut("fast", "f.go", "f1"), dispatchMut("fast", "f.go", "f2"),
		dispatchMut("fast", "f.go", "f3"), dispatchMut("fast", "f.go", "f4"),
	}
	spill, err := pkg.FromSlice(muts)
	require.NoError(t, err)
	defer spill.Close()

	queues := makeQueues(4)
	results := make(chan mutationOutcome, len(muts))
	states := newPackageStates()

	var (
		fastDoneCount atomic.Int32
		fastAllDone   = make(chan struct{})
		seenMu        sync.Mutex
		seen          []string
		wg            sync.WaitGroup
	)

	slowDir := filepath.Join("/repo", "slow")

	for _, q := range queues {
		wg.Add(1)

		go func(q <-chan m.Mutation) {
			defer wg.Done()

			for mut := range q {
				dir := packageDir(mut)
				if dir == slowDir && states.state(dir) == pkgPreparing {
					select {
					case <-fastAllDone:
					case <-ctx.Done():
						return
					}
				}

				states.markReady(dir)

				seenMu.Lock()
				seen = append(seen, mut.ID)
				seenMu.Unlock()

				if dir != slowDir && fastDoneCount.Add(1) == 4 {
					close(fastAllDone)
				}
			}
		}(q)
	}

	err = dispatchInterleaved(ctx, spill, nil, nil, queues, states, results)
	closeQueues(queues)
	wg.Wait()

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"s1", "s2", "f1", "f2", "f3", "f4"}, seen)
}

func TestDispatchInterleaved_WindowedPackagesNonContiguousAndImmediate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	eqMut := dispatchMut("eqonly", "e.go", "eq1")
	eqMut.Equivalent = &m.Equivalent{Rule: "noop"}

	skipMut := dispatchMut("p1", "skip.go", "skip1")

	// 4 runnable packages across 2 workers (window size 2), including:
	// - an equivalent mutant (immediate result, no active window slot)
	// - a single-mutant package (p2, no pending spill allocated)
	// - non-contiguous files for p1 (both while active and after p1 is pkgDrained)
	// - a fail-fast-skipped file in p1
	muts := []m.Mutation{
		eqMut,
		dispatchMut("p1", "a.go", "p1-1"),
		skipMut,
		dispatchMut("p1", "a.go", "p1-2"),
		dispatchMut("p2", "b.go", "p2-1"),
		dispatchMut("p1", "z.go", "p1-3"),
		dispatchMut("p3", "c.go", "p3-1"),
		dispatchMut("p3", "c.go", "p3-2"),
		dispatchMut("p4", "d.go", "p4-1"),
		dispatchMut("p1", "late.go", "p1-4"),
	}
	spill, err := pkg.FromSlice(muts)
	require.NoError(t, err)
	defer spill.Close()

	watch := newFailFastWatch(FailFastFile, Thresholds{File: 90}, false, func(error) {})
	watch.skipped[skipMut.Source.Key()] = true

	queues := makeQueues(2)
	results := make(chan mutationOutcome, len(muts))
	states := newPackageStates()

	var (
		seenMu sync.Mutex
		seen   []string
		wg     sync.WaitGroup
	)

	for _, q := range queues {
		wg.Add(1)

		go func(q <-chan m.Mutation) {
			defer wg.Done()

			for mut := range q {
				states.markReady(packageDir(mut))

				seenMu.Lock()
				seen = append(seen, mut.ID)
				seenMu.Unlock()
			}
		}(q)
	}

	err = dispatchInterleaved(ctx, spill, nil, watch, queues, states, results)
	closeQueues(queues)
	wg.Wait()
	close(results)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"p1-1", "p1-2", "p1-3", "p1-4", "p2-1", "p3-1", "p3-2", "p4-1"}, seen)

	var immediate []string
	for out := range results {
		immediate = append(immediate, out.mutation.ID)
	}
	assert.Equal(t, []string{"eq1"}, immediate)
}

func TestDispatchInterleaved_CancellationAndSpillError(t *testing.T) {
	t.Run("cancel while waiting for ready", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		spill, err := pkg.FromSlice([]m.Mutation{
			dispatchMut("a", "a.go", "a1"),
			dispatchMut("a", "a.go", "a2"),
		})
		require.NoError(t, err)
		defer spill.Close()

		queues := makeQueues(2)
		results := make(chan mutationOutcome, 2)
		states := newPackageStates()

		go func() {
			<-queues[0]
			cancel()
		}()

		err = dispatchInterleaved(ctx, spill, nil, nil, queues, states, results)
		closeQueues(queues)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("spill read error propagates", func(t *testing.T) {
		spill, err := pkg.FromSlice([]m.Mutation{dispatchMut("a", "a.go", "a1")})
		require.NoError(t, err)
		require.NoError(t, spill.Close())

		queues := makeQueues(2)
		err = dispatchInterleaved(context.Background(), spill, nil, nil, queues, newPackageStates(), make(chan mutationOutcome, 1))
		closeQueues(queues)
		require.Error(t, err)
	})
}

func TestWorkflow_ParallelPackagesCompileOnceAndConcurrently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	orig := func(pkgName string) []byte {
		return []byte("package " + pkgName + "\n\nfunc F(a, b int) int { return a + b }\n")
	}
	files := map[string][]byte{
		"a/a.go": orig("a"),
		"b/b.go": orig("b"),
		"c/c.go": orig("c"),
	}
	fs := &streamStubFS{stubSchemataFS: newStubFS("/repo", files)}

	var muts []m.Mutation
	for _, p := range []string{"a", "b", "c"} {
		dir := filepath.Join("/repo", p)
		src := orig(p)
		m1 := testMut(dir, p, p+"1", p+".go", subPlus(src, "-"))
		m2 := testMut(dir, p, p+"2", p+".go", subPlus(src, "*"))
		fs.sources = append(fs.sources, m1.Source)
		muts = append(muts, m1, m2)
	}

	runner := &barrierSchemataRunner{
		need:       3,
		allIn:      make(chan struct{}),
		runResults: map[string]fakeRun{},
	}
	for _, p := range []string{"a", "b", "c"} {
		runner.runResults[p+"1"] = fakeRun{out: "--- FAIL: TestF (0.00s)\n", err: errors.New("exit 1")}
		runner.runResults[p+"2"] = fakeRun{out: "PASS\n"}
	}

	store := &recordingReportStore{}
	wf := NewWorkflow(fs, store, noopReporter{}, NewOrchestrator(fs, runner), sliceMutagen{muts: muts})

	err := wf.Test(ctx, TestArgs{
		EstimateArgs:    EstimateArgs{Paths: []m.Path{"./..."}},
		Reports:         "reports",
		Threads:         3,
		TotalShardCount: 1,
		MutationTimeout: 5 * time.Second,
	})
	require.NoError(t, err)

	assert.Equal(t, int32(3), runner.compileCalls.Load(), "each package compiles exactly once")
	assert.Equal(t, int32(0), runner.goTestCalls.Load(), "baseline reuses compiled schemata binary")
	assert.Equal(t, int32(3), runner.baselineCalls.Load(), "each package runs baseline once with GOOZE_ACTIVE_MUTANT=\"\"")
	assert.Equal(t, int32(3), runner.closeCalls.Load(), "every compiled binary is evicted")
	assert.Equal(t, 6, store.savedCount)
}

type streamStubFS struct {
	*stubSchemataFS
	sources []rpt.Source
}

func (f *streamStubFS) Stream(_ context.Context, _ []m.Path, _ ...string) (<-chan rpt.Source, <-chan error) {
	ch := make(chan rpt.Source, len(f.sources))
	for _, s := range f.sources {
		ch <- s
	}
	close(ch)

	errc := make(chan error, 1)
	errc <- nil

	return ch, errc
}

type sliceMutagen struct {
	Mutagen
	muts []m.Mutation
}

func (s sliceMutagen) StreamMutations(_ context.Context, source rpt.Source, fn func(m.Mutation) error, _ ...mgen.Type) error {
	for _, mut := range s.muts {
		if mut.Source.Origin.FullPath == source.Origin.FullPath {
			if err := fn(mut); err != nil {
				return err
			}
		}
	}

	return nil
}

type noopReporter struct{ Reporter }

func (noopReporter) StartTest(context.Context) error                       { return nil }
func (noopReporter) Wait(context.Context)                                  {}
func (noopReporter) Close(context.Context)                                 {}
func (noopReporter) DisplayConcurrencyInfo(context.Context, int, int, int) {}
func (noopReporter) DisplayUpcomingTestsInfo(context.Context, int)         {}
func (noopReporter) DisplayStartingTestInfo(context.Context, m.Mutation, int) {
}
func (noopReporter) DisplayCompletedTestInfo(context.Context, m.Mutation, m.Result) {}
func (noopReporter) DisplayMutationScore(context.Context, MutationScore)            {}

type recordingReportStore struct {
	ReportStore
	savedCount int
}

func (s *recordingReportStore) CleanReports(context.Context, m.Path, pkg.FileSpill[rpt.Source]) error {
	return nil
}

func (s *recordingReportStore) SaveReports(_ context.Context, _ m.Path, reports pkg.FileSpill[m.Report]) error {
	s.savedCount = int(reports.Len())
	return nil
}

func (s *recordingReportStore) RegenerateIndex(context.Context, m.Path) error          { return nil }
func (s *recordingReportStore) SavePartial(context.Context, m.Path, rpt.Partial) error { return nil }

type barrierSchemataRunner struct {
	TestRunnerAdapter
	need          int32
	arrived       atomic.Int32
	allIn         chan struct{}
	compileCalls  atomic.Int32
	goTestCalls   atomic.Int32
	baselineCalls atomic.Int32
	closeCalls    atomic.Int32
	runResults    map[string]fakeRun
}

func (r *barrierSchemataRunner) RunGoTest(_ context.Context, _, _, _ string) (string, error) {
	r.goTestCalls.Add(1)
	return "PASS\n", nil
}

func (r *barrierSchemataRunner) CompilePackage(ctx context.Context, _, _, _ string, _ map[string][]byte) (CompiledPackage, string, error) {
	r.compileCalls.Add(1)

	if r.arrived.Add(1) == r.need {
		close(r.allIn)
	}

	select {
	case <-r.allIn:
	case <-ctx.Done():
		return nil, "", ctx.Err()
	}

	return r, "", nil
}

func (r *barrierSchemataRunner) Run(_ context.Context, mutantID string, _ []string) (string, error) {
	if mutantID == "" {
		r.baselineCalls.Add(1)
		return "PASS\n", nil
	}

	res := r.runResults[mutantID]

	return res.out, res.err
}

func (r *barrierSchemataRunner) Close() error {
	r.closeCalls.Add(1)
	return nil
}
