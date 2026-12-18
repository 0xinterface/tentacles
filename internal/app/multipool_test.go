package app

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/0xinterface/tentacles/internal/config"
	"github.com/0xinterface/tentacles/internal/history"
	"github.com/0xinterface/tentacles/internal/metrics"
	"github.com/0xinterface/tentacles/internal/runner"
	"github.com/0xinterface/tentacles/internal/slot"
)

type heldBackend struct {
	mu    sync.Mutex
	units map[string]chan struct{}
}

func newHeldBackend() *heldBackend {
	return &heldBackend{units: make(map[string]chan struct{})}
}

func (b *heldBackend) Start(_ context.Context, spec runner.Spec) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.units[spec.UnitName] = make(chan struct{})
	return nil
}

func (b *heldBackend) Stop(_ context.Context, unit string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if done := b.units[unit]; done != nil {
		select {
		case <-done:
		default:
			close(done)
		}
	}
	return nil
}

func (b *heldBackend) Wait(ctx context.Context, unit string) error {
	b.mu.Lock()
	done := b.units[unit]
	b.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *heldBackend) Active(context.Context) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	units := make([]string, 0, len(b.units))
	for name, done := range b.units {
		select {
		case <-done:
		default:
			units = append(units, name)
		}
	}
	return units, nil
}

func scheduledPool(
	t *testing.T,
	host *daemon,
	id string,
	minted *int,
	options ...slot.TableOption,
) *poolRuntime {
	t.Helper()
	pool := newPoolRuntime(host, config.Pool{
		ID: id,
		Capacity: config.PoolCapacity{
			MaxRunners: 1,
		},
	})
	pool.desired.Store(1)
	pool.backend = newHeldBackend()
	root := filepath.Join(t.TempDir(), "slots")
	jitDir := filepath.Join(t.TempDir(), "jit")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(jitDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tableOptions := []slot.TableOption{
		slot.WithNamespace(id),
		slot.WithEventHook(pool.onSlotEvent),
	}
	tableOptions = append(tableOptions, options...)
	pool.table = slot.NewTable(
		root,
		pool.backend,
		func(string) error { return nil },
		func(_ context.Context, slotID slot.ID) (runner.JIT, error) {
			*minted++
			return runner.JIT{Encoded: "jit", RunnerName: id + "-" + string(slotID)}, nil
		},
		jitDir,
		pool.log,
		tableOptions...,
	)
	return pool
}

func TestSchedulerSharesOneHostSlotAcrossPools(t *testing.T) {
	host := &daemon{
		cfg: &config.Config{
			Capacity: config.Capacity{MaxRunners: 1},
			Runtime: config.Runtime{
				SlotStopTimeout: time.Second,
			},
		},
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		met:     metrics.NewRegistry(),
		pools:   []*poolRuntime{},
		reconCh: make(chan struct{}, 1),
	}
	mintedA := 0
	mintedB := 0
	poolA := scheduledPool(t, host, "org-a", &mintedA, slot.WithIdleGrace(0))
	poolB := scheduledPool(t, host, "org-b", &mintedB, slot.WithIdleGrace(0))
	host.pools = append(host.pools, poolA, poolB)
	defer host.close()
	defer host.shutdownSlots()

	if err := host.reconcilePools(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(host.allActive()) != 1 || mintedA != 1 || mintedB != 0 {
		t.Fatalf("first allocation: active=%d minted-a=%d minted-b=%d", len(host.allActive()), mintedA, mintedB)
	}
	first := poolA.table.Active()[0]
	if first.Pool != "org-a" || first.Unit != "tentacle-org-a-0001.service" {
		t.Fatalf("first slot not namespaced to org-a: %+v", first)
	}

	poolA.desired.Store(0)
	if err := host.reconcilePools(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(host.allActive()) != 1 || mintedA != 1 || mintedB != 1 {
		t.Fatalf("reallocation: active=%d minted-a=%d minted-b=%d", len(host.allActive()), mintedA, mintedB)
	}
	second := poolB.table.Active()[0]
	if second.Pool != "org-b" || second.Unit != "tentacle-org-b-0001.service" {
		t.Fatalf("second slot not namespaced to org-b: %+v", second)
	}
}

func schedulerHost(maxRunners int) *daemon {
	return &daemon{
		cfg: &config.Config{
			Capacity: config.Capacity{MaxRunners: maxRunners},
			Runtime:  config.Runtime{SlotStopTimeout: time.Second},
		},
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		met:     metrics.NewRegistry(),
		pools:   []*poolRuntime{},
		reconCh: make(chan struct{}, 1),
	}
}

func reconcilePools(t *testing.T, host *daemon) {
	t.Helper()
	if err := host.reconcilePools(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func assertLive(t *testing.T, want map[*poolRuntime]int) {
	t.Helper()
	for pool, expected := range want {
		if got := len(pool.table.Active()); got != expected {
			t.Errorf("pool %q holds %d live slots, want %d", pool.cfg.ID, got, expected)
		}
	}
}

// One pool cannot hold every host slot against another pool's queued jobs:
// a lender above the guaranteed share gives up its unclaimed slot. A
// borrower in acquire backoff frees nothing, or the slot would idle.
func TestSchedulerReclaimsUnclaimedSlotForGuaranteedShare(t *testing.T) {
	host := schedulerHost(2)
	mintedA, mintedB := 0, 0
	poolA := scheduledPool(t, host, "org-a", &mintedA, slot.WithIdleGrace(0))
	poolB := scheduledPool(t, host, "org-b", &mintedB, slot.WithIdleGrace(0))
	poolB.desired.Store(0) // org-b is idle while org-a fills the host
	host.pools = []*poolRuntime{poolA, poolB}
	defer host.close()
	defer host.shutdownSlots()

	poolA.desired.Store(2)
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 2, poolB: 0})

	poolB.desired.Store(1)
	poolB.recordAcquireFailure()
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 2, poolB: 0})
	if mintedA != 2 {
		t.Fatalf("org-a recycled a slot for a borrower in backoff: minted=%d", mintedA)
	}

	if !poll(t, 5*time.Second, func() bool { return poolB.acquireRetryWait() == 0 }) {
		t.Fatal("org-b acquire backoff never lifted")
	}
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 1, poolB: 1})
}

// A busy lender is never interrupted, but the slot it frees on exit goes
// to the pool below its guaranteed share before the lender refills it.
func TestSchedulerServesGuaranteedShareBeforeRoundRobin(t *testing.T) {
	host := schedulerHost(2)
	mintedA, mintedB := 0, 0
	poolA := scheduledPool(t, host, "org-a", &mintedA, slot.WithIdleGrace(0))
	poolB := scheduledPool(t, host, "org-b", &mintedB, slot.WithIdleGrace(0))
	host.pools = []*poolRuntime{poolA, poolB}
	defer host.close()
	defer host.shutdownSlots()

	poolA.desired.Store(2)
	poolB.desired.Store(1)
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 1, poolB: 1})
	for _, pool := range host.pools {
		pool.table.MarkBusy(pool.table.Active()[0].ID)
	}

	// org-b's job finishes while org-a still wants a second slot.
	if err := poolB.backend.Stop(context.Background(), poolB.table.Active()[0].Unit); err != nil {
		t.Fatal(err)
	}
	if !poll(t, 5*time.Second, func() bool { return len(poolB.table.Active()) == 0 }) {
		t.Fatal("org-b slot never exited")
	}
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 1, poolB: 1})
}

// Freeing a slot for a borrower the admission gate holds would only churn
// the lender's runner: the lender refills it and loses it again every tick.
// Only a borrower the gate admits is freed one.
func TestSchedulerReclaimsOnlyForBorrowerTheGateAdmits(t *testing.T) {
	cases := []struct {
		name          string
		borrowerCores float64
		wantA         int
		wantB         int
	}{
		{name: "admitted", borrowerCores: 1, wantA: 1, wantB: 1},
		{name: "held", borrowerCores: 2, wantA: 2, wantB: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := history.Open(filepath.Join(t.TempDir(), "history.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			// org-a's running job reserves 2 of the 3.6-core budget.
			for _, record := range []history.Record{
				{Pool: "org-a", WorkflowRef: "ci", CPUSeconds: 20, WallSeconds: 10, PeakMemBytes: 1 << 30, Sampled: true, At: time.Now()},
				{Pool: "org-b", WorkflowRef: "ci", CPUSeconds: tc.borrowerCores * 10, WallSeconds: 10, PeakMemBytes: 1 << 30, Sampled: true, At: time.Now()},
			} {
				if err := store.Append(record); err != nil {
					t.Fatal(err)
				}
			}
			host := schedulerHost(2)
			host.cfg.Scaling = config.Scaling{
				AdmissionControl:    true,
				CPUTargetPercent:    90,
				MemoryMarginPercent: 20,
			}
			host.hist = store
			host.numCPU = func() int { return 4 }
			host.memAvailable = func() (uint64, error) { return 32 << 30, nil }
			mintedA, mintedB := 0, 0
			poolA := scheduledPool(t, host, "org-a", &mintedA, slot.WithIdleGrace(0))
			var poolB *poolRuntime
			poolB = scheduledPool(
				t,
				host,
				"org-b",
				&mintedB,
				slot.WithIdleGrace(0),
				slot.WithGate(func() bool { return host.admissionGate(poolB, host.allActive()) }),
			)
			poolB.desired.Store(0) // org-b is idle while org-a fills the host
			host.pools = []*poolRuntime{poolA, poolB}
			defer host.close()
			defer host.shutdownSlots()

			poolA.desired.Store(2)
			reconcilePools(t, host)
			assertLive(t, map[*poolRuntime]int{poolA: 2, poolB: 0})
			poolA.table.MarkBusy(poolA.table.Active()[0].ID)

			poolB.desired.Store(1)
			reconcilePools(t, host)
			assertLive(t, map[*poolRuntime]int{poolA: tc.wantA, poolB: tc.wantB})
			if tc.wantB == 0 && mintedA != 2 {
				t.Fatalf("org-a recycled a slot for a borrower the gate holds: minted=%d", mintedA)
			}
		})
	}
}

// Slots left once every pool holds its guaranteed share go round-robin.
func TestSchedulerSharesRemainingSlotsRoundRobin(t *testing.T) {
	host := schedulerHost(4)
	mintedA, mintedB := 0, 0
	poolA := scheduledPool(t, host, "org-a", &mintedA, slot.WithIdleGrace(0))
	poolB := scheduledPool(t, host, "org-b", &mintedB, slot.WithIdleGrace(0))
	host.pools = []*poolRuntime{poolA, poolB}
	defer host.close()
	defer host.shutdownSlots()

	poolA.desired.Store(3)
	poolB.desired.Store(3)
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 2, poolB: 2})
}

// A host with fewer slots than pools hands a freed slot to the pool that
// is still waiting, so every organization takes its turn.
func TestSchedulerRotatesStarvedPoolsOnOversubscribedHost(t *testing.T) {
	host := schedulerHost(2)
	mintedA, mintedB, mintedC := 0, 0, 0
	poolA := scheduledPool(t, host, "org-a", &mintedA, slot.WithIdleGrace(0))
	poolB := scheduledPool(t, host, "org-b", &mintedB, slot.WithIdleGrace(0))
	poolC := scheduledPool(t, host, "org-c", &mintedC, slot.WithIdleGrace(0))
	host.pools = []*poolRuntime{poolA, poolB, poolC}
	defer host.close()
	defer host.shutdownSlots()

	reconcilePools(t, host) // every pool wants one slot; the host has two
	assertLive(t, map[*poolRuntime]int{poolA: 1, poolB: 1, poolC: 0})
	for _, pool := range []*poolRuntime{poolA, poolB} {
		pool.table.MarkBusy(pool.table.Active()[0].ID)
	}

	// org-a's job finishes while org-a still wants a slot and org-c is
	// still waiting: the freed slot must rotate to org-c, not back to org-a.
	if err := poolA.backend.Stop(context.Background(), poolA.table.Active()[0].Unit); err != nil {
		t.Fatal(err)
	}
	if !poll(t, 5*time.Second, func() bool { return len(poolA.table.Active()) == 0 }) {
		t.Fatal("org-a slot never exited")
	}
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 0, poolB: 1, poolC: 1})
}

// When no pool is starved, reclaimGuaranteed must not touch pools even if
// the host temporarily holds more live slots than capacity.max_runners.
func TestSchedulerDoesNotReclaimWithoutStarvedPoolAboveCeiling(t *testing.T) {
	host := schedulerHost(2)
	mintedA, mintedB := 0, 0
	poolA := scheduledPool(t, host, "org-a", &mintedA, slot.WithIdleGrace(0))
	poolB := scheduledPool(t, host, "org-b", &mintedB, slot.WithIdleGrace(0))
	poolA.desired.Store(2)
	poolB.desired.Store(0)
	host.pools = []*poolRuntime{poolA, poolB}
	defer host.close()
	defer host.shutdownSlots()

	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 2, poolB: 0})

	// Lower the host ceiling below the current live count with no starved pool.
	host.cfg.Capacity.MaxRunners = 1
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 2, poolB: 0})
}

// A 0-slot pool held by the admission gate must only be attempted once per
// reconcile tick so tentacles_admission_holds_total is not double-counted.
func TestSchedulerCountsAdmissionHoldOncePerTick(t *testing.T) {
	store, err := history.Open(filepath.Join(t.TempDir(), "history.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range []history.Record{
		{Pool: "org-a", WorkflowRef: "ci", CPUSeconds: 20, WallSeconds: 10, PeakMemBytes: 1 << 30, Sampled: true, At: time.Now()},
		{Pool: "org-b", WorkflowRef: "ci", CPUSeconds: 20, WallSeconds: 10, PeakMemBytes: 1 << 30, Sampled: true, At: time.Now()},
	} {
		if err := store.Append(record); err != nil {
			t.Fatal(err)
		}
	}
	host := schedulerHost(4)
	host.cfg.Scaling = config.Scaling{
		AdmissionControl:    true,
		CPUTargetPercent:    90,
		MemoryMarginPercent: 20,
	}
	host.hist = store
	host.numCPU = func() int { return 4 }
	host.memAvailable = func() (uint64, error) { return 32 << 30, nil }
	host.met.RegisterPool("org-a")
	host.met.RegisterPool("org-b")

	mintedA, mintedB := 0, 0
	poolA := scheduledPool(t, host, "org-a", &mintedA, slot.WithIdleGrace(0))
	var poolB *poolRuntime
	poolB = scheduledPool(
		t,
		host,
		"org-b",
		&mintedB,
		slot.WithIdleGrace(0),
		slot.WithGate(func() bool { return host.admissionGate(poolB, host.allActive()) }),
	)
	poolA.desired.Store(1)
	poolB.desired.Store(0)
	host.pools = []*poolRuntime{poolA, poolB}
	defer host.close()
	defer host.shutdownSlots()

	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 1, poolB: 0})
	poolA.table.MarkBusy(poolA.table.Active()[0].ID)

	poolB.desired.Store(1)
	reconcilePools(t, host)
	assertLive(t, map[*poolRuntime]int{poolA: 1, poolB: 0})

	response := httptest.NewRecorder()
	host.met.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	want := `tentacles_admission_holds_total{pool="org-b"} 1`
	if !strings.Contains(response.Body.String(), want) {
		t.Fatalf("want %s, got:\n%s", want, response.Body.String())
	}
}

func TestSchedulerRetriesCleanupWithoutDemand(t *testing.T) {
	host := &daemon{
		cfg: &config.Config{
			Capacity: config.Capacity{MaxRunners: 1},
			Runtime:  config.Runtime{SlotStopTimeout: time.Second},
		},
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		met:     metrics.NewRegistry(),
		pools:   []*poolRuntime{},
		reconCh: make(chan struct{}, 1),
	}
	var diagCalls atomic.Int32
	firstDone := make(chan struct{})
	diag := func(ctx context.Context, _ slot.Slot) error {
		if diagCalls.Add(1) != 1 {
			return nil
		}
		<-ctx.Done()
		close(firstDone)
		return ctx.Err()
	}
	minted := 0
	pool := scheduledPool(
		t,
		host,
		"org-a",
		&minted,
		slot.WithCleanupTimeout(20*time.Millisecond),
		slot.WithIdleGrace(0),
		slot.WithDiagContext(diag),
	)
	host.pools = append(host.pools, pool)
	defer host.close()

	if err := host.reconcilePools(context.Background()); err != nil {
		t.Fatal(err)
	}
	slotDir := pool.table.Active()[0].Dir
	pool.desired.Store(0)
	if err := host.reconcilePools(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("first cleanup did not reach its deadline")
	}

	deadline := time.Now().Add(time.Second)
	for {
		if _, err := os.Stat(slotDir); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cleanup never converged with zero demand; calls=%d", diagCalls.Load())
		}
		if err := host.reconcilePools(context.Background()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if calls := diagCalls.Load(); calls != 2 {
		t.Fatalf("cleanup calls = %d, want initial failure plus one retry", calls)
	}
}

func TestReadinessWaitsForEveryPool(t *testing.T) {
	host := &daemon{
		log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		pools: []*poolRuntime{
			{cfg: config.Pool{ID: "org-a"}, sessionUp: make(chan struct{})},
			{cfg: config.Pool{ID: "org-b"}, sessionUp: make(chan struct{})},
		},
	}
	notified := make(chan string, 1)
	original := sdNotify
	sdNotify = func(state string) error {
		notified <- state
		return nil
	}
	defer func() { sdNotify = original }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go host.notifyReady(ctx)
	close(host.pools[0].sessionUp)
	select {
	case state := <-notified:
		t.Fatalf("readiness fired before org-b connected: %s", state)
	case <-time.After(50 * time.Millisecond):
	}
	close(host.pools[1].sessionUp)
	select {
	case state := <-notified:
		if state != "READY=1" {
			t.Fatalf("notification = %q", state)
		}
	case <-time.After(time.Second):
		t.Fatal("readiness did not fire after every pool connected")
	}
}
