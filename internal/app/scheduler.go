package app

import (
	"context"
	"fmt"
	"time"

	"github.com/0xinterface/tentacles/internal/slot"
)

// guaranteedSlots is the host share every pool may count on. A pool with
// unmet demand is offered the next free host slot before any pool grows
// past this share, and when the host is full the other pools lend it
// their unclaimed slots. One organization therefore cannot occupy or
// stall every other organization's jobs.
const guaranteedSlots = 1

// reconcilePools first removes per-pool surplus, then allocates free host
// slots: pools claiming their guaranteed share go first and the rest is
// shared round-robin. Starts are serialized here, making
// Capacity.MaxRunners the single authoritative ceiling for the host.
func (d *daemon) reconcilePools(ctx context.Context) error {
	for _, pool := range d.pools {
		desired := pool.desired.Load()
		live := len(pool.table.Active())
		target := min(live, desired)
		if err := pool.table.Ensure(ctx, target); err != nil {
			return fmt.Errorf("pool %q maintenance: %w", pool.cfg.ID, err)
		}
	}

	if len(d.pools) == 0 {
		return nil
	}
	live := d.allActive()
	reclaimed, err := d.reclaimGuaranteed(ctx, live)
	if err != nil {
		return err
	}
	total, err := d.distribute(ctx, len(live)-reclaimed, (*poolRuntime).belowGuarantee)
	if err != nil {
		return err
	}
	_, err = d.distribute(ctx, total, func(*poolRuntime) bool { return true })
	return err
}

// distribute offers one host slot to each pool in round-robin order,
// skipping the pools eligible rejects, until the host ceiling is reached
// or a full turn starts nothing. It returns the host live count reached.
func (d *daemon) distribute(
	ctx context.Context,
	total int,
	eligible func(*poolRuntime) bool,
) (int, error) {
	withoutProgress := 0
	for total < d.cfg.Capacity.MaxRunners && withoutProgress < len(d.pools) {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		pool := d.pools[d.scheduleCursor%len(d.pools)]
		d.scheduleCursor = (d.scheduleCursor + 1) % len(d.pools)
		if !eligible(pool) {
			withoutProgress++
			continue
		}
		before := len(pool.table.Active())
		if before >= pool.desired.Load() || pool.acquireRetryWait() > 0 {
			withoutProgress++
			continue
		}
		if err := pool.table.Ensure(ctx, before+1); err != nil {
			return total, fmt.Errorf("pool %q scale up: %w", pool.cfg.ID, err)
		}
		gained := len(pool.table.Active()) - before
		total += gained
		if gained <= 0 {
			withoutProgress++
			continue
		}
		withoutProgress = 0
	}
	return total, nil
}

// reclaimGuaranteed stops unclaimed slots of pools above the guaranteed
// share so every starved pool can hold its own, and reports how many live
// slots that freed. Busy slots are never stopped. Nothing is freed for a
// pool whose next start is blocked anyway: its lender would only
// re-provision the slot and lose it again on the next tick.
func (d *daemon) reclaimGuaranteed(ctx context.Context, live []slot.Slot) (int, error) {
	deficit := 0
	for _, pool := range d.pools {
		if d.starved(pool, live) {
			deficit += guaranteedSlots - len(pool.table.Active())
		}
	}
	// Free is negative while adopted busy jobs hold the host above its
	// ceiling: lenders must first bring it back under before a borrower
	// fits.
	free := d.cfg.Capacity.MaxRunners - len(live)
	needed := max(deficit-free, 0)
	reclaimed := 0
	for i := range d.pools {
		if reclaimed >= needed {
			break
		}
		pool := d.pools[(d.scheduleCursor+i)%len(d.pools)]
		before := len(pool.table.Active())
		lend := min(before-guaranteedSlots, needed-reclaimed)
		if lend <= 0 {
			continue
		}
		if err := pool.table.Ensure(ctx, before-lend); err != nil {
			return reclaimed, fmt.Errorf("pool %q maintenance: %w", pool.cfg.ID, err)
		}
		if freed := before - len(pool.table.Active()); freed > 0 {
			pool.log.Info("reclaimed unclaimed slots for a pool claiming its guaranteed share", "slots", freed)
			reclaimed += freed
		}
	}
	return reclaimed, nil
}

// starved reports whether pool has unmet demand yet holds fewer live
// slots than its guaranteed share, with nothing on its own side — acquire
// backoff or the admission gate — blocking its next start.
func (d *daemon) starved(pool *poolRuntime, live []slot.Slot) bool {
	if !pool.belowGuarantee() || pool.acquireRetryWait() > 0 {
		return false
	}
	return !d.cfg.Scaling.AdmissionControl || d.admissionGate(pool, live)
}

func (d *daemon) allActive() []slot.Slot {
	active := make([]slot.Slot, 0, d.cfg.Capacity.MaxRunners)
	for _, pool := range d.pools {
		active = append(active, pool.table.Active()...)
	}
	return active
}

// admissionGate charges every live runner on the host, not only runners from
// the pool requesting the next slot. A pool's first slot is the exception:
// other pools' unclaimed runners are not charged against it.
func (d *daemon) admissionGate(pool *poolRuntime, live []slot.Slot) bool {
	if d.hist == nil || len(live) == 0 {
		return true
	}
	candidateCores, candidateMemory := pool.candidateEstimate()
	usedCores := candidateCores
	usedMemory := candidateMemory
	// A pool without a live slot is claiming its guaranteed share. Other
	// pools' unclaimed slots are reservations, not load, and the scheduler
	// may reclaim them for this start, so they are not charged against it.
	firstSlot := true
	for _, runnerSlot := range live {
		if runnerSlot.Pool == pool.cfg.ID && runnerSlot.State.Live() {
			firstSlot = false
			break
		}
	}
	for _, runnerSlot := range live {
		if !runnerSlot.State.Live() {
			continue
		}
		cores := runnerSlot.ReservedCores
		memory := runnerSlot.ReservedMemBytes
		if runnerSlot.State == slot.StateBusy {
			cores, _ = d.hist.PredictCores(runnerSlot.Pool, runnerSlot.WorkflowRef)
			memory, _ = d.hist.PredictMem(runnerSlot.Pool, runnerSlot.WorkflowRef)
		} else if runnerSlot.Pool == pool.cfg.ID {
			// New hints can refine only this pool's unclaimed reservations.
			cores = max(cores, candidateCores)
			memory = max(memory, candidateMemory)
		} else if firstSlot {
			continue
		}
		usedCores += cores
		if memory > runnerSlot.CurrentMemBytes {
			usedMemory += memory - runnerSlot.CurrentMemBytes
		}
	}
	cpuLimit := float64(d.numCPU()) * float64(d.cfg.Scaling.CPUTargetPercent) / 100
	if usedCores > cpuLimit {
		return false
	}
	if available, err := d.memAvailable(); err == nil {
		memoryLimit := uint64(
			float64(available) * float64(100-d.cfg.Scaling.MemoryMarginPercent) / 100,
		)
		if usedMemory > memoryLimit {
			return false
		}
	}
	return true
}

// nextRetryWait returns the earliest blocked pool retry that could satisfy
// unmet demand. Zero means no retry timer is needed.
func (d *daemon) nextRetryWait() time.Duration {
	var earliest time.Duration
	for _, pool := range d.pools {
		if len(pool.table.Active()) >= pool.desired.Load() {
			continue
		}
		wait := pool.acquireRetryWait()
		if wait <= 0 {
			continue
		}
		if earliest == 0 || wait < earliest {
			earliest = wait
		}
	}
	return earliest
}
