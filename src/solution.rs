use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{NUM_WORKERS, Task};
use crate::engine::Pool;

const CPU_BUDGET: u32 = 100;
const AGING_THRESHOLD: Duration = Duration::from_millis(250);

#[derive(Default)]
pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        self.q.push_back(j);
    }

    fn pop(&mut self, f: Capacity, t: Duration) -> Option<WaitingTask> {
        if self.q.is_empty() {
            return None;
        }

        // Prioritize aged fitting tasks first so long-waiting tasks do not starve.
        if let Some(aged_idx) = self
            .q
            .iter()
            .enumerate()
            .filter(|(_, item)| {
                t.saturating_sub(item.arrived_at) >= AGING_THRESHOLD && f.fits(item)
            })
            .max_by_key(|(_, item)| t.saturating_sub(item.arrived_at))
            .map(|(idx, _)| idx)
        {
            return self.q.remove(aged_idx);
        }

        // Pick the shortest fitting task so smaller tasks aren't blocked behind a
        // larger front task that cannot fit yet.
        let best_idx = self
            .q
            .iter()
            .enumerate()
            .filter(|(_, item)| f.fits(item))
            .min_by_key(|(_, item)| (item.task.duration_ms, item.arrived_at))
            .map(|(idx, _)| idx)?;

        self.q.remove(best_idx)
    }

    fn len(&self) -> usize {
        self.q.len()
    }
}

impl Solution {
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
        c.workers_reserved += 1;
        c.cpu_reserved += t.cpu_cost;
        c.dispatched += 1;
        if c.workers_reserved > c.peak_workers {
            c.peak_workers = c.workers_reserved;
        }
        if c.cpu_reserved > c.peak_cpu {
            c.peak_cpu = c.cpu_reserved;
        }
    }

    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;
    }

    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS.saturating_sub(c.workers_reserved),
            budget: CPU_BUDGET.saturating_sub(c.cpu_reserved),
        }
    }

    pub(crate) fn should_stop(_c: &Counters, waiting_empty: bool, arrivals_closed: bool) -> bool {
        waiting_empty && arrivals_closed
    }

    pub(crate) fn run_worker(
        w: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        p: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut records = Vec::new();
        loop {
            let next_item = {
                let guard = rx.lock().unwrap();
                match guard.recv() {
                    Ok(item) => Some(item),
                    Err(_) => None,
                }
            };

            let Some(x) = next_item else {
                break;
            };

            let t = x.task;
            let start_instant = p.start_task(w, &t);
            t.run();
            let finish_instant = p.finish_task(w, &t);

            records.push(TaskRecord {
                id: t.id,
                kind: t.kind,
                worker_id: w,
                cpu_cost: t.cpu_cost,
                requested_duration_ms: t.duration_ms,
                arrival: x.arrived_at,
                start: start_instant - p.origin(),
                finish: finish_instant - p.origin(),
            });
        }
        records
    }
}