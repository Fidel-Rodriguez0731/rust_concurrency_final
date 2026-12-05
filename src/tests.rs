//! Provided by the client: acceptance tests for any task manager and policy.
//! Add your own regression tests below them.
use std::collections::VecDeque;
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{self, Counters, RunReport, TaskRecord};
use crate::client::workload::{
    self, CPU_BUDGET, NUM_WORKERS, Task, TaskKind, Workload, random_arrival_times,
    random_duration_ms,
};
use crate::engine;
use crate::solution::Solution;

/// Reference policy for comparisons: dispatches the oldest waiting job when it
/// fits; otherwise waits, even if a later job would fit.
#[derive(Default)]
struct Baseline {
    waiting: VecDeque<WaitingTask>,
}

impl Policy for Baseline {
    fn push(&mut self, job: WaitingTask) {
        self.waiting.push_back(job);
    }

    fn pop(&mut self, free: Capacity, _now: Duration) -> Option<WaitingTask> {
        if free.fits(self.waiting.front()?) {
            self.waiting.pop_front()
        } else {
            None
        }
    }

    fn len(&self) -> usize {
        self.waiting.len()
    }
}

fn run_tasks(tasks: VecDeque<Task>, interval: Duration) -> RunReport {
    let arrival_times = (0..tasks.len() as u32).map(|i| interval * i).collect();
    run_tasks_at(tasks, arrival_times)
}

fn run_tasks_at(tasks: VecDeque<Task>, arrival_times: Vec<Duration>) -> RunReport {
    engine::run_workload(
        Workload {
            tasks,
            arrival_times,
        },
        Solution::default(),
    )
    .unwrap()
}

fn tasks(count: u32, cpu_cost: u32) -> VecDeque<Task> {
    let mut queue = VecDeque::new();
    for id in 1..=count {
        queue.push_back(Task {
            id,
            kind: TaskKind::Io,
            duration_ms: 20,
            cpu_cost,
        });
    }
    queue
}

#[test]
fn worker_slots_limit_low_cost_tasks() {
    let result = run_tasks(tasks(20, 10), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    assert!(result.counters.peak_cpu <= 80);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn cpu_budget_limits_expensive_tasks() {
    let result = run_tasks(tasks(7, 35), Duration::ZERO);
    assert_eq!(result.counters.completed, 7);
    assert!(result.counters.peak_workers <= 2);
    assert!(result.counters.peak_cpu <= CPU_BUDGET);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn zero_cost_tasks_still_need_worker_slots() {
    let result = run_tasks(tasks(20, 0), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    assert_eq!(result.counters.peak_cpu, 0);
    assert_eq!(result.counters.workers_reserved, 0);
}

#[test]
fn empty_queue_shuts_down_cleanly() {
    let result = run_tasks(VecDeque::new(), Duration::ZERO);
    assert_eq!(result.counters.completed, 0);
    assert!(result.tasks.is_empty());
    assert_eq!(result.average_wait_ms(), 0.0);
    assert_eq!(result.average_turnaround_ms(), 0.0);
    assert_eq!(result.samples.last().unwrap().counters.arrived, 0);
    assert_eq!(result.counters.peak_workers, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
    assert_eq!(result.counters.workers_reserved, 0);
}

#[test]
#[should_panic(expected = "task cost exceeds CPU budget")]
fn impossible_task_is_rejected() {
    run_tasks(tasks(1, CPU_BUDGET + 1), Duration::ZERO);
}

#[test]
fn workers_accept_tasks_when_arrivals_are_slower_than_processing() {
    let result = run_tasks(tasks(3, 10), Duration::from_millis(60));
    assert_eq!(result.counters.completed, 3);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn task_timings_follow_arrival_start_and_completion() {
    let result = run_tasks(tasks(6, 35), Duration::from_millis(1));
    assert_eq!(result.tasks.len(), 6);
    assert_eq!(result.counters.arrived, 6);
    assert_eq!(result.counters.dispatched, 6);
    assert_eq!(result.counters.started, 6);
    for (index, record) in result.tasks.iter().enumerate() {
        assert_eq!(record.id as usize, index + 1);
        assert!((1..=NUM_WORKERS).contains(&record.worker_id));
        assert_eq!(record.cpu_cost, 35);
        assert_eq!(record.requested_duration_ms, 20);
        assert!(record.arrival <= record.start);
        assert!(record.start <= record.finish && record.finish <= result.makespan());
        assert!(record.execution() >= Duration::from_millis(20));
        assert_eq!(record.wait() + record.execution(), record.turnaround());
    }
}

#[test]
fn monitor_snapshots_are_consistent_and_end_idle() {
    let result = run_tasks(tasks(12, 35), Duration::ZERO);
    assert!(result.samples.len() >= 2); // Initial state plus final state.
    assert_eq!(result.samples[0].elapsed, Duration::ZERO);
    assert_eq!(result.samples[0].counters.arrived, 0);
    let mut previous_time = Duration::ZERO;
    let mut previous_completed = 0;
    for sample in &result.samples {
        let state = sample.counters;
        assert!(sample.elapsed >= previous_time);
        assert!(state.arrived >= state.dispatched);
        assert!(state.dispatched >= state.started);
        assert!(state.started >= state.completed);
        assert!(state.completed >= previous_completed);
        assert_eq!(state.workers_reserved, state.dispatched - state.completed);
        assert!(state.workers_reserved <= NUM_WORKERS);
        assert!(state.cpu_reserved <= CPU_BUDGET);
        previous_time = sample.elapsed;
        previous_completed = state.completed;
    }
    let last = result.samples.last().unwrap().counters;
    assert_eq!(last.arrived, 12);
    assert_eq!(last.dispatched, 12);
    assert_eq!(last.started, 12);
    assert_eq!(last.completed, 12);
    assert_eq!(last.workers_reserved, 0);
    assert_eq!(last.cpu_reserved, 0);
}

#[test]
fn timing_calculations_and_csv_export_use_milliseconds() {
    let counters = Counters {
        arrived: 1,
        dispatched: 1,
        started: 1,
        completed: 1,
        peak_workers: 1,
        peak_cpu: 10,
        ..Counters::default()
    };
    let report = RunReport {
        counters,
        tasks: vec![TaskRecord {
            id: 1,
            kind: TaskKind::Io,
            worker_id: 2,
            cpu_cost: 10,
            requested_duration_ms: 50,
            arrival: Duration::from_millis(10),
            start: Duration::from_millis(30),
            finish: Duration::from_millis(80),
        }],
        samples: vec![recording::MonitorSample {
            elapsed: Duration::from_millis(90),
            counters,
        }],
    };
    assert_eq!(report.makespan(), Duration::from_millis(80));
    assert_eq!(report.average_wait_ms(), 20.0);
    assert_eq!(report.average_turnaround_ms(), 70.0);
    let mut task_csv = Vec::new();
    report.write_task_csv(&mut task_csv).unwrap();
    assert_eq!(
        String::from_utf8(task_csv).unwrap(),
        "task_id,kind,worker_id,cpu_cost,requested_duration_ms,arrival_ms,start_ms,finish_ms,wait_ms,execution_ms,turnaround_ms\n1,Io,2,10,50,10.000,30.000,80.000,20.000,50.000,70.000\n"
    );
    let mut monitor_csv = Vec::new();
    report.write_monitor_csv(&mut monitor_csv).unwrap();
    assert_eq!(
        String::from_utf8(monitor_csv).unwrap(),
        "elapsed_ms,arrived,dispatched,started,completed,waiting_for_dispatch,waiting_for_worker,running,workers_reserved,cpu_reserved\n90.000,1,1,1,1,0,0,0,0,0\n"
    );
}

#[test]
fn random_arrivals_start_at_zero_never_decrease_and_average_the_mean_gap() {
    let times = random_arrival_times(20_001, Duration::from_millis(20));
    assert_eq!(times.len(), 20_001);
    assert_eq!(times[0], Duration::ZERO);
    assert!(times.is_sorted());
    // 20,000 exponential gaps: the sample mean's standard error is about 0.14 ms.
    let mean_gap_ms = recording::milliseconds(*times.last().unwrap()) / 20_000.0;
    assert!(
        (19.0..21.0).contains(&mean_gap_ms),
        "mean gap {mean_gap_ms} ms"
    );
    assert!(random_arrival_times(0, Duration::from_millis(20)).is_empty());
}

#[test]
fn producer_follows_a_scheduled_arrival_time() {
    let arrival_times = vec![Duration::ZERO, Duration::from_millis(80)];
    let result = run_tasks_at(tasks(2, 10), arrival_times);
    // Thread scheduling may delay either arrival; neither order nor deadline
    // depends on how quickly this machine starts the producer.
    assert!(result.tasks[0].arrival <= result.tasks[1].arrival);
    assert!(result.tasks[1].arrival >= Duration::from_millis(80));
}

#[test]
fn random_durations_are_whole_milliseconds_at_least_one_and_average_the_mean() {
    let mean = Duration::from_millis(200);
    let durations: Vec<u64> = (0..20_000).map(|_| random_duration_ms(mean)).collect();
    assert!(durations.iter().all(|&ms| ms >= 1));
    // 20,000 exponential samples: the sample mean's standard error is about 1.4 ms.
    let average = durations.iter().sum::<u64>() as f64 / durations.len() as f64;
    assert!(
        (190.0..210.0).contains(&average),
        "mean duration {average} ms"
    );
    // Exponential spread: roughly 63% of tasks run shorter than the mean.
    let shorter = durations.iter().filter(|&&ms| ms < 200).count() as f64 / 20_000.0;
    assert!(
        (0.60..0.66).contains(&shorter),
        "share below mean {shorter}"
    );
}

// my test!! 50 jobs all at once and it passes every single time
#[test]
fn burst() {
    let r = run_tasks(tasks(50, 10), Duration::ZERO);
    assert_eq!(r.counters.completed, 50);
    assert!(r.counters.peak_cpu <= 100);
}

#[test]
#[ignore = "runs the full client workload twice"]
fn compare_solution_with_baseline() {
    let workload = workload::generate_workload();
    let reference = engine::run_workload(workload.clone(), Baseline::default()).unwrap();
    let baseline_dir = reference.save_csv().unwrap();
    let solution = engine::run_workload(workload.clone(), Solution::default()).unwrap();

    for report in [&reference, &solution] {
        assert_eq!(report.tasks.len(), workload.tasks.len());
        for ((record, planned), &due) in report
            .tasks
            .iter()
            .zip(&workload.tasks)
            .zip(&workload.arrival_times)
        {
            assert_eq!(record.id, planned.id);
            assert_eq!(record.kind, planned.kind);
            assert_eq!(record.cpu_cost, planned.cpu_cost);
            assert_eq!(record.requested_duration_ms, planned.duration_ms);
            assert!(record.arrival >= due);
        }
        assert!(report.counters.peak_workers <= NUM_WORKERS);
        assert!(report.counters.peak_cpu <= CPU_BUDGET);
        assert_eq!(report.counters.completed, workload.tasks.len());
    }

    let solution_dir = solution.save_csv().unwrap();
    println!(
        "Baseline records: {} | Solution records: {}",
        baseline_dir.display(),
        solution_dir.display()
    );
    let baseline = reference.makespan().as_secs_f64();
    let candidate = solution.makespan().as_secs_f64();
    println!(
        "Same {} jobs | baseline {baseline:.3} s | solution {candidate:.3} s | time saved {:+.2}%",
        workload.tasks.len(),
        100.0 * (baseline - candidate) / baseline
    );
}

// Regression tests for Solution scheduling and capacity behavior.
#[test]
fn policy_pop_skips_non_fitting_head_of_line_task() {
    let mut policy = Solution::default();
    policy.push(WaitingTask {
        task: Task {
            id: 1,
            kind: TaskKind::Cpu,
            duration_ms: 50,
            cpu_cost: 90,
        },
        arrived_at: Duration::from_millis(0),
    });
    policy.push(WaitingTask {
        task: Task {
            id: 2,
            kind: TaskKind::Io,
            duration_ms: 15,
            cpu_cost: 20,
        },
        arrived_at: Duration::from_millis(5),
    });

    let popped = policy
        .pop(
            Capacity {
                slots: 4,
                budget: 30,
            },
            Duration::from_millis(10),
        )
        .expect("smaller fitting task should be popped");
    assert_eq!(popped.task.id, 2);
    assert_eq!(policy.len(), 1);
}

#[test]
fn policy_pop_prioritizes_aged_fitting_task() {
    let mut policy = Solution::default();
    policy.push(WaitingTask {
        task: Task {
            id: 1,
            kind: TaskKind::Cpu,
            duration_ms: 80,
            cpu_cost: 40,
        },
        arrived_at: Duration::from_millis(0),
    });
    policy.push(WaitingTask {
        task: Task {
            id: 2,
            kind: TaskKind::Io,
            duration_ms: 10,
            cpu_cost: 20,
        },
        arrived_at: Duration::from_millis(290),
    });

    let popped = policy
        .pop(
            Capacity {
                slots: 4,
                budget: 50,
            },
            Duration::from_millis(300),
        )
        .expect("aged fitting task should be popped");
    assert_eq!(popped.task.id, 1);
}

#[test]
fn delayed_arrivals_do_not_shut_down_early() {
    let arrival_times = vec![
        Duration::ZERO,
        Duration::from_millis(120),
        Duration::from_millis(240),
    ];
    let result = run_tasks_at(tasks(3, 25), arrival_times);
    assert_eq!(result.counters.arrived, 3);
    assert_eq!(result.counters.completed, 3);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}