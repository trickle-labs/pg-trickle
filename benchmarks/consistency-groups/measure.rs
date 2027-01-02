#![allow(dead_code)]
extern crate self as pgrx;
#[macro_export]
macro_rules! warning { ($($x:tt)*) => {{ let _ = format!($($x)*); }} }
#[macro_export]
macro_rules! error { ($($x:tt)*) => { panic!($($x)*) } }
mod shmem {
    pub fn increment_dag_cycles_detected() {}
}
mod error {
    #[derive(Debug)]
    pub enum PgTrickleError {
        InvalidArgument(String),
        CycleDetected(Vec<String>),
        InternalError(String),
    }
    impl std::fmt::Display for PgTrickleError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{:?}", self)
        }
    }
}
#[path = "DAG_PATH"]
mod dag;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
struct Alloc;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
// SAFETY: allocation operations are delegated unchanged to System.
unsafe impl GlobalAlloc for Alloc {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        // SAFETY: the caller supplies a valid layout.
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            let v = LIVE.fetch_add(l.size(), Relaxed) + l.size();
            PEAK.fetch_max(v, Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Relaxed);
        // SAFETY: the caller supplies the original pointer and layout.
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        // SAFETY: the caller supplies a valid allocation and new size.
        let q = unsafe { System.realloc(p, l, n) };
        if !q.is_null() {
            if n >= l.size() {
                let v = LIVE.fetch_add(n - l.size(), Relaxed) + n - l.size();
                PEAK.fetch_max(v, Relaxed);
            } else {
                LIVE.fetch_sub(l.size() - n, Relaxed);
            }
        }
        q
    }
}
#[global_allocator]
static ALLOC: Alloc = Alloc;
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let shape = &args[1];
    let n: i64 = args[2].parse().unwrap();
    let mut g = dag::StDag::new();
    let base = dag::NodeId::BaseTable(1);
    for i in 1..=n {
        let x = dag::NodeId::StreamTable(i);
        match shape.as_str() {
            "chain" => g.add_edge(
                if i == 1 {
                    base
                } else {
                    dag::NodeId::StreamTable(i - 1)
                },
                x,
            ),
            "flat" => g.add_edge(base, x),
            _ => {
                g.add_edge(base, x);
                g.add_edge(x, dag::NodeId::StreamTable(n + 1));
                if shape == "overlap" {
                    g.add_edge(x, dag::NodeId::StreamTable(n + 2));
                }
            }
        }
    }
    g.topological_order().unwrap();
    let v = g.compute_consistency_groups();
    assert_eq!(
        v.len(),
        if shape == "chain" || shape == "flat" {
            n as usize
        } else {
            1
        }
    );
    if shape == "wide" {
        assert_eq!(v[0].members.len(), n as usize + 1);
    }
    if shape == "overlap" {
        assert_eq!(v[0].members.len(), n as usize + 2);
    }
    drop(v);
    let mut times = Vec::new();
    let mut max = 0;
    for _ in 0..5 {
        let before = LIVE.load(Relaxed);
        PEAK.store(before, Relaxed);
        let t = std::time::Instant::now();
        let v = std::hint::black_box(g.compute_consistency_groups());
        times.push(t.elapsed().as_nanos());
        max = max.max(PEAK.load(Relaxed) - before);
        drop(v);
    }
    times.sort();
    println!("{shape},{n},{},{max}", times[2]);
}
