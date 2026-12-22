use criterion::{Criterion, black_box, criterion_group, criterion_main};

fn measured_work(iterations: u64) -> u64 {
    let mut value = 1_u64;
    for index in 0..iterations {
        value = black_box(value.wrapping_mul(1_664_525).wrapping_add(index));
    }
    black_box(value)
}

fn deliberate_regression(c: &mut Criterion) {
    let regressed = std::env::var("PGT_CRITERION_CONTROL_REGRESSION").as_deref() == Ok("1");
    let iterations = if regressed { 40_000 } else { 20_000 };
    c.bench_function("deliberate_cpu_regression", |b| {
        b.iter(|| measured_work(black_box(iterations)))
    });
}

criterion_group!(benches, deliberate_regression);
criterion_main!(benches);
