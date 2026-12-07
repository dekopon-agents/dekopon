//! `cargo run --release`: runs each claim at demo size and prints the measurements.

#![allow(
    clippy::disallowed_methods,
    reason = "PoC pipeline stages and test workers; the real shell admits threads through ShellThreads"
)]

use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::Instant,
};

use fs_core_poc::{
    Broker, Invocation, PublishSync, StageStart, WorkspaceError,
    quota::{FreeSpace, FsConfig, MIB},
    sim::{
        PIPE_BYTES, StartOrder, put_bytes, read_all, run_pipeline, scratch, text, thread_pool,
        uppercase,
    },
};

const AGENT: &str = "drn:dekopon:agent:dekoponville:ergo";

fn main() -> Result<(), WorkspaceError> {
    let root = scratch("demo");
    println!("root {}", root.display());
    volume(&root);
    let (broker, _) = Broker::boot(&root, FsConfig::d1(), FreeSpace::Statvfs(root.clone()))
        .map_err(|_| WorkspaceError::InvalidPath)?;
    let pool = broker.pool(&thread_pool(AGENT))?;

    println!("\n## pipeline: fs cat a [| tr] | fs put b, 64 MiB through 16 x 4 KiB pipes");
    put_bytes(&pool, "a.txt", &text(64 * MIB as usize, 7))?;
    for order in [StartOrder::ReaderFirst, StartOrder::WriterFirst] {
        for (label, dst, map) in [
            (
                "cat a | tr | put b",
                "b.txt",
                Some(uppercase as fn(&mut [u8])),
            ),
            ("cat a | put a     ", "a.txt", None),
        ] {
            let run = run_pipeline(&broker, &pool, "a.txt", dst, order, map)?;
            println!(
                "{order:?}  {label}  {} MiB in {:>4} ms ({:>5.0} MiB/s incl. 50 ms stagger), \
                 lock acquisitions while streaming {}, at publish {}, contended {}",
                run.bytes / MIB,
                run.elapsed.as_millis(),
                run.bytes as f64 / MIB as f64 / run.elapsed.as_secs_f64(),
                run.locks_before_finish.acquisitions - run.locks_before.acquisitions,
                run.locks_after.acquisitions - run.locks_before_finish.acquisitions,
                run.locks_after.contended - run.locks_before.contended,
            );
        }
    }
    {
        let fixed_root = scratch("fixed-free");
        let (fixed, _) = Broker::boot(
            &fixed_root,
            FsConfig::d1(),
            FreeSpace::Fixed(Arc::new(AtomicU64::new(u64::MAX / 2))),
        )
        .map_err(|_| WorkspaceError::InvalidPath)?;
        let fixed_pool = fixed.pool(&thread_pool(AGENT))?;
        put_bytes(&fixed_pool, "a.txt", &text(64 * MIB as usize, 7))?;
        let run = run_pipeline(
            &fixed,
            &fixed_pool,
            "a.txt",
            "b.txt",
            StartOrder::ReaderFirst,
            Some(uppercase),
        )?;
        println!(
            "same, cat a | tr | put b with no statvfs per write: {} ms ({:.0} MiB/s)",
            run.elapsed.as_millis(),
            run.bytes as f64 / MIB as f64 / run.elapsed.as_secs_f64()
        );
        drop(fixed_pool);
        drop(fixed);
        let _ = fs::remove_dir_all(fixed_root);
    }
    println!(
        "pipe capacity {} KiB; data is {}x that",
        PIPE_BYTES / 1024,
        64 * MIB as usize / PIPE_BYTES
    );

    println!("\n## reads during renames of the same path");
    reads_during_renames(&pool);

    for sync in [PublishSync::Full, PublishSync::Fsync, PublishSync::None] {
        broker.set_publish_sync(sync);
        println!("\n## commit latency with {sync:?} flush, 1000 x 4 KiB, one at a time");
        broker.reset_lock_maxima();
        let before = broker.lock_stats();
        let mut samples = Vec::new();
        for index in 0..1000 {
            let mut staged = pool.stage(&format!("small-{}", index % 50), StageStart::Empty)?;
            staged.write_at(0, &[b'q'; 4096])?;
            let mut invocation = Invocation::new();
            staged.commit(&mut invocation);
            let started = Instant::now();
            invocation.finish(true);
            samples.push(started.elapsed());
        }
        samples.sort();
        let after = broker.lock_stats();
        println!(
            "publish p50 {} us, p99 {} us, max {} us; lock held avg {} us, max {} us",
            samples[500].as_micros(),
            samples[990].as_micros(),
            samples[999].as_micros(),
            (after.held_ns_total - before.held_ns_total) / 1000 / 1000,
            after.held_ns_max / 1000
        );

        println!("## 8 writers x 100 commits of 64 KiB to one path, {sync:?} flush");
        broker.reset_lock_maxima();
        let before = broker.lock_stats();
        let started = Instant::now();
        thread::scope(|scope| {
            for writer in 0..8u8 {
                let pool = &pool;
                scope.spawn(move || {
                    for _ in 0..100 {
                        let _ = put_bytes(pool, "hot.bin", &[writer; 65536]);
                    }
                });
            }
        });
        let after = broker.lock_stats();
        let final_bytes = read_all(&pool, "hot.bin")?;
        let contended = after.contended - before.contended;
        println!(
            "{} ms; acquisitions {}, contended {}, wait avg {} us max {} us; held avg {} us max {} us; \
             file whole: {}",
            started.elapsed().as_millis(),
            after.acquisitions - before.acquisitions,
            contended,
            (after.wait_ns_total - before.wait_ns_total) / contended.max(1) / 1000,
            after.wait_ns_max / 1000,
            (after.held_ns_total - before.held_ns_total) / 800 / 1000,
            after.held_ns_max / 1000,
            final_bytes.iter().all(|b| *b == final_bytes[0]) && final_bytes.len() == 65536
        );
    }
    broker.set_publish_sync(PublishSync::Full);

    println!("\n## quota reservation: 8 threads x 8 MiB in 4 KiB writes, one pool");
    let retries_before = broker.cas_retries();
    let started = Instant::now();
    thread::scope(|scope| {
        for writer in 0..8 {
            let pool = &pool;
            scope.spawn(move || {
                let Ok(mut staged) = pool.stage(&format!("par-{writer}"), StageStart::Empty) else {
                    return;
                };
                let chunk = [b'p'; 4096];
                for index in 0..2048u64 {
                    let _ = staged.write_at(index * 4096, &chunk);
                }
                staged.discard();
            });
        }
    });
    println!(
        "{} ms, CAS retries {} over 16384 reservations, statvfs per reservation",
        started.elapsed().as_millis(),
        broker.cas_retries() - retries_before
    );
    let probe = FreeSpace::Statvfs(root.clone());
    let started = Instant::now();
    for _ in 0..10_000 {
        std::hint::black_box(probe.available());
    }
    println!(
        "statvfs: {} ns per call",
        started.elapsed().as_nanos() / 10_000
    );

    println!("\n## D1 pool cap: fill to 250 MiB, then one more byte");
    drop(pool);
    let pool = broker.pool(&fs_core_poc::sim::thread_pool(
        "drn:dekopon:agent:demo:filler",
    ))?;
    let started = Instant::now();
    let chunk = vec![b'z'; 4 * MIB as usize];
    for index in 0..3 {
        let mut staged = pool.stage(&format!("big-{index}"), StageStart::Empty)?;
        let mut offset = 0;
        while offset < 100 * MIB {
            if let Err(error) = staged.write_at(offset, &chunk) {
                if let WorkspaceError::QuotaExceeded(refusal) = &error {
                    println!("refused: {refusal}");
                }
                break;
            }
            offset += chunk.len() as u64;
        }
        let mut invocation = Invocation::new();
        staged.commit(&mut invocation);
        invocation.finish(true);
    }
    let mut tail = pool.stage("tail", StageStart::Empty)?;
    tail.write_at(0, &vec![b't'; 2 * MIB as usize])?;
    if let Err(WorkspaceError::QuotaExceeded(refusal)) = tail.write_at(2 * MIB, b"!") {
        println!("refused: {refusal}");
    }
    println!(
        "filled in {} ms; a read still serves {} bytes",
        started.elapsed().as_millis(),
        read_all(&pool, "big-0")?.len()
    );
    let usage = pool.usage();
    println!(
        "usage: used {} of {} bytes, files {} of {}, broker {} of {}, headroom {} ({})",
        usage.used_bytes,
        usage.max_bytes,
        usage.files,
        usage.max_files,
        usage.broker_used_bytes,
        usage.broker_max_bytes,
        usage.headroom_bytes,
        usage.limiting.label()
    );
    drop(tail);
    drop(pool);
    drop(broker);

    println!("\n## boot recount: 10,000 files in 100 directories");
    let boot_root = scratch("boot");
    let (broker, _) = Broker::boot(
        &boot_root,
        FsConfig::d1(),
        FreeSpace::Statvfs(boot_root.clone()),
    )
    .map_err(|_| WorkspaceError::InvalidPath)?;
    let pool = broker.pool(&thread_pool(AGENT))?;
    for dir in 0..100 {
        pool.make_directory(&format!("Dir{dir}"))?;
        for file in 0..100 {
            put_bytes(&pool, &format!("Dir{dir}/File{file}.txt"), &[b'f'; 1000])?;
        }
    }
    drop(pool);
    drop(broker);
    let (_, report) = Broker::boot(
        &boot_root,
        FsConfig::d1(),
        FreeSpace::Statvfs(boot_root.clone()),
    )
    .map_err(|_| WorkspaceError::InvalidPath)?;
    println!(
        "{} pools, {} entries, {} bytes recounted in {} ms",
        report.pools.len(),
        report.entries,
        report.bytes,
        report.elapsed.as_millis()
    );
    let _ = fs::remove_dir_all(&boot_root);
    let _ = fs::remove_dir_all(&root);
    Ok(())
}

fn volume(root: &std::path::Path) {
    let free = FreeSpace::Statvfs(root.to_owned()).available();
    let probe = root.join("case-probe");
    let _ = fs::create_dir_all(&probe);
    let _ = fs::write(probe.join("Main.rs"), b"upper");
    let _ = fs::write(probe.join("main.rs"), b"lower");
    let names = fs::read_dir(&probe).map(Iterator::count).unwrap_or(0);
    let _ = fs::remove_dir_all(&probe);
    println!(
        "volume: {} GiB free; raw Main.rs + main.rs leave {} entr{} (case-{})",
        free / (1024 * MIB),
        names,
        if names == 1 { "y" } else { "ies" },
        if names == 1 {
            "insensitive"
        } else {
            "sensitive"
        }
    );
}

fn reads_during_renames(pool: &Arc<fs_core_poc::Pool>) {
    let version = |v: u8| vec![v; MIB as usize + usize::from(v) * 4096];
    let _ = put_bytes(pool, "r.bin", &version(0));
    let done = AtomicBool::new(false);
    let reads = AtomicU64::new(0);
    let spanned = AtomicU64::new(0);
    let torn = AtomicU64::new(0);
    let started = Instant::now();
    thread::scope(|scope| {
        scope.spawn(|| {
            for v in 1..=250u8 {
                let _ = put_bytes(pool, "r.next", &version(v));
                let _ = pool.rename("r.next", "r.bin");
            }
            done.store(true, Ordering::Release);
        });
        for _ in 0..4 {
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    let Ok(reader) = pool.open("r.bin") else {
                        continue;
                    };
                    let mut bytes = Vec::new();
                    while let Ok(chunk) = reader.read_at(bytes.len() as u64, 64 * 1024) {
                        if chunk.is_empty() {
                            break;
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                    let first = bytes.first().copied().unwrap_or(0);
                    if bytes != version(first) {
                        torn.fetch_add(1, Ordering::Relaxed);
                    }
                    if read_all(pool, "r.bin").map(|now| now[0]).unwrap_or(first) != first {
                        spanned.fetch_add(1, Ordering::Relaxed);
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    println!(
        "250 renames of ~1 MiB files, {} whole-file reads by 4 readers in {} ms: \
         {} spanned a rename, {} torn",
        reads.load(Ordering::Relaxed),
        started.elapsed().as_millis(),
        spanned.load(Ordering::Relaxed),
        torn.load(Ordering::Relaxed)
    );
}
