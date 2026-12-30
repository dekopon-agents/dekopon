use super::*;

#[test]
fn ten_thousand_prints_wait_for_the_disk_as_often_as_ten() {
    use crate::store::{DurableSettings, SyncMode};
    for count in [10, 10_000] {
        let directory = crate::tests::temporary();
        let store = DurableStore::acquire(&DurableSettings {
            path: directory.path().join("state.sqlite"),
            sync: SyncMode::Full,
        })
        .unwrap()
        .store;
        let (anchor, _) = super::super::tests::asked(crate::children::tests::SUBJECT);
        let file = JobFile::start(
            &Folder::new(Some(Arc::clone(&store))),
            JobId::new(1),
            &anchor,
            (&Arc::from("build"), &JobProgress::default()),
            Duration::from_secs(60),
        )
        .unwrap()
        .unwrap();
        for _ in 0..count {
            file.print(JobPrint::bytes(b"still running\n".to_vec()));
        }
        let job = Recovered::read(
            file.log.clone(),
            file.id,
            SystemTime::now(),
            &Histories::default(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(job.result.output.receipt.bytes, count * 14);
        file.remove();
        assert_eq!(store.waiting.load(std::sync::atomic::Ordering::Relaxed), 3);
    }
}

#[test]
fn the_result_stays_running_until_the_end_commits_without_locking_out_stop() {
    let directory = crate::tests::temporary();
    let store = crate::tests::durable_store(directory.path());
    let folder = Folder::new(Some(Arc::clone(&store)));
    let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(4)).with_folder(folder, None));
    let (anchor, message) = super::super::tests::asked(crate::children::tests::SUBJECT);
    let owner = JobOwner::of(&message);
    let admitted = jobs
        .admit(
            (owner.clone(), Instant::now()),
            anchor,
            None,
            Arc::from("build"),
            &dekopon_test_support::shell_threads(),
        )
        .unwrap();
    let file = admitted.run.file.clone().unwrap();
    std::thread::scope(|scope| {
        let _locked = store.hold_for_test();
        scope.spawn(move || drop(admitted));
        let deadline = Instant::now() + Duration::from_secs(5);
        while file.state.lock().writer.is_some() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(jobs.table.try_lock().is_some());
        assert!(matches!(
            jobs.result(&owner, file.id, None),
            Ok(JobRead::Running(_))
        ));
    });
    assert!(matches!(
        jobs.result(&owner, file.id, None),
        Ok(JobRead::Finished(_))
    ));
}
