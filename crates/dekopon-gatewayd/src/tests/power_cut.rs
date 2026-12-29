use std::process::Command;

use super::*;
use crate::store::{DurableSettings, SyncMode, testing::before_unlink};

struct Disk {
    image: PathBuf,
    state: PathBuf,
}

fn run(command: &mut Command) {
    assert!(command.status().unwrap().success(), "{command:?}");
}

impl Disk {
    fn new(world: &World) -> Self {
        let image = world.directory.path().join("disk.img");
        let state = world.directory.path().join("state");
        fs::create_dir(&state).unwrap();
        fs::File::create(&image).unwrap().set_len(64 << 20).unwrap();
        run(Command::new("mkfs.ext4").arg("-q").arg(&image));
        let disk = Self { image, state };
        disk.mount();
        disk
    }

    fn mount(&self) {
        run(Command::new("mount")
            .args(["-o", "loop,commit=60"])
            .arg(&self.image)
            .arg(&self.state));
    }

    fn sync(&self) {
        run(Command::new("sync").arg("-f").arg(&self.state));
    }

    fn cut(&self, stop: impl FnOnce()) {
        // EXT4_IOC_SHUTDOWN with NOLOGFLUSH must precede closing SQLite's last connection.
        run(Command::new("python3").args(["-I", "-c",
            "import fcntl, os, struct, sys; fcntl.ioctl(os.open(sys.argv[1], os.O_RDONLY), 0x8004587d, struct.pack('I', 2))"
        ]).arg(&self.state));
        stop();
        run(Command::new("umount").arg(&self.state));
        self.mount();
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        if let Err(error) = Command::new("umount").arg(&self.state).status() {
            eprintln!("unmount failed: {error}");
        }
    }
}

#[tokio::test]
#[ignore = "requires Linux root and a loop-mounted ext4 filesystem"]
async fn full_sync_survives_power_loss() {
    enum Cut {
        Normal,
        Opening,
        Script,
        Delivered,
        Job,
        Reminder,
    }
    dekopon_test_support::supply_worker();
    for cut in [
        Cut::Normal,
        Cut::Opening,
        Cut::Script,
        Cut::Delivered,
        Cut::Job,
        Cut::Reminder,
    ] {
        let mut world = World::with_repeats().await;
        let disk = Disk::new(&world);
        world.config["sessions"]["durable"]["sync"] = json!(if matches!(cut, Cut::Normal) {
            "normal"
        } else {
            "full"
        });
        let child = world.start_child().await;
        disk.sync();
        let request = said(DIRECT, None, ASKER, "check the notes");
        match cut {
            Cut::Opening | Cut::Normal | Cut::Delivered => {
                world.see(|chats| chats.parked.insert(("model", "")));
                world.say(&request);
                world
                    .until("request recorded", |w| {
                        w.asked().len() == 1 && !w.running().is_empty()
                    })
                    .await;
                if matches!(cut, Cut::Delivered) {
                    disk.sync();
                    world.see(|chats| chats.parked.clear());
                    world.wait_for_posts(1).await;
                    world.turn_closed().await;
                }
            }
            Cut::Script => world.asleep_in(&request).await,
            Cut::Job => {
                world.see(|chats| {
                    chats.scripted.extend([
                        script_call("{ echo first-$((20 + 2)); sleep 60; } & build"),
                        script_call(CUT),
                    ])
                });
                world.say(&request);
                world
                    .until("job printed", |w| {
                        w.see(|chats| chats.build_stdout.is_some())
                            && w.written().contains("first-22")
                    })
                    .await;
                assert_eq!(world.asked().len(), 1);
                drop(world.see(|chats| chats.build_stdout.take().unwrap()));
                world
                    .until("second script committed", |w| {
                        w.written().contains("second-$")
                    })
                    .await;
            }
            Cut::Reminder => {
                world.see(|chats| {
                    chats
                        .scripted
                        .push_back(script_call("wake at 'in 30m' 'Review the notes'; sleep 60"))
                });
                world.say(&request);
                world.until("reminder set", |_| {
                    let (_copy, db) = store_copy(&disk.state);
                    db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM conversations WHERE snapshot LIKE '%Review the notes%')",
                        [],
                        |row| row.get(0),
                    ).unwrap()
                }).await;
            }
        }
        disk.cut(|| {
            child.terminate().unwrap();
        });
        world.see(|chats| chats.parked.clear());
        match cut {
            Cut::Normal | Cut::Delivered => assert!(world.running().is_empty()),
            Cut::Job => world.see(|chats| chats.scripted.push_back(script_call("jobs --result 1"))),
            Cut::Opening | Cut::Script | Cut::Reminder => assert_eq!(world.running().len(), 1),
        }
        let second = world.start().await;
        match cut {
            Cut::Normal => world.caught_up(1).await,
            Cut::Delivered => {
                world.caught_up(1).await;
                assert_eq!(world.asked().len(), 1);
                assert_eq!(world.posted(), ["answer 1"]);
            }
            Cut::Opening | Cut::Script | Cut::Job | Cut::Reminder => {
                world.answers(2).await;
                assert_eq!(world.posted()[0], GOES_ON);
                let shown = world.shown();
                in_order(&shown, &["check the notes", NOTE, GO_ON]);
                match cut {
                    Cut::Script => in_order(&shown, &["first-step-42", CUT, NOTE]),
                    Cut::Job => {
                        assert_eq!(shown.matches("job 1, cut after").count(), 1, "{shown}");
                        assert!(
                            shown.contains("interrupted") && shown.contains("first-22"),
                            "{shown}"
                        );
                    }
                    Cut::Normal | Cut::Opening | Cut::Delivered | Cut::Reminder => {}
                }
            }
        }
        second.stop().await;
        if matches!(cut, Cut::Reminder) {
            let rows = durable_store(world.directory.path())
                .restore(SystemTime::now())
                .unwrap();
            assert_eq!(rows.wakes.len(), 1);
            assert_eq!(rows.wakes[0].1.note, "Review the notes");
        }
    }

    let world = World::new().await;
    let disk = Disk::new(&world);
    let folder = legacy_folder(&world).await;
    disk.sync();
    let acquired = before_unlink(&DurableSettings {
        path: disk.state.join("state.sqlite"),
        sync: SyncMode::Normal,
    });
    disk.cut(|| drop(acquired));
    let rows = world.rows();
    assert_eq!(rows.len(), 3);
    for (name, lines) in rows {
        assert_eq!(fs::read_to_string(folder.join(name)).unwrap(), lines);
    }
    check_import(&world, &folder).await;
}
