use super::*;
use crate::namespace::is_token;

#[derive(Debug)]
pub(super) struct Activity {
    directory: PathBuf,
    derived_channel: Option<String>,
    pools: HashMap<String, Option<Arc<PoolState>>>,
}

impl PoolIdentity {
    pub(super) fn token(&self) -> String {
        crate::namespace_token(&self.scope_values())
    }
}

fn marker(name: &str) -> bool {
    name == "live" || is_token(name.strip_suffix(".open").unwrap_or(name))
}

impl Activity {
    fn create(directory: &Path) -> io::Result<()> {
        let root = directory.parent().ok_or(io::ErrorKind::InvalidInput)?;
        private_dir(root)?;
        // The caller holds the activity lock and has no entry for this folder, so one already here is a leftover without a lease.
        if directory.try_exists()? {
            Self::remove(directory)?;
        }
        DirBuilder::new().mode(0o700).create(directory)?;
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(directory.join("live"))?;
        Ok(())
    }

    fn lease(&self) -> io::Result<File> {
        let file = File::open(self.directory.join("live"))?;
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: broker leg; bound: one nonblocking shared lock passed with the capabilities reply"
        )]
        file.try_lock_shared()?;
        Ok(file)
    }

    fn remove(directory: &Path) -> io::Result<()> {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            if entry.file_name().to_str().is_some_and(marker) {
                fs::remove_file(entry.path())?;
            }
        }
        fs::remove_dir(directory)
    }

    pub(super) fn live(&mut self) -> bool {
        let lock = dekopon_concurrency::FileLock::new("workspace.session", Duration::ZERO, None);
        let probe = File::open(self.directory.join("live"))
            .map_err(dekopon_concurrency::FileLockError::Io)
            .and_then(|file| lock.try_acquire(file, None));
        let _guard = match probe {
            Err(dekopon_concurrency::FileLockError::Refused(_)) => return true,
            Err(dekopon_concurrency::FileLockError::Io(error))
                if error.kind() == io::ErrorKind::NotFound =>
            {
                None
            }
            Err(dekopon_concurrency::FileLockError::Io(error)) => {
                crate::trace_io_failure(&error);
                return true;
            }
            Ok(guard) => Some(guard),
        };
        if let Err(error) = Self::remove(&self.directory) {
            crate::trace_io_failure(&error);
        }
        false
    }

    fn watch(&mut self, token: &str) -> Result<(), StorageHostError> {
        if !self.pools.contains_key(token) {
            let path = self.directory.join(token);
            OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&path)
                .map_err(|source| StorageHostError::RootIo { path, source })?;
            self.pools.insert(token.to_owned(), None);
        }
        Ok(())
    }

    pub(super) fn opened(
        &mut self,
        token: &str,
        pool: &Arc<PoolState>,
    ) -> Result<(), StorageHostError> {
        if self.derived_channel.as_deref() == Some(pool.identity.channel()) {
            self.watch(token)?;
        }
        if let Some(pin) = self.pools.get_mut(token)
            && pin.is_none()
        {
            let path = self.directory.join(token);
            fs::rename(&path, path.with_extension("open"))
                .map_err(|source| StorageHostError::RootIo { path, source })?;
            *pin = Some(Arc::clone(pool));
        }
        Ok(())
    }

    pub(super) fn restore(
        root: &Path,
        pools: &HashMap<PoolIdentity, Arc<PoolState>>,
    ) -> io::Result<Vec<Self>> {
        let mut activity = Vec::new();
        let entries = match fs::read_dir(root) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(activity),
            Err(error) => return Err(error),
        };
        let by_token = pools
            .iter()
            .map(|(id, pool)| (id.token(), pool))
            .collect::<HashMap<_, _>>();
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            if !entry.file_type()?.is_dir() || !name.to_str().is_some_and(is_token) {
                continue;
            }
            let directory = entry.path();
            let mut turn = Activity {
                directory,
                derived_channel: None,
                pools: HashMap::new(),
            };
            if !turn.live() {
                continue;
            }
            for file in fs::read_dir(&turn.directory)? {
                let name = file?
                    .file_name()
                    .into_string()
                    .map_err(|name| io::Error::other(format!("invalid session marker {name:?}")))?;
                if name != "live" && marker(&name) {
                    let (token, pin) = match name.strip_suffix(".open") {
                        Some(token) => (token, by_token.get(token).map(|pool| Arc::clone(pool))),
                        None => (name.as_str(), None),
                    };
                    turn.pools.insert(token.to_owned(), pin);
                }
            }
            activity.push(turn);
        }
        Ok(activity)
    }
}

impl crate::StorageHost {
    // A broker restart gives a surviving smoke console a fresh conversation without a new capabilities request.
    pub fn follow_workspace_session(&self, key: &str, channel: &str) {
        let mut turns = self.inner.workspace.activity.lock();
        if let Some(turn) = turns.iter_mut().find(|turn| turn.directory.ends_with(key))
            && turn.derived_channel.as_deref() != Some(channel)
        {
            turn.derived_channel = Some(channel.to_owned());
        }
    }

    pub fn hold_workspaces(
        &self,
        pools: HashSet<PoolIdentity>,
        key: &str,
    ) -> Result<File, StorageHostError> {
        if !is_token(key) {
            return Err(StorageHostError::InvalidArgument);
        }
        let workspace = &self.inner.workspace;
        let directory = workspace.sessions.join(key);
        let mut activity = workspace.activity.lock();
        activity.retain_mut(Activity::live);
        let index = match activity.iter().position(|turn| turn.directory == directory) {
            Some(index) => index,
            None => {
                if activity.len() as u64 >= self.inner.limits.max_open_handles {
                    return Err(StorageHostError::Busy);
                }
                Activity::create(&directory).map_err(|source| StorageHostError::RootIo {
                    path: directory.clone(),
                    source,
                })?;
                let index = activity.len();
                activity.push(Activity {
                    directory,
                    derived_channel: None,
                    pools: HashMap::new(),
                });
                index
            }
        };
        let turn = &mut activity[index];
        for id in pools {
            turn.watch(&id.token())?;
        }
        turn.lease().map_err(|source| StorageHostError::RootIo {
            path: turn.directory.join("live"),
            source,
        })
    }
}
