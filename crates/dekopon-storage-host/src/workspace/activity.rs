use std::{
    fs::Permissions,
    os::unix::{fs::PermissionsExt as _, net::UnixStream},
};

use super::*;
use crate::namespace::is_token;

#[derive(Debug)]
pub(super) struct Activity {
    directory: PathBuf,
    connections: Vec<UnixStream>,
    derived_channel: Option<String>,
    pools: HashMap<String, Option<Arc<PoolState>>>,
}

fn connected(connection: &UnixStream) -> bool {
    use rustix::net::{RecvFlags, recv};
    match recv(connection, &mut [0_u8; 1], RecvFlags::DONTWAIT) {
        Ok(_) => false,
        Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => true,
        Err(error) => {
            crate::trace_io_failure(&error.into());
            false
        }
    }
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
        let ipc = root.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let parent = fs::metadata(ipc)?;
        let share = |path: &Path, mode| {
            if parent.mode() & 0o010 != 0 {
                std::os::unix::fs::chown(path, None, Some(parent.gid()))?;
                fs::set_permissions(path, Permissions::from_mode(mode))?;
            }
            Ok::<_, io::Error>(())
        };
        match DirBuilder::new().mode(0o700).create(root) {
            Ok(()) => share(root, 0o710)?,
            Err(error)
                if error.kind() == io::ErrorKind::AlreadyExists
                    && fs::symlink_metadata(root)?.is_dir() => {}
            Err(error) => return Err(error),
        }
        DirBuilder::new().mode(0o700).create(directory)?;
        share(directory, 0o710)?;
        let path = directory.join("live");
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)?;
        share(&path, 0o640)
    }

    fn remove(&self) -> io::Result<()> {
        for entry in fs::read_dir(&self.directory)? {
            let entry = entry?;
            if entry.file_name().to_str().is_some_and(marker) {
                fs::remove_file(entry.path())?;
            }
        }
        fs::remove_dir(&self.directory)
    }

    pub(super) fn live(&mut self) -> bool {
        self.connections.retain(connected);
        if !self.connections.is_empty() {
            return true;
        }
        let lock = dekopon_sync::FileLock::new("workspace.session", Duration::ZERO, None);
        let probe = File::open(self.directory.join("live"))
            .map_err(dekopon_sync::FileLockError::Io)
            .and_then(|file| lock.try_acquire(file, None));
        match probe {
            Err(dekopon_sync::FileLockError::Refused(_)) => return true,
            Err(dekopon_sync::FileLockError::Io(error))
                if error.kind() == io::ErrorKind::NotFound => {}
            Err(dekopon_sync::FileLockError::Io(error)) => {
                crate::trace_io_failure(&error);
                return true;
            }
            Ok(_guard) => {}
        }
        if let Err(error) = self.remove() {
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

    pub fn restore_workspace_sessions(&self, root: &Path) -> Result<(), StorageHostError> {
        let restore = || -> io::Result<()> {
            let entries = match fs::read_dir(root) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };
            let workspace = &self.inner.workspace;
            let pools = workspace.pools.lock();
            let by_token = pools
                .iter()
                .map(|(id, pool)| (id.token(), pool))
                .collect::<HashMap<_, _>>();
            let mut activity = workspace.activity.lock();
            for entry in entries {
                let entry = entry?;
                let name = entry.file_name();
                if !entry.file_type()?.is_dir() || !name.to_str().is_some_and(is_token) {
                    continue;
                }
                let directory = entry.path();
                let mut turn = Activity {
                    directory,
                    connections: Vec::new(),
                    derived_channel: None,
                    pools: HashMap::new(),
                };
                if !turn.live() {
                    continue;
                }
                for file in fs::read_dir(&turn.directory)? {
                    let name = file?.file_name().into_string().map_err(|name| {
                        io::Error::other(format!("invalid session marker {name:?}"))
                    })?;
                    if name != "live" && marker(&name) {
                        let (token, pin) = match name.strip_suffix(".open") {
                            Some(token) => {
                                (token, by_token.get(token).map(|pool| Arc::clone(pool)))
                            }
                            None => (name.as_str(), None),
                        };
                        turn.pools.insert(token.to_owned(), pin);
                    }
                }
                activity.push(turn);
            }
            Ok(())
        };
        restore().map_err(|source| StorageHostError::RootIo {
            path: root.to_owned(),
            source,
        })
    }

    pub fn hold_workspaces(
        &self,
        pools: HashSet<PoolIdentity>,
        connection: UnixStream,
        directory: PathBuf,
    ) -> Result<(), StorageHostError> {
        let mut activity = self.inner.workspace.activity.lock();
        activity.retain_mut(Activity::live);
        if activity
            .iter()
            .map(|turn| turn.connections.len().max(1))
            .sum::<usize>() as u64
            >= self.inner.limits.max_open_handles
        {
            return Err(StorageHostError::Busy);
        }
        let index = match activity.iter().position(|turn| turn.directory == directory) {
            Some(index) => index,
            None => {
                Activity::create(&directory).map_err(|source| StorageHostError::RootIo {
                    path: directory.clone(),
                    source,
                })?;
                let index = activity.len();
                activity.push(Activity {
                    directory,
                    connections: Vec::new(),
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
        turn.connections.push(connection);
        Ok(())
    }
}
