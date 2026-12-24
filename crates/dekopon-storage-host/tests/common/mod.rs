use dekopon_storage_host::{OpenOptions, StorageHandle, StorageHostError};

pub fn save(
    transaction: &mut StorageHandle,
    name: &str,
    offset: u64,
    bytes: &[u8],
) -> Result<(), StorageHostError> {
    let file = transaction.vfs_open(
        name,
        OpenOptions {
            read: true,
            write: true,
            create: true,
            ..OpenOptions::default()
        },
    )?;
    let written = transaction.vfs_write_at(file, offset, bytes);
    written.and(transaction.vfs_close(file))
}

pub fn size(transaction: &mut StorageHandle, name: &str) -> Option<u64> {
    transaction
        .vfs_stat(name)
        .expect("stat")
        .map(|stat| stat.size)
}
