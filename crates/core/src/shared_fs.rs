use std::io::Read;

use crate::{
    BlobId, DataId, ErrorKind, IndexedTree, Open, Repository, RusticError, RusticResult, TreeId,
    blob::{
        BlobType,
        packer::{PackSizer, Packer},
    },
    chunker::ChunkIter,
    crypto::hasher::hash,
    index::{ReadIndex, indexer::Indexer},
    repofile::{SnapshotSummary, Tree},
};

/// Saves virtual trees bottom-up, returning their IDs in input order.
pub fn save_trees<S: Open + IndexedTree>(
    repo: &Repository<S>,
    trees: impl IntoIterator<Item = Tree>,
    summary: &mut SnapshotSummary,
) -> RusticResult<Vec<TreeId>> {
    let serialized = trees
        .into_iter()
        .map(|tree| {
            let (chunk, id) = tree.serialize().map_err(|err| {
                RusticError::with_source(ErrorKind::Internal, "Failed to serialize tree.", err)
            })?;
            Ok((chunk, id))
        })
        .collect::<RusticResult<Vec<_>>>()?;
    let indexer = Indexer::new(repo.dbe().clone()).into_shared();
    let pack_sizer = PackSizer::from_config(
        repo.config(),
        BlobType::Tree,
        repo.index().total_size(BlobType::Tree),
    );
    let packer = Packer::new(
        repo.dbe().clone(),
        BlobType::Tree,
        indexer.clone(),
        pack_sizer,
    )?;
    let mut ids = Vec::new();
    for (chunk, id) in serialized {
        let size = u64::try_from(chunk.len()).map_err(|err| {
            RusticError::with_source(ErrorKind::Internal, "Tree size exceeds u64.", err)
        })?;
        if !repo.index().has_tree(&id) {
            packer.add(chunk.into(), BlobId::from(*id))?;
        }
        summary.total_dirs_processed += 1;
        summary.total_dirsize_processed += size;
        ids.push(id);
    }
    let stats = packer.finalize()?;
    indexer.write().unwrap().finalize()?;
    stats.apply(summary, BlobType::Tree);
    Ok(ids)
}

/// Saves the given data as chunked data blobs, returning the content ids.
///
/// The data is chunked using the repository's chunker polynomial, identical to
/// how the archiver stores file contents. Blobs already contained in the index
/// are not written again.
pub fn save_blobs<S: Open + IndexedTree>(
    repo: &Repository<S>,
    data: impl Read + Send,
    size: u64,
    summary: &mut SnapshotSummary,
) -> RusticResult<Vec<DataId>> {
    save_blobs_with(repo, data, size, summary, |_, _| Ok(()))
}

/// Saves the given data as chunked data blobs, calling `on_chunk` for every chunk.
///
/// This is like [`save_blobs`], but additionally gives the caller access to each
/// chunk (keyed by its [`DataId`]) as it is produced. This can be used to fill a
/// local cache from the chunks which are written to the repository, avoiding a
/// later download of the just-uploaded data.
///
/// # Errors
///
/// * If the data could not be read or written to the repository.
/// * If `on_chunk` returns an error.
pub fn save_blobs_with<S: Open + IndexedTree>(
    repo: &Repository<S>,
    data: impl Read + Send,
    size: u64,
    summary: &mut SnapshotSummary,
    mut on_chunk: impl FnMut(&DataId, &[u8]) -> RusticResult<()>,
) -> RusticResult<Vec<DataId>> {
    let size_hint = usize::try_from(size).map_err(|err| {
        RusticError::with_source(
            ErrorKind::Internal,
            "Failed to convert data size `{size}` to usize.",
            err,
        )
        .attach_context("size", size.to_string())
    })?;

    let indexer = Indexer::new(repo.dbe().clone()).into_shared();
    let pack_sizer = PackSizer::from_config(
        repo.config(),
        BlobType::Tree,
        repo.index().total_size(BlobType::Tree),
    );
    let packer = Packer::new(
        repo.dbe().clone(),
        BlobType::Data,
        indexer.clone(),
        pack_sizer,
    )?;

    let mut content = Vec::new();
    let chunks = ChunkIter::from_config(repo.config(), data, size_hint)?;
    for chunk in chunks {
        let chunk = chunk?;
        let id = DataId::from(hash(&chunk));
        on_chunk(&id, &chunk)?;
        if !repo.index().has_data(&id) {
            packer.add(chunk.into(), BlobId::from(*id))?;
        }
        content.push(id);
    }

    let stats = packer.finalize()?;
    indexer.write().unwrap().finalize()?;
    stats.apply(summary, BlobType::Data);
    Ok(content)
}
