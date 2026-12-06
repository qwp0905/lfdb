use std::mem::replace;

use crate::{
  disk::Pointer,
  objects::{
    BTreeNode, BTreeNodeView, InternalNode, StaticKey, TreeHeader, HEADER_POINTER,
  },
  table::TableHandleRef,
  Result,
};

use super::WritablePolicy;

/**
 * Apply one propagated split to an internal level. The stack entry is only an
 * anchor; the function follows B-link right moves until it reaches the node that
 * should receive the separator. If that node splits, return the next separator
 * for the parent level. Otherwise propagation stops.
 */
async fn apply_split<Policy: WritablePolicy + Sync>(
  policy: &Policy,
  evicted_key: StaticKey,
  evicted_ptr: Pointer,
  current: Pointer,
  table: &TableHandleRef,
) -> Result<Option<(StaticKey, Pointer)>> {
  let mut ptr = current;
  loop {
    let slot = policy.fetch_slot(ptr, table).await?.for_write().await;
    let mut node = slot.as_page().deserialize::<BTreeNode>()?;
    let internal = node.as_internal_mut()?;
    if let Err(p) = internal.insert_or_next(&evicted_key, evicted_ptr) {
      ptr = p;
      continue;
    };

    let Some((split_node, split_key)) = internal.split_if_needed() else {
      policy.commit_write(slot, &node, table).await?;
      return Ok(None);
    };

    let split_ptr = policy.commit_alloc(&split_node.into_node(), table).await?;
    internal.set_right(&split_key, split_ptr);
    policy.commit_write(slot, &node, table).await?;

    return Ok(Some((split_key, split_ptr)));
  }
}

struct UpdateFailed {
  root: Pointer,
  diff: usize,
  split_key: StaticKey,
  split_pointer: Pointer,
}

async fn update_header<Policy: WritablePolicy + Sync>(
  policy: &Policy,
  table: &TableHandleRef,
  split_key: StaticKey,
  split_pointer: Pointer,
  old_height: usize,
) -> Result<Option<UpdateFailed>> {
  let slot = policy
    .fetch_slot(HEADER_POINTER, table)
    .await?
    .for_write()
    .await;
  let mut header: TreeHeader = slot.as_page().deserialize()?;
  let current_height = header.get_height() as usize;
  let root = header.get_root();
  if old_height != current_height {
    return Ok(Some(UpdateFailed {
      root,
      diff: current_height - old_height,
      split_key,
      split_pointer,
    }));
  }

  let new_root = InternalNode::initialize(split_key, root, split_pointer);
  let new_root_ptr = policy.commit_alloc(&new_root.into_node(), table).await?;

  header.set_root(new_root_ptr);
  header.increase_height();
  policy.commit_write(slot, &header, table).await?;
  Ok(None)
}

pub async fn propagate_split<Policy: WritablePolicy + Sync>(
  policy: &Policy,
  mut split_key: StaticKey,
  mut split_pointer: Pointer,
  mut stack: Vec<Pointer>,
  table: &TableHandleRef,
  height: usize,
) -> Result {
  let mut old_height = height;
  loop {
    while let Some(ptr) = stack.pop() {
      match apply_split(policy, split_key, split_pointer, ptr, table).await? {
        Some((k, p)) => (split_key, split_pointer) = (k, p),
        None => return Ok(()),
      }
    }

    let Some(failed) =
      update_header(policy, table, split_key, split_pointer, old_height).await?
    else {
      return Ok(());
    };

    (split_key, split_pointer) = (failed.split_key, failed.split_pointer);
    old_height += failed.diff;

    let mut ptr = failed.root;
    while stack.len() < failed.diff {
      let slot = policy.fetch_slot(ptr, table).await?.for_read();
      let node = slot.as_page().view::<BTreeNodeView>()?.into_internal()?;
      match node.find(&split_key)? {
        Ok(i) => stack.push(replace(&mut ptr, i)),
        Err(i) => ptr = i,
      }
    }
  }
}
