use std::{
  collections::{BTreeSet, VecDeque},
  iter::Peekable,
};

use crate::{
  blob::BlobAppendGuard,
  disk::Pointer,
  objects::{
    BTreeNode, BTreeNodeView, DataEntry, FindSlotResult, LeafNode, LeafNodeView,
    NodeFindResult, RecordData, StaticKey, StaticKeyRef, VersionRecord,
    VersionRecordView, LARGE_VALUE,
  },
  table::{ReserveGuard, TableHandleRef},
  wal::TxId,
  Error, Result,
};

use super::{propagate_split, CreatablePolicy, ResolvedConflict, WritablePolicy};

pub enum WriteOp {
  Insert(Vec<u8>),
  Remove,
}

/**
 * Copy the old leaf record into the data-entry version chain.
 */
async fn copy_old_record<Policy: WritablePolicy + Sync>(
  policy: &Policy,
  entry_ptr: Pointer,
  old: VersionRecord,
  table: &TableHandleRef,
) -> Result {
  let slot = policy.fetch_slot(entry_ptr, table).await?.for_write().await;
  let mut entry = slot.as_page().deserialize::<DataEntry>()?;
  if entry.is_available(&old) {
    entry.attach_front(old);
    policy.commit_write(slot, &entry, table).await?;
    return Ok(());
  }

  let new_entry_ptr = policy.commit_alloc(&entry, table).await?;
  let new_entry = DataEntry::init(old, Some(new_entry_ptr));
  policy.commit_write(slot, &new_entry, table).await?;
  Ok(())
}

/**
 * Large values are written to blob storage before the tree record is updated.
 * Keep the append guard alive until the record containing the blob reference has
 * been serialized/logged, so a filled blob segment cannot become readonly and
 * GC-visible in the gap.
 */
async fn create_record<Policy: WritablePolicy>(
  policy: &Policy,
  op: WriteOp,
) -> Result<(RecordData, MaybeBlobGuard<'_>)> {
  let WriteOp::Insert(data) = op else {
    return Ok((RecordData::Tombstone, None));
  };
  if data.len() <= LARGE_VALUE {
    return Ok((RecordData::Data(data), None));
  }
  let guard = policy.write_blob(data).await?;
  let data = RecordData::Blob(guard.get_id(), guard.get_offset(), guard.get_len());
  Ok((data, Some(guard)))
}

enum CompleteLeafOnce<'a> {
  Move(Pointer, WriteOp),
  Break(MaybeBlobGuard<'a>),
  Split(StaticKey, Pointer, MaybeBlobGuard<'a>),
}
async fn complete_leaf_once<'a, Policy: CreatablePolicy + Sync>(
  policy: &'a Policy,
  leaf: &mut LeafNode,
  key: StaticKeyRef<'_>,
  operation: WriteOp,
  entry_ptr: Pointer,
  table: &TableHandleRef,
) -> Result<CompleteLeafOnce<'a>> {
  let pos = match leaf.find_slot(key) {
    FindSlotResult::Replace(i, _, _) => i,
    FindSlotResult::Move(next) => return Ok(CompleteLeafOnce::Move(next, operation)),
    FindSlotResult::Insert(_) => unreachable!(),
  };

  let (record, guard) = create_record(policy, operation).await?;

  let new_record =
    VersionRecord::new(policy.current_owner(), policy.current_version(), record);
  leaf.replace_at(pos, new_record);
  leaf.alloc_entry_at(pos, entry_ptr);

  let Some(split) = leaf.split_if_needed() else {
    return Ok(CompleteLeafOnce::Break(guard));
  };

  let mid_key = split.top().clone();
  let split_ptr = policy.commit_alloc(&split.into_node(), table).await?;

  leaf.set_next(mid_key.clone(), split_ptr);
  Ok(CompleteLeafOnce::Split(mid_key, split_ptr, guard))
}

struct LeafCompletion<'a> {
  insert_guard: ReserveGuard<'a>,
  entry_ptr: Pointer,
  key: StaticKey,
  operation: WriteOp,
}
impl<'a> LeafCompletion<'a> {
  const fn new(
    insert_guard: ReserveGuard<'a>,
    entry_ptr: Pointer,
    key: StaticKey,
    operation: WriteOp,
  ) -> Self {
    Self {
      insert_guard,
      entry_ptr,
      key,
      operation,
    }
  }
}

async fn complete_leaf<Policy: CreatablePolicy + Sync>(
  policy: &Policy,
  mut leaf_ptr: Pointer,
  table: &TableHandleRef,
  must_apply: LeafCompletion<'_>,
  buffered: &mut VecDeque<LeafCompletion<'_>>,
) -> Result<(Vec<(StaticKey, Pointer)>, Pointer)> {
  let mut splitted = Vec::new();
  let LeafCompletion {
    insert_guard,
    entry_ptr,
    key,
    mut operation,
  } = must_apply;

  loop {
    let mut guards = Vec::new();
    let slot = policy.fetch_slot(leaf_ptr, table).await?.for_write().await;
    let mut node = slot.as_page().deserialize::<BTreeNode>()?;
    let leaf = node.as_leaf_mut()?;
    match complete_leaf_once(policy, leaf, &key, operation, entry_ptr, table).await? {
      CompleteLeafOnce::Move(p, op) => {
        (leaf_ptr, operation) = (p, op);
        continue;
      }
      CompleteLeafOnce::Break(guard) => guards.push((insert_guard, guard)),
      CompleteLeafOnce::Split(k, p, guard) => {
        guards.push((insert_guard, guard));
        splitted.push((k, p));
      }
    };

    while let Some(completion) =
      buffered.pop_front_if(|c| leaf.get_next_key().is_none_or(|r| &*c.key < r))
    {
      let LeafCompletion {
        insert_guard,
        entry_ptr,
        key,
        operation,
      } = completion;
      match complete_leaf_once(policy, leaf, &key, operation, entry_ptr, table).await? {
        CompleteLeafOnce::Move(_, _) => unreachable!(),
        CompleteLeafOnce::Break(guard) => guards.push((insert_guard, guard)),
        CompleteLeafOnce::Split(k, p, guard) => {
          guards.push((insert_guard, guard));
          splitted.push((k, p));
        }
      };
    }
    policy.commit_write(slot, &node, table).await?;
    return Ok((splitted, leaf_ptr));
  }
}

pub async fn copy_and_update<'a, Policy: CreatablePolicy + Sync>(
  policy: &Policy,
  leaf_ptr: Pointer,
  table: &TableHandleRef,
  stack: Vec<Pointer>,
  bulk: Vec<(StaticKey, CopyOld<'a>)>,
) -> Result<usize> {
  let mut records = VecDeque::with_capacity(bulk.len());
  for (key, copy_old) in bulk {
    let CopyOld {
      insert_guard,
      entry_ptr,
      old_record: old,
      operation,
    } = copy_old;
    let entry_ptr = match entry_ptr {
      Some(p) => copy_old_record(policy, p, old, table).await.map(|_| p)?,
      None => {
        policy
          .commit_alloc(&DataEntry::init(old, None), table)
          .await?
      }
    };
    records.push_back(LeafCompletion::new(insert_guard, entry_ptr, key, operation));
  }

  let mut splitted = Vec::new();
  let mut ptr = leaf_ptr;
  while let Some(completion) = records.pop_front() {
    let (s, p) = complete_leaf(policy, ptr, table, completion, &mut records).await?;
    splitted.extend(s);
    ptr = p;
  }
  let splitted_count = splitted.len();
  for (k, p) in splitted {
    propagate_split(policy, k, p, stack.clone(), table, stack.len()).await?;
  }
  Ok(splitted_count)
}

pub struct KeyPair(pub StaticKey, pub WriteOp, pub bool);
impl PartialEq for KeyPair {
  fn eq(&self, other: &Self) -> bool {
    self.0.eq(&other.0)
  }
}
impl Eq for KeyPair {}
impl PartialOrd for KeyPair {
  fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
    Some(Ord::cmp(self, other))
  }
}
impl Ord for KeyPair {
  fn cmp(&self, other: &Self) -> std::cmp::Ordering {
    Ord::cmp(&self.0, &other.0)
  }
}

pub struct KeyPairList(Peekable<std::collections::btree_set::IntoIter<KeyPair>>);
impl KeyPairList {
  pub fn new(pairs: BTreeSet<KeyPair>) -> Self {
    Self(pairs.into_iter().peekable())
  }
  fn pop_if(&mut self, f: impl FnOnce(StaticKeyRef) -> bool) -> Option<KeyPair> {
    self.0.next_if(|KeyPair(k, _, _)| f(k))
  }
  pub fn pop(&mut self) -> Option<KeyPair> {
    self.0.next()
  }
}

pub struct CopyOld<'a> {
  pub insert_guard: ReserveGuard<'a>,
  pub entry_ptr: Option<Pointer>,
  pub old_record: VersionRecord,
  pub operation: WriteOp,
}
impl<'a> CopyOld<'a> {
  const fn new(
    insert_guard: ReserveGuard<'a>,
    entry_ptr: Option<Pointer>,
    old_record: VersionRecord,
    operation: WriteOp,
  ) -> Self {
    Self {
      insert_guard,
      entry_ptr,
      old_record,
      operation,
    }
  }
}

type MaybeBlobGuard<'a> = Option<BlobAppendGuard<'a>>;

async fn apply_operation<'a, Policy: CreatablePolicy + Sync>(
  policy: &'a Policy,
  node: &mut LeafNode,
  key: StaticKeyRef<'_>,
  op: WriteOp,
  table: &TableHandleRef,
  pos: usize,
  found: bool,
) -> Result<(Option<(StaticKey, Pointer)>, MaybeBlobGuard<'a>)> {
  let (record, guard) = create_record(policy, op).await?;
  let new_record =
    VersionRecord::new(policy.current_owner(), policy.current_version(), record);
  if found {
    node.replace_at(pos, new_record);
  } else {
    node.insert_at(pos, key.to_vec(), new_record);
  };

  let Some(split) = node.split_if_needed() else {
    return Ok((None, guard));
  };

  let mid_key = split.top().clone();
  let split_ptr = policy.commit_alloc(&split.into_node(), table).await?;

  node.set_next(mid_key.clone(), split_ptr);
  Ok((Some((mid_key, split_ptr)), guard))
}

enum TryAppendAtLeaf<'a> {
  NotFound,
  Break(MaybeBlobGuard<'a>),
  Conflict(TxId, WriteOp),
  Split(StaticKey, Pointer, MaybeBlobGuard<'a>),
  CopyOld(CopyOld<'a>),
}
async fn try_append_at_leaf_once<'a, Policy: CreatablePolicy + Sync>(
  policy: &'a Policy,
  leaf: &mut LeafNode,
  table: &'a TableHandleRef,
  key: StaticKeyRef<'_>,
  op: WriteOp,
  create: bool,
) -> Result<TryAppendAtLeaf<'a>> {
  let (pos, found, op) = match leaf.find_slot(key) {
    FindSlotResult::Move(_) => unreachable!(),
    FindSlotResult::Replace(pos, old, entry_ptr) => {
      let writable = policy.is_owned(old.owner) || policy.is_aborted(old.owner);
      let visible = policy.is_within(old.version) && !policy.is_active(old.owner);
      match (writable, visible) {
        (true, _) => (pos, true, op),
        (false, false) => return Ok(TryAppendAtLeaf::Conflict(old.owner, op)),
        (false, true) => {
          return Ok(match table.reserve(key.to_vec(), policy.current_owner()) {
            Ok(g) => {
              TryAppendAtLeaf::CopyOld(CopyOld::new(g, entry_ptr, old.clone(), op))
            }
            Err(i) => TryAppendAtLeaf::Conflict(i, op),
          })
        }
      }
    }
    FindSlotResult::Insert(pos) => {
      if !create {
        return Ok(TryAppendAtLeaf::NotFound);
      }
      (pos, false, op)
    }
  };

  match apply_operation(policy, leaf, key, op, table, pos, found).await? {
    (None, g) => Ok(TryAppendAtLeaf::Break(g)),
    (Some((k, p)), g) => Ok(TryAppendAtLeaf::Split(k, p, g)),
  }
}

pub enum AppendOrReserve<'a> {
  Move(Pointer, KeyPair),
  Conflict {
    owner: TxId,
    resume: KeyPair,
    copy_old: Vec<(StaticKey, CopyOld<'a>)>,
    splitted: Vec<(StaticKey, Pointer)>,
    _guards: Vec<BlobAppendGuard<'a>>,
  },
  Done {
    copy_old: Vec<(StaticKey, CopyOld<'a>)>,
    splitted: Vec<(StaticKey, Pointer)>,
    _guards: Vec<BlobAppendGuard<'a>>,
  },
}

enum TryAppendAtLeafInit<'a, 'b> {
  NotFound(LeafNodeView<'b>),
  Move(Pointer, WriteOp),
  Conflict(TxId, WriteOp),
  CopyOld(
    ReserveGuard<'a>,
    Option<Pointer>,
    VersionRecordView,
    LeafNodeView<'b>,
    WriteOp,
  ),
  Break(MaybeBlobGuard<'a>, LeafNode),
  Split(StaticKey, Pointer, MaybeBlobGuard<'a>, LeafNode),
}

async fn try_append_at_leaf_init<'a, 'b, Policy: CreatablePolicy + Sync>(
  policy: &'a Policy,
  leaf: LeafNodeView<'b>,
  table: &'a TableHandleRef,
  key: StaticKeyRef<'_>,
  op: WriteOp,
  create: bool,
) -> Result<TryAppendAtLeafInit<'a, 'b>> {
  let (mut leaf, pos, found) = match leaf.find(key)? {
    NodeFindResult::Move(p) => return Ok(TryAppendAtLeafInit::Move(p, op)),
    NodeFindResult::Found(pos, old, entry_ptr) => {
      let writable = policy.is_owned(old.owner) || policy.is_aborted(old.owner);
      let visible = policy.is_within(old.version) && !policy.is_active(old.owner);
      match (writable, visible) {
        (true, _) => (leaf.into_owned()?, pos, true),
        (false, false) => return Ok(TryAppendAtLeafInit::Conflict(old.owner, op)),
        (false, true) => {
          return Ok(match table.reserve(key.to_vec(), policy.current_owner()) {
            Ok(g) => TryAppendAtLeafInit::CopyOld(g, entry_ptr, old, leaf, op),
            Err(i) => TryAppendAtLeafInit::Conflict(i, op),
          })
        }
      }
    }
    NodeFindResult::NotFound(pos) => {
      if !create {
        return Ok(TryAppendAtLeafInit::NotFound(leaf));
      }
      (leaf.into_owned()?, pos, false)
    }
  };

  match apply_operation(policy, &mut leaf, key, op, table, pos, found).await? {
    (None, g) => Ok(TryAppendAtLeafInit::Break(g, leaf)),
    (Some((k, p)), g) => Ok(TryAppendAtLeafInit::Split(k, p, g, leaf)),
  }
}

pub async fn append_or_reserve_at_leaf<'a, Policy: CreatablePolicy + Sync>(
  policy: &'a Policy,
  leaf_ptr: Pointer,
  must_apply: KeyPair,
  table: &'a TableHandleRef,
  others: Option<&mut KeyPairList>,
) -> Result<AppendOrReserve<'a>> {
  enum MaybeOwned<'a> {
    Owned(LeafNode),
    Borrowed(LeafNodeView<'a>),
  }
  let mut splitted = Vec::new();
  let mut copy_old = Vec::new();
  let mut guards = Vec::new();

  let slot = policy.fetch_slot(leaf_ptr, table).await?.for_write().await;
  let leaf = slot.as_page().view::<BTreeNodeView>()?.into_leaf()?;
  let KeyPair(key, op, create) = must_apply;

  let maybe_owned =
    match try_append_at_leaf_init(policy, leaf, table, &key, op, create).await? {
      TryAppendAtLeafInit::NotFound(l) => MaybeOwned::Borrowed(l),
      TryAppendAtLeafInit::Move(p, op) => {
        return Ok(AppendOrReserve::Move(p, KeyPair(key, op, create)))
      }
      TryAppendAtLeafInit::Conflict(i, op) => {
        return Ok(AppendOrReserve::Conflict {
          owner: i,
          resume: KeyPair(key, op, create),
          copy_old,
          splitted,
          _guards: guards,
        })
      }
      TryAppendAtLeafInit::CopyOld(g, ep, old, l, op) => {
        let cmd = CopyOld::new(g, ep, old.into_owned_with(slot.as_page()), op);
        copy_old.push((key, cmd));
        MaybeOwned::Borrowed(l)
      }
      TryAppendAtLeafInit::Break(g, l) => {
        guards.extend(g);
        MaybeOwned::Owned(l)
      }
      TryAppendAtLeafInit::Split(k, p, g, l) => {
        splitted.push((k, p));
        guards.extend(g);
        MaybeOwned::Owned(l)
      }
    };
  let Some(others) = others else {
    if let MaybeOwned::Owned(leaf) = maybe_owned {
      policy.commit_write(slot, &leaf.into_node(), table).await?;
    }
    return Ok(AppendOrReserve::Done {
      copy_old,
      splitted,
      _guards: guards,
    });
  };

  let (mut leaf, mut modified) = match maybe_owned {
    MaybeOwned::Owned(v) => (v, true),
    MaybeOwned::Borrowed(v) => (v.into_owned()?, false),
  };
  while let Some(KeyPair(key, op, create)) =
    others.pop_if(|k| leaf.get_next_key().is_none_or(|r| k < r))
  {
    match try_append_at_leaf_once(policy, &mut leaf, table, &key, op, create).await? {
      TryAppendAtLeaf::NotFound => {}
      TryAppendAtLeaf::Break(g) => {
        guards.extend(g);
        modified = true;
      }
      TryAppendAtLeaf::Conflict(i, op) => {
        if modified {
          policy.commit_write(slot, &leaf.into_node(), table).await?;
        }
        return Ok(AppendOrReserve::Conflict {
          owner: i,
          resume: KeyPair(key, op, create),
          copy_old,
          splitted,
          _guards: guards,
        });
      }
      TryAppendAtLeaf::Split(k, p, g) => {
        splitted.push((k, p));
        guards.extend(g);
        modified = true;
      }
      TryAppendAtLeaf::CopyOld(cmd) => copy_old.push((key, cmd)),
    };
  }
  if modified {
    policy.commit_write(slot, &leaf.into_node(), table).await?;
  }
  Ok(AppendOrReserve::Done {
    copy_old,
    splitted,
    _guards: guards,
  })
}

pub async fn resolve_conflict<Policy: CreatablePolicy>(
  policy: &Policy,
  owner: TxId,
) -> Result {
  match policy.resolve_conflict(owner).await {
    ResolvedConflict::Closed => {
      if policy.is_aborted(owner) {
        return Ok(());
      };
    }
    ResolvedConflict::DeadLock => {}
  }
  Err(Error::WriteConflict)
}
