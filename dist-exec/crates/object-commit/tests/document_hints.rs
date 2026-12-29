//! Reused metadata still passes the sealed-input checks. Data bytes are always read.
mod support;

use axon_object_commit::{
    conformance::{LineInspector, PLAN},
    CommitStore, ETag, ListedObject, MemoryCommitStore, PutIfAbsent, PutIfMatch, SealedInput,
    StoreFuture, StoredObject, VerifyError,
};
use axon_scan_task::v3::ObjectRefV3;
use bytes::Bytes;
use futures::executor::block_on;
use std::{collections::HashMap, sync::Mutex};
use support::*;

struct Reader {
    store: MemoryCommitStore,
    docs: Mutex<HashMap<ObjectRefV3, Bytes>>,
    gets: Mutex<Vec<String>>,
}

impl CommitStore for Reader {
    fn cached_document(&self, object: &ObjectRefV3) -> Option<Bytes> {
        self.docs.lock().unwrap().get(object).cloned()
    }
    fn remember_document(&self, object: &ObjectRefV3, bytes: &Bytes) {
        self.docs
            .lock()
            .unwrap()
            .insert(object.clone(), bytes.clone());
    }
    fn get<'a>(&'a self, k: &'a str, limit: u64) -> StoreFuture<'a, Option<StoredObject>> {
        self.gets.lock().unwrap().push(k.into());
        self.store.get(k, limit)
    }
    fn put_if_absent<'a>(&'a self, _: &'a str, _: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        unreachable!()
    }
    fn put_if_match<'a>(
        &'a self,
        _: &'a str,
        _: Bytes,
        _: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        unreachable!()
    }
    fn delete<'a>(&'a self, _: &'a str) -> StoreFuture<'a, ()> {
        unreachable!()
    }
    fn list<'a>(&'a self, _: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        unreachable!()
    }
    fn backend(&self) -> String {
        "test".into()
    }
}

async fn sealed() -> (Reader, ObjectRefV3) {
    let (clock, store) = mem();
    let root = root();
    setup(&store, &root, &clock, "e", &[("t", None)]).await;
    let c = coord(&store, &root, &clock, "owner");
    let id = c
        .begin_attempt("e", "s", "t")
        .await
        .unwrap()
        .identity("inv");
    let receipt = write(&store, &root, &id, &[(0, "a", "zero"), (1, "a", "one")]).await;
    c.accept(&id, &receipt).await.unwrap();
    let seal = c.seal_stage("e", "s").await.unwrap();
    (
        Reader {
            store,
            docs: Mutex::default(),
            gets: Mutex::default(),
        },
        seal,
    )
}

#[test]
fn cached_documents_preserve_reservations_and_never_replace_data_reads() {
    block_on(async {
        let (reader, seal) = sealed().await;
        let root = root();
        let a = SealedInput::open(&reader, &input(&root, 0, &seal), "e", PLAN, &root)
            .await
            .unwrap();
        let mut parts = a.parts();
        let first = parts.next().await.unwrap().unwrap();
        assert!(parts.next().await.unwrap().is_none());
        a.read_part(&first, &LineInspector).await.unwrap();
        assert_eq!(reader.docs.lock().unwrap().len(), 4);
        reader.gets.lock().unwrap().clear();
        let b = SealedInput::open(&reader, &input(&root, 1, &seal), "e", PLAN, &root)
            .await
            .unwrap();
        let mut parts = b.parts();
        let refuse = VerifyError::ForeignPart {
            key: "reservation refused".into(),
        };
        let result = parts
            .next_budgeted(|what, _| {
                assert_eq!(what, "receipt");
                Err(refuse.clone())
            })
            .await;
        assert!(matches!(result,Err(e) if e==refuse));
        let mut reserved = vec![];
        let second = parts
            .next_budgeted(|what, _| {
                reserved.push(what);
                Ok(())
            })
            .await
            .unwrap()
            .unwrap();
        // Drain the cursor so the other partition's page is also verified.
        assert!(parts
            .next_budgeted(|what, _| {
                reserved.push(what);
                Ok(())
            })
            .await
            .unwrap()
            .is_none());
        assert_eq!(reserved, ["receipt", "manifest page", "manifest page"]);
        assert!(matches!(
            b.read_part(&first, &LineInspector).await,
            Err(VerifyError::ForeignPart { .. })
        ));
        assert!(reader.gets.lock().unwrap().is_empty());
        let key = &second.entry().key;
        b.read_part(&second, &LineInspector).await.unwrap();
        reader.store.delete(key).await.unwrap();
        assert!(matches!(
            b.read_part(&second, &LineInspector).await,
            Err(VerifyError::Missing { .. })
        ));
        assert_eq!(*reader.gets.lock().unwrap(), [key.clone(), key.clone()]);
    })
}

#[test]
fn a_corrupt_hint_cannot_replace_the_referenced_document_or_skip_identity_checks() {
    block_on(async {
        let (reader, seal) = sealed().await;
        let root = root();
        let spec = input(&root, 0, &seal);
        let open = || SealedInput::open(&reader, &spec, "e", PLAN, &root);
        open().await.unwrap();
        assert!(matches!(
            SealedInput::open(&reader, &spec, "e", "other", &root).await,
            Err(VerifyError::IdentityMismatch { .. })
        ));
        assert_eq!(reader.gets.lock().unwrap().len(), 1);
        let corrupt = Bytes::from(vec![0; seal.bytes as usize]);
        reader
            .docs
            .lock()
            .unwrap()
            .insert(seal.clone(), corrupt.clone());
        open().await.unwrap();
        assert_eq!(reader.gets.lock().unwrap().len(), 2);
        reader.store.delete(&seal.key).await.unwrap();
        reader.docs.lock().unwrap().insert(seal.clone(), corrupt);
        assert!(matches!(open().await, Err(VerifyError::Missing { .. })));
    })
}
