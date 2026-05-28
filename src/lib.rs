use std::{
    collections::{hash_map::DefaultHasher, BTreeMap, BTreeSet},
    f64::consts::LN_2,
    hash::Hasher,
    sync::{Arc, Mutex, RwLock},
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

const MANIFEST_PATH: &str = "manifest.json";
const BLOOM_FALSE_POSITIVE_RATE: f64 = 0.01;

#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
struct WalSeqNo(u64);

impl WalSeqNo {
    fn inc(&mut self) {
        self.0 += 1;
    }
}

#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
struct ObjectSeqNo(u64);

impl ObjectSeqNo {
    fn inc(&mut self) {
        self.0 += 1;
    }
}

pub trait KvStore {
    fn put(&self, key: &str, value: &str) -> Result<(), Error>;

    fn get(&self, key: &str) -> Result<Option<String>, Error>;

    fn delete(&self, key: &str) -> Result<(), Error>;
}

pub struct SimpleDb {
    manifest_cache: Arc<ManifestCache>,
    wal: Arc<Wal>,
    compactor: Arc<Compactor>,
    executor: Arc<Executor>,
}

impl Default for SimpleDb {
    fn default() -> Self {
        let object_store = Arc::new(InMemoryObjectStore::default());
        let manifest_cache = Arc::new(ManifestCache::new(object_store.clone()));
        let wal = Arc::new(Wal {
            manifest_cache: manifest_cache.clone(),
            object_store: object_store.clone(),
        });
        let lsm = Arc::new(Lsm {
            manifest_cache: manifest_cache.clone(),
            object_store: object_store.clone(),
        });
        let compactor = Arc::new(Compactor {
            manifest_cache: manifest_cache.clone(),
            wal: wal.clone(),
            lsm,
            object_store: object_store.clone(),
        });
        let executor = Arc::new(Executor {
            manifest_cache: manifest_cache.clone(),
            object_store,
        });
        Self {
            manifest_cache,
            wal,
            compactor,
            executor,
        }
    }
}

impl KvStore for SimpleDb {
    fn put(&self, key: &str, value: &str) -> Result<(), Error> {
        self.wal.put(&WalRequest::put(key, value))
    }

    fn delete(&self, key: &str) -> Result<(), Error> {
        self.wal.put(&WalRequest::delete(key))
    }

    fn get(&self, key: &str) -> Result<Option<String>, Error> {
        self.executor.get(key)
    }
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
struct Manifest {
    wal: WalManifest,
    lsm: LsmManifest,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
struct WalManifest {
    seq_no: WalSeqNo,
    segments: BTreeMap<WalSeqNo, WalSegment>,
}

impl WalManifest {
    fn put(&mut self, path: &str) {
        self.seq_no.inc();
        self.segments.insert(
            self.seq_no,
            WalSegment {
                path: path.to_string(),
            },
        );
    }
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
struct LsmManifest {
    seq_no: WalSeqNo,
    l0: BTreeMap<WalSeqNo, LsmSegmentManifest>,
    l1: BTreeMap<String, LsmSegmentManifest>,
}

impl LsmManifest {
    fn put_l0(&mut self, seq_no: WalSeqNo, path: &str, min_key: &str, max_key: &str) {
        self.l0.insert(
            seq_no,
            LsmSegmentManifest {
                path: path.to_string(),
                min_key: min_key.to_string(),
                max_key: max_key.to_string(),
            },
        );
    }

    fn put_l1(&mut self, path: &str, min_key: &str, max_key: &str) {
        self.l1.insert(
            min_key.to_string(),
            LsmSegmentManifest {
                path: path.to_string(),
                min_key: min_key.to_string(),
                max_key: max_key.to_string(),
            },
        );
    }
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
struct LsmSegmentManifest {
    path: String,
    min_key: String,
    max_key: String,
}

#[derive(Serialize, Deserialize)]
pub enum WalRequest {
    Put { key: String, value: String },
    Delete { key: String },
}

impl WalRequest {
    pub fn put(key: &str, value: &str) -> Self {
        Self::Put {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    pub fn delete(key: &str) -> Self {
        Self::Delete {
            key: key.to_string(),
        }
    }
}

struct Wal {
    manifest_cache: Arc<ManifestCache>,
    object_store: Arc<dyn ObjectStore>,
}

impl Default for Wal {
    fn default() -> Self {
        let object_store = Arc::new(InMemoryObjectStore::default());
        let manifest_cache = Arc::new(ManifestCache::new(object_store.clone()));
        Self {
            manifest_cache,
            object_store,
        }
    }
}

impl Wal {
    fn put(&self, req: &WalRequest) -> Result<(), Error> {
        let path = Uuid::new_v4().to_string();
        let data_bytes = serde_json::to_vec(&req).unwrap();
        self.object_store.put(&path, &data_bytes)?;

        loop {
            let CachedManifest {
                mut manifest,
                seq_no,
            } = self.manifest_cache.get();
            manifest.wal.put(&path);
            match self.manifest_cache.put(&manifest, seq_no) {
                Ok(()) => return Ok(()),
                Err(Error::PutIfMatchConflict) => {}
                Err(e) => return Err(e),
            };
        }
    }

    fn materialize(&self, start_seq_no: WalSeqNo) -> BTreeMap<String, LsmValue> {
        let mut map = BTreeMap::<String, LsmValue>::new();
        let CachedManifest { manifest, .. } = self.manifest_cache.get();
        for (_, segment) in manifest
            .wal
            .segments
            .iter()
            .skip_while(|(seq_no, _)| **seq_no < start_seq_no)
        {
            let GetResponse { data, .. } = self.object_store.get(&segment.path).unwrap();
            let req: WalRequest = serde_json::from_slice(&data).unwrap();

            match req {
                WalRequest::Put { key, value } => {
                    map.insert(key, LsmValue::Value(value));
                }
                WalRequest::Delete { key } => {
                    map.insert(key, LsmValue::Tombstone);
                }
            }
        }
        map
    }

    fn materialize_key(&self, key: &str, start_seq_no: WalSeqNo) -> Result<Option<String>, Error> {
        let mut value: Option<String> = None;
        let CachedManifest { manifest, .. } = self.manifest_cache.get();
        for (_, WalSegment { path }) in manifest
            .wal
            .segments
            .iter()
            .skip_while(|(seq_no, _)| **seq_no < start_seq_no)
        {
            let GetResponse { data, .. } = self.object_store.get(path)?;
            let req: WalRequest = serde_json::from_slice(&data).unwrap();

            match req {
                WalRequest::Put {
                    key: put_key,
                    value: put_value,
                } if put_key == key => {
                    value = Some(put_value);
                }
                WalRequest::Delete { key: delete_key } if delete_key == key => {
                    value = None;
                }
                _ => {}
            }
        }

        Ok(value)
    }
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
struct WalSegment {
    path: String,
}

struct Lsm {
    manifest_cache: Arc<ManifestCache>,
    object_store: Arc<dyn ObjectStore>,
}

impl Default for Lsm {
    fn default() -> Self {
        let object_store = Arc::new(InMemoryObjectStore::default());
        let manifest_cache = Arc::new(ManifestCache::new(object_store.clone()));
        Self {
            manifest_cache,
            object_store,
        }
    }
}

impl Lsm {
    fn put_l0(
        &self,
        manifest: &mut Manifest,
        materialized_wal: BTreeMap<String, LsmValue>,
    ) -> Result<(), Error> {
        let segment = LsmSegment::new(materialized_wal);
        let min_key = segment.min_key.clone();
        let max_key = segment.max_key.clone();
        let data = serde_json::to_vec(&segment).unwrap();
        let path = Uuid::new_v4().to_string();
        self.object_store.put(&path, &data).unwrap();

        manifest.lsm.seq_no = manifest.wal.seq_no;
        manifest
            .lsm
            .put_l0(manifest.lsm.seq_no, &path, &min_key, &max_key);

        Ok(())
    }

    fn put_l1(
        &self,
        manifest: &mut Manifest,
        merged: BTreeMap<String, LsmValue>,
    ) -> Result<(), Error> {
        let segment = LsmSegment::new(merged);
        let min_key = segment.min_key.clone();
        let max_key = segment.max_key.clone();
        let data = serde_json::to_vec(&segment).unwrap();
        let path = Uuid::new_v4().to_string();
        self.object_store.put(&path, &data).unwrap();

        manifest.lsm.put_l1(&path, &min_key, &max_key);

        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
enum LsmValue {
    Value(String),
    Tombstone,
}

// TODO
// - zerocopy deserialization
#[derive(Deserialize, Serialize)]
struct LsmSegment {
    data: BTreeMap<String, LsmValue>,
    min_key: String,
    max_key: String,
    bloom: BloomFilter,
}

impl LsmSegment {
    fn new(data: BTreeMap<String, LsmValue>) -> Self {
        let min_key = data.keys().next().unwrap().to_string();
        let max_key = data.keys().next_back().unwrap().to_string();
        let mut bloom = BloomFilter::new(data.len(), BLOOM_FALSE_POSITIVE_RATE);
        for k in data.keys() {
            bloom.insert(k);
        }
        Self {
            data,
            min_key,
            max_key,
            bloom,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct BloomFilter {
    bits: Vec<u64>,
    num_hashes: u32,
}

impl Default for BloomFilter {
    fn default() -> Self {
        Self {
            bits: vec![0],
            num_hashes: 1,
        }
    }
}

impl BloomFilter {
    fn new(num_items: usize, fpr: f64) -> Self {
        let n = num_items.max(1) as f64;
        let m = (-n * fpr.ln() / (LN_2 * LN_2)).ceil() as usize;
        let num_words = m.div_ceil(64).max(1);
        let m_bits = num_words * 64;
        let k = ((m_bits as f64 / n) * LN_2).round() as u32;
        Self {
            bits: vec![0; num_words],
            num_hashes: k.max(1),
        }
    }

    fn hashes(key: &str) -> (u64, u64) {
        // TODO use a stable hasher
        let mut h1 = DefaultHasher::new();
        h1.write_u8(0);
        h1.write(key.as_bytes());
        let mut h2 = DefaultHasher::new();
        h2.write_u8(1);
        h2.write(key.as_bytes());
        (h1.finish(), h2.finish())
    }

    fn bit_positions(&self, key: &str) -> impl Iterator<Item = usize> + '_ {
        let (h1, h2) = Self::hashes(key);
        let m = (self.bits.len() * 64) as u64;
        (0..self.num_hashes as u64).map(move |i| (h1.wrapping_add(i.wrapping_mul(h2)) % m) as usize)
    }

    fn insert(&mut self, key: &str) {
        for bit in self.bit_positions(key).collect::<Vec<_>>() {
            self.bits[bit / 64] |= 1u64 << (bit % 64);
        }
    }

    fn contains(&self, key: &str) -> bool {
        self.bit_positions(key)
            .all(|bit| self.bits[bit / 64] & (1u64 << (bit % 64)) != 0)
    }
}

struct Compactor {
    manifest_cache: Arc<ManifestCache>,
    wal: Arc<Wal>,
    lsm: Arc<Lsm>,
    object_store: Arc<dyn ObjectStore>,
}

impl Default for Compactor {
    fn default() -> Self {
        let object_store = Arc::new(InMemoryObjectStore::default());
        let manifest_cache = Arc::new(ManifestCache::new(object_store.clone()));
        let wal = Arc::new(Wal {
            manifest_cache: manifest_cache.clone(),
            object_store: object_store.clone(),
        });
        let lsm = Arc::new(Lsm {
            manifest_cache: manifest_cache.clone(),
            object_store: object_store.clone(),
        });
        Self {
            manifest_cache,
            wal,
            lsm,
            object_store,
        }
    }
}

impl Compactor {
    fn compact(&self) -> Result<(), Error> {
        self.compact_wal()?;
        self.compact_l0_to_l1()?;
        Ok(())
    }

    fn compact_wal(&self) -> Result<(), Error> {
        let CachedManifest {
            mut manifest,
            seq_no,
        } = self.manifest_cache.get();

        if manifest.wal.seq_no.0.saturating_sub(manifest.lsm.seq_no.0) < 10 {
            return Err(Error::WalNotEligibleForCompaction);
        }

        let materialized_wal = self.wal.materialize(manifest.lsm.seq_no);

        self.lsm.put_l0(&mut manifest, materialized_wal);

        self.manifest_cache.put(&manifest, seq_no)?;
        self.delete_indexed_wal_segments()?;

        Ok(())
    }

    fn delete_indexed_wal_segments(&self) -> Result<(), Error> {
        let CachedManifest {
            mut manifest,
            seq_no,
        } = self.manifest_cache.get();
        for (_, WalSegment { path }) in manifest
            .wal
            .segments
            .range(WalSeqNo(0)..manifest.lsm.seq_no)
        {
            self.object_store.delete(&path)?;
        }
        manifest
            .wal
            .segments
            .retain(|seq_no, _| *seq_no > manifest.lsm.seq_no);
        self.manifest_cache.put(&manifest, seq_no)?;
        Ok(())
    }

    fn compact_l0_to_l1(&self) -> Result<(), Error> {
        let CachedManifest { manifest, seq_no } = self.manifest_cache.get();

        if manifest.lsm.l0.len() < 10 {
            return Err(Error::LsmL0NotEligibleForCompaction);
        }

        let mut new_manifest = manifest.clone();

        let mut spec = CompactionSpec::default();

        // TODO find the l0 min and max first, then iterate l1 once
        for (l0_seg_seq_no, l0_seg) in manifest.lsm.l0.iter() {
            spec.l0.push(l0_seg.path.to_string());
            new_manifest.lsm.l0.remove(l0_seg_seq_no);

            for (l1_seg_min_key, l1_seg) in manifest
                .lsm
                .l1
                .range(..=l0_seg.max_key.to_string())
                .filter(|(_, l1_seg)| l1_seg.max_key >= l0_seg.min_key)
            {
                spec.l1.insert(l1_seg.path.to_string());
                new_manifest.lsm.l1.remove(l1_seg_min_key);
            }
        }

        let mut merged = BTreeMap::new();

        for path in spec.l1.iter().chain(&spec.l0) {
            let GetResponse { data, .. } = self.object_store.get(&path)?;
            let data: LsmSegment = serde_json::from_slice(&data).unwrap();
            merged.extend(data.data);
        }

        self.lsm.put_l1(&mut new_manifest, merged)?;
        self.manifest_cache.put(&new_manifest, seq_no)?;

        Ok(())
    }
}

#[derive(Default)]
struct CompactionSpec {
    l0: Vec<String>,
    l1: BTreeSet<String>,
}

struct Executor {
    manifest_cache: Arc<ManifestCache>,
    object_store: Arc<dyn ObjectStore>,
}

#[derive(Debug, PartialEq)]
enum FreshData {
    Upsert { value: String },
    Delete,
}

impl Executor {
    fn get(&self, key: &str) -> Result<Option<String>, Error> {
        let CachedManifest { manifest, .. } = self.manifest_cache.get();
        let indexed_data = self.get_indexed_data_from_lsm(&manifest, key)?;
        match self.get_fresh_data_from_wal(&manifest, key)? {
            Some(fresh_data) => match fresh_data {
                FreshData::Upsert { value } => Ok(Some(value)),
                FreshData::Delete => Ok(None),
            },
            None => Ok(indexed_data),
        }
    }

    fn get_indexed_data_from_lsm(
        &self,
        manifest: &Manifest,
        key: &str,
    ) -> Result<Option<String>, Error> {
        match self.get_from_lsm_l0(manifest, key)? {
            Some(LsmValue::Value(value)) => Ok(Some(value)),
            Some(LsmValue::Tombstone) => Ok(None),
            None => match self.get_from_lsm_l1(manifest, key)? {
                Some(LsmValue::Value(value)) => Ok(Some(value)),
                Some(LsmValue::Tombstone) | None => Ok(None),
            },
        }
    }

    fn get_from_lsm_l0(&self, manifest: &Manifest, key: &str) -> Result<Option<LsmValue>, Error> {
        for LsmSegmentManifest {
            path,
            min_key,
            max_key,
        } in manifest.lsm.l0.values().rev()
        {
            if key < min_key.as_str() || key > max_key.as_str() {
                continue;
            }
            let GetResponse { data, .. } = self.object_store.get(path)?;
            let mut segment: LsmSegment = serde_json::from_slice(&data).unwrap();
            if !segment.bloom.contains(key) {
                continue;
            }
            if let Some(lsm_value) = segment.data.remove(key) {
                return Ok(Some(lsm_value));
            }
        }
        Ok(None)
    }

    fn get_from_lsm_l1(&self, manifest: &Manifest, key: &str) -> Result<Option<LsmValue>, Error> {
        let Some((_, seg)) = manifest.lsm.l1.range(..=key.to_string()).next_back() else {
            return Ok(None);
        };
        if key > seg.max_key.as_str() {
            return Ok(None);
        }
        let GetResponse { data, .. } = self.object_store.get(&seg.path)?;
        let mut segment: LsmSegment = serde_json::from_slice(&data).unwrap();
        if !segment.bloom.contains(key) {
            return Ok(None);
        }
        Ok(segment.data.remove(key))
    }

    fn get_fresh_data_from_wal(
        &self,
        manifest: &Manifest,
        key: &str,
    ) -> Result<Option<FreshData>, Error> {
        let mut fresh_value = None;
        if manifest.wal.seq_no > manifest.lsm.seq_no {
            for (_, WalSegment { path }) in manifest.wal.segments.range(manifest.lsm.seq_no..) {
                let GetResponse { data, .. } = self.object_store.get(path)?;
                let req: WalRequest = serde_json::from_slice(&data).unwrap();
                match req {
                    WalRequest::Put {
                        key: put_key,
                        value,
                    } if put_key == key => {
                        fresh_value = Some(FreshData::Upsert { value });
                    }
                    WalRequest::Delete { key: delete_key } if delete_key == key => {
                        fresh_value = Some(FreshData::Delete);
                    }
                    _ => {}
                }
            }
        }
        Ok(fresh_value)
    }
}

struct ManifestCache {
    cache: Mutex<Option<CachedManifest>>,
    object_store: Arc<dyn ObjectStore>,
}

impl ManifestCache {
    fn new(object_store: Arc<dyn ObjectStore>) -> Self {
        Self {
            cache: Default::default(),
            object_store,
        }
    }
}

#[derive(Debug, Default, Clone)]
struct CachedManifest {
    manifest: Manifest,
    seq_no: ObjectSeqNo,
}

impl ManifestCache {
    fn get(&self) -> CachedManifest {
        self.cache.lock().unwrap().clone().unwrap_or_default()
    }

    fn put(&self, manifest: &Manifest, seq_no: ObjectSeqNo) -> Result<(), Error> {
        let data = serde_json::to_vec(&manifest).unwrap();
        match self.object_store.put_if_match(MANIFEST_PATH, &data, seq_no) {
            Ok(PutResponse { seq_no }) => {
                *self.cache.lock().unwrap() = Some(CachedManifest {
                    manifest: manifest.clone(),
                    seq_no,
                });
                Ok(())
            }
            Err(Error::PutIfMatchConflict) => match self.object_store.get(MANIFEST_PATH) {
                Ok(GetResponse { seq_no, data }) => {
                    let manifest: Manifest = serde_json::from_slice(&data).unwrap();
                    *self.cache.lock().unwrap() = Some(CachedManifest {
                        manifest: manifest.clone(),
                        seq_no,
                    });
                    Ok(())
                }
                Err(Error::ObjectDoesNotExist) => {
                    match self.object_store.put_if_absent(MANIFEST_PATH, &data) {
                        Ok(PutResponse { seq_no }) => {
                            *self.cache.lock().unwrap() = Some(CachedManifest {
                                manifest: manifest.clone(),
                                seq_no,
                            });
                            Ok(())
                        }
                        Err(Error::PutIfAbsentConflict) => Err(Error::PutIfMatchConflict),
                        Err(e) => Err(e),
                    }
                }
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        }
    }
}

trait ObjectStore {
    fn put(&self, path: &str, data: &[u8]) -> Result<PutResponse, Error>;

    fn put_if_absent(&self, path: &str, data: &[u8]) -> Result<PutResponse, Error>;

    fn put_if_match(
        &self,
        path: &str,
        data: &[u8],
        seq_no: ObjectSeqNo,
    ) -> Result<PutResponse, Error>;

    fn get(&self, path: &str) -> Result<GetResponse, Error>;

    fn delete(&self, path: &str) -> Result<(), Error>;
}

#[derive(Debug)]
struct PutResponse {
    seq_no: ObjectSeqNo,
}

#[derive(Debug)]
struct GetResponse {
    seq_no: ObjectSeqNo,
    data: Vec<u8>,
}

#[derive(Default)]
struct InMemoryObjectStore {
    data: RwLock<BTreeMap<String, InMemoryObject>>,
}

struct InMemoryObject {
    seq_no: ObjectSeqNo,
    data: Vec<u8>,
}

impl ObjectStore for InMemoryObjectStore {
    fn put(&self, path: &str, data: &[u8]) -> Result<PutResponse, Error> {
        let mut write_lock = self.data.write().unwrap();
        match write_lock.get_mut(path) {
            Some(obj) => {
                obj.seq_no.inc();
                obj.data = data.to_vec();
                Ok(PutResponse { seq_no: obj.seq_no })
            }
            None => {
                write_lock.insert(
                    path.to_string(),
                    InMemoryObject {
                        seq_no: ObjectSeqNo(0),
                        data: data.to_vec(),
                    },
                );
                Ok(PutResponse {
                    seq_no: ObjectSeqNo(0),
                })
            }
        }
    }

    fn put_if_absent(&self, path: &str, data: &[u8]) -> Result<PutResponse, Error> {
        let mut write_lock = self.data.write().unwrap();
        match write_lock.get_mut(path) {
            None => {
                write_lock.insert(
                    path.to_string(),
                    InMemoryObject {
                        seq_no: ObjectSeqNo(0),
                        data: data.to_vec(),
                    },
                );
                Ok(PutResponse {
                    seq_no: ObjectSeqNo(0),
                })
            }
            Some(_) => Err(Error::PutIfAbsentConflict),
        }
    }

    fn put_if_match(
        &self,
        path: &str,
        data: &[u8],
        seq_no: ObjectSeqNo,
    ) -> Result<PutResponse, Error> {
        let mut write_lock = self.data.write().unwrap();
        match write_lock.get_mut(path) {
            Some(obj) if obj.seq_no == seq_no => {
                obj.seq_no.inc();
                obj.data = data.to_vec();
                Ok(PutResponse { seq_no: obj.seq_no })
            }
            _ => Err(Error::PutIfMatchConflict),
        }
    }

    fn get(&self, path: &str) -> Result<GetResponse, Error> {
        let read_lock = self.data.read().unwrap();
        match read_lock.get(path) {
            Some(obj) => Ok(GetResponse {
                seq_no: obj.seq_no,
                data: obj.data.to_vec(),
            }),
            None => Err(Error::ObjectDoesNotExist),
        }
    }

    fn delete(&self, path: &str) -> Result<(), Error> {
        let mut write_lock = self.data.write().unwrap();
        match write_lock.remove(path) {
            Some(_) => Ok(()),
            None => Err(Error::ObjectDoesNotExist),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum Error {
    IdNotFound,
    PutIfMatchConflict,
    PutIfAbsentConflict,
    ObjectDoesNotExist,
    WalNotEligibleForCompaction,
    LsmL0NotEligibleForCompaction,
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "key";

    #[test]
    fn simple_e2e() {
        let db = SimpleDb::default();

        db.put(KEY, "v1").unwrap();
        let value = db.get(KEY).unwrap().unwrap();
        assert_eq!(value, "v1".to_string());

        db.put(KEY, "v2").unwrap();
        let value = db.get(KEY).unwrap().unwrap();
        assert_eq!(value, "v2".to_string());

        db.delete(KEY).unwrap();

        assert!(db.get(KEY).unwrap().is_none());
    }

    #[test]
    fn wal_put() {
        let wal = Wal::default();

        wal.put(&WalRequest::put(KEY, "v1")).unwrap();
        let CachedManifest { manifest, .. } = wal.manifest_cache.get();
        assert_eq!(manifest.wal.seq_no, WalSeqNo(1));
        assert_eq!(manifest.wal.segments.len(), 1);

        wal.put(&WalRequest::put(KEY, "v2")).unwrap();
        let CachedManifest { manifest, .. } = wal.manifest_cache.get();
        assert_eq!(manifest.wal.seq_no, WalSeqNo(2));
        assert_eq!(manifest.wal.segments.len(), 2);

        let materialized = wal.materialize(WalSeqNo(0));
        assert_eq!(
            materialized.get(KEY).unwrap(),
            &LsmValue::Value("v2".to_string())
        );
    }

    #[test]
    fn wal_delete() {
        let wal = Wal::default();

        wal.put(&WalRequest::put(KEY, "v1")).unwrap();
        let CachedManifest { manifest, .. } = wal.manifest_cache.get();
        assert_eq!(manifest.wal.seq_no, WalSeqNo(1));
        assert_eq!(manifest.wal.segments.len(), 1);

        wal.put(&WalRequest::delete(KEY)).unwrap();
        let CachedManifest { manifest, .. } = wal.manifest_cache.get();
        assert_eq!(manifest.wal.seq_no, WalSeqNo(2));
        assert_eq!(manifest.wal.segments.len(), 2);

        let materialized = wal.materialize(WalSeqNo(0));
        assert_eq!(materialized.get(KEY).unwrap(), &LsmValue::Tombstone);
    }

    #[test]
    fn compact_wal() {
        let compactor = Compactor::default();

        for i in 0..10 {
            compactor
                .wal
                .put(&WalRequest::put(KEY, &format!("v{i}")))
                .unwrap();
        }

        compactor.compact_wal().unwrap();

        let CachedManifest { manifest, .. } = compactor.manifest_cache.get();
        assert_eq!(manifest.wal.seq_no, manifest.lsm.seq_no);
        assert_eq!(manifest.lsm.l0.len(), 1);

        for WalSegment { path } in manifest.wal.segments.values() {
            assert_eq!(
                compactor.object_store.get(path).unwrap_err(),
                Error::ObjectDoesNotExist
            );
        }
    }

    #[test]
    fn compact_l0_to_l1() {
        let compactor = Compactor::default();

        for i in 0..10 {
            for j in 0..10 {
                compactor
                    .wal
                    .put(&WalRequest::put(KEY, &format!("v_{i}_{j}")))
                    .unwrap();
            }
            compactor.compact_wal().unwrap();
        }

        compactor.compact_l0_to_l1().unwrap();

        let CachedManifest { manifest, .. } = compactor.manifest_cache.get();
        assert_eq!(manifest.wal.seq_no, manifest.lsm.seq_no);
        assert_eq!(manifest.lsm.l0.len(), 0);
        assert_eq!(manifest.lsm.l1.len(), 1);

        for WalSegment { path } in manifest.wal.segments.values() {
            assert_eq!(
                compactor.object_store.get(path).unwrap_err(),
                Error::ObjectDoesNotExist
            );
        }
    }

    #[test]
    fn executor_freshness() {
        let compactor = Compactor::default();

        for i in 0..10 {
            compactor
                .wal
                .put(&WalRequest::put(KEY, &format!("v{i}")))
                .unwrap();
        }

        compactor.compact_wal().unwrap();

        compactor.wal.put(&WalRequest::put(KEY, "vnew")).unwrap();

        let CachedManifest { manifest, .. } = compactor.manifest_cache.get();
        assert_eq!(manifest.wal.seq_no, WalSeqNo(11));
        assert_eq!(manifest.lsm.seq_no, WalSeqNo(10));

        let executor = Executor {
            manifest_cache: compactor.manifest_cache.clone(),
            object_store: compactor.object_store.clone(),
        };

        let vfresh = executor.get_fresh_data_from_wal(&manifest, KEY).unwrap();
        assert_eq!(
            vfresh,
            Some(FreshData::Upsert {
                value: "vnew".to_string()
            })
        );
    }
}

#[cfg(test)]
mod proptests {
    use std::collections::HashMap;

    use proptest::prelude::*;
    use proptest::test_runner::TestCaseError;

    use super::*;

    const KEY_CARDINALITY: usize = 128;

    #[derive(Debug, Clone)]
    enum Op {
        Put(String, String),
        Delete(String),
        Get(String),
        Compact,
    }

    // Full keyspace is large; each test run picks a small "hot" subset, and
    // each phase confines its writes to a sub-band of that subset and ends in
    // enough compacts to flush WAL→L0 (and possibly L0→L1). Consecutive phases
    // can target disjoint sub-bands, so L0→L1 compactions can produce L1 slabs
    // with non-overlapping key ranges.
    fn all_keys() -> Vec<String> {
        (0..KEY_CARDINALITY).map(|i| format!("k{i:03}")).collect()
    }

    // A "burst" is 10–14 puts confined to `band`, followed by one Compact.
    // Each burst is guaranteed to trigger WAL→L0 (threshold is 10 writes), so
    // it deterministically produces exactly one L0 segment whose [min, max]
    // lies inside `band`.
    fn burst_strategy(band: Vec<String>) -> impl Strategy<Value = Vec<Op>> {
        let put = (proptest::sample::select(band.clone()), "[a-z0-9]{0,8}")
            .prop_map(|(k, v)| Op::Put(k, v));
        proptest::collection::vec(put, 10..15).prop_map(|mut ops| {
            ops.push(Op::Compact);
            ops
        })
    }

    // A phase picks a small contiguous window of the full keyspace and emits
    // 10–14 bursts confined to that window. 10 bursts ⇒ 10 L0 segments ⇒
    // L0→L1 fires *within* the phase, so the resulting L1 slab's range is
    // bounded by the phase's window. Consecutive phases pick independent
    // windows, so disjoint L1 slabs are reachable.
    fn phase_strategy() -> impl Strategy<Value = Vec<Op>> {
        let all = all_keys();
        let max_anchor = KEY_CARDINALITY - 4;
        (0..max_anchor, 1usize..4usize).prop_flat_map(move |(anchor, width)| {
            let band: Vec<String> = all[anchor..anchor + width].to_vec();
            proptest::collection::vec(burst_strategy(band), 10..15)
                .prop_map(|bursts| bursts.into_iter().flatten().collect())
        })
    }

    fn ops_strategy() -> impl Strategy<Value = Vec<Op>> {
        proptest::collection::vec(phase_strategy(), 1..30)
            .prop_map(|phases| phases.into_iter().flatten().collect())
    }

    fn check_oracle(ops: Vec<Op>) -> Result<(), TestCaseError> {
        let db = SimpleDb::default();
        let mut oracle: HashMap<String, String> = HashMap::new();
        for op in ops {
            match op {
                Op::Put(k, v) => {
                    db.put(&k, &v).unwrap();
                    oracle.insert(k, v);
                }
                Op::Delete(k) => {
                    db.delete(&k).unwrap();
                    oracle.remove(&k);
                }
                Op::Get(k) => {
                    let got = db.get(&k).unwrap();
                    let expected = oracle.get(&k).cloned();
                    prop_assert_eq!(got, expected, "mismatch for key {}", k);
                }
                Op::Compact => match db.compactor.compact() {
                    Ok(())
                    | Err(Error::WalNotEligibleForCompaction)
                    | Err(Error::LsmL0NotEligibleForCompaction) => {}
                    Err(e) => {
                        return Err(TestCaseError::fail(format!("compact failed: {e:?}")));
                    }
                },
            }
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn db_matches_oracle(ops in ops_strategy()) {
            check_oracle(ops)?;
        }
    }
}
