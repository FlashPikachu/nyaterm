use super::invalid;
use nyaterm_core::cloud_sync::{CloudSyncRemote, remote_path};
use nyaterm_core::sync_schema::{FIXED_CLOUD_SYNC_SCOPE, SyncValues};
use nyaterm_core::{CloudSyncError, CloudSyncSettings, LocalCloudSyncOptions};
use nyaterm_store::StoreBlockingClient;
use nyaterm_store::sync_selection::SelectedReplica;
use nyaterm_sync::engine::{ReplicaSnapshot, SyncReplica, digest};
use nyaterm_sync::extensions::{ExtensionPublication, WRITERS_PREFIX, parse_path};
use nyaterm_sync::protocol::{PublicationId, PublishedReplica};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Mutex, OnceLock};
use uuid::Uuid;

const MAX_VERIFIED_OBJECTS: usize = 4096;
const MAX_VERIFIED_OBJECT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Default)]
struct VerifiedObjectCache {
    entries: HashMap<(String, String), Vec<u8>>,
    order: VecDeque<(String, String)>,
    total_bytes: usize,
}

impl VerifiedObjectCache {
    fn get(&self, key: &(String, String)) -> Option<Vec<u8>> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: (String, String), bytes: Vec<u8>) {
        if bytes.len() > MAX_VERIFIED_OBJECT_BYTES || self.entries.contains_key(&key) {
            return;
        }
        while self.entries.len() >= MAX_VERIFIED_OBJECTS
            || self.total_bytes.saturating_add(bytes.len()) > MAX_VERIFIED_OBJECT_BYTES
        {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.len());
            }
        }
        self.total_bytes = self.total_bytes.saturating_add(bytes.len());
        self.order.push_back(key.clone());
        self.entries.insert(key, bytes);
    }
}

fn verified_object_cache() -> &'static Mutex<VerifiedObjectCache> {
    static CACHE: OnceLock<Mutex<VerifiedObjectCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(VerifiedObjectCache::default()))
}

fn get_verified_object(relative: &str, hash: &str) -> Option<Vec<u8>> {
    verified_object_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&(relative.to_owned(), hash.to_owned()))
}

fn cache_verified_object(relative: &str, hash: &str, bytes: &[u8]) {
    verified_object_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert((relative.to_owned(), hash.to_owned()), bytes.to_vec());
}

pub(super) struct Sources {
    pub basic: Vec<ReplicaSnapshot>,
    pub extensions: Vec<ReplicaSnapshot>,
    pub signature: Vec<(String, String)>,
    pub legacy_inputs: Vec<String>,
}

pub(super) fn snippet(settings: &CloudSyncSettings) -> bool {
    matches!(settings.provider.as_str(), "github_gist" | "gitee_snippet")
}

pub(super) fn files(
    remote: &dyn CloudSyncRemote,
    options: &LocalCloudSyncOptions,
    settings: &CloudSyncSettings,
    extensions: bool,
) -> Result<Vec<String>, CloudSyncError> {
    let prefix = if extensions {
        WRITERS_PREFIX
    } else {
        "sync/v5/writers/"
    };
    if snippet(settings) {
        return remote.list_sync_files(&remote_path(&options.remote_root, prefix));
    }
    let registry = if extensions {
        "sync/extensions/v1/registry"
    } else {
        "sync/v5/registry"
    };
    let mut files = Vec::new();
    for entry in remote.list_sync_files(&remote_path(&options.remote_root, registry))? {
        let filename = entry.rsplit('/').next().ok_or_else(invalid)?;
        let writer = Uuid::parse_str(filename.strip_suffix(".bin").ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        if writer.is_nil()
            || filename != format!("{writer}.bin")
            || remote.read_if_exists(&entry)?.as_deref() != Some(writer.as_bytes().as_slice())
        {
            return Err(invalid());
        }
        files.extend(remote.list_sync_files(&remote_path(
            &options.remote_root,
            &format!("{prefix}{writer}"),
        ))?);
        if files.len() > 20_000 {
            return Err(invalid());
        }
    }
    Ok(files)
}

pub(super) fn read(
    store: &StoreBlockingClient,
    settings: &CloudSyncSettings,
    options: &LocalCloudSyncOptions,
    remote: &dyn CloudSyncRemote,
    local: &mut SelectedReplica,
) -> Result<Sources, CloudSyncError> {
    let mut result = Sources {
        basic: Vec::new(),
        extensions: Vec::new(),
        signature: Vec::new(),
        legacy_inputs: Vec::new(),
    };
    let wants_basic = nyaterm_core::sync_schema::selection::CloudSyncCategory::ALL
        .into_iter()
        .any(|category| category.default_enabled() && settings.selection.enabled(category));
    if wants_basic {
        for raw in nyaterm_core::cloud_sync::read_legacy_sync_branches(store, remote, options)? {
            let hash = raw.source_payload_hash().to_owned();
            result.legacy_inputs.push(hash.clone());
            result
                .signature
                .push((format!("legacy/{hash}"), hash.clone()));
            if !local.legacy_inputs.contains_key(&hash) {
                let current = nyaterm_core::portable_snapshot::project_fixed_sync_entities(&raw)?;
                let mut replica = SyncReplica::new(Uuid::new_v4());
                if let Some(clock) = &raw.meta.sync_clock {
                    for (parent, previous) in &local.legacy_clocks {
                        if clock == previous || clock.strictly_dominates(previous) {
                            replica
                                .merge(local.legacy_inputs.get(parent).ok_or_else(invalid)?)
                                .map_err(|_| invalid())?;
                        }
                    }
                }
                let baseline = replica
                    .materialize(&SyncValues::new(), &FIXED_CLOUD_SYNC_SCOPE)
                    .map_err(|_| invalid())?;
                replica
                    .capture(&baseline, &current, &FIXED_CLOUD_SYNC_SCOPE)
                    .map_err(|_| invalid())?;
                local.legacy_inputs.insert(
                    hash.clone(),
                    replica.fixed_snapshot().map_err(|_| invalid())?,
                );
                if let Some(clock) = raw.meta.sync_clock {
                    local.legacy_clocks.insert(hash.clone(), clock);
                }
            }
            result.basic.push(local.legacy_inputs[&hash].clone());
        }
    }
    let mut identities = BTreeMap::new();
    for extensions in [false, true] {
        if (extensions && !settings.selection.has_extensions())
            || (!extensions && (!wants_basic || snippet(settings)))
        {
            continue;
        }
        let listed_entries: BTreeSet<String> = files(remote, options, settings, extensions)?
            .into_iter()
            .collect();
        let mut entries = listed_entries.clone();
        // A process can die after writing bytes but before registering its
        // writer. Our durable pending ticket supplies that missing discovery.
        for (path, pending) in &local.pending {
            if pending.extensions == extensions
                && nyaterm_core::sync_schema::selection::CloudSyncCategory::ALL
                    .into_iter()
                    .filter(|category| category.default_enabled() != extensions)
                    .all(|category| {
                        !pending.selection.enabled(category) || settings.selection.enabled(category)
                    })
            {
                entries.insert(remote_path(&options.remote_root, path));
            }
        }
        if entries.len() > 20_000 {
            return Err(invalid());
        }
        for entry in entries {
            let relative = entry
                .strip_prefix(&format!("{}/", options.remote_root.trim_matches('/')))
                .unwrap_or(&entry);
            let id = if extensions {
                parse_path(relative)
            } else {
                PublicationId::parse(relative)
            }
            .ok_or_else(invalid)?;
            if identities
                .insert((extensions, id.writer, id.sequence), id.hash.clone())
                .is_some_and(|hash| hash != id.hash)
            {
                return Err(invalid());
            }
            let listed_on_remote = listed_entries.contains(&entry);
            let bytes = if let Some(cached) =
                listed_on_remote.then(|| get_verified_object(relative, &id.hash)).flatten()
            {
                cached
            } else {
                let Some(bytes) = remote.read_if_exists(&entry)? else {
                    if local.pending.contains_key(relative) {
                        continue;
                    }
                    return Err(CloudSyncError::StaleRemoteRevision);
                };
                if !id.verifies(&bytes) {
                    if local.pending.get(relative).is_some_and(|pending| {
                        pending.pending.id == id && id.verifies(&pending.pending.bytes)
                    }) {
                        continue;
                    }
                    return Err(invalid());
                }
                cache_verified_object(relative, &id.hash, &bytes);
                bytes
            };
            result.signature.push((relative.into(), digest(&bytes)));
            if extensions {
                let publication = ExtensionPublication::open(
                    &id,
                    &bytes,
                    options.master_password.expose_secret(),
                )
                .map_err(|_| invalid())?;
                for (version, object) in publication.secret_objects {
                    if local
                        .secret_objects
                        .get(&version)
                        .is_some_and(|previous| previous.reference != object.reference)
                    {
                        return Err(invalid());
                    }
                    local.secret_objects.entry(version).or_insert(object);
                }
                result.extensions.push(publication.replica);
            } else {
                let publication = PublishedReplica::open_fixed(
                    &id,
                    &bytes,
                    options.master_password.expose_secret(),
                )
                .map_err(publication_error)?;
                result.basic.push(publication.replica);
            }
        }
    }
    result.signature.sort();
    result.legacy_inputs.sort();
    Ok(result)
}

fn publication_error(error: nyaterm_sync::protocol::PublicationError) -> CloudSyncError {
    match error {
        nyaterm_sync::protocol::PublicationError::Invalid => invalid(),
        nyaterm_sync::protocol::PublicationError::Encryption(error) => error.into(),
    }
}

#[cfg(test)]
mod publication_error_tests {
    use super::{
        MAX_VERIFIED_OBJECT_BYTES, VerifiedObjectCache, invalid, publication_error,
    };
    use nyaterm_core::{CloudSyncError, PortableSnapshotError};
    use nyaterm_sync::protocol::PublicationError;

    #[test]
    fn publication_errors_preserve_the_branch_message_and_typed_snapshot_failure() {
        assert_eq!(
            publication_error(PublicationError::Invalid).to_string(),
            invalid().to_string()
        );
        let error = publication_error(PublicationError::Encryption(
            PortableSnapshotError::LocalReplicaPayloadTooLarge { limit_bytes: 123 },
        ));
        assert!(matches!(
            error,
            CloudSyncError::PortableSnapshot(PortableSnapshotError::LocalReplicaPayloadTooLarge {
                limit_bytes: 123
            })
        ));
    }

    #[test]
    fn verified_object_cache_keys_by_path_and_hash_and_bounds_memory() {
        let mut cache = VerifiedObjectCache::default();
        let key_a = ("sync/v5/writers/w/1-aaa.bin".to_owned(), "aaa".to_owned());
        let key_b = ("sync/v5/writers/w/1-bbb.bin".to_owned(), "bbb".to_owned());
        cache.insert(key_a.clone(), b"payload-a".to_vec());
        cache.insert(key_b.clone(), b"payload-b".to_vec());
        assert_eq!(cache.get(&key_a).as_deref(), Some(b"payload-a".as_slice()));
        assert_eq!(cache.get(&key_b).as_deref(), Some(b"payload-b".as_slice()));
        assert!(
            cache
                .get(&("sync/v5/writers/w/1-aaa.bin".to_owned(), "other".to_owned()))
                .is_none()
        );

        // Oversized single objects are ignored instead of wiping the cache.
        cache.insert(
            ("sync/v5/writers/w/2-huge.bin".to_owned(), "huge".to_owned()),
            vec![0u8; MAX_VERIFIED_OBJECT_BYTES + 1],
        );
        assert_eq!(cache.get(&key_a).as_deref(), Some(b"payload-a".as_slice()));
    }
}
