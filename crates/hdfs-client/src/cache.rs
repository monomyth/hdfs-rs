//! Centralized cache management RPCs (cache pools and cache directives).
//! Port of the Hadoop 3.5.0 client calls used by `hdfs cacheadmin`.

use hdfs_proto::vendor::hadoop::hdfs::{
    AddCacheDirectiveRequestProto, AddCacheDirectiveResponseProto, AddCachePoolRequestProto,
    AddCachePoolResponseProto, CacheDirectiveInfoExpirationProto, CacheDirectiveInfoProto,
    CachePoolInfoProto, ListCacheDirectivesRequestProto, ListCacheDirectivesResponseProto,
    ListCachePoolsRequestProto, ListCachePoolsResponseProto, ModifyCacheDirectiveRequestProto,
    ModifyCacheDirectiveResponseProto, ModifyCachePoolRequestProto, ModifyCachePoolResponseProto,
    RemoveCacheDirectiveRequestProto, RemoveCacheDirectiveResponseProto,
    RemoveCachePoolRequestProto, RemoveCachePoolResponseProto,
};
use hdfs_proto::HdfsError;

use crate::rpc::{request, Names, Rpc};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CachePoolInfo {
    pub name: Option<String>,
    pub owner: Option<String>,
    pub group: Option<String>,
    pub mode: Option<i32>,
    pub limit: Option<i64>,
    pub max_relative_expiry: Option<i64>,
    pub default_replication: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CachePoolStats {
    pub bytes_needed: i64,
    pub bytes_cached: i64,
    pub bytes_overlimit: i64,
    pub files_needed: i64,
    pub files_cached: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheDirectiveInfo {
    pub id: Option<i64>,
    pub path: Option<String>,
    pub replication: Option<u32>,
    pub pool: Option<String>,
    /// (millis, is_relative)
    pub expiration: Option<(i64, bool)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheDirectiveStats {
    pub bytes_needed: i64,
    pub bytes_cached: i64,
    pub files_needed: i64,
    pub files_cached: i64,
    pub has_expired: bool,
}

fn pool_proto(info: &CachePoolInfo) -> CachePoolInfoProto {
    CachePoolInfoProto {
        pool_name: info.name.clone(),
        owner_name: info.owner.clone(),
        group_name: info.group.clone(),
        mode: info.mode,
        limit: info.limit,
        max_relative_expiry: info.max_relative_expiry,
        default_replication: info.default_replication,
    }
}

fn pool_info(proto: CachePoolInfoProto) -> CachePoolInfo {
    CachePoolInfo {
        name: proto.pool_name,
        owner: proto.owner_name,
        group: proto.group_name,
        mode: proto.mode,
        limit: proto.limit,
        max_relative_expiry: proto.max_relative_expiry,
        default_replication: proto.default_replication,
    }
}

fn directive_proto(info: &CacheDirectiveInfo) -> CacheDirectiveInfoProto {
    CacheDirectiveInfoProto {
        id: info.id,
        path: info.path.clone(),
        replication: info.replication,
        pool: info.pool.clone(),
        expiration: info.expiration.map(|(millis, is_relative)| {
            CacheDirectiveInfoExpirationProto {
                millis,
                is_relative,
            }
        }),
    }
}

fn directive_info(proto: CacheDirectiveInfoProto) -> CacheDirectiveInfo {
    CacheDirectiveInfo {
        id: proto.id,
        path: proto.path,
        replication: proto.replication,
        pool: proto.pool,
        expiration: proto.expiration.map(|e| (e.millis, e.is_relative)),
    }
}

pub fn add_cache_pool<R: Rpc>(
    names: &mut Names<'_, R>,
    info: &CachePoolInfo,
) -> Result<(), HdfsError> {
    let _: AddCachePoolResponseProto = request(
        names,
        "addCachePool",
        &AddCachePoolRequestProto {
            info: pool_proto(info),
        },
    )?;
    Ok(())
}

pub fn modify_cache_pool<R: Rpc>(
    names: &mut Names<'_, R>,
    info: &CachePoolInfo,
) -> Result<(), HdfsError> {
    let _: ModifyCachePoolResponseProto = request(
        names,
        "modifyCachePool",
        &ModifyCachePoolRequestProto {
            info: pool_proto(info),
        },
    )?;
    Ok(())
}

pub fn remove_cache_pool<R: Rpc>(names: &mut Names<'_, R>, name: &str) -> Result<(), HdfsError> {
    let _: RemoveCachePoolResponseProto = request(
        names,
        "removeCachePool",
        &RemoveCachePoolRequestProto {
            pool_name: name.to_string(),
        },
    )?;
    Ok(())
}

/// All cache pools, following batches while the server reports more.
pub fn list_cache_pools<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<Vec<(CachePoolInfo, CachePoolStats)>, HdfsError> {
    let mut out = Vec::new();
    let mut prev = String::new();
    loop {
        let response: ListCachePoolsResponseProto = request(
            names,
            "listCachePools",
            &ListCachePoolsRequestProto {
                prev_pool_name: prev.clone(),
            },
        )?;
        let last = response
            .entries
            .last()
            .and_then(|e| e.info.pool_name.clone());
        for entry in response.entries {
            out.push((
                pool_info(entry.info),
                CachePoolStats {
                    bytes_needed: entry.stats.bytes_needed,
                    bytes_cached: entry.stats.bytes_cached,
                    bytes_overlimit: entry.stats.bytes_overlimit,
                    files_needed: entry.stats.files_needed,
                    files_cached: entry.stats.files_cached,
                },
            ));
        }
        match (response.has_more, last) {
            (true, Some(name)) => prev = name,
            _ => return Ok(out),
        }
    }
}

pub fn add_cache_directive<R: Rpc>(
    names: &mut Names<'_, R>,
    info: &CacheDirectiveInfo,
    force: bool,
) -> Result<i64, HdfsError> {
    let response: AddCacheDirectiveResponseProto = request(
        names,
        "addCacheDirective",
        &AddCacheDirectiveRequestProto {
            info: directive_proto(info),
            cache_flags: force.then_some(1),
        },
    )?;
    Ok(response.id)
}

pub fn modify_cache_directive<R: Rpc>(
    names: &mut Names<'_, R>,
    info: &CacheDirectiveInfo,
    force: bool,
) -> Result<(), HdfsError> {
    let _: ModifyCacheDirectiveResponseProto = request(
        names,
        "modifyCacheDirective",
        &ModifyCacheDirectiveRequestProto {
            info: directive_proto(info),
            cache_flags: force.then_some(1),
        },
    )?;
    Ok(())
}

pub fn remove_cache_directive<R: Rpc>(names: &mut Names<'_, R>, id: i64) -> Result<(), HdfsError> {
    let _: RemoveCacheDirectiveResponseProto = request(
        names,
        "removeCacheDirective",
        &RemoveCacheDirectiveRequestProto { id },
    )?;
    Ok(())
}

pub fn list_cache_directives<R: Rpc>(
    names: &mut Names<'_, R>,
    filter: &CacheDirectiveInfo,
) -> Result<Vec<(CacheDirectiveInfo, CacheDirectiveStats)>, HdfsError> {
    let mut out = Vec::new();
    let mut prev = 0i64;
    loop {
        let response: ListCacheDirectivesResponseProto = request(
            names,
            "listCacheDirectives",
            &ListCacheDirectivesRequestProto {
                prev_id: prev,
                filter: directive_proto(filter),
            },
        )?;
        let last = response.elements.last().and_then(|e| e.info.id);
        for entry in response.elements {
            out.push((
                directive_info(entry.info),
                CacheDirectiveStats {
                    bytes_needed: entry.stats.bytes_needed,
                    bytes_cached: entry.stats.bytes_cached,
                    files_needed: entry.stats.files_needed,
                    files_cached: entry.stats.files_cached,
                    has_expired: entry.stats.has_expired,
                },
            ));
        }
        match (response.has_more, last) {
            (true, Some(id)) => prev = id,
            _ => return Ok(out),
        }
    }
}
