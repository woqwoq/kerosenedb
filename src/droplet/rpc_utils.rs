use merkle_search_tree::{
    diff::{DiffRange, OwnedPageRange, PageRange, PageRangeSnapshot, diff},
    digest::PageDigest,
};

use crate::{
    droplet::transport_types::{
        AntiEntropyDigestInternalResponse, anti_entropy_digest_internal_response::RpcMstPage,
        anti_entropy_range_scan_internal_request::RpcScanRange,
    },
    error::RpcDecodeError,
};

// Intermediate format between internal implementation of coordinator::anti_entropy_digest_internal
// and the wire AntiEntropyDigestInternalResponse
#[derive(Debug, PartialEq)]
pub struct AntiEntropyDigest {
    pub root_hash: Box<[u8]>,
    pub page_ranges: PageRangeSnapshot<Box<[u8]>>,
}

impl AntiEntropyDigest {
    pub fn new(root_hash: Vec<u8>, page_ranges: Vec<PageRange<Box<[u8]>>>) -> Self {
        Self {
            root_hash: root_hash.into_boxed_slice(),
            page_ranges: page_ranges.into_iter().map(OwnedPageRange::from).collect(),
        }
    }

    pub fn diff<'a, 'b: 'a>(
        &'b self,
        other: &'a AntiEntropyDigest,
    ) -> Option<Vec<DiffRange<'a, Box<[u8]>>>> {
        if self.root_hash == other.root_hash {
            return None;
        }

        Some(diff(self.page_ranges.iter(), other.page_ranges.iter()))
    }
}

impl TryFrom<AntiEntropyDigestInternalResponse> for AntiEntropyDigest {
    type Error = RpcDecodeError;

    fn try_from(value: AntiEntropyDigestInternalResponse) -> Result<Self, Self::Error> {
        Ok(Self {
            root_hash: value.root_hash.into_boxed_slice(),
            page_ranges: value
                .pages
                .into_iter()
                .map(OwnedPageRange::try_from)
                .collect::<Result<PageRangeSnapshot<_>, RpcDecodeError>>()?,
        })
    }
}

impl From<AntiEntropyDigest> for AntiEntropyDigestInternalResponse {
    fn from(value: AntiEntropyDigest) -> Self {
        Self {
            root_hash: value.root_hash.into_vec(),
            pages: value.page_ranges.iter().map(RpcMstPage::from).collect(),
        }
    }
}

impl TryFrom<RpcMstPage> for OwnedPageRange<Box<[u8]>> {
    type Error = RpcDecodeError;

    fn try_from(value: RpcMstPage) -> Result<Self, Self::Error> {
        Ok(Self::new(
            value.key_start_bound.into_boxed_slice(),
            value.key_end_bound.into_boxed_slice(),
            PageDigest::new(
                value
                    .hash
                    .try_into()
                    .map_err(|_| RpcDecodeError::UnexpectedHashLength)?,
            ),
        ))
    }
}

// TODO: We don't need to allocate here
impl<'a> From<PageRange<'a, Box<[u8]>>> for RpcMstPage {
    fn from(value: PageRange<'a, Box<[u8]>>) -> Self {
        Self {
            key_start_bound: value.start().to_vec(),
            key_end_bound: value.end().to_vec(),
            hash: value.hash().as_bytes().to_vec(),
        }
    }
}

impl<'a> From<DiffRange<'a, Box<[u8]>>> for RpcScanRange {
    fn from(value: DiffRange<'a, Box<[u8]>>) -> Self {
        Self {
            key_start_bound: value.start().to_vec(),
            key_end_bound: value.end().to_vec(),
        }
    }
}
