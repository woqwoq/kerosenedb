use merkle_search_tree::{
    diff::{OwnedPageRange, PageRange},
    digest::PageDigest,
};

use crate::droplet::transport_types::anti_entropy_digest_internal_response::RpcMstPage;

// TODO: Migrate to TryFrom
impl From<RpcMstPage> for OwnedPageRange<Box<[u8]>> {
    fn from(value: RpcMstPage) -> Self {
        let hash: [u8; 16] = value.hash.try_into().unwrap();

        Self::new(
            value.key_start_bound.into_boxed_slice(),
            value.key_end_bound.into_boxed_slice(),
            PageDigest::new(hash),
        )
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
