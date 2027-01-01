//! User blocking/privacy of [`Telegram`]: `messages.block` / `messages.unblock`.
//!
//! Split out of `client.rs` following the [`crate::admin`] precedent — another
//! `impl` block on the same type.
//!
//! TL shapes verified against the vendored grammers generated sources:
//! `messages.block#2e4f1dcd {id: InputPeer, my_stories_from: flags.0?true} = Bool`
//! and `messages.unblock#bea65d50 {id: InputPeer, my_stories_from: flags.0?true} = Bool`.
//! Both take an `InputPeer` (built from the chat's `PeerRef` via `.into()`, the
//! same trick `client.rs:set_typing` already uses) and return `Bool` on success.

use anyhow::{Context, Result};
use grammers_session::types::PeerRef;

use super::client::Telegram;

impl Telegram {
    /// Blocks (`blocked = true`) or unblocks (`blocked = false`) the user behind `peer_ref`.
    pub async fn set_blocked(&self, peer_ref: &PeerRef, blocked: bool) -> Result<()> {
        let peer = (*peer_ref).into();
        if blocked {
            self.client()
                .invoke(&grammers_client::tl::functions::contacts::Block {
                    id: peer,
                    my_stories_from: false,
                })
                .await
                .context("blocking user")?;
        } else {
            self.client()
                .invoke(&grammers_client::tl::functions::contacts::Unblock {
                    id: peer,
                    my_stories_from: false,
                })
                .await
                .context("unblocking user")?;
        }
        Ok(())
    }
}