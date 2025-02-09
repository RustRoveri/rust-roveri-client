use rust_roveri_api::FragmentId;
use rust_roveri_api::SessionId;
use wg_2024::packet::Ack;

/// Generates a `FragmentId` from an `Ack` and a `SessionId`.
///
/// # Arguments
///
/// * `ack` - The `Ack` packet containing the fragment index.
/// * `session_id` - The `SessionId` associated with the fragment.
///
/// # Returns
///
/// A `FragmentId` tuple containing the `SessionId` and the fragment index from the `Ack`.
pub fn get_fragment_id(ack: Ack, session_id: SessionId) -> FragmentId {
    (session_id, ack.fragment_index)
}
