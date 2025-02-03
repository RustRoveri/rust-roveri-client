use rust_roveri_api::FragmentId;
use rust_roveri_api::SessionId;
use wg_2024::packet::Ack;

pub fn get_fragment_id(ack: Ack, session_id: SessionId) -> FragmentId {
    (session_id, ack.fragment_index)
}
