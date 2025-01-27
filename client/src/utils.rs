use rust_roveri_api::SessionId;
use rust_roveri_api::FragmentId;
use wg_2024::packet::Ack;

pub fn get_fragment_id(ack: Ack, session_id: SessionId) -> FragmentId {
    (session_id, ack.fragment_index)
}

pub fn div_up(a: usize, b: usize) -> usize {
    (a + (b - 1)) / b
}
