use crate::client::Client;
use crossbeam_channel::{select_biased, Receiver, Sender};
use log::info;
use queues::CircularBuffer;
use queues::IsQueue;
use rust_roveri_api::{ClientCommand, FloodId, FragmentId, FragmentIndex, SessionId};
use std::collections::hash_map::Entry;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::thread::JoinHandle;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

struct BrowserClient {
    text_servers: BTreeSet<NodeId>,
    media_servers: BTreeSet<NodeId>,
    client: Arc<Mutex<Client>>,
    client_handle: JoinHandle<()>,
}

impl BrowserClient {
    fn new(mut client: Client) -> Self {
        let client = Arc::new(Mutex::new(client));
        Self {
            text_servers: BTreeSet::new(),
            media_servers: BTreeSet::new(),
            client: client.clone(),
            client_handle: { thread::spawn(move || client.lock().unwrap().run()) },
        }
    }

    fn find_text_servers(&mut self) {
        //self.client.lock()
    }
}
