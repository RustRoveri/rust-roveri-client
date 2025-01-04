use crossbeam_channel::{select_biased, Receiver, Sender};
use log::info;
use queues::CircularBuffer;
use queues::IsQueue;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::{FloodId, FragmentId, SessionId};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
};

use crate::assembler::Assembler;
use crate::drone_pair::DronePair;
use crate::topology::Topology;

pub struct BrowserClient {
    client: Client,
}

impl BrowserClient {
    pub fn run(&mut self) {
        client.run();
    }
}
