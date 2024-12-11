use crossbeam_channel::{select_biased, unbounded, Receiver, Sender};
use log::info;
use std::thread;
// use rust_roveri::RustRoveri;
//use std::cell::RefCell;
use queues::IsQueue;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::mem::take;
//use std::rc::Rc;
//use wg_2024::drone::Drone;
use queues::CircularBuffer;
use rust_roveri::RustRoveri;
use std::collections::BTreeSet;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
};

pub struct DronePair {
    drones: [Option<(NodeId, Sender<Packet>)>; 2],
    index: u8,
}

impl DronePair {
    pub fn new() -> Self {
        DronePair {
            index: 0,
            drones: [None, None],
        }
    }

    pub fn insert_drone(&mut self, id: NodeId, sender: Sender<Packet>) {
        if self.index < 2 {
            self.drones[self.index as usize] = Some((id, sender));
            self.index += 1;
        } else {
            panic!("Cannot add more than 2 drones");
        }
    }

    pub fn get_drone(&self, id: NodeId) -> Option<&Sender<Packet>> {
        match &self.drones {
            [Some((n, sender)), _] if *n == id => Some(sender),
            [_, Some((n, sender))] if *n == id => Some(sender),
            _ => None,
        }
    }

    pub fn contains_drone(&self, id: NodeId) -> bool {
        match &self.drones {
            [Some((n, _)), _] | [_, Some((n, _))] if *n == id => true,
            _ => false,
        }
    }

    pub fn get_other_drone(&self, id: NodeId) -> Option<&Sender<Packet>> {
        match &self.drones {
            [Some((id_1, sender_1)), Some((id_2, sender_2))] => {
                if *id_1 == id {
                    Some(sender_2)
                } else if *id_2 == id {
                    Some(sender_1)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    pub fn remove_drone(&mut self, id: NodeId) {
        match &self.drones {
            [Some((n, _)), _] if *n == id => self.drones[0] = take(&mut self.drones[1]),
            [_, Some((n, _))] if *n == id => self.drones[1] = None,
            _ => {}
        }
    }

    pub fn send_to_first(&self, packet: Packet) -> Result<(), &str> {
        if let Some((id, sender)) = &self.drones[0] {
            if sender.send(packet).is_err() {
                Err("Channel to first neighbor is closed")
            } else {
                Ok(())
            }
        } else {
            Err("Client has no first neighbor")
        }
    }
}
