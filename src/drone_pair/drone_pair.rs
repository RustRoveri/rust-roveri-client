use crossbeam_channel::Sender;
// use rust_roveri::RustRoveri;
//use std::cell::RefCell;
use std::mem::take;
//use std::rc::Rc;
//use wg_2024::drone::Drone;
use wg_2024::network::NodeId;
use wg_2024::packet::Packet;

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
        matches!(&self.drones, [Some((n, _)), _] | [_, Some((n, _))] if *n == id)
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

    pub fn send_to_drones(&self, packet: Packet) -> Result<(), &str> {
        match &self.drones {
            [Some((_, sender_1)), Some((_, sender_2))] => {
                let _ = sender_1.send(packet.clone());
                let _ = sender_2.send(packet);
                Ok(())
            },
            [Some((_, sender)), None] => {
                let _ = sender.send(packet);
                Ok(())
            }
            [None, Some((_, sender))] => {
                let _ = sender.send(packet);
                Ok(())
            }
            [None, None] => Err("Client does not have neighbors")
        }
    }
}
