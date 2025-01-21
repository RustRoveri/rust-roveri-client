use crossbeam_channel::Sender;
use std::mem::take;
use wg_2024::network::NodeId;
use wg_2024::packet::Packet;

pub struct DronePair {
    drones: [Option<(NodeId, Sender<Packet>)>; 2],
}

impl DronePair {
    pub fn new() -> Self {
        DronePair {
            drones: [None, None],
        }
    }

    pub fn insert_drone(&mut self, id: NodeId, sender: Sender<Packet>) -> Result<(), String> {
        match &self.drones {
            [Some(_), Some(_)] => Err("Cannot add more than two drones".to_string()),
            [Some((n, _)), None] => {
                if *n == id {
                    Err(format!("A drone with id {} already exists", id))
                } else {
                    self.drones[1] = Some((id, sender));
                    Ok(())
                }
            }
            [None, None] => Ok(self.drones[0] = Some((id, sender))),
            [None, Some(_)] => panic!("DronePair is in an unexpected state"),
        }
    }

    pub fn remove_drone(&mut self, id: NodeId) -> Result<(), String> {
        match &self.drones {
            [Some((n, _)), _] if *n == id => Ok(self.drones[0] = take(&mut self.drones[1])),
            [_, Some((n, _))] if *n == id => Ok(self.drones[1] = None),
            _ => Err(format!("Could not find drone with id {}", id)),
        }
    }

    pub fn get_drone(&self, id: NodeId) -> Option<&Sender<Packet>> {
        match &self.drones {
            [Some((n, sender)), _] if *n == id => Some(sender),
            [_, Some((n, sender))] if *n == id => Some(sender),
            _ => None,
        }
    }

    pub fn get_first(&self) -> Option<&Sender<Packet>> {
        match &self.drones {
            [Some((_, sender)), _] => Some(sender),
            _ => None,
        }
    }

    pub fn get_second(&self) -> Option<&Sender<Packet>> {
        match &self.drones {
            [_, Some((_, sender))] => Some(sender),
            _ => None,
        }
    }

    pub fn contains_drone(&self, id: NodeId) -> bool {
        matches!(&self.drones, [Some((n, _)), _] | [_, Some((n, _))] if *n == id)
    }

    pub fn send_to_drones(&self, packet: Packet) -> Result<(), &str> {
        match &self.drones {
            [Some((_, sender_1)), Some((_, sender_2))] => {
                let _ = sender_1.send(packet.clone());
                let _ = sender_2.send(packet);
                Ok(())
            }
            [Some((_, sender)), None] => {
                let _ = sender.send(packet);
                Ok(())
            }
            [None, Some(_)] => panic!("DronePair is in an unexpected state"),
            [None, None] => Err("Client does not have neighbors"),
        }
    }
}
