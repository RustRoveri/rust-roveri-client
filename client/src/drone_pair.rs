use crossbeam_channel::Sender;
use std::mem::take;
use wg_2024::network::NodeId;
use wg_2024::packet::Packet;

pub struct DronePair {
    drones: [Option<(NodeId, Sender<Packet>)>; 2],
}

impl DronePair {
    /// Creates a new `DronePair` instance.
    ///
    /// # Returns
    ///
    /// A new `DronePair` instance with no drones.
    pub fn new() -> Self {
        DronePair {
            drones: [None, None],
        }
    }

    /// Inserts a drone into the pair.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the drone to be inserted.
    /// * `sender` - The `Sender` for sending packets to the drone.
    ///
    /// # Returns
    ///
    /// A `Result` indicating success or an error message if the drone could not be inserted.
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
            [None, None] => {
                self.drones[0] = Some((id, sender));
                Ok(())
            }
            [None, Some(_)] => panic!("Unexpected: DronePair is in an inconsistent state"),
        }
    }

    /// Removes a drone from the pair.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the drone to be removed.
    ///
    /// # Returns
    ///
    /// A `Result` indicating success or an error message if the drone could not be found.
    pub fn remove_drone(&mut self, id: NodeId) -> Result<(), String> {
        match &self.drones {
            [Some((n, _)), _] if *n == id => {
                self.drones[0] = take(&mut self.drones[1]);
                Ok(())
            }
            [_, Some((n, _))] if *n == id => {
                self.drones[1] = None;
                Ok(())
            }
            _ => Err(format!("Could not find drone with id {}", id)),
        }
    }

    /// Gets the sender for the specified drone.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the drone.
    ///
    /// # Returns
    ///
    /// An `Option` containing a reference to the `Sender` if the drone is found, otherwise `None`.
    pub fn get_drone(&self, id: NodeId) -> Option<&Sender<Packet>> {
        match &self.drones {
            [Some((n, sender)), _] if *n == id => Some(sender),
            [_, Some((n, sender))] if *n == id => Some(sender),
            _ => None,
        }
    }

    /// Gets the sender for the first drone in the pair.
    ///
    /// # Returns
    ///
    /// An `Option` containing a reference to the `Sender` if the first drone is present, otherwise `None`.
    pub fn get_first(&self) -> Option<&Sender<Packet>> {
        match &self.drones {
            [Some((_, sender)), _] => Some(sender),
            _ => None,
        }
    }

    /// Gets the sender for the second drone in the pair.
    ///
    /// # Returns
    ///
    /// An `Option` containing a reference to the `Sender` if the second drone is present, otherwise `None`.
    pub fn get_second(&self) -> Option<&Sender<Packet>> {
        match &self.drones {
            [_, Some((_, sender))] => Some(sender),
            _ => None,
        }
    }
}
