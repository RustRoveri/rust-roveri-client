use crossbeam_channel::{select_biased, Receiver, Sender};
use log::info;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ClientEvent;
use rust_roveri_api::FragmentIndex;
use rust_roveri_api::{ClientGuiMessage, GuiClientMessage};
use rust_roveri_api::{FloodId, FragmentId, SessionId};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

use crate::assembler::Assembler;
use crate::drone_pair::DronePair;
use crate::topology::Topology;
use crate::utils::get_fragment_id;

// Generally a failing fragment takes (ATTEMPTS_LIMIT * FLOOD_DURATION) ms
// before being dropped
const ATTEMPTS_LIMIT: usize = 10;
const FLOOD_DURATION: Duration = Duration::from_millis(100);

#[derive(Clone, Debug)]
struct FragmentAttempt {
    dst: NodeId,
    session_id: SessionId,
    fragment: Fragment,
    attempts: usize,
}

pub struct Client {
    id: NodeId,
    flood_id: FloodId,
    should_terminate: bool,
    topology: Topology,

    // Interfaces
    drones: DronePair,
    packet_receiver: Receiver<Packet>,
    command_receiver: Receiver<ClientCommand>,
    event_sender: Sender<ClientEvent>,
    message_receiver: Receiver<GuiClientMessage>,
    message_sender: Sender<ClientGuiMessage>,

    // Fragments
    fragments_pend: VecDeque<FragmentAttempt>,
    fragments_sent: HashMap<FragmentId, FragmentAttempt>,
    assemblers: HashMap<SessionId, Assembler>,
    session_id: SessionId,
}

impl Client {
    /// Creates a new `Client` instance.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the client.
    /// * `packet_receiver` - A `Receiver` for receiving packets.
    /// * `command_receiver` - A `Receiver` for receiving commands.
    /// * `event_sender` - A `Sender` for sending events.
    /// * `message_receiver` - A `Receiver` for receiving messages from the GUI.
    /// * `message_sender` - A `Sender` for sending messages to the GUI.
    ///
    /// # Returns
    ///
    /// A new `Client` instance.
    pub fn new(
        id: NodeId,
        packet_receiver: Receiver<Packet>,
        command_receiver: Receiver<ClientCommand>,
        event_sender: Sender<ClientEvent>,
        message_receiver: Receiver<GuiClientMessage>,
        message_sender: Sender<ClientGuiMessage>,
    ) -> Self {
        Self {
            id,
            flood_id: 0,
            should_terminate: false,
            topology: Topology::new(id),
            drones: DronePair::new(),
            packet_receiver,
            command_receiver,
            event_sender,
            message_receiver,
            message_sender,
            fragments_pend: VecDeque::new(),
            fragments_sent: HashMap::new(),
            assemblers: HashMap::new(),
            session_id: 0,
        }
    }

    /// Runs the client, processing incoming commands, packets, and messages.
    pub fn run(&mut self) {
        while !self.should_terminate {
            select_biased!(
                // Priority 0: commands received from the controller
                recv(self.command_receiver) -> command => {
                    if let Ok(command) = command {
                        self.handle_command(command);
                    }
                }

                // Priority 1: packets received from neighbors
                recv(self.packet_receiver) -> packet => {
                    if let Ok(packet) = packet {
                        self.handle_packet(packet);
                    }
                }

                // Priority 2: commands received from the client GUI
                recv(self.message_receiver) -> message => {
                    if let Ok(message) = message {
                        self.handle_message(message);
                    }
                }

                // Priority 3: packets that are waiting to be sent
                default => {
                    if let Some(attempt) = self.fragments_pend.pop_front() {
                        self.handle_attempt(attempt);
                    }
                }
            );
        }
    }

    /// Handles a message received from the GUI.
    ///
    /// # Arguments
    ///
    /// * `message` - The `GuiClientMessage` to be handled.
    fn handle_message(&mut self, message: GuiClientMessage) {
        match message {
            GuiClientMessage::Message { dst, data } => self.send_message(dst, data),
            GuiClientMessage::CancelRequest => {
                self.fragments_pend.clear();
                self.fragments_sent.clear();
                self.assemblers.clear();
            }
        }
    }

    /// Handles an attempt to send a fragment.
    ///
    /// # Arguments
    ///
    /// * `attempt` - The `FragmentAttempt` to be handled.
    fn handle_attempt(&mut self, attempt: FragmentAttempt) {
        self.fragments_sent.insert(
            (attempt.session_id, attempt.fragment.fragment_index),
            attempt.clone(),
        );
        self.send_fragment(
            attempt.fragment,
            attempt.dst,
            attempt.session_id,
            attempt.attempts,
        );
    }

    /// Handles a command received from the controller.
    ///
    /// # Arguments
    ///
    /// * `command` - The `ClientCommand` to be handled.
    fn handle_command(&mut self, command: ClientCommand) {
        match command {
            ClientCommand::AddDrone(id, sender) => self.add_drone(id, sender),
            ClientCommand::RemoveDrone(id) => self.remove_drone(id),
            ClientCommand::Crash => {
                println!("[CLIENT {}] Crashing...", self.id);
                self.should_terminate = true;
            }
        }
    }

    /// Adds a drone to the client's topology.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the drone to be added.
    /// * `sender` - The `Sender` for sending packets to the drone.
    fn add_drone(&mut self, id: NodeId, sender: Sender<Packet>) {
        if let Err(error) = self.drones.insert_drone(id, sender) {
            if self.event_sender.send(ClientEvent::Error(error)).is_err() {
                log::error!("Could not send Error event to controller",);
            }
        } else {
            self.topology
                .insert_edge((self.id, NodeType::Client), (id, NodeType::Drone));
        }
    }

    /// Removes a drone from the client's topology.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the drone to be removed.
    fn remove_drone(&mut self, id: NodeId) {
        if let Err(error) = self.drones.remove_drone(id) {
            if self.event_sender.send(ClientEvent::Error(error)).is_err() {
                log::error!("Could not send Error event to controller",);
            }
        } else {
            self.topology.remove_edge(self.id, id);
        }
    }

    /// Handles a packet received from a neighbor.
    ///
    /// # Arguments
    ///
    /// * `packet` - The `Packet` to be handled.
    fn handle_packet(&mut self, packet: Packet) {
        match packet.pack_type {
            PacketType::MsgFragment(fragment) => {
                self.handle_fragment(fragment, packet.routing_header, packet.session_id)
            }
            PacketType::FloodRequest(req) => self.begin_flood_response(req, packet.session_id),
            PacketType::FloodResponse(res) => self.handle_flood_response(res),
            PacketType::Ack(ack) => self.handle_ack(ack, packet.routing_header, packet.session_id),
            PacketType::Nack(nack) => {
                self.handle_nack(nack, packet.routing_header, packet.session_id)
            }
        }
    }

    /// Handles a fragment received from a neighbor.
    ///
    /// # Arguments
    ///
    /// * `fragment` - The `Fragment` to be handled.
    /// * `header` - The `SourceRoutingHeader` of the packet containing the fragment.
    /// * `session_id` - The `SessionId` of the packet containing the fragment.
    fn handle_fragment(
        &mut self,
        fragment: Fragment,
        header: SourceRoutingHeader,
        session_id: SessionId,
    ) {
        println!("[CLIENT {}] Received fragment {}", self.id, fragment);

        // Decrease dropcounts for the route used by the server
        self.topology.decrease_dropcounts(&header.hops);

        // Check to see if the assembler is complete
        if let Some(&sender) = header.hops.first() {
            // Send ack to the fragment sender
            self.send_ack(fragment.fragment_index, header, session_id);

            let is_complete = match self.assemblers.entry(session_id) {
                Entry::Occupied(occupied) => {
                    let assembler = occupied.into_mut();
                    if let Err(error) = assembler.insert_fragment(fragment) {
                        log::error!("{}", error);
                    }
                    assembler.is_complete()
                }
                Entry::Vacant(vacant) => {
                    let result = fragment.fragment_index == 0 && fragment.total_n_fragments == 1;
                    if let Some(assembler) = Assembler::new(fragment) {
                        vacant.insert(assembler);
                    } else {
                        log::error!("Malformed fragment (ignored)");
                    }
                    result
                }
            };

            // If the assembler is complete assemble the message
            if is_complete {
                let message: Vec<u8> = match self.assemblers.remove(&session_id) {
                    Some(result) => result.into(),
                    None => panic!(
                        "Unexpected: assembler does not contain session id {}",
                        session_id
                    ),
                };
                let message = ClientGuiMessage::Message {
                    src: sender,
                    data: message,
                };
                if self.message_sender.send(message).is_err() {
                    log::error!("Could not send message to Gui");
                }
            }
        } else {
            log::error!("Hops vector of the received fragment is empty");
        }
    }

    /// Sends an acknowledgment (ACK) packet for a received fragment.
    ///
    /// # Arguments
    ///
    /// * `fragment_index` - The index of the fragment being acknowledged.
    /// * `header` - The `SourceRoutingHeader` of the packet containing the fragment.
    /// * `session_id` - The `SessionId` of the packet containing the fragment.
    fn send_ack(
        &mut self,
        fragment_index: FragmentIndex,
        header: SourceRoutingHeader,
        session_id: SessionId,
    ) {
        let ack = Ack { fragment_index };

        let routing_header = SourceRoutingHeader {
            hop_index: 1,
            hops: header.hops.into_iter().rev().collect(),
        };

        let ack_packet = Packet {
            routing_header,
            session_id,
            pack_type: PacketType::Ack(ack),
        };

        if let Some(&next) = ack_packet.routing_header.hops.get(1) {
            self.send_packet_to_drone(ack_packet, next);
        }
    }

    /// Handles a flood response received from a neighbor.
    ///
    /// # Arguments
    ///
    /// * `res` - The `FloodResponse` to be handled.
    fn handle_flood_response(&mut self, res: FloodResponse) {
        res.path_trace
            .iter()
            .zip(res.path_trace.iter().skip(1))
            .for_each(|(u, v)| {
                self.topology.insert_edge(*u, *v);
            });
    }

    /// Handles a NACK received from a neighbor.
    ///
    /// # Arguments
    ///
    /// * `nack` - The `Nack` to be handled.
    /// * `header` - The `SourceRoutingHeader` of the packet containing the NACK.
    /// * `session_id` - The `SessionId` of the packet containing the NACK.
    fn handle_nack(&mut self, nack: Nack, header: SourceRoutingHeader, session_id: SessionId) {
        match nack.nack_type {
            NackType::ErrorInRouting(_) => {
                info!("Client received ErrorInRouting (malformed packet may have been created)");
                // Client's fault in the routing algorithm or topology changed.
                // We must update the knowledge of the topology.
                // This also clears the dropcount and the poisoned.
                self.begin_flood_request();
            }

            NackType::DestinationIsDrone => {
                info!(
                    "Client received DestinationIsDrone (malformed packet may have been created)"
                );
                // Client's fault in the routing algorithm or topology changed.
                // We must update the knowledge of the topology.
                // This also clears the dropcount and the poisoned.
                self.begin_flood_request();
            }

            NackType::Dropped => {
                info!("Client received Dropped (high pdr drone found");
                // A drone dropped the packet due to the packet drop rate.
                // We update the drop count for the interested drone.
                if let Some(&first) = header.hops.first() {
                    self.topology.increase_dropcount(first);
                } else {
                    log::error!("Client received Dropped with an empty header");
                }
            }

            NackType::UnexpectedRecipient(id) => {
                info!(
                    "Client received UnexpectedRecipient (drone may have failed to forward packet)"
                );
                // A faulty drone forwarded a packet to an unwanted neighbor.
                // We therefore make it so the faulty drone doesn't forward
                // the packet to the same unwanted neighbor (adding the unwanted
                // neighbor to the poisoned set)
                self.topology.increase_dropcount(id);
            }
        }

        if let Some(attempt) = self
            .fragments_sent
            .remove(&(session_id, nack.fragment_index))
        {
            self.fragments_pend.push_back(attempt);
        } else {
            log::error!(
                "Could not find attempt ({}, {})",
                session_id,
                nack.fragment_index
            );
        }
    }

    /// Handles an ACK received from a neighbor.
    ///
    /// # Arguments
    ///
    /// * `ack` - The `Ack` to be handled.
    /// * `header` - The `SourceRoutingHeader` of the packet containing the ACK.
    /// * `session_id` - The `SessionId` of the packet containing the ACK.
    fn handle_ack(&mut self, ack: Ack, header: SourceRoutingHeader, session_id: SessionId) {
        self.topology.decrease_dropcounts(&header.hops);

        // Remove acknowledged fragment from cache
        let fragment_id = get_fragment_id(ack, session_id);
        if self.fragments_sent.remove(&fragment_id).is_none() {
            log::info!("Could not find acknowledged fragment");
        }
    }

    /// Sends a fragment to a destination.
    ///
    /// # Arguments
    ///
    /// * `fragment` - The `Fragment` to be sent.
    /// * `dst` - The `NodeId` of the destination.
    /// * `session_id` - The `SessionId` of the packet containing the fragment.
    /// * `attempts` - The number of attempts made to send the fragment.
    fn send_fragment(
        &mut self,
        fragment: Fragment,
        dst: NodeId,
        session_id: SessionId,
        attempts: usize,
    ) {
        if let Some(hops) = self.topology.dijkstra(self.id, dst) {
            let routing_header = SourceRoutingHeader { hop_index: 1, hops };

            let pack_type = PacketType::MsgFragment(fragment);
            let packet = Packet {
                routing_header,
                pack_type,
                session_id,
            };

            let Some(&next_id) = packet.routing_header.hops.get(1) else {
                panic!("Unexpected: destination is client");
            };

            self.send_packet_to_drone(packet, next_id);
        } else if attempts < ATTEMPTS_LIMIT {
            // We should increment the attempt only when the routing fails.
            // Since this means that the destination is either unexistent or
            // it's not a server.
            self.fragments_pend.push_back(FragmentAttempt {
                dst,
                session_id,
                fragment,
                attempts: attempts + 1,
            });
            self.begin_flood_request();
        } else if self
            .message_sender
            .send(ClientGuiMessage::DestinationNotFound)
            .is_err()
        {
            log::error!("Could not send message to Gui");
        }
    }

    /// Begins a flood request to update the topology.
    fn begin_flood_request(&mut self) {
        if let Some(first) = self.drones.get_first() {
            self.send_packet_to_sender(self.get_flood_request(), first);
            self.flood_id += 1;
        }
        if let Some(second) = self.drones.get_second() {
            self.send_packet_to_sender(self.get_flood_request(), second);
            self.flood_id += 1;
        }
        self.topology.clear();
        thread::sleep(FLOOD_DURATION);
    }

    /// Creates a flood request packet.
    ///
    /// # Returns
    ///
    /// A `Packet` containing the flood request.
    fn get_flood_request(&self) -> Packet {
        let routing_header = SourceRoutingHeader {
            hop_index: 0,
            hops: Vec::new(),
        };

        let flood_req = FloodRequest {
            flood_id: self.flood_id,
            initiator_id: self.id,
            path_trace: vec![(self.id, NodeType::Client)],
        };

        Packet {
            routing_header,
            session_id: 0,
            pack_type: PacketType::FloodRequest(flood_req),
        }
    }

    /// Begins a flood response to a received flood request.
    ///
    /// # Arguments
    ///
    /// * `req` - The `FloodRequest` to be responded to.
    /// * `session_id` - The `SessionId` of the packet containing the flood request.
    fn begin_flood_response(&self, req: FloodRequest, session_id: SessionId) {
        let flood_res = FloodResponse {
            flood_id: req.flood_id,
            path_trace: {
                let mut trace = req.path_trace;
                trace.push((self.id, NodeType::Client));
                trace
            },
        };

        let flood_res_packet = Packet {
            routing_header: SourceRoutingHeader {
                hop_index: 1,
                hops: flood_res
                    .path_trace
                    .iter()
                    .map(|(id, _)| *id)
                    .rev()
                    .collect(),
            },
            pack_type: PacketType::FloodResponse(flood_res),
            session_id,
        };

        match flood_res_packet.routing_header.hops.get(1) {
            Some(next_id) => match self.drones.get_drone(*next_id) {
                Some(next) => self.send_packet_to_sender(flood_res_packet, next),
                None => log::error!(
                    "Could not send FloodResponse, drone {} is not a neighbor",
                    next_id
                ),
            },
            None => log::error!("Could not build FloodResponse, FloodRequest is empty"),
        }
    }

    /// Sends a packet to a drone.
    ///
    /// # Arguments
    ///
    /// * `packet` - The `Packet` to be sent.
    /// * `id` - The `NodeId` of the drone to send the packet to.
    fn send_packet_to_drone(&self, packet: Packet, id: NodeId) {
        if let Some(sender) = self.drones.get_drone(id) {
            self.send_packet_to_sender(packet, sender);
        } else {
            log::error!("Could not find neighbor with id {}", id);
        }
    }

    /// Sends a packet to a sender.
    ///
    /// # Arguments
    ///
    /// * `packet` - The `Packet` to be sent.
    /// * `sender` - The `Sender` to send the packet to.
    fn send_packet_to_sender(&self, packet: Packet, sender: &Sender<Packet>) {
        if sender.send(packet.clone()).is_ok() {
            self.send_client_event(ClientEvent::PacketSent(packet));
        } else {
            log::error!("Failed to send packet");
        }
    }

    /// Sends a client event to the controller.
    ///
    /// # Arguments
    ///
    /// * `event` - The `ClientEvent` to be sent.
    fn send_client_event(&self, event: ClientEvent) {
        if self.event_sender.send(event).is_err() {
            log::error!("The controller is disconnected");
        }
    }

    /// Sends a message to a destination.
    ///
    /// # Arguments
    ///
    /// * `dst` - The `NodeId` of the destination.
    /// * `data` - The message data as a `Vec<u8>`.
    fn send_message(&mut self, dst: NodeId, data: Vec<u8>) {
        if dst == self.id
            && self
                .message_sender
                .send(ClientGuiMessage::DestinationIsClient)
                .is_err()
        {
            log::error!("Could not send message to Gui");
        }

        let total_n_fragments = data.len().div_ceil(FRAGMENT_DSIZE) as u64;
        data.chunks(FRAGMENT_DSIZE)
            .enumerate()
            .map(|(index, data)| {
                let mut fragment = Fragment {
                    fragment_index: index as u64,
                    total_n_fragments,
                    length: data.len() as u8,
                    data: [0; FRAGMENT_DSIZE],
                };
                fragment.data[0..data.len()].copy_from_slice(data);
                FragmentAttempt {
                    dst,
                    session_id: self.session_id,
                    fragment,
                    attempts: 0,
                }
            })
            .for_each(|attempt| {
                self.fragments_pend.push_back(attempt);
            });
        self.session_id = self.session_id.wrapping_add(1);
    }
}

#[cfg(test)]
mod tests {
    use crate::client::Client;
    use crossbeam_channel::unbounded;
    use postcard::{from_bytes, to_allocvec};
    use rust_roveri::RustRoveri;
    use rust_roveri_api::ChatRequest;
    use rust_roveri_api::ChatResponse;
    use rust_roveri_api::ClientCommand;
    use rust_roveri_api::ClientEvent;
    use rust_roveri_api::ClientGuiMessage;
    use rust_roveri_api::ContentRequest;
    use rust_roveri_api::ContentResponse;
    use rust_roveri_api::GuiClientMessage;
    use rust_roveri_api::Request;
    use rust_roveri_api::Response;
    use rust_roveri_api::ServerCommand;
    use rust_roveri_api::ServerEvent;
    use rust_roveri_api::ServerType;
    use server::Server;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::thread;
    use std::time::Duration;
    use wg_2024::controller::DroneCommand;
    use wg_2024::controller::DroneEvent;
    use wg_2024::drone::Drone;
    use wg_2024::network::NodeId;
    use wg_2024::packet::{NodeType, Packet, PacketType};

    #[test]
    fn test_begin_flood_request_1() {
        // Topology:
        //          --- d2
        //         /
        // c --- d1
        //         \
        //          --- d3

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;
        const PDR: f32 = 0.9;

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (_command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();
        let (_message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, _message_receiver_rx) = unbounded();
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();
        let packet_send_1 = HashMap::new();

        // Spawn drone 1
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR,
        );
        let handle_1 = thread::spawn(move || drone_1.run());

        // Create drone 2 channels
        let (controller_send_tx_2, _controller_send_rx_2) = unbounded::<DroneEvent>();
        let (controller_recv_tx_2, controller_recv_rx_2) = unbounded::<DroneCommand>();
        let (packet_recv_tx_2, packet_recv_rx_2) = unbounded::<Packet>();
        let packet_send_2 = HashMap::new();

        // Spawn drone 2
        let mut drone_2 = RustRoveri::new(
            DRONE_2_ID,
            controller_send_tx_2,
            controller_recv_rx_2,
            packet_recv_rx_2,
            packet_send_2,
            PDR,
        );
        let handle_2 = thread::spawn(move || drone_2.run());

        // Create drone 3 channels
        let (controller_send_tx_3, _controller_send_rx_3) = unbounded::<DroneEvent>();
        let (controller_recv_tx_3, controller_recv_rx_3) = unbounded::<DroneCommand>();
        let (packet_recv_tx_3, packet_recv_rx_3) = unbounded::<Packet>();
        let packet_send_3 = HashMap::new();

        // Spawn drone 3
        let mut drone_3 = RustRoveri::new(
            DRONE_3_ID,
            controller_send_tx_3,
            controller_recv_rx_3,
            packet_recv_rx_3,
            packet_send_3,
            PDR,
        );
        let handle_3 = thread::spawn(move || drone_3.run());

        // Add senders to simulate the network
        // (client <- 1)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(CLIENT_ID, packet_recv_tx_client))
            .expect("Cannot add client to drone 1 neighbors");

        // (client -> 1)
        client.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());

        // (1 -> 2)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(DRONE_2_ID, packet_recv_tx_2))
            .expect("Cannot add drone 2 to drone 1 neighbors");

        // (2 -> 1)
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to drone 2 neighbors");

        // (1 -> 3)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(DRONE_3_ID, packet_recv_tx_3))
            .expect("Cannot add drone 3 to drone 1 neighbors");

        // (3 -> 1)
        controller_recv_tx_3
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to drone 3 neighbors");

        // Begin flood request
        client.begin_flood_request();

        // Assert
        let packet_1 = client
            .packet_receiver
            .recv()
            .expect("Client did not receive a packet");
        let packet_2 = client
            .packet_receiver
            .recv()
            .expect("Client did not receive a packet");

        client.handle_packet(packet_1.clone());
        client.handle_packet(packet_2.clone());

        if let (PacketType::FloodResponse(res_1), PacketType::FloodResponse(res_2)) =
            (packet_1.pack_type, packet_2.pack_type)
        {
            let vec_1 = [
                (CLIENT_ID, NodeType::Client),
                (DRONE_1_ID, NodeType::Drone),
                (DRONE_2_ID, NodeType::Drone),
            ];
            let vec_2 = [
                (CLIENT_ID, NodeType::Client),
                (DRONE_1_ID, NodeType::Drone),
                (DRONE_3_ID, NodeType::Drone),
            ];

            assert!(
                (res_1.path_trace == vec_1 && res_2.path_trace == vec_2)
                    || (res_1.path_trace == vec_2 && res_2.path_trace == vec_1)
            );
        }

        // Crash the drones
        thread::sleep(Duration::from_millis(100));
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        controller_recv_tx_2
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 2");
        controller_recv_tx_3
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 3");

        assert!(handle_1.join().is_ok(), "Drone 1 panicked");
        assert!(handle_2.join().is_ok(), "Drone 2 panicked");
        assert!(handle_3.join().is_ok(), "Drone 3 panicked");
    }

    #[test]
    fn test_begin_flood_request_2() {
        // Topology:
        //   ----- d1 -----
        //  /              \
        // c                s
        //  \              /
        //   -- d2 -- d3 --

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;
        const SERVER_ID: NodeId = 74;
        const PDR: f32 = 0.9;

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (_command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();
        let (_message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, _message_receiver_rx) = unbounded();
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );

        // Create server channels (for now a server is just a client)
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (_command_recv_tx_server, command_recv_rx_server) = unbounded::<ClientCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ClientEvent>();
        let (_message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, _message_receiver_rx) = unbounded();
        let mut server = Client::new(
            SERVER_ID,
            packet_recv_rx_server,
            command_recv_rx_server,
            event_send_tx_server,
            message_sender_rx,
            message_receiver_tx,
        );

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();
        let packet_send_1 = HashMap::new();

        // Spawn drone 1
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR,
        );
        let handle_1 = thread::spawn(move || drone_1.run());

        // Create drone 2 channels
        let (controller_send_tx_2, _controller_send_rx_2) = unbounded::<DroneEvent>();
        let (controller_recv_tx_2, controller_recv_rx_2) = unbounded::<DroneCommand>();
        let (packet_recv_tx_2, packet_recv_rx_2) = unbounded::<Packet>();
        let packet_send_2 = HashMap::new();

        // Spawn drone 2
        let mut drone_2 = RustRoveri::new(
            DRONE_2_ID,
            controller_send_tx_2,
            controller_recv_rx_2,
            packet_recv_rx_2,
            packet_send_2,
            PDR,
        );
        let handle_2 = thread::spawn(move || drone_2.run());

        // Create drone 3 channels
        let (controller_send_tx_3, _controller_send_rx_3) = unbounded::<DroneEvent>();
        let (controller_recv_tx_3, controller_recv_rx_3) = unbounded::<DroneCommand>();
        let (packet_recv_tx_3, packet_recv_rx_3) = unbounded::<Packet>();
        let packet_send_3 = HashMap::new();

        // Spawn drone 3
        let mut drone_3 = RustRoveri::new(
            DRONE_3_ID,
            controller_send_tx_3,
            controller_recv_rx_3,
            packet_recv_rx_3,
            packet_send_3,
            PDR,
        );
        let handle_3 = thread::spawn(move || drone_3.run());

        // Add senders to simulate the network
        // (client -> 1)
        client.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());

        // (client -> 2)
        client.add_drone(DRONE_2_ID, packet_recv_tx_2.clone());

        // (client <- 1)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add sender to drone 1 neighbors");

        // (client <- 2)
        controller_recv_tx_2
            .send(DroneCommand::AddSender(CLIENT_ID, packet_recv_tx_client))
            .expect("Cannot add sender to drone 2 neighbors");

        // (2 -> 3)
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_3_ID,
                packet_recv_tx_3.clone(),
            ))
            .expect("Cannot add drone 3 to drone 2 neighbors");

        // (2 <- 3)
        controller_recv_tx_3
            .send(DroneCommand::AddSender(DRONE_2_ID, packet_recv_tx_2))
            .expect("Cannot add drone 2 to drone 3 neighbors");

        // (1 -> server)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add drone 2 to drone 1 neighbors");

        // (1 <- server)
        server.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());

        // (3 -> server)
        controller_recv_tx_3
            .send(DroneCommand::AddSender(SERVER_ID, packet_recv_tx_server))
            .expect("Cannot add drone 2 to drone 3 neighbors");

        // (3 <- server)
        server.add_drone(DRONE_3_ID, packet_recv_tx_3.clone());

        // Begin flood request
        client.begin_flood_request();

        // Assert
        let packet_1 = server
            .packet_receiver
            .recv()
            .expect("Server did not receive a packet");
        let packet_2 = server
            .packet_receiver
            .recv()
            .expect("Server did not receive a packet");

        server.handle_packet(packet_1);
        server.handle_packet(packet_2);

        let packet_1 = client
            .packet_receiver
            .recv()
            .expect("Client did not receive a packet");
        let packet_2 = client
            .packet_receiver
            .recv()
            .expect("Client did not receive a packet");

        client.handle_packet(packet_1.clone());
        client.handle_packet(packet_2.clone());

        if let (PacketType::FloodResponse(res_1), PacketType::FloodResponse(res_2)) =
            (packet_1.pack_type, packet_2.pack_type)
        {
            let vec_1 = [
                (CLIENT_ID, NodeType::Client),
                (DRONE_1_ID, NodeType::Drone),
                (SERVER_ID, NodeType::Client),
            ];
            let vec_2 = [
                (CLIENT_ID, NodeType::Client),
                (DRONE_2_ID, NodeType::Drone),
                (DRONE_3_ID, NodeType::Drone),
                (SERVER_ID, NodeType::Client),
            ];

            assert!(
                (res_1.path_trace == vec_1 && res_2.path_trace == vec_2)
                    || (res_1.path_trace == vec_2 && res_2.path_trace == vec_1)
            );
        }

        // Crash the drones
        thread::sleep(Duration::from_millis(100));
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        controller_recv_tx_2
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 2");
        controller_recv_tx_3
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 3");

        assert!(handle_1.join().is_ok(), "Drone 1 panicked");
        assert!(handle_2.join().is_ok(), "Drone 2 panicked");
        assert!(handle_3.join().is_ok(), "Drone 3 panicked");
    }

    #[test]
    fn test_poisoned_1() {
        // Topology:
        //   ----- d1 -----
        //  /              \
        // c                s
        //  \              /
        //   -- d2 -- d3 --

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;
        const SERVER_ID: NodeId = 74;
        const PDR_1: f32 = 1.0;
        const PDR_2: f32 = 0.9;
        const PDR_3: f32 = 0.9;

        // Create browser
        let (message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, message_receiver_rx) = unbounded();

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create drone 2 channels
        let (controller_send_tx_2, _controller_send_rx_2) = unbounded::<DroneEvent>();
        let (controller_recv_tx_2, controller_recv_rx_2) = unbounded::<DroneCommand>();
        let (packet_recv_tx_2, packet_recv_rx_2) = unbounded::<Packet>();

        // Create drone 3 channels
        let (controller_send_tx_3, _controller_send_rx_3) = unbounded::<DroneEvent>();
        let (controller_recv_tx_3, controller_recv_rx_3) = unbounded::<DroneCommand>();
        let (packet_recv_tx_3, packet_recv_rx_3) = unbounded::<Packet>();

        // Create server channels
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ServerCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ServerEvent>();

        // Create client
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );
        let client_handle = thread::spawn(move || {
            client.run();
        });
        command_recv_tx_client
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client neighbors");
        command_recv_tx_client
            .send(ClientCommand::AddDrone(
                DRONE_2_ID,
                packet_recv_tx_2.clone(),
            ))
            .expect("Cannot add drone 2 to client neighbors");

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR_1,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add server to drone 1 neighbors");

        // Create drone 2
        let packet_send_2 = HashMap::new();
        let mut drone_2 = RustRoveri::new(
            DRONE_2_ID,
            controller_send_tx_2,
            controller_recv_rx_2,
            packet_recv_rx_2.clone(),
            packet_send_2,
            PDR_2,
        );
        let handle_2 = thread::spawn(move || drone_2.run());
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add client to drone 2 neighbors");
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_3_ID,
                packet_recv_tx_3.clone(),
            ))
            .expect("Cannot add drone 3 to drone 2 neighbors");

        // Create drone 3
        let packet_send_3 = HashMap::new();
        let mut drone_3 = RustRoveri::new(
            DRONE_3_ID,
            controller_send_tx_3,
            controller_recv_rx_3,
            packet_recv_rx_3.clone(),
            packet_send_3,
            PDR_3,
        );
        let handle_3 = thread::spawn(move || drone_3.run());
        controller_recv_tx_3
            .send(DroneCommand::AddSender(
                DRONE_2_ID,
                packet_recv_tx_2.clone(),
            ))
            .expect("Cannot add drone 2 to drone 3 neighbors");
        controller_recv_tx_3
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add server to drone 3 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            command_recv_rx_server,
            packet_recv_rx_server,
            event_send_tx_server,
            ServerType::ContentText,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to server neighbors");
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_3_ID,
                packet_recv_tx_3.clone(),
            ))
            .expect("Cannot add drone 3 to server neighbors");
        command_recv_tx_server
            .send(ServerCommand::SetMediaPath(PathBuf::from(".")))
            .expect("Could not set media path");

        // Send list request
        let request = Request::Content(ContentRequest::List);
        message_sender_tx
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // Receive list response
        let ClientGuiMessage::Message { src, data } = message_receiver_rx
            .recv()
            .expect("Client did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Content(ContentResponse::List(list))) => {
                assert!(!list.is_empty());
            }
            _ => panic!("Response is not a ContentResponse of List"),
        }

        // Crash nodes
        command_recv_tx_client
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client");
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        controller_recv_tx_2
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 2");
        controller_recv_tx_3
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 3");
        command_recv_tx_server
            .send(ServerCommand::Crash)
            .expect("Could not send Crash command to server");

        assert!(client_handle.join().is_ok());
        assert!(handle_1.join().is_ok());
        assert!(handle_2.join().is_ok());
        assert!(handle_3.join().is_ok());
        assert!(server_handle.join().is_ok());
    }

    #[test]
    fn test_poisoned_2() {
        // Topology:
        //          ----- d2 -----
        //         /              \
        // c --- d1                s
        //         \              /
        //          -- d3 -- d4 --

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;
        const DRONE_4_ID: NodeId = 74;
        const SERVER_ID: NodeId = 75;
        const PDR_1: f32 = 0.9;
        const PDR_2: f32 = 1.0;
        const PDR_3: f32 = 0.9;
        const PDR_4: f32 = 0.9;

        // Create browser
        let (message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, message_receiver_rx) = unbounded();

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create drone 2 channels
        let (controller_send_tx_2, _controller_send_rx_2) = unbounded::<DroneEvent>();
        let (controller_recv_tx_2, controller_recv_rx_2) = unbounded::<DroneCommand>();
        let (packet_recv_tx_2, packet_recv_rx_2) = unbounded::<Packet>();

        // Create drone 3 channels
        let (controller_send_tx_3, _controller_send_rx_3) = unbounded::<DroneEvent>();
        let (controller_recv_tx_3, controller_recv_rx_3) = unbounded::<DroneCommand>();
        let (packet_recv_tx_3, packet_recv_rx_3) = unbounded::<Packet>();

        // Create drone 4 channels
        let (controller_send_tx_4, _controller_send_rx_4) = unbounded::<DroneEvent>();
        let (controller_recv_tx_4, controller_recv_rx_4) = unbounded::<DroneCommand>();
        let (packet_recv_tx_4, packet_recv_rx_4) = unbounded::<Packet>();

        // Create server channels
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ServerCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ServerEvent>();

        // Create client
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );
        let client_handle = thread::spawn(move || {
            client.run();
        });
        command_recv_tx_client
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client neighbors");

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR_1,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                DRONE_2_ID,
                packet_recv_tx_2.clone(),
            ))
            .expect("Cannot add drone 2 to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                DRONE_3_ID,
                packet_recv_tx_3.clone(),
            ))
            .expect("Cannot add drone 3 to drone 1 neighbors");

        // Create drone 2
        let packet_send_2 = HashMap::new();
        let mut drone_2 = RustRoveri::new(
            DRONE_2_ID,
            controller_send_tx_2,
            controller_recv_rx_2,
            packet_recv_rx_2.clone(),
            packet_send_2,
            PDR_2,
        );
        let handle_2 = thread::spawn(move || drone_2.run());
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to drone 2 neighbors");
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add server to drone 2 neighbors");

        // Create drone 3
        let packet_send_3 = HashMap::new();
        let mut drone_3 = RustRoveri::new(
            DRONE_3_ID,
            controller_send_tx_3,
            controller_recv_rx_3,
            packet_recv_rx_3.clone(),
            packet_send_3,
            PDR_3,
        );
        let handle_3 = thread::spawn(move || drone_3.run());
        controller_recv_tx_3
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to drone 3 neighbors");
        controller_recv_tx_3
            .send(DroneCommand::AddSender(
                DRONE_4_ID,
                packet_recv_tx_4.clone(),
            ))
            .expect("Cannot add drone 4 to drone 3 neighbors");

        // Create drone 4
        let packet_send_4 = HashMap::new();
        let mut drone_4 = RustRoveri::new(
            DRONE_4_ID,
            controller_send_tx_4,
            controller_recv_rx_4,
            packet_recv_rx_4.clone(),
            packet_send_4,
            PDR_4,
        );
        let handle_4 = thread::spawn(move || drone_4.run());
        controller_recv_tx_4
            .send(DroneCommand::AddSender(
                DRONE_3_ID,
                packet_recv_tx_3.clone(),
            ))
            .expect("Cannot add drone 3 to drone 4 neighbors");
        controller_recv_tx_4
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add server to drone 4 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            command_recv_rx_server,
            packet_recv_rx_server,
            event_send_tx_server,
            ServerType::ContentText,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_2_ID,
                packet_recv_tx_2.clone(),
            ))
            .expect("Cannot add drone 2 to server neighbors");
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_4_ID,
                packet_recv_tx_4.clone(),
            ))
            .expect("Cannot add drone 4 to server neighbors");
        command_recv_tx_server
            .send(ServerCommand::SetMediaPath(PathBuf::from(".")))
            .expect("Could not set media path");

        // Send list request
        let request = Request::Content(ContentRequest::List);
        message_sender_tx
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // Receive list response
        let ClientGuiMessage::Message { src, data } = message_receiver_rx
            .recv()
            .expect("Client did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Content(ContentResponse::List(list))) => {
                assert!(!list.is_empty());
            }
            _ => panic!("Response is not a ContentResponse of List"),
        }

        // Crash nodes
        command_recv_tx_client
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client");
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        controller_recv_tx_2
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 2");
        controller_recv_tx_3
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 3");
        controller_recv_tx_4
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 4");
        command_recv_tx_server
            .send(ServerCommand::Crash)
            .expect("Could not send Crash command to server");

        assert!(client_handle.join().is_ok());
        assert!(handle_1.join().is_ok());
        assert!(handle_2.join().is_ok());
        assert!(handle_3.join().is_ok());
        assert!(handle_4.join().is_ok());
        assert!(server_handle.join().is_ok());
    }

    #[test]
    fn test_poisoned_3() {
        // Topology:
        //          ----- d2 -----
        //         /              \
        // c --- d1                d5 --- s
        //         \              /
        //          -- d3 -- d4 --

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;
        const DRONE_4_ID: NodeId = 74;
        const DRONE_5_ID: NodeId = 75;
        const SERVER_ID: NodeId = 76;
        const PDR_1: f32 = 0.9;
        const PDR_2: f32 = 1.0;
        const PDR_3: f32 = 0.9;
        const PDR_4: f32 = 0.9;
        const PDR_5: f32 = 0.9;

        // Create browser
        let (message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, message_receiver_rx) = unbounded();

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create drone 2 channels
        let (controller_send_tx_2, _controller_send_rx_2) = unbounded::<DroneEvent>();
        let (controller_recv_tx_2, controller_recv_rx_2) = unbounded::<DroneCommand>();
        let (packet_recv_tx_2, packet_recv_rx_2) = unbounded::<Packet>();

        // Create drone 3 channels
        let (controller_send_tx_3, _controller_send_rx_3) = unbounded::<DroneEvent>();
        let (controller_recv_tx_3, controller_recv_rx_3) = unbounded::<DroneCommand>();
        let (packet_recv_tx_3, packet_recv_rx_3) = unbounded::<Packet>();

        // Create drone 4 channels
        let (controller_send_tx_4, _controller_send_rx_4) = unbounded::<DroneEvent>();
        let (controller_recv_tx_4, controller_recv_rx_4) = unbounded::<DroneCommand>();
        let (packet_recv_tx_4, packet_recv_rx_4) = unbounded::<Packet>();

        // Create drone 5 channels
        let (controller_send_tx_5, _controller_send_rx_5) = unbounded::<DroneEvent>();
        let (controller_recv_tx_5, controller_recv_rx_5) = unbounded::<DroneCommand>();
        let (packet_recv_tx_5, packet_recv_rx_5) = unbounded::<Packet>();

        // Create server channels
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ServerCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ServerEvent>();

        // Create client
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );
        let client_handle = thread::spawn(move || {
            client.run();
        });
        command_recv_tx_client
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client neighbors");

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR_1,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                DRONE_2_ID,
                packet_recv_tx_2.clone(),
            ))
            .expect("Cannot add drone 2 to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                DRONE_3_ID,
                packet_recv_tx_3.clone(),
            ))
            .expect("Cannot add drone 3 to drone 1 neighbors");

        // Create drone 2
        let packet_send_2 = HashMap::new();
        let mut drone_2 = RustRoveri::new(
            DRONE_2_ID,
            controller_send_tx_2,
            controller_recv_rx_2,
            packet_recv_rx_2.clone(),
            packet_send_2,
            PDR_2,
        );
        let handle_2 = thread::spawn(move || drone_2.run());
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to drone 2 neighbors");
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_5_ID,
                packet_recv_tx_5.clone(),
            ))
            .expect("Cannot add drone 5 to drone 2 neighbors");

        // Create drone 3
        let packet_send_3 = HashMap::new();
        let mut drone_3 = RustRoveri::new(
            DRONE_3_ID,
            controller_send_tx_3,
            controller_recv_rx_3,
            packet_recv_rx_3.clone(),
            packet_send_3,
            PDR_3,
        );
        let handle_3 = thread::spawn(move || drone_3.run());
        controller_recv_tx_3
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to drone 3 neighbors");
        controller_recv_tx_3
            .send(DroneCommand::AddSender(
                DRONE_4_ID,
                packet_recv_tx_4.clone(),
            ))
            .expect("Cannot add drone 4 to drone 3 neighbors");

        // Create drone 4
        let packet_send_4 = HashMap::new();
        let mut drone_4 = RustRoveri::new(
            DRONE_4_ID,
            controller_send_tx_4,
            controller_recv_rx_4,
            packet_recv_rx_4.clone(),
            packet_send_4,
            PDR_4,
        );
        let handle_4 = thread::spawn(move || drone_4.run());
        controller_recv_tx_4
            .send(DroneCommand::AddSender(
                DRONE_3_ID,
                packet_recv_tx_3.clone(),
            ))
            .expect("Cannot add drone 3 to drone 4 neighbors");
        controller_recv_tx_4
            .send(DroneCommand::AddSender(
                DRONE_5_ID,
                packet_recv_tx_5.clone(),
            ))
            .expect("Cannot add drone 5 to drone 2 neighbors");

        // Create drone 5
        let packet_send_5 = HashMap::new();
        let mut drone_5 = RustRoveri::new(
            DRONE_5_ID,
            controller_send_tx_5,
            controller_recv_rx_5,
            packet_recv_rx_5.clone(),
            packet_send_5,
            PDR_5,
        );
        let handle_5 = thread::spawn(move || drone_5.run());
        controller_recv_tx_5
            .send(DroneCommand::AddSender(
                DRONE_2_ID,
                packet_recv_tx_2.clone(),
            ))
            .expect("Cannot add drone 2 to drone 5 neighbors");
        controller_recv_tx_5
            .send(DroneCommand::AddSender(
                DRONE_4_ID,
                packet_recv_tx_4.clone(),
            ))
            .expect("Cannot add drone 4 to drone 5 neighbors");
        controller_recv_tx_5
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add server to drone 5 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            command_recv_rx_server,
            packet_recv_rx_server,
            event_send_tx_server,
            ServerType::ContentText,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_5_ID,
                packet_recv_tx_5.clone(),
            ))
            .expect("Cannot add drone 5 to server neighbors");
        command_recv_tx_server
            .send(ServerCommand::SetMediaPath(PathBuf::from(".")))
            .expect("Could not set media path");

        // Send list request
        let request = Request::Content(ContentRequest::List);
        message_sender_tx
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // Receive list response
        let ClientGuiMessage::Message { src, data } = message_receiver_rx
            .recv()
            .expect("Client did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Content(ContentResponse::List(list))) => {
                assert!(!list.is_empty());
            }
            _ => panic!("Response is not a ContentResponse of List"),
        }

        // Crash nodes
        command_recv_tx_client
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client");
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        controller_recv_tx_2
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 2");
        controller_recv_tx_3
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 3");
        controller_recv_tx_4
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 4");
        controller_recv_tx_5
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 5");
        command_recv_tx_server
            .send(ServerCommand::Crash)
            .expect("Could not send Crash command to server");

        assert!(client_handle.join().is_ok());
        assert!(handle_1.join().is_ok());
        assert!(handle_2.join().is_ok());
        assert!(handle_3.join().is_ok());
        assert!(handle_4.join().is_ok());
        assert!(handle_5.join().is_ok());
        assert!(server_handle.join().is_ok());
    }

    #[test]
    fn test_list_request() {
        // Topology:
        //         --- s
        //        /
        // c --- d

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const SERVER_ID: NodeId = 72;
        const PDR: f32 = 0.9;

        // Create browser
        let (message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, message_receiver_rx) = unbounded();

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create server channels
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ServerCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ServerEvent>();

        // Create client
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );
        let client_handle = thread::spawn(move || {
            client.run();
        });
        command_recv_tx_client
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client neighbors");

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            command_recv_rx_server,
            packet_recv_rx_server,
            event_send_tx_server,
            ServerType::ContentText,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to server");
        command_recv_tx_server
            .send(ServerCommand::SetMediaPath(PathBuf::from(".")))
            .expect("Could not set media path");

        // Send list request
        let request = Request::Content(ContentRequest::List);
        message_sender_tx
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // Receive list response
        let ClientGuiMessage::Message { src, data } = message_receiver_rx
            .recv()
            .expect("Client did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Content(ContentResponse::List(list))) => {
                assert!(!list.is_empty());
            }
            _ => panic!("Response is not a ContentResponse of List"),
        }

        // Crash nodes
        command_recv_tx_client
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client");
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        command_recv_tx_server
            .send(ServerCommand::Crash)
            .expect("Could not send Crash command to server");

        assert!(client_handle.join().is_ok());
        assert!(handle_1.join().is_ok());
        assert!(server_handle.join().is_ok());
    }

    #[test]
    fn test_content_request() {
        // Topology:
        //         --- s
        //        /
        // c --- d

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const SERVER_ID: NodeId = 72;
        const PDR: f32 = 0.9;

        // Create browser
        let (message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, message_receiver_rx) = unbounded();

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create server channels
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ServerCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ServerEvent>();

        // Create client
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );
        let client_handle = thread::spawn(move || {
            client.run();
        });
        command_recv_tx_client
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client neighbors");

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            command_recv_rx_server,
            packet_recv_rx_server,
            event_send_tx_server,
            ServerType::ContentText,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to server");
        command_recv_tx_server
            .send(ServerCommand::SetMediaPath(PathBuf::from(".")))
            .expect("Could not set media path");

        // Send content request
        let request = Request::Content(ContentRequest::Content("Cargo.toml".to_string()));
        message_sender_tx
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // Receive content response
        let ClientGuiMessage::Message { src, data } = message_receiver_rx
            .recv()
            .expect("Client did not receive a ContentResponse")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Content(ContentResponse::Content(_, _, bytes))) => {
                String::from_utf8(bytes.to_vec()).expect("Could not convert bytes to text content");
            }
            _ => panic!("ContentResponse is not a List"),
        }

        // Crash nodes
        command_recv_tx_client
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client");
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        command_recv_tx_server
            .send(ServerCommand::Crash)
            .expect("Could not send Crash command to server");

        assert!(client_handle.join().is_ok());
        assert!(handle_1.join().is_ok());
        assert!(server_handle.join().is_ok());
    }

    #[test]
    fn test_chat_request() {
        // Topology:
        // c1 ---
        //       \
        //        d1 --- s
        //       /
        // c2 ---

        // Set parameters
        const CLIENT_1_ID: NodeId = 71;
        const CLIENT_2_ID: NodeId = 72;
        const DRONE_1_ID: NodeId = 73;
        const SERVER_ID: NodeId = 74;
        const PDR: f32 = 0.9;
        let username_1 = "giovanni".to_string();
        let password_1 = "password1".to_string();
        let username_2 = "marco".to_string();
        let password_2 = "password2".to_string();
        let message_1 = "Lorem ipsum dolor sit amet, consectetur adipiscing elit. Donec mi augue, pretium id neque sed, suscipit pretium nunc. Aliquam et tortor sodales, elementum lorem in, viverra urna. Phasellus porttitor facilisis auctor. Maecenas eu laoreet velit. Suspendisse dictum sollicitudin nisi, in tempor nunc volutpat a. Suspendisse elementum nulla quam, sed pharetra eros semper vel. Pellentesque non porta nisi, nec dapibus est. Proin commodo et velit sit amet ultricies. Pellentesque facilisis, ligula a viverra tincidunt, nulla metus tristique velit, vel maximus leo est eu nulla.
Nunc porta facilisis erat, ac pellentesque mi pharetra cursus. Quisque malesuada, risus vel mollis lacinia, risus velit egestas orci, et accumsan turpis massa id ante. Donec finibus imperdiet mattis. Vivamus nec justo porta, mattis lorem in, semper lacus. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia curae; Sed laoreet sed nibh et euismod. Quisque in consectetur nisl, in commodo diam. Vestibulum sagittis massa velit, ac mattis eros dignissim non. Sed felis nibh, eleifend sit amet aliquet eu, sodales a nunc. Nulla et neque risus. Orci varius natoque penatibus et magnis dis parturient montes, nascetur ridiculus mus.".to_string();
        let message_2 = "Ut rutrum libero ac ipsum tincidunt, sit amet tristique erat volutpat. Praesent rhoncus euismod velit eu interdum. In molestie faucibus bibendum. Nulla mollis tristique lorem, eget efficitur leo rhoncus a. Sed commodo arcu maximus metus malesuada lacinia. Morbi suscipit, sem id maximus congue, nulla diam rhoncus lacus, eget eleifend sapien lorem sed enim. Suspendisse porta nisi et suscipit congue. Suspendisse feugiat nisl id nisi scelerisque, vel convallis risus tincidunt. Etiam at tempus risus.".to_string();

        // Create chat 1 client
        let (message_sender_tx_1, message_sender_rx_1) = unbounded();
        let (message_receiver_tx_1, message_receiver_rx_1) = unbounded();

        // Create chat 2 client
        let (message_sender_tx_2, message_sender_rx_2) = unbounded();
        let (message_receiver_tx_2, message_receiver_rx_2) = unbounded();

        // Create client 1 channels
        let (packet_recv_tx_client_1, packet_recv_rx_client_1) = unbounded::<Packet>();
        let (command_recv_tx_client_1, command_recv_rx_client_1) = unbounded::<ClientCommand>();
        let (event_send_tx_client_1, _event_send_rx_client_1) = unbounded::<ClientEvent>();

        // Create client 2 channels
        let (packet_recv_tx_client_2, packet_recv_rx_client_2) = unbounded::<Packet>();
        let (command_recv_tx_client_2, command_recv_rx_client_2) = unbounded::<ClientCommand>();
        let (event_send_tx_client_2, _event_send_rx_client_2) = unbounded::<ClientEvent>();

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create server channels
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ServerCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ServerEvent>();

        // Create client 1
        let mut client_1 = Client::new(
            CLIENT_1_ID,
            packet_recv_rx_client_1,
            command_recv_rx_client_1,
            event_send_tx_client_1,
            message_sender_rx_1,
            message_receiver_tx_1,
        );
        let client_1_handle = thread::spawn(move || {
            client_1.run();
        });
        command_recv_tx_client_1
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client 1 neighbors");

        // Create client 2
        let mut client_2 = Client::new(
            CLIENT_2_ID,
            packet_recv_rx_client_2,
            command_recv_rx_client_2,
            event_send_tx_client_2,
            message_sender_rx_2,
            message_receiver_tx_2,
        );
        let client_2_handle = thread::spawn(move || {
            client_2.run();
        });
        command_recv_tx_client_2
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client 2 neighbors");

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_1_ID,
                packet_recv_tx_client_1.clone(),
            ))
            .expect("Cannot add client 1 to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_2_ID,
                packet_recv_tx_client_2.clone(),
            ))
            .expect("Cannot add client 2 to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            command_recv_rx_server,
            packet_recv_rx_server,
            event_send_tx_server,
            ServerType::Chat,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to server");
        command_recv_tx_server
            .send(ServerCommand::SetMediaPath(PathBuf::from(".")))
            .expect("Could not set media path");

        // User 1 registers
        let request = Request::Chat(ChatRequest::Register(username_1.clone(), password_1));
        message_sender_tx_1
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // User 1 receives client list
        let ClientGuiMessage::Message { src, data } = message_receiver_rx_1
            .recv()
            .expect("Client did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Chat(ChatResponse::ClientList(username, usernames))) => {
                assert_eq!(username, username_1);
                assert_eq!(usernames, vec![username_1.clone()]);
            }
            _ => panic!("Response is not a ContentResponse of ClientList"),
        }

        // User 2 registers
        let request = Request::Chat(ChatRequest::Register(username_2.clone(), password_2));
        message_sender_tx_2
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // User 2 receives client list
        let ClientGuiMessage::Message { src, data } = message_receiver_rx_2
            .recv()
            .expect("Client did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Chat(ChatResponse::ClientList(username, usernames))) => {
                assert_eq!(username, username_2);
                assert_eq!(
                    usernames.len(),
                    2,
                    "Client list contains more users than expected"
                );
                assert!(
                    usernames.contains(&username_1),
                    "Client list does not contain user 1"
                );
                assert!(
                    usernames.contains(&username_2),
                    "Client list does not contain user 2"
                );
            }
            _ => panic!("Response is not a ChatResponse of ClientList"),
        }

        // User 1 sends message
        let request = Request::Chat(ChatRequest::Message(
            username_1.clone(),
            username_2.clone(),
            message_1.clone(),
        ));
        message_sender_tx_1
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // User 2 receives message
        let ClientGuiMessage::Message { src, data } = message_receiver_rx_2
            .recv()
            .expect("User 2 did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Chat(ChatResponse::Message(username, message))) => {
                assert_eq!(username, username_1);
                assert_eq!(message, message_1);
            }
            _ => panic!("Response is not a ChatResponse of Message"),
        }

        // User 2 sends message
        let request = Request::Chat(ChatRequest::Message(
            username_2.clone(),
            username_1.clone(),
            message_2.clone(),
        ));
        message_sender_tx_2
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // User 1 receives message
        let ClientGuiMessage::Message { src, data } = message_receiver_rx_1
            .recv()
            .expect("User 1 did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Chat(ChatResponse::Message(username, message))) => {
                assert_eq!(username, username_2);
                assert_eq!(message, message_2);
            }
            _ => panic!("Response is not a ChatResponse of Message"),
        }

        // User 1 logs out
        let request = Request::Chat(ChatRequest::Logout(username_1.clone()));
        message_sender_tx_1
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // User 1 receives ChatResponse
        let ClientGuiMessage::Message { src, data } = message_receiver_rx_1
            .recv()
            .expect("User 1 did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Chat(ChatResponse::LogoutSuccess(username))) => {
                assert_eq!(username, username_1);
            }
            _ => panic!("Response is not a ChatResponse of LogoutSuccess"),
        }

        // User 2 logs out
        let request = Request::Chat(ChatRequest::Logout(username_2.clone()));
        message_sender_tx_2
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // User 2 receives ChatResponse
        let ClientGuiMessage::Message { src, data } = message_receiver_rx_2
            .recv()
            .expect("User 2 did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Chat(ChatResponse::LogoutSuccess(username))) => {
                assert_eq!(username, username_2);
            }
            _ => panic!("Response is not a ChatResponse of LogoutSuccess"),
        }

        // Crash nodes
        command_recv_tx_client_1
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client 1");
        command_recv_tx_client_2
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client 2");
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone");
        command_recv_tx_server
            .send(ServerCommand::Crash)
            .expect("Could not send Crash command to server");

        assert!(client_1_handle.join().is_ok());
        assert!(client_2_handle.join().is_ok());
        assert!(handle_1.join().is_ok());
        assert!(server_handle.join().is_ok());
    }

    #[test]
    fn test_dropped_request() {
        // Topology:
        //         --- s
        //        /
        // c --- d

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const SERVER_ID: NodeId = 72;
        const PDR: f32 = 0.9;

        // Create browser
        let (message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, message_receiver_rx) = unbounded();

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create server channels
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ServerCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ServerEvent>();

        // Create client
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );
        let client_handle = thread::spawn(move || {
            client.run();
        });
        command_recv_tx_client
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client neighbors");

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            command_recv_rx_server,
            packet_recv_rx_server,
            event_send_tx_server,
            ServerType::Chat,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to server");
        command_recv_tx_server
            .send(ServerCommand::SetMediaPath(PathBuf::from(".")))
            .expect("Could not set media path");

        // Send register request
        let username = "a".repeat(200);
        let password = "b".repeat(200);
        let request = Request::Chat(ChatRequest::Register(username.clone(), password));
        message_sender_tx
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // Receive client list
        let ClientGuiMessage::Message { src, data } = message_receiver_rx
            .recv()
            .expect("Client did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Chat(ChatResponse::ClientList(username, usernames))) => {
                assert_eq!(username, username);
                assert_eq!(usernames, vec![username.clone()]);
            }
            _ => panic!("Response is not a ContentResponse of ClientList"),
        }

        // Crash nodes
        command_recv_tx_client
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client");
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        command_recv_tx_server
            .send(ServerCommand::Crash)
            .expect("Could not send Crash command to server");

        assert!(client_handle.join().is_ok());
        assert!(handle_1.join().is_ok());
        assert!(server_handle.join().is_ok());
    }

    use TrustDrone::TrustDrone;

    #[test]
    fn test_trust_drone() {
        // Topology:
        //
        // Client --- Drone 1 (TrustDrone) --- Drone 2 (RustRoveri) --- Server

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const SERVER_ID: NodeId = 73;
        const PDR: f32 = 0.0;

        // Create browser
        let (message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, message_receiver_rx) = unbounded();

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
        let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();

        // Create drone 1 channels
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create drone 2 channels
        let (controller_send_tx_2, _controller_send_rx_2) = unbounded::<DroneEvent>();
        let (controller_recv_tx_2, controller_recv_rx_2) = unbounded::<DroneCommand>();
        let (packet_recv_tx_2, packet_recv_rx_2) = unbounded::<Packet>();

        // Create server channels
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ServerCommand>();
        let (event_send_tx_server, _event_send_rx_server) = unbounded::<ServerEvent>();

        // Create client
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            event_send_tx_client,
            message_sender_rx,
            message_receiver_tx,
        );
        let client_handle = thread::spawn(move || {
            client.run();
        });
        command_recv_tx_client
            .send(ClientCommand::AddDrone(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to client neighbors");

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = TrustDrone::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            PDR,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cannot add client to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                DRONE_2_ID,
                packet_recv_tx_2.clone(),
            ))
            .expect("Cannot add drone 2 to drone 1 neighbors");

        // Create drone 2
        let packet_send_2 = HashMap::new();
        let mut drone_2 = RustRoveri::new(
            DRONE_2_ID,
            controller_send_tx_2,
            controller_recv_rx_2,
            packet_recv_rx_2.clone(),
            packet_send_2,
            PDR,
        );
        let handle_2 = thread::spawn(move || drone_2.run());
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cannot add drone 1 to drone 2 neighbors");
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cannot add server to drone 2 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            command_recv_rx_server,
            packet_recv_rx_server,
            event_send_tx_server,
            ServerType::ContentText,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        command_recv_tx_server
            .send(ServerCommand::AddDrone(
                DRONE_2_ID,
                packet_recv_tx_2.clone(),
            ))
            .expect("Cannot add drone 2 to server");
        command_recv_tx_server
            .send(ServerCommand::SetMediaPath(PathBuf::from(".")))
            .expect("Could not set media path");

        // Send list request
        let request = Request::Content(ContentRequest::List);
        message_sender_tx
            .send(GuiClientMessage::Message {
                dst: SERVER_ID,
                data: to_allocvec(&request).expect("Could not convert Request to bytes"),
            })
            .expect("Could not send message to client");

        // Receive client list
        let ClientGuiMessage::Message { src, data } = message_receiver_rx
            .recv()
            .expect("Client did not receive a Response")
        else {
            panic!("Did not receive a ClientGuiMessage");
        };
        assert_eq!(src, SERVER_ID);
        match from_bytes::<Response>(&data) {
            Ok(Response::Content(ContentResponse::List(list))) => {
                assert!(!list.is_empty());
            }
            _ => panic!("Response is not a ContentResponse of ClientList"),
        }

        // Crash nodes
        command_recv_tx_client
            .send(ClientCommand::Crash)
            .expect("Could not send Crash command to client");
        controller_recv_tx_1
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 1");
        controller_recv_tx_2
            .send(DroneCommand::Crash)
            .expect("Could not send Crash command to drone 2");
        command_recv_tx_server
            .send(ServerCommand::Crash)
            .expect("Could not send Crash command to server");

        assert!(client_handle.join().is_ok());
        assert!(handle_1.join().is_ok());
        assert!(handle_2.join().is_ok());
        assert!(server_handle.join().is_ok());
    }
}
