use crossbeam_channel::{select_biased, Receiver, Sender};
use log::info;
use queues::CircularBuffer;
use queues::IsQueue;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::{FloodId, FragmentId, GuiMessage, SessionId};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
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

#[derive(Clone, Debug)]
struct FragmentAttempt {
    dst: NodeId,
    session_id: SessionId,
    fragment: Fragment,
}

const BUFFER_LEN: usize = 1024;

pub struct Client {
    id: NodeId,
    flood_id: FloodId,
    should_terminate: bool,
    topology: Topology,

    // Interfaces
    drones: DronePair,
    packet_receiver: Receiver<Packet>,
    command_receiver: Receiver<ClientCommand>,
    message_receiver: Receiver<GuiMessage>,
    message_sender: Sender<GuiMessage>,

    // Fragments
    fragments_pend: CircularBuffer<FragmentAttempt>,
    fragments_sent: HashMap<FragmentId, FragmentAttempt>,
    assemblers: HashMap<SessionId, Assembler>,
    session_id: SessionId,
}

impl Client {
    pub fn new(
        id: NodeId,
        packet_receiver: Receiver<Packet>,
        command_receiver: Receiver<ClientCommand>,
        message_receiver: Receiver<GuiMessage>,
        message_sender: Sender<GuiMessage>,
    ) -> Self {
        Self {
            id,
            flood_id: 0,
            should_terminate: false,
            topology: Topology::new(),
            drones: DronePair::new(),
            packet_receiver,
            command_receiver,
            message_receiver,
            message_sender,
            fragments_pend: CircularBuffer::new(BUFFER_LEN),
            fragments_sent: HashMap::new(),
            assemblers: HashMap::new(),
            session_id: 0,
        }
    }

    pub fn run(&mut self) {
        while !self.should_terminate {
            select_biased!(
                recv(self.packet_receiver) -> packet => {
                    if let Ok(packet) = packet {
                        self.handle_packet(packet);
                    }
                }

                recv(self.command_receiver) -> command => {
                    if let Ok(command) = command {
                        self.handle_command(command);
                    }
                }

                recv(self.message_receiver) -> message => {
                    if let Ok((dst, data)) = message {
                        self.send_message(dst, data);
                    }
                }

                default => {
                    if let Ok(attempt) = self.fragments_pend.remove() {
                        self.send_fragment(attempt.fragment, attempt.dst, attempt.session_id);
                    }
                }
            );
        }
    }

    fn handle_command(&mut self, command: ClientCommand) {
        match command {
            ClientCommand::AddDrone(id, sender) => self.add_drone(id, sender),
            ClientCommand::RemoveDrone(id) => self.remove_drone(id),
            ClientCommand::Crash => {
                println!("Crashing client {}", self.id);
                self.should_terminate = true;
            }
        }
    }

    pub fn add_drone(&mut self, id: NodeId, sender: Sender<Packet>) {
        self.drones.insert_drone(id, sender);
        self.topology
            .insert_edge((self.id, NodeType::Client), (id, NodeType::Drone));
    }

    pub fn remove_drone(&mut self, id: NodeId) {
        self.drones.remove_drone(id);
        self.topology.remove_edge(self.id, id);
    }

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

    fn handle_fragment(
        &mut self,
        fragment: Fragment,
        header: SourceRoutingHeader,
        session_id: SessionId,
    ) {
        println!("Received fragment {}", fragment.clone());
        let is_complete = match self.assemblers.entry(session_id) {
            Entry::Occupied(occupied) => {
                let assembler = occupied.into_mut();
                let _ = assembler.insert_fragment(fragment);
                assembler.is_complete()
            }
            Entry::Vacant(vacant) => {
                let result = fragment.fragment_index == 0 && fragment.total_n_fragments == 1;
                if let Some(assembler) = Assembler::new(fragment) {
                    vacant.insert(assembler);
                } else {
                    info!("Malformed fragment (ignored)");
                }
                result
            }
        };

        if is_complete {
            let message: Vec<u8> = match self.assemblers.remove(&session_id) {
                Some(result) => result.into(),
                None => panic!(
                    "Unexpected: assembler does not contain session id {}",
                    session_id
                ),
            };
            if let Some(&sender) = header.hops.first() {
                let _ = self.message_sender.send((sender, message));
            } else {
                panic!("Hops vector the received fragment is empty");
            }
        }
    }

    fn handle_flood_response(&mut self, res: FloodResponse) {
        res.path_trace
            .iter()
            .zip(res.path_trace.iter().skip(1))
            .for_each(|(u, v)| {
                self.topology.insert_edge(*u, *v);
            });
    }

    fn handle_nack(&mut self, nack: Nack, header: SourceRoutingHeader, session_id: SessionId) {
        match nack.nack_type {
            NackType::ErrorInRouting(_) => {
                // Client's fault in the routing algorithm or topology changed.
                // We must update the knowledge of the topology.
                // This also clears the dropcount and the poisoned.
                info!("Client received ErrorInRouting (malformed packet may have been created)");
                self.begin_flood_request();
                self.topology.clear();
            }

            NackType::DestinationIsDrone => {
                // Client's fault in the routing algorithm or topology changed.
                // We must update the knowledge of the topology.
                // This also clears the dropcount and the poisoned.
                info!(
                    "Client received DestinationIsDrone (malformed packet may have been created)"
                );
                self.begin_flood_request();
                self.topology.clear();
            }

            NackType::Dropped => {
                info!("Packet dropped because of packet drop rate");
                // A drone dropped the packet due to the packet drop rate.
                // This may indicate that the route has an overall high pdr.
                // We first update the drop count for every node of the route.
                // We then set as poisoned every drone that exceeds DROP_THRESHOLD.
                self.topology.increase_dropcount(header.hops);
            }

            NackType::UnexpectedRecipient(id) => {
                info!(
                    "Client received UnexpectedRecipient (drone may have failed to forward packet)"
                );
                // A faulty drone forwarded a packet to an unwanted neighbor.
                // We therefore make it so the faulty drone doesn't forward
                // the packet to the same unwanted neighbor (adding the unwanted
                // neighbor to the poisoned set)
                self.topology.insert_poisoned(id);
            }
        }

        let Some(attempt) = self
            .fragments_sent
            .remove(&(session_id, nack.fragment_index))
        else {
            panic!("Could not find attempt");
        };

        let _ = self.fragments_pend.add(attempt);
    }

    fn handle_ack(&mut self, ack: Ack, header: SourceRoutingHeader, session_id: SessionId) {
        self.topology.decrease_dropcount(header.hops);

        // Remove acknowledged fragment from cache
        let fragment_id = Self::get_fragment_id(ack, session_id);
        if self.fragments_sent.remove(&fragment_id).is_none() {
            panic!("Could not find acknowledged fragment");
        }
    }

    fn send_fragment(&mut self, fragment: Fragment, dst: NodeId, session_id: SessionId) {
        if let Some(hops) = self.topology.bfs_poisoned(self.id, dst) {
            let routing_header = SourceRoutingHeader { hop_index: 1, hops };

            let pack_type = PacketType::MsgFragment(fragment);
            let packet = Packet {
                routing_header,
                pack_type,
                session_id: session_id,
            };

            let Some(&next_id) = packet.routing_header.hops.get(1) else {
                panic!("Destination is client")
            };

            self.send_packet_to_drone(packet, next_id);
        } else {
            let _ = self.fragments_pend.add(FragmentAttempt {
                dst,
                session_id,
                fragment,
            });
            self.begin_flood_request();
        }
    }

    fn begin_flood_request(&mut self) {
        if let Some(first) = self.drones.get_first() {
            self.send_packet_to_sender(self.get_flood_request(), first);
            self.flood_id += 1;
        }
        if let Some(second) = self.drones.get_second() {
            self.send_packet_to_sender(self.get_flood_request(), second);
            self.flood_id += 1;
        }
        thread::sleep(Duration::from_millis(100));
    }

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
                None => panic!("Could send FloodResponse to previous drone"),
            },
            None => panic!("Could not build FloodResponse"),
        }
    }

    fn send_packet_to_drone(&self, packet: Packet, id: NodeId) {
        let Some(sender) = self.drones.get_drone(id) else {
            panic!("Could not find neighbor with id {}", id);
        };

        if sender.send(packet).is_err() {
            panic!("Neighbor {} is disconnected", id);
        }
    }

    fn send_packet_to_sender(&self, packet: Packet, sender: &Sender<Packet>) {
        if sender.send(packet).is_err() {
            panic!("Failed to send packet");
        }
    }

    fn get_fragment_id(ack: Ack, session_id: SessionId) -> FragmentId {
        (session_id, ack.fragment_index)
    }

    fn div_up(a: usize, b: usize) -> usize {
        (a + (b - 1)) / b
    }

    fn send_message(&mut self, dst: NodeId, data: Vec<u8>) {
        let total_n_fragments = Self::div_up(data.len(), FRAGMENT_DSIZE) as u64;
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
                }
            })
            .for_each(|attempt| {
                let _ = self.fragments_pend.add(attempt);
            });
        let _ = self.session_id.wrapping_add(1);
    }

    pub fn get_servers(&self) -> Vec<NodeId> {
        self.topology.get_servers(self.id)
    }
}

//#[cfg(test)]
//mod tests {
//    use crate::client::Client;
//    use crate::client::ClientCommand;
//    use crossbeam_channel::unbounded;
//    use rust_roveri::RustRoveri;
//    use std::collections::HashMap;
//    use std::thread;
//    use std::time::Duration;
//    use wg_2024::controller::DroneCommand;
//    use wg_2024::controller::DroneEvent;
//    use wg_2024::drone::Drone;
//    use wg_2024::network::NodeId;
//    use wg_2024::packet::{NodeType, Packet, PacketType};
//
//    #[test]
//    fn test_begin_flood_request_1() {
//        // Topology:
//        //              --- 2
//        //             /
//        // client --- 1
//        //             \
//        //              --- 3
//
//        // Set parameters
//        const CLIENT_ID: NodeId = 70;
//        const DRONE_1_ID: NodeId = 71;
//        const DRONE_2_ID: NodeId = 72;
//        const DRONE_3_ID: NodeId = 73;
//
//        // Create client channels
//        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
//        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
//        let mut client = Client::new(CLIENT_ID, packet_recv_rx_client, command_recv_rx_client);
//
//        // Create drone 1 channels
//        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
//        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
//        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();
//        let packet_send_1 = HashMap::new();
//
//        // Spawn drone 1
//        let mut drone_1 = RustRoveri::new(
//            DRONE_1_ID,
//            controller_send_tx_1,
//            controller_recv_rx_1,
//            packet_recv_rx_1.clone(),
//            packet_send_1,
//            0.0,
//        );
//        let handle_1 = thread::spawn(move || drone_1.run());
//
//        // Create drone 2 channels
//        let (controller_send_tx_2, _controller_send_rx_2) = unbounded::<DroneEvent>();
//        let (controller_recv_tx_2, controller_recv_rx_2) = unbounded::<DroneCommand>();
//        let (packet_recv_tx_2, packet_recv_rx_2) = unbounded::<Packet>();
//        let packet_send_2 = HashMap::new();
//
//        // Spawn drone 2
//        let mut drone_2 = RustRoveri::new(
//            DRONE_2_ID,
//            controller_send_tx_2,
//            controller_recv_rx_2,
//            packet_recv_rx_2,
//            packet_send_2,
//            0.0,
//        );
//        let handle_2 = thread::spawn(move || drone_2.run());
//
//        // Create drone 3 channels
//        let (controller_send_tx_3, _controller_send_rx_3) = unbounded::<DroneEvent>();
//        let (controller_recv_tx_3, controller_recv_rx_3) = unbounded::<DroneCommand>();
//        let (packet_recv_tx_3, packet_recv_rx_3) = unbounded::<Packet>();
//        let packet_send_3 = HashMap::new();
//
//        // Spawn drone 3
//        let mut drone_3 = RustRoveri::new(
//            DRONE_3_ID,
//            controller_send_tx_3,
//            controller_recv_rx_3,
//            packet_recv_rx_3,
//            packet_send_3,
//            0.0,
//        );
//        let handle_3 = thread::spawn(move || drone_3.run());
//
//        // Add senders to simulate the network
//        // (client <- 1)
//        controller_recv_tx_1
//            .send(DroneCommand::AddSender(CLIENT_ID, packet_recv_tx_client))
//            .expect("Cant add sender to drone 1 neighbors");
//
//        // (client -> 1)
//        client.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());
//
//        // (1 -> 2)
//        controller_recv_tx_1
//            .send(DroneCommand::AddSender(DRONE_2_ID, packet_recv_tx_2))
//            .expect("Cant add drone 2 to drone 1 neighbors");
//
//        // (2 -> 1)
//        controller_recv_tx_2
//            .send(DroneCommand::AddSender(
//                DRONE_1_ID,
//                packet_recv_tx_1.clone(),
//            ))
//            .expect("Cant add drone 1 to drone 2 neighbors");
//
//        // (1 -> 3)
//        controller_recv_tx_1
//            .send(DroneCommand::AddSender(DRONE_3_ID, packet_recv_tx_3))
//            .expect("Cant add drone 3 to drone 1 neighbors");
//
//        // (3 -> 1)
//        controller_recv_tx_3
//            .send(DroneCommand::AddSender(
//                DRONE_1_ID,
//                packet_recv_tx_1.clone(),
//            ))
//            .expect("Cant add drone 1 to drone 3 neighbors");
//
//        // Begin flood request
//        client.begin_flood_request();
//
//        // Assert
//        let packet_1 = client
//            .packet_receiver
//            .recv()
//            .expect("Client did not receive a packet");
//        let packet_2 = client
//            .packet_receiver
//            .recv()
//            .expect("Client did not receive a packet");
//
//        client.handle_packet(packet_1.clone());
//        client.handle_packet(packet_2.clone());
//
//        match (packet_1.pack_type, packet_2.pack_type) {
//            (PacketType::FloodResponse(res_1), PacketType::FloodResponse(res_2)) => {
//                let vec_1 = [
//                    (CLIENT_ID, NodeType::Client),
//                    (DRONE_1_ID, NodeType::Drone),
//                    (DRONE_2_ID, NodeType::Drone),
//                ];
//                let vec_2 = [
//                    (CLIENT_ID, NodeType::Client),
//                    (DRONE_1_ID, NodeType::Drone),
//                    (DRONE_3_ID, NodeType::Drone),
//                ];
//
//                assert!(
//                    (res_1.path_trace == vec_1 && res_2.path_trace == vec_2)
//                        || (res_1.path_trace == vec_2 && res_2.path_trace == vec_1)
//                );
//            }
//            _ => {}
//        }
//
//        match client.topology.bfs(CLIENT_ID, DRONE_2_ID).as_deref() {
//            Some([CLIENT_ID, DRONE_1_ID, DRONE_2_ID]) => {}
//            _ => panic!("Could not create a path from client to drone 2"),
//        }
//
//        match client.topology.bfs(CLIENT_ID, DRONE_3_ID).as_deref() {
//            Some([CLIENT_ID, DRONE_1_ID, DRONE_3_ID]) => {}
//            _ => panic!("Could not create a path from client to drone 3"),
//        }
//
//        // Crash the drones
//        thread::sleep(Duration::from_millis(100));
//        let _ = controller_recv_tx_1.send(DroneCommand::Crash);
//        let _ = controller_recv_tx_2.send(DroneCommand::Crash);
//        let _ = controller_recv_tx_3.send(DroneCommand::Crash);
//
//        let _ = assert!(handle_1.join().is_ok(), "Drone 1 panicked");
//        let _ = assert!(handle_2.join().is_ok(), "Drone 2 panicked");
//        let _ = assert!(handle_3.join().is_ok(), "Drone 3 panicked");
//    }
//
//    #[test]
//    fn test_begin_flood_request_2() {
//        // Topology:
//        //        ------ 1 ------
//        //       /               \
//        // client                 server
//        //       \               /
//        //        --- 2 --- 3 ---
//
//        // Set parameters
//        const CLIENT_ID: NodeId = 70;
//        const DRONE_1_ID: NodeId = 71;
//        const DRONE_2_ID: NodeId = 72;
//        const DRONE_3_ID: NodeId = 73;
//        const SERVER_ID: NodeId = 74;
//
//        // Create client channels
//        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
//        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
//        let mut client = Client::new(CLIENT_ID, packet_recv_rx_client, command_recv_rx_client);
//
//        // Create server channels (for now a server is just a client)
//        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
//        let (command_recv_tx_server, command_recv_rx_server) = unbounded::<ClientCommand>();
//        let mut server = Client::new(SERVER_ID, packet_recv_rx_server, command_recv_rx_server);
//
//        // Create drone 1 channels
//        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
//        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
//        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();
//        let packet_send_1 = HashMap::new();
//
//        // Spawn drone 1
//        let mut drone_1 = RustRoveri::new(
//            DRONE_1_ID,
//            controller_send_tx_1,
//            controller_recv_rx_1,
//            packet_recv_rx_1.clone(),
//            packet_send_1,
//            0.0,
//        );
//        let handle_1 = thread::spawn(move || drone_1.run());
//
//        // Create drone 2 channels
//        let (controller_send_tx_2, _controller_send_rx_2) = unbounded::<DroneEvent>();
//        let (controller_recv_tx_2, controller_recv_rx_2) = unbounded::<DroneCommand>();
//        let (packet_recv_tx_2, packet_recv_rx_2) = unbounded::<Packet>();
//        let packet_send_2 = HashMap::new();
//
//        // Spawn drone 2
//        let mut drone_2 = RustRoveri::new(
//            DRONE_2_ID,
//            controller_send_tx_2,
//            controller_recv_rx_2,
//            packet_recv_rx_2,
//            packet_send_2,
//            0.0,
//        );
//        let handle_2 = thread::spawn(move || drone_2.run());
//
//        // Create drone 3 channels
//        let (controller_send_tx_3, _controller_send_rx_3) = unbounded::<DroneEvent>();
//        let (controller_recv_tx_3, controller_recv_rx_3) = unbounded::<DroneCommand>();
//        let (packet_recv_tx_3, packet_recv_rx_3) = unbounded::<Packet>();
//        let packet_send_3 = HashMap::new();
//
//        // Spawn drone 3
//        let mut drone_3 = RustRoveri::new(
//            DRONE_3_ID,
//            controller_send_tx_3,
//            controller_recv_rx_3,
//            packet_recv_rx_3,
//            packet_send_3,
//            0.0,
//        );
//        let handle_3 = thread::spawn(move || drone_3.run());
//
//        // Add senders to simulate the network
//        // (client -> 1)
//        client.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());
//
//        // (client -> 2)
//        client.add_drone(DRONE_2_ID, packet_recv_tx_2.clone());
//
//        // (client <- 1)
//        controller_recv_tx_1
//            .send(DroneCommand::AddSender(
//                CLIENT_ID,
//                packet_recv_tx_client.clone(),
//            ))
//            .expect("Cant add sender to drone 1 neighbors");
//
//        // (client <- 2)
//        controller_recv_tx_2
//            .send(DroneCommand::AddSender(CLIENT_ID, packet_recv_tx_client))
//            .expect("Cant add sender to drone 2 neighbors");
//
//        // (2 -> 3)
//        controller_recv_tx_2
//            .send(DroneCommand::AddSender(
//                DRONE_3_ID,
//                packet_recv_tx_3.clone(),
//            ))
//            .expect("Cant add drone 3 to drone 2 neighbors");
//
//        // (2 <- 3)
//        controller_recv_tx_3
//            .send(DroneCommand::AddSender(DRONE_2_ID, packet_recv_tx_2))
//            .expect("Cant add drone 2 to drone 3 neighbors");
//
//        // (1 -> server)
//        controller_recv_tx_1
//            .send(DroneCommand::AddSender(
//                SERVER_ID,
//                packet_recv_tx_server.clone(),
//            ))
//            .expect("Cant add drone 2 to drone 1 neighbors");
//
//        // (1 <- server)
//        server.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());
//
//        // (3 -> server)
//        controller_recv_tx_3
//            .send(DroneCommand::AddSender(SERVER_ID, packet_recv_tx_server))
//            .expect("Cant add drone 2 to drone 3 neighbors");
//
//        // (3 <- server)
//        server.add_drone(DRONE_3_ID, packet_recv_tx_3.clone());
//
//        // Begin flood request
//        client.begin_flood_request();
//
//        // Assert
//        let packet_1 = server
//            .packet_receiver
//            .recv()
//            .expect("Server did not receive a packet");
//        let packet_2 = server
//            .packet_receiver
//            .recv()
//            .expect("Server did not receive a packet");
//
//        server.handle_packet(packet_1);
//        server.handle_packet(packet_2);
//
//        let packet_1 = client
//            .packet_receiver
//            .recv()
//            .expect("Client did not receive a packet");
//        let packet_2 = client
//            .packet_receiver
//            .recv()
//            .expect("Client did not receive a packet");
//
//        client.handle_packet(packet_1.clone());
//        client.handle_packet(packet_2.clone());
//
//        match (packet_1.pack_type, packet_2.pack_type) {
//            (PacketType::FloodResponse(res_1), PacketType::FloodResponse(res_2)) => {
//                let vec_1 = [
//                    (CLIENT_ID, NodeType::Client),
//                    (DRONE_1_ID, NodeType::Drone),
//                    (SERVER_ID, NodeType::Client),
//                ];
//                let vec_2 = [
//                    (CLIENT_ID, NodeType::Client),
//                    (DRONE_2_ID, NodeType::Drone),
//                    (DRONE_3_ID, NodeType::Drone),
//                    (SERVER_ID, NodeType::Client),
//                ];
//
//                assert!(
//                    (res_1.path_trace == vec_1 && res_2.path_trace == vec_2)
//                        || (res_1.path_trace == vec_2 && res_2.path_trace == vec_1)
//                );
//            }
//            _ => {}
//        }
//
//        match client.topology.bfs(CLIENT_ID, SERVER_ID).as_deref() {
//            Some([CLIENT_ID, DRONE_1_ID, SERVER_ID]) => {}
//            _ => panic!("Could not create a path from client to server"),
//        }
//
//        // Crash the drones
//        thread::sleep(Duration::from_millis(100));
//        let _ = controller_recv_tx_1.send(DroneCommand::Crash);
//        let _ = controller_recv_tx_2.send(DroneCommand::Crash);
//        let _ = controller_recv_tx_3.send(DroneCommand::Crash);
//
//        let _ = assert!(handle_1.join().is_ok(), "Drone 1 panicked");
//        let _ = assert!(handle_2.join().is_ok(), "Drone 2 panicked");
//        let _ = assert!(handle_3.join().is_ok(), "Drone 3 panicked");
//    }
//}

#[cfg(test)]
mod tests {
    use crate::client::Client;
    use crossbeam_channel::unbounded;
    use crossbeam_channel::{select_biased, Receiver, Sender};
    use postcard::{from_bytes, to_allocvec};
    use rust_roveri::RustRoveri;
    use rust_roveri_api::ClientCommand;
    use rust_roveri_api::ContentRequest;
    use rust_roveri_api::ContentResponse;
    use rust_roveri_api::ContentType;
    use rust_roveri_api::ServerCommand;
    use rust_roveri_api::ServerEvent;
    use rust_roveri_api::ServerType;
    use rust_roveri_api::{ContentId, FloodId, FragmentId, GuiMessage, SessionId};
    use server::Server;
    use std::collections::hash_map::Entry;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::thread;
    use std::time::Duration;
    use wg_2024::controller::DroneCommand;
    use wg_2024::controller::DroneEvent;
    use wg_2024::drone::Drone;
    use wg_2024::network::{NodeId, SourceRoutingHeader};
    use wg_2024::packet::{
        Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
        FRAGMENT_DSIZE,
    };

    #[test]
    fn server_test() {
        // Create browser
        let (message_sender_tx, message_sender_rx) = unbounded();
        let (message_receiver_tx, message_receiver_rx) = unbounded();
        //let browser = Browser::new(message_sender_tx.clone(), message_receiver_rx);

        // Create client channels
        const CLIENT_ID: NodeId = 70;
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();

        // Create drone 1 channels
        const DRONE_1_ID: NodeId = 71;
        let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
        let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
        let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

        // Create server channels
        const SERVER_ID: NodeId = 72;
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let (s00, r01) = unbounded::<ServerCommand>();
        let (s10, r11) = unbounded::<ServerEvent>();

        // Create client
        let mut client = Client::new(
            CLIENT_ID,
            packet_recv_rx_client,
            command_recv_rx_client,
            message_sender_rx,
            message_receiver_tx,
        );
        client.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());
        let client_handle = thread::spawn(move || {
            client.run();
        });

        // Create drone 1
        let packet_send_1 = HashMap::new();
        let mut drone_1 = RustRoveri::new(
            DRONE_1_ID,
            controller_send_tx_1,
            controller_recv_rx_1,
            packet_recv_rx_1.clone(),
            packet_send_1,
            0.0,
        );
        let handle_1 = thread::spawn(move || drone_1.run());
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                CLIENT_ID,
                packet_recv_tx_client.clone(),
            ))
            .expect("Cant add client to drone 1 neighbors");
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cant add client to drone 1 neighbors");

        // Create server
        let mut server = Server::new(
            SERVER_ID,
            r01,
            packet_recv_rx_server,
            s10,
            ServerType::ContentText,
        );
        let server_handle = thread::spawn(move || {
            server.run();
        });
        s00.send(ServerCommand::AddDrone(
            DRONE_1_ID,
            packet_recv_tx_1.clone(),
        ));
        s00.send(ServerCommand::SetMediaPath(PathBuf::from("/tmp/")));

        // LIST
        //let request = ContentRequest::List;
        //message_sender_tx.send((SERVER_ID, to_allocvec(&request).unwrap()));
        //let (id, data) = message_receiver_rx.recv().unwrap();
        //if let Ok(ContentResponse::List(names)) = from_bytes::<ContentResponse>(&data) {
        //    println!("{:?}", names);
        //}

        // CONTENT
        let request = ContentRequest::Content("ciao.txt".to_string());
        message_sender_tx.send((SERVER_ID, to_allocvec(&request).unwrap()));
        let (id, data) = message_receiver_rx.recv().unwrap();
        if let Ok(ContentResponse::Content(name, ctype, bytes)) = from_bytes::<ContentResponse>(&data) {
            let text = String::from_utf8(bytes.to_vec()).unwrap();
            println!("{}", text);
        }

        command_recv_tx_client.send(ClientCommand::Crash);

        thread::sleep(Duration::from_millis(100));
        assert!(client_handle.join().is_ok());
    }
}
