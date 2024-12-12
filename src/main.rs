use crossbeam_channel::{select_biased, unbounded, Receiver, Sender};
use log::info;
use queues::CircularBuffer;
use queues::IsQueue;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
};

mod topology;
use topology::topology::Topology;

mod drone_pair;
use drone_pair::drone_pair::DronePair;

#[derive(Clone)]
struct FragmentAttempt {
    dst: NodeId,
    session_id: SessionId,
    fragment: Fragment,
}

type FloodId = u64;
type SourceId = u64;
type SessionId = u64;
type FragmentId = (SessionId, FragmentIndex);
type FragmentIndex = u64;

const BUFFER_LEN: usize = 1024;
const DROP_TRESHOLD: u8 = 64;

struct Client {
    id: NodeId,
    // command_receiver: Receiver<ClientCommand>,
    packet_receiver: Receiver<Packet>,
    drones: DronePair,
    topology: Topology,
    poisoned: BTreeSet<NodeId>,
    drpcount: BTreeMap<NodeId, u8>,
    flood_id: FloodId,
    flood_ids: BTreeSet<(NodeId, FloodId)>,
    fragments_pend: CircularBuffer<FragmentAttempt>,
    fragments_sent: BTreeMap<FragmentId, FragmentAttempt>,
}

impl Client {
    fn new(id: NodeId, packet_receiver: Receiver<Packet>) -> Self {
        Self {
            id,
            packet_receiver,
            drones: DronePair::new(),
            topology: Topology::new(),
            poisoned: BTreeSet::new(),
            drpcount: BTreeMap::new(),
            flood_id: 0,
            flood_ids: BTreeSet::new(),
            fragments_pend: CircularBuffer::new(BUFFER_LEN),
            fragments_sent: BTreeMap::new(),
        }
    }

    fn run(&mut self) {
        println!("{}", self.topology);
        loop {
            select_biased!(
                recv(self.packet_receiver) -> packet => {
                    if let Ok(packet) = packet {
                        self.handle_packet(packet);
                    }
                }
            );

            if let Ok(attempt) = self.fragments_pend.remove() {
                self.handle_attempt(attempt);
            }
        }
    }

    fn add_drone(&mut self, id: NodeId, sender: Sender<Packet>) {
        self.drones.insert_drone(id, sender);
        self.topology
            .insert_edge((self.id, NodeType::Client), (id, NodeType::Drone));
    }

    fn remove_drone(&mut self, id: NodeId) {
        self.drones.remove_drone(id);
        self.topology.remove_edge(self.id, id);
    }

    fn handle_packet(&mut self, packet: Packet) {
        match packet.pack_type {
            PacketType::MsgFragment(fragment) => drop(fragment),
            PacketType::FloodRequest(req) => self.begin_flood_response(req, packet.session_id),
            PacketType::FloodResponse(res) => self.handle_flood_response(res),
            PacketType::Ack(ack) => self.handle_ack(ack, packet.routing_header, packet.session_id),
            PacketType::Nack(nack) => {
                self.handle_nack(nack, packet.routing_header, packet.session_id)
            }
        }
    }

    fn handle_flood_response(&mut self, res: FloodResponse) {
        if res.flood_id + 1 == self.flood_id {
            res.path_trace
                .iter()
                .zip(res.path_trace.iter().skip(1))
                .for_each(|(u, v)| {
                    self.topology.insert_edge(*u, *v);
                });
        } else {
            panic!("Ignoring old FloodResponse");
        }
    }

    fn handle_nack(&mut self, nack: Nack, header: SourceRoutingHeader, session_id: SessionId) {
        match nack.nack_type {
            NackType::ErrorInRouting(_) => {
                // Client's fault in the routing algorithm or topology changed.
                // We must update the knowledge of the topology.
                // This also clears the dropcount and the poisoned.
                info!("Drone received ErrorInRouting (malformed packet may have been created)");
                self.begin_flood_request();
            }

            NackType::DestinationIsDrone => {
                // Client's fault in the routing algorithm or topology changed.
                // We must update the knowledge of the topology.
                // This also clears the dropcount and the poisoned.
                info!("Drone received DestinationIsDrone (malformed packet may have been created)");
                self.begin_flood_request();
            }

            NackType::Dropped => {
                info!("Packet dropped because of packet drop rate");
                // A drone dropped the packet due to the packet drop rate.
                // This may indicate that the route has an overall high pdr.
                // We first update the drop count for every node of the route.
                // We then set as poisoned every drone that exceeds DROP_TRESHOLD.
                header
                    .hops
                    .into_iter()
                    .filter(|hop| *hop != self.id)
                    .for_each(|hop| match self.drpcount.get_mut(&hop) {
                        Some(count) => {
                            *count += 1;
                            if *count > DROP_TRESHOLD {
                                self.poisoned.insert(hop);
                            }
                        }
                        None => {
                            self.drpcount.insert(hop, 1);
                        }
                    });
            }

            NackType::UnexpectedRecipient(id) => {
                info!(
                    "Drone received UnexpectedRecipient (drone may have failed to forward packet)"
                );
                // A faulty drone forwarded a packet to an unwanted neighbor.
                // We therefore make it so the faulty drone doesn't forward
                // the packet to the same unwanted neighbor (adding the unwanted
                // neighbor to the poisoned set)
                self.poisoned.insert(id);
            }
        }

        let Some(attempt) = self
            .fragments_sent
            .remove(&(session_id, nack.fragment_index))
        else {
            panic!("Could not find dropped fragment");
        };

        let _ = self.fragments_pend.add(attempt);
    }

    fn handle_ack(&mut self, ack: Ack, header: SourceRoutingHeader, session_id: SessionId) {
        header
            .hops
            .into_iter()
            .filter(|hop| *hop != self.id)
            .for_each(|hop| match self.drpcount.get_mut(&hop) {
                Some(count) => {
                    if *count > 0 {
                        *count -= 1;
                    }
                    if *count == 0 {
                        self.poisoned.remove(&hop);
                    }
                }
                None => {
                    self.drpcount.insert(hop, 0);
                }
            });

        let fragment_id = Self::get_fragment_id(ack, session_id);
        if self.fragments_sent.remove(&fragment_id).is_none() {
            panic!("Could not find acknowledged fragment");
        }
    }

    #[inline]
    fn handle_attempt(&mut self, attempt: FragmentAttempt) {
        if let Some(hops) = self
            .topology
            .bfs_without(self.id, attempt.dst, &self.poisoned)
        {
            let routing_header = SourceRoutingHeader { hop_index: 1, hops };

            let pack_type = PacketType::MsgFragment(attempt.fragment);
            let packet = Packet {
                routing_header,
                pack_type,
                session_id: attempt.session_id,
            };

            let Some(&next_id) = packet.routing_header.hops.get(1) else {
                panic!("Destination is client")
            };

            self.send_packet_to_drone(packet, next_id);
        } else {
            let _ = self.fragments_pend.add(attempt);
        }
    }

    fn begin_flood_request(&mut self) {
        let routing_header = SourceRoutingHeader {
            hop_index: 0,
            hops: Vec::new(),
        };

        let flood_req = FloodRequest {
            flood_id: self.flood_id,
            initiator_id: self.id,
            path_trace: vec![(self.id, NodeType::Client)],
        };

        let flood_req_packet = Packet {
            routing_header,
            session_id: 0,
            pack_type: PacketType::FloodRequest(flood_req),
        };

        if let Err(msg) = self.drones.send_to_drones(flood_req_packet) {
            panic!("{}", msg);
        } else {
            self.flood_id += 1;
            self.topology.clear();
            self.poisoned.clear();
            self.drpcount.clear();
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
}

#[cfg(test)]
mod client_tests {
    use crate::Client;
    use crossbeam_channel::unbounded;
    use rust_roveri::RustRoveri;
    use std::thread;
    use wg_2024::controller::DroneCommand;
    use wg_2024::controller::DroneEvent;
    use wg_2024::drone::Drone;
    // use rust_roveri::RustRoveri;
    //use std::cell::RefCell;
    use std::collections::HashMap;
    //use std::rc::Rc;
    //use wg_2024::drone::Drone;
    use std::time::Duration;
    use wg_2024::network::NodeId;
    use wg_2024::packet::{NodeType, Packet, PacketType};

    #[test]
    fn test_begin_flood_request_1() {
        // Topology:
        //              --- 2
        //             /
        // client --- 1
        //             \
        //              --- 3

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;

        // Create client channels
        let (client_recv_tx, client_recv_rx) = unbounded::<Packet>();
        let mut client = Client::new(CLIENT_ID, client_recv_rx);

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
            0.0,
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
            0.0,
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
            0.0,
        );
        let handle_3 = thread::spawn(move || drone_3.run());

        // Add senders to simulate the network
        // (client <- 1)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(CLIENT_ID, client_recv_tx))
            .expect("Cant add sender to drone 1 neighbors");

        // (client -> 1)
        client.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());

        // (1 -> 2)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(DRONE_2_ID, packet_recv_tx_2))
            .expect("Cant add drone 2 to drone 1 neighbors");

        // (2 -> 1)
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cant add drone 1 to drone 2 neighbors");

        // (1 -> 3)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(DRONE_3_ID, packet_recv_tx_3))
            .expect("Cant add drone 3 to drone 1 neighbors");

        // (3 -> 1)
        controller_recv_tx_3
            .send(DroneCommand::AddSender(
                DRONE_1_ID,
                packet_recv_tx_1.clone(),
            ))
            .expect("Cant add drone 1 to drone 3 neighbors");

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

        match (packet_1.pack_type, packet_2.pack_type) {
            (PacketType::FloodResponse(res_1), PacketType::FloodResponse(res_2)) => {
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
            _ => {}
        }

        match client.topology.bfs(CLIENT_ID, DRONE_2_ID).as_deref() {
            Some([CLIENT_ID, DRONE_1_ID, DRONE_2_ID]) => {}
            _ => panic!("Could not create a path from client to drone 2"),
        }

        match client.topology.bfs(CLIENT_ID, DRONE_3_ID).as_deref() {
            Some([CLIENT_ID, DRONE_1_ID, DRONE_3_ID]) => {}
            _ => panic!("Could not create a path from client to drone 3"),
        }

        // Crash the drones
        thread::sleep(Duration::from_millis(100));
        let _ = controller_recv_tx_1.send(DroneCommand::Crash);
        let _ = controller_recv_tx_2.send(DroneCommand::Crash);
        let _ = controller_recv_tx_3.send(DroneCommand::Crash);

        let _ = assert!(handle_1.join().is_ok(), "Drone 1 panicked");
        let _ = assert!(handle_2.join().is_ok(), "Drone 2 panicked");
        let _ = assert!(handle_3.join().is_ok(), "Drone 3 panicked");
    }

    #[test]
    fn test_begin_flood_request_2() {
        // Topology:
        //        ------ 1 ------
        //       /               \
        // client                 server
        //       \               /
        //        --- 2 --- 3 ---

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;
        const SERVER_ID: NodeId = 74;

        // Create client channels
        let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
        let mut client = Client::new(CLIENT_ID, packet_recv_rx_client);

        // Create server channels (for now a server is just a client)
        let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
        let mut server = Client::new(SERVER_ID, packet_recv_rx_server);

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
            0.0,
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
            0.0,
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
            0.0,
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
            .expect("Cant add sender to drone 1 neighbors");

        // (client <- 2)
        controller_recv_tx_2
            .send(DroneCommand::AddSender(CLIENT_ID, packet_recv_tx_client))
            .expect("Cant add sender to drone 2 neighbors");

        // (2 -> 3)
        controller_recv_tx_2
            .send(DroneCommand::AddSender(
                DRONE_3_ID,
                packet_recv_tx_3.clone(),
            ))
            .expect("Cant add drone 3 to drone 2 neighbors");

        // (2 <- 3)
        controller_recv_tx_3
            .send(DroneCommand::AddSender(DRONE_2_ID, packet_recv_tx_2))
            .expect("Cant add drone 2 to drone 3 neighbors");

        // (1 -> server)
        controller_recv_tx_1
            .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
            ))
            .expect("Cant add drone 2 to drone 1 neighbors");

        // (1 <- server)
        server.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());

        // (3 -> server)
        controller_recv_tx_3
            .send(DroneCommand::AddSender(SERVER_ID, packet_recv_tx_server))
            .expect("Cant add drone 2 to drone 3 neighbors");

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

        match (packet_1.pack_type, packet_2.pack_type) {
            (PacketType::FloodResponse(res_1), PacketType::FloodResponse(res_2)) => {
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
            _ => {}
        }

        match client.topology.bfs(CLIENT_ID, SERVER_ID).as_deref() {
            Some([CLIENT_ID, DRONE_1_ID, SERVER_ID]) => {}
            _ => panic!("Could not create a path from client to server"),
        }

        // Crash the drones
        thread::sleep(Duration::from_millis(100));
        let _ = controller_recv_tx_1.send(DroneCommand::Crash);
        let _ = controller_recv_tx_2.send(DroneCommand::Crash);
        let _ = controller_recv_tx_3.send(DroneCommand::Crash);

        let _ = assert!(handle_1.join().is_ok(), "Drone 1 panicked");
        let _ = assert!(handle_2.join().is_ok(), "Drone 2 panicked");
        let _ = assert!(handle_3.join().is_ok(), "Drone 3 panicked");
    }

    //#[test]
    //fn test_poisoned_1() {
    //}
}

fn main() {
    let (_client_recv_tx, client_recv_rx) = unbounded::<Packet>();
    let mut client = Client::new(69, client_recv_rx);

    let (tx, _rx) = unbounded::<Packet>();
    client.add_drone(0, tx);

    let (tx, _rx) = unbounded::<Packet>();
    client.add_drone(1, tx);

    client.flood_id += 1;
    let flood_response = FloodResponse {
        flood_id: 0,
        path_trace: vec![
            (69, NodeType::Client),
            (0, NodeType::Drone),
            (33, NodeType::Drone),
            (34, NodeType::Drone),
            (35, NodeType::Drone),
            (36, NodeType::Server),
        ],
    };
    client.handle_flood_response(flood_response);
    let flood_response = FloodResponse {
        flood_id: 0,
        path_trace: vec![
            (69, NodeType::Client),
            (0, NodeType::Drone),
            (33, NodeType::Drone),
            (34, NodeType::Drone),
            (70, NodeType::Drone),
            (71, NodeType::Drone),
            (36, NodeType::Server),
        ],
    };
    client.handle_flood_response(flood_response);

    println!("{:?}", client.topology.bfs(69, 36));
    println!(
        "{:?}",
        client.topology.bfs_without(69, 36, &BTreeSet::from([35]))
    );

    //client.run();
    //thread::spawn(move || client.run());
}
