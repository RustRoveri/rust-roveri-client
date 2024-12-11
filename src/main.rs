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

type FloodId = u64;
type SessionId = u64;
type SourceId = u64;
type FragmentIndex = u64;

struct Topology {
    graph: BTreeMap<NodeId, BTreeSet<NodeId>>,
    types: BTreeMap<NodeId, NodeType>,
}

impl Topology {
    fn new() -> Self {
        Self {
            graph: BTreeMap::new(),
            types: BTreeMap::new(),
        }
    }

    // O(1)
    fn insert_edge(&mut self, u: (NodeId, NodeType), v: (NodeId, NodeType)) {
        let (u_id, u_type) = u;
        let (v_id, v_type) = v;
        self.types.insert(u_id, u_type);
        self.types.insert(v_id, v_type);
        match self.graph.get_mut(&u_id) {
            Some(adjacents) => {
                adjacents.insert(v_id);
            }
            None => {
                self.graph.insert(u_id, BTreeSet::from([v_id]));
            }
        };
        match self.graph.get_mut(&v_id) {
            Some(adjacents) => {
                adjacents.insert(u_id);
            }
            None => {
                self.graph.insert(v_id, BTreeSet::from([u_id]));
            }
        };
    }

    // O(n)
    fn remove_edge(&mut self, u_id: NodeId, v_id: NodeId) {
        match self.graph.get_mut(&u_id) {
            Some(adjacents) => {
                adjacents.remove(&v_id);
            }
            None => {
                panic!("Trying to remove unexistent edge");
            }
        }
        match self.graph.get_mut(&v_id) {
            Some(adjacents) => {
                adjacents.remove(&u_id);
            }
            None => {
                panic!("Trying to remove unexistent edge");
            }
        }
    }

    // O(nlogn + m) = O(n^2)
    fn clear(&mut self) {
        self.types.clear();
        self.graph.clear();
    }

    fn bfs_without(
        &self,
        src: NodeId,
        dst: NodeId,
        poisoned: &BTreeSet<NodeId>,
    ) -> Option<Vec<NodeId>> {
        let mut queue = VecDeque::<NodeId>::new();
        let mut visited = HashSet::<NodeId>::new();
        let mut parents = HashMap::<NodeId, NodeId>::new();
        queue.push_back(src);
        visited.insert(src);

        while let Some(mut u) = queue.pop_front() {
            if u == dst {
                let mut hops = VecDeque::from([u]);
                while let Some(parent) = parents.get(&u) {
                    hops.push_front(*parent);
                    u = *parent;
                }
                return Some(hops.into());
            }

            if let Some(adjacents) = self.graph.get(&u) {
                for v in adjacents {
                    if visited.insert(*v) && !poisoned.contains(v) {
                        parents.insert(*v, u);
                        queue.push_back(*v);
                    }
                }
            }
        }

        None
    }

    // O(n + m) = O(n^2)
    fn bfs(&self, src: NodeId, dst: NodeId) -> Option<Vec<NodeId>> {
        let mut queue = VecDeque::<NodeId>::new();
        let mut visited = HashSet::<NodeId>::new();
        let mut parents = HashMap::<NodeId, NodeId>::new();
        queue.push_back(src);
        visited.insert(src);

        while let Some(mut u) = queue.pop_front() {
            if u == dst {
                let mut hops = VecDeque::from([u]);
                while let Some(parent) = parents.get(&u) {
                    hops.push_front(*parent);
                    u = *parent;
                }
                return Some(hops.into());
            }

            if let Some(adjacents) = self.graph.get(&u) {
                for v in adjacents {
                    if visited.insert(*v) {
                        parents.insert(*v, u);
                        queue.push_back(*v);
                    }
                }
            }
        }

        None
    }

    fn get_node_type(&self, id: &NodeId) -> String {
        match self.types.get(id) {
            Some(NodeType::Client) => " (Client)".to_string(),
            Some(NodeType::Server) => " (Server)".to_string(),
            Some(NodeType::Drone) => " (Drone)".to_string(),
            _ => " (Unknown)".to_string(),
        }
    }
}

use std::fmt::Display;
use std::fmt::Error;
use std::fmt::Formatter;

impl Display for Topology {
    fn fmt(&self, fmt: &mut Formatter) -> Result<(), Error> {
        let mut result = String::new();
        for (u_id, u_adj) in self.graph.iter() {
            result.push_str(&u_id.to_string());
            result.push_str(&self.get_node_type(u_id));
            result.push_str(":\t");
            let adj = u_adj
                .iter()
                .map(|id| format!("{}{}", id, self.get_node_type(id)))
                .collect::<Vec<_>>()
                .join(", ");
            result.push_str(&adj);
            result.push_str("\n");
        }
        write!(fmt, "{}", result)
    }
}

struct DronePair {
    drones: [Option<(NodeId, Sender<Packet>)>; 2],
    index: u8,
}

impl DronePair {
    fn new() -> Self {
        DronePair {
            index: 0,
            drones: [None, None],
        }
    }

    fn insert_drone(&mut self, id: NodeId, sender: Sender<Packet>) {
        if self.index < 2 {
            self.drones[self.index as usize] = Some((id, sender));
            self.index += 1;
        } else {
            panic!("Cannot add more than 2 drones");
        }
    }

    fn get_drone(&self, id: NodeId) -> Option<&Sender<Packet>> {
        match &self.drones {
            [Some((n, sender)), _] if *n == id => Some(sender),
            [_, Some((n, sender))] if *n == id => Some(sender),
            _ => None,
        }
    }

    fn contains_drone(&self, id: NodeId) -> bool {
        match &self.drones {
            [Some((n, _)), _] | [_, Some((n, _))] if *n == id => true,
            _ => false,
        }
    }

    fn get_other_drone(&self, id: NodeId) -> Option<&Sender<Packet>> {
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

    fn remove_drone(&mut self, id: NodeId) {
        match &self.drones {
            [Some((n, _)), _] if *n == id => self.drones[0] = take(&mut self.drones[1]),
            [_, Some((n, _))] if *n == id => self.drones[1] = None,
            _ => {}
        }
    }

    fn send_to_first(&self, packet: Packet) -> Result<(), &str> {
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

#[derive(Clone)]
struct FragmentAttempt {
    dst: NodeId,
    session_id: SessionId,
    fragment: Fragment,
}
type FragmentId = (SessionId, FragmentIndex);

struct Client {
    id: NodeId,
    // command_receiver: Receiver<ClientCommand>,
    packet_receiver: Receiver<Packet>,
    drones: DronePair,
    topology: Topology,
    poisoned: BTreeSet<NodeId>,
    flood_ids: BTreeSet<(NodeId, FloodId)>,
    flood_id: FloodId,

    fragments_pend: CircularBuffer<FragmentAttempt>,
    fragments_sent: BTreeMap<FragmentId, FragmentAttempt>,
}

const BUFFER_LEN: usize = 1024;

impl Client {
    fn new(id: NodeId, packet_receiver: Receiver<Packet>) -> Self {
        Self {
            id,
            packet_receiver,
            drones: DronePair::new(),
            topology: Topology::new(),
            poisoned: BTreeSet::new(),
            flood_ids: BTreeSet::new(),
            flood_id: 0,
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
            PacketType::MsgFragment(fragment) => {}
            PacketType::FloodRequest(req) => {
                self.handle_flood_request(req, packet.routing_header, packet.session_id)
            }
            PacketType::FloodResponse(res) => self.handle_flood_response(res),
            PacketType::Ack(ack) => {}
            PacketType::Nack(nack) => self.handle_nack(nack, packet.session_id),
        }
    }

    fn handle_flood_request(
        &mut self,
        req: FloodRequest,
        header: SourceRoutingHeader,
        session_id: u64,
    ) {
        let Some(&(previous, _)) = req.path_trace.last() else {
            panic!("The flood request path trace is empty");
        };

        if self.flood_ids.insert((previous, req.flood_id)) {
            if let Some(other) = self.drones.get_other_drone(previous) {
                let flood_req = FloodRequest {
                    flood_id: req.flood_id,
                    initiator_id: req.initiator_id,
                    path_trace: {
                        let mut trace = req.path_trace;
                        trace.push((self.id, NodeType::Client));
                        trace
                    },
                };
                let flood_req_packet = Packet {
                    routing_header: header,
                    session_id,
                    pack_type: PacketType::FloodRequest(flood_req),
                };
                self.send_packet_to_sender(flood_req_packet, other);
            } else {
                // Client is the last node of the path
                self.begin_flood_response(req, session_id);
            }
        } else {
            // Flood id is already received
            self.begin_flood_response(req, session_id);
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

    fn handle_nack(&mut self, nack: Nack, session_id: SessionId) {
        match nack.nack_type {
            NackType::ErrorInRouting(_) => {
                info!("Drone received ErrorInRouting (malformed packet may have been created)");
                self.begin_flood_request(); // Client error, update topology
            }
            NackType::DestinationIsDrone => {
                panic!(
                    "Drone received DestinationIsDrone (malformed packet may have been created)"
                );
                self.begin_flood_request(); // Client error, update topology
            }
            NackType::Dropped => {
                info!("Packet dropped because of packet drop rate");
            }
            NackType::UnexpectedRecipient(id) => {
                info!(
                    "Drone received UnexpectedRecipient (drone may have failed to forward packet)"
                );
                self.poisoned.insert(id); // Drone error, update poisoned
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

    fn handle_ack(&mut self, ack: Ack, session_id: SessionId) {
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

        if let Err(msg) = self.drones.send_to_first(flood_req_packet) {
            panic!("{}", msg);
        } else {
            self.flood_id += 1;
            self.topology.clear();
        }
    }

    fn begin_flood_response(&self, req: FloodRequest, session_id: u64) {
        let flood_res = FloodResponse {
            flood_id: req.flood_id,
            path_trace: {
                let mut trace = req.path_trace;
                trace.push((self.id, NodeType::Drone));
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
    use crossbeam_channel::{unbounded, Receiver, Sender};
    use log::info;
    use rust_roveri::RustRoveri;
    use std::thread;
    use wg_2024::controller::DroneCommand;
    use wg_2024::controller::DroneEvent;
    use wg_2024::drone::Drone;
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
    use std::collections::BTreeSet;
    use wg_2024::network::{NodeId, SourceRoutingHeader};
    use wg_2024::packet::{
        Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    };

    #[test]
    fn test_begin_flood_request_1() {
        // Topology:
        //             --- 2
        //            /
        // rx/tx --- 1
        //            \
        //             --- 3

        // Set parameters
        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;

        // Create client 1 channels
        let (client_recv_tx, client_recv_rx) = unbounded::<Packet>();
        let mut client = Client::new(CLIENT_ID, client_recv_rx);

        // Create drone 1 channels
        let (controller_send_tx_1, controller_send_rx_1) = unbounded::<DroneEvent>();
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
        let (controller_send_tx_2, controller_send_rx_2) = unbounded::<DroneEvent>();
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
        let (controller_send_tx_3, controller_send_rx_3) = unbounded::<DroneEvent>();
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

        client.handle_packet(packet_1.clone()); // TODO: make event loop handle this
        client.handle_packet(packet_2.clone()); // TODO: make event loop handle this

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

        match client.topology.bfs(CLIENT_ID, DRONE_3_ID).as_deref() {
            Some([CLIENT_ID, DRONE_1_ID, DRONE_3_ID]) => {}
            _ => panic!("Could not create a path from client to drone 3"),
        }

        match client.topology.bfs(CLIENT_ID, DRONE_2_ID).as_deref() {
            Some([CLIENT_ID, DRONE_1_ID, DRONE_2_ID]) => {}
            _ => panic!("Could not create a path from client to drone 3"),
        }
    }

    //#[test]
    //fn test_poisoned_1() {
    //}
}

fn main() {
    let (_client_recv_tx, client_recv_rx) = unbounded::<Packet>();
    let mut client = Client::new(69, client_recv_rx);

    let (tx, rx) = unbounded::<Packet>();
    client.add_drone(0, tx);

    let (tx, rx) = unbounded::<Packet>();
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
