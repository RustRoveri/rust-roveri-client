use crossbeam_channel::{select_biased, unbounded, Receiver, Sender};
use log::info;
use std::thread;
// use rust_roveri::RustRoveri;
//use std::cell::RefCell;
use std::collections::HashMap;
use std::mem::take;
//use std::rc::Rc;
//use wg_2024::drone::Drone;
use rust_roveri::RustRoveri;
use std::collections::BTreeSet;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    // Ack,
    FloodRequest,
    FloodResponse,
    //Fragment,
    //Nack,
    //NackType,
    NodeType,
    Packet,
    PacketType,
};

type FloodId = u64;

struct Topology {
    graph: HashMap<NodeId, Vec<NodeId>>,
    types: HashMap<NodeId, NodeType>,
}

impl Topology {
    fn new() -> Self {
        Self {
            graph: HashMap::new(),
            types: HashMap::new(),
        }
    }

    // O(1)
    fn insert_edge(&mut self, u: (NodeId, NodeType), v: (NodeId, NodeType)) {
        let (u_id, u_type) = u;
        let (v_id, v_type) = v;
        self.types.insert(u_id, u_type);
        self.types.insert(v_id, v_type);
        match self.graph.get_mut(&u_id) {
            Some(adjacents) => adjacents.push(v_id),
            None => {
                self.graph.insert(u_id, vec![v_id]);
            }
        }
        match self.graph.get_mut(&v_id) {
            Some(adjacents) => adjacents.push(u_id),
            None => {
                self.graph.insert(v_id, vec![u_id]);
            }
        }
    }

    // O(n)
    fn remove_edge(&mut self, u_id: NodeId, v_id: NodeId) {
        match self.graph.get_mut(&u_id) {
            Some(adjacents) => {
                let v_index = adjacents.iter().position(|id| *id == v_id).unwrap();
                adjacents.remove(v_index);
            }
            None => {
                self.graph.insert(u_id, vec![v_id]);
            }
        }
        match self.graph.get_mut(&u_id) {
            Some(adjacents) => {
                let v_index = adjacents.iter().position(|id| *id == v_id).unwrap();
                adjacents.remove(v_index);
            }
            None => {
                self.graph.insert(u_id, vec![v_id]);
            }
        }
    }

    // O(n)
    fn clear(&mut self) {
        self.types.clear();
        self.graph.clear();
    }

    fn calculate_path(src: NodeId, dst: NodeId) -> Vec<NodeId> {
        Vec::new()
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
}

impl DronePair {
    fn new() -> Self {
        DronePair {
            drones: [None, None],
        }
    }

    fn insert_drone(&mut self, id: NodeId, sender: Sender<Packet>) {
        match &self.drones {
            [Some((n, _)), None] if *n == id => {
                self.drones[0] = Some((id, sender));
            }
            [Some(_), Some((n, _))] if *n == id => {
                self.drones[1] = Some((id, sender));
            }
            [None, None] => {
                self.drones[0] = Some((id, sender));
            }
            [Some(_), None] => {
                self.drones[1] = Some((id, sender));
            }
            [Some(_), Some(_)] => {
                panic!("Cannot add more than 2 drones");
            }
            [None, Some(_)] => {
                panic!("Unexpected state (the first slot is empty, but the second one is taken)");
            }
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
            [Some((n, _)), _] => {
                if *n == id {
                    self.drones[0] = take(&mut self.drones[1]);
                }
            }
            [_, Some((n, _))] => {
                if *n == id {
                    self.drones[1] = None;
                }
            }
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

struct Client {
    id: NodeId,
    // command_receiver: Receiver<ClientCommand>,
    packet_receiver: Receiver<Packet>,
    drones: DronePair,
    topology: Topology,
    flood_ids: BTreeSet<(NodeId, FloodId)>,
    flood_id: FloodId,
}

impl Client {
    fn new(id: NodeId, packet_receiver: Receiver<Packet>) -> Self {
        Self {
            id,
            packet_receiver,
            drones: DronePair::new(),
            topology: Topology::new(),
            flood_ids: BTreeSet::new(),
            flood_id: 0,
        }
    }

    fn run(&mut self) {
        println!("{}", self.topology);
        //loop {
        //    select_biased!(
        //        recv(self.packet_receiver) -> packet => {
        //            if let Ok(packet) = packet {
        //                self.handle_packet(packet);
        //            }
        //        }
        //    );
        //}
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
            PacketType::FloodRequest(req) => {}
            PacketType::FloodResponse(res) => {}
            PacketType::Ack(_) => {}
            PacketType::Nack(_) => {}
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
                None => panic!("Could send FloodResponse to next hop"),
            },
            None => panic!("Could not build FloodResponse"),
        }
    }

    fn handle_flood_request(
        &mut self,
        req: FloodRequest,
        header: SourceRoutingHeader,
        session_id: u64,
    ) {
        if let Some(&(previous, _)) = req.path_trace.last() {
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
                    self.begin_flood_response(req, session_id);
                }
            } else {
                self.begin_flood_response(req, session_id);
            }
        } else {
            panic!("The flood request path trace is empty");
        }
    }

    fn handle_flood_response(&mut self, res: FloodResponse) {
        if res.flood_id == self.flood_id - 1 {
            res.path_trace
                .iter()
                .zip(res.path_trace.iter().skip(1))
                .for_each(|(u, v)| {
                    self.topology.insert_edge(*u, *v);
                });
        } else {
            info!("Ignoring old FloodResponse");
        }
    }

    fn send_packet_to_sender(&self, packet: Packet, sender: &Sender<Packet>) {
        if sender.send(packet).is_err() {
            panic!("Failed to send packet");
        }
    }
}

fn main() {
    let (_client_recv_tx, client_recv_rx) = unbounded::<Packet>();
    let mut client = Client::new(69, client_recv_rx);

    let (tx, rx) = unbounded::<Packet>();
    client.add_drone(0, tx);

    let (tx, rx) = unbounded::<Packet>();
    client.add_drone(1, tx);

    client.run();
    // thread::spawn(move || client.run());
}
