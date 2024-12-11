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

pub struct Topology {
    graph: BTreeMap<NodeId, BTreeSet<NodeId>>,
    types: BTreeMap<NodeId, NodeType>,
}

impl Topology {
    pub fn new() -> Self {
        Self {
            graph: BTreeMap::new(),
            types: BTreeMap::new(),
        }
    }

    // O(1)
    pub fn insert_edge(&mut self, u: (NodeId, NodeType), v: (NodeId, NodeType)) {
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
    pub fn remove_edge(&mut self, u_id: NodeId, v_id: NodeId) {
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
    pub fn clear(&mut self) {
        self.types.clear();
        self.graph.clear();
    }

    pub fn bfs_without(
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
    pub fn bfs(&self, src: NodeId, dst: NodeId) -> Option<Vec<NodeId>> {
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

    pub fn get_node_type(&self, id: &NodeId) -> String {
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
