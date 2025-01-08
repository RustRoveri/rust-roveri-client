use queues::CircularBuffer;
use queues::IsQueue;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use wg_2024::network::NodeId;
use wg_2024::packet::NodeType;

const NETWORK_SIZE: usize = u8::MAX as usize;
const DROP_THRESHOLD: u8 = 64;

pub struct Topology {
    graph: [BTreeSet<NodeId>; NETWORK_SIZE],
    types: [NodeType; NETWORK_SIZE],
    poisoned: [bool; NETWORK_SIZE],
    dropcount: [u8; NETWORK_SIZE],
}

impl Topology {
    pub fn new() -> Self {
        Self {
            graph: [const { BTreeSet::new() }; NETWORK_SIZE],
            types: [NodeType::Drone; NETWORK_SIZE],
            poisoned: [false; NETWORK_SIZE],
            dropcount: [0; NETWORK_SIZE],
        }
    }

    // O(1)
    pub fn insert_edge(&mut self, u: (NodeId, NodeType), v: (NodeId, NodeType)) {
        let (u_id, u_type) = u;
        let (v_id, v_type) = v;
        let u_index = u_id as usize;
        let v_index = v_id as usize;

        // Set node types
        self.types[u_index] = u_type;
        self.types[v_index] = v_type;

        // Set edge
        self.graph[u_index].insert(v_id);
        self.graph[v_index].insert(u_id);
    }

    // O(n)
    pub fn remove_edge(&mut self, u_id: NodeId, v_id: NodeId) {
        self.graph[u_id as usize].remove(&v_id);
        self.graph[v_id as usize].remove(&u_id);
    }

    // O(n)
    pub fn clear(&mut self) {
        // Types doesn't need to be cleared
        self.graph.fill(const { BTreeSet::new() });
        self.poisoned.fill(false);
        self.dropcount.fill(0);
    }

    // O(n + m) = O(n^2)
    pub fn bfs_without(&self, src: NodeId, dst: NodeId) -> Option<Vec<NodeId>> {
        let mut queue = VecDeque::<NodeId>::new();
        let mut visited = [false; NETWORK_SIZE];
        let mut parents = [None; NETWORK_SIZE];
        queue.push_back(src);
        visited[src as usize] = true;

        while let Some(mut u) = queue.pop_front() {
            if u == dst {
                let mut hops = Vec::from([u]);
                while let Some(parent) = parents[u as usize] {
                    hops.push(parent);
                    u = parent;
                }
                return Some(hops.into_iter().rev().collect());
            }

            for &v in self.graph[u as usize].iter() {
                if !visited[v as usize]
                    && matches!(self.types[v as usize], NodeType::Drone)
                    && !self.poisoned[v as usize]
                {
                    visited[v as usize] = true;
                    parents[v as usize] = Some(u);
                    queue.push_back(v);
                }
            }
        }

        None
    }

    pub fn bfs(&self, src: NodeId, dst: NodeId) -> Option<Vec<NodeId>> {
        let mut queue = CircularBuffer::new(NETWORK_SIZE);
        let mut visited = [false; NETWORK_SIZE];
        let mut parents = [None; NETWORK_SIZE];
        let _ = queue.add(src);
        visited[src as usize] = true;

        while let Ok(mut u) = queue.remove() {
            if u == dst {
                let mut hops = Vec::from([u]);
                while let Some(parent) = parents[u as usize] {
                    hops.push(parent);
                    u = parent;
                }
                return Some(hops.into_iter().rev().collect());
            }

            for &v in self.graph[u as usize].iter() {
                if !visited[v as usize] && matches!(self.types[v as usize], NodeType::Drone) {
                    visited[v as usize] = true;
                    parents[v as usize] = Some(u);
                    let _ = queue.add(v);
                }
            }
        }

        None
    }

    pub fn get_node_type(&self, id: NodeId) -> String {
        match self.types[id as usize] {
            NodeType::Client => " (Client)".to_string(),
            NodeType::Server => " (Server)".to_string(),
            NodeType::Drone => " (Drone)".to_string(),
        }
    }

    pub fn increase_dropcount(&mut self, hops: Vec<NodeId>) {
        hops.into_iter()
            .filter(|&id| matches!(self.types[id as usize], NodeType::Drone))
            .for_each(|hop| {
                let index = hop as usize;
                match self.dropcount.get_mut(index) {
                    Some(count) => {
                        if *count < DROP_THRESHOLD - 1 {
                            *count += 1;
                            self.poisoned[index] = true;
                        }
                    }
                    None => panic!("The node id is outside of the u8 bounds"),
                }
            });
    }

    pub fn decrease_dropcount(&mut self, hops: Vec<NodeId>) {
        hops.into_iter()
            .filter(|&id| matches!(self.types[id as usize], NodeType::Drone))
            .for_each(|hop| {
                let index = hop as usize;
                match self.dropcount.get_mut(index) {
                    Some(count) => {
                        if *count > 0 {
                            *count -= 1;
                            if *count == 0 {
                                self.poisoned[index] = false;
                            }
                        }
                    }
                    None => panic!("The node id is outside of the u8 bounds"),
                }
            });
    }

    pub fn insert_poisoned(&mut self, id: NodeId) {
        self.poisoned[id as usize] = true;
    }

    pub fn get_servers(&self, src: NodeId) -> Vec<NodeId> {
        let mut queue = CircularBuffer::new(NETWORK_SIZE);
        let mut visited = [false; NETWORK_SIZE];
        let mut servers = Vec::new();
        let _ = queue.add(src);
        visited[src as usize] = true;

        while let Ok(u) = queue.remove() {
            if matches!(self.types[u as usize], NodeType::Server) {
                servers.push(u);
            }

            for &v in self.graph[u as usize].iter() {
                if !visited[v as usize] {
                    visited[v as usize] = true;
                    let _ = queue.add(v);
                }
            }
        }

        servers
    }
}

use std::fmt::Display;
use std::fmt::Error;
use std::fmt::Formatter;

impl Display for Topology {
    fn fmt(&self, fmt: &mut Formatter) -> Result<(), Error> {
        let mut result = String::new();
        for (u_id, u_adj) in self.graph.iter().enumerate() {
            if u_adj.len() > 0 {
                result.push_str(&u_id.to_string());
                result.push_str(&self.get_node_type(u_id as NodeId));
                result.push_str(":\t");
                let adj = u_adj
                    .iter()
                    .map(|id| format!("{}{}", id, self.get_node_type(*id)))
                    .collect::<Vec<_>>()
                    .join(", ");
                result.push_str(&adj);
                result.push('\n');
            }
        }
        write!(fmt, "{}", result)
    }
}
