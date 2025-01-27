use queues::CircularBuffer;
use queues::IsQueue;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use wg_2024::network::NodeId;
use wg_2024::packet::NodeType;

const NETWORK_SIZE: usize = NodeId::MAX as usize;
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

    // O(logn)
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

    // O(n + m)
    pub fn bfs_poisoned(&self, src: NodeId, dst: NodeId) -> Option<Vec<NodeId>> {
        let mut queue = VecDeque::<NodeId>::new();
        let mut visited = [false; NETWORK_SIZE];
        let mut parents = [None; NETWORK_SIZE];
        queue.push_back(src);
        visited[src as usize] = true;

        while let Some(u) = queue.pop_front() {
            for &v in self.graph[u as usize].iter() {
                if self.poisoned[v as usize] {
                    println!("{} poisoned!", v);
                }

                if v == dst {
                    parents[v as usize] = Some(u);
                    let mut hops = Vec::from([v]);
                    let mut curr = v;
                    while let Some(parent) = parents[curr as usize] {
                        hops.push(parent);
                        curr = parent;
                    }
                    return Some(hops.into_iter().rev().collect());
                } else if !visited[v as usize]
                    && !self.poisoned[v as usize]
                    && matches!(self.types[v as usize], NodeType::Drone)
                {
                    visited[v as usize] = true;
                    parents[v as usize] = Some(u);
                    let _ = queue.push_back(v);
                }
            }
        }

        None
    }

    // O(n + m)
    pub fn bfs(&self, src: NodeId, dst: NodeId) -> Option<Vec<NodeId>> {
        let mut queue = VecDeque::new();
        let mut visited = [false; NETWORK_SIZE];
        let mut parents = [None; NETWORK_SIZE];
        let _ = queue.push_back(src);
        visited[src as usize] = true;

        while let Some(u) = queue.pop_front() {
            for &v in self.graph[u as usize].iter() {
                if v == dst {
                    parents[v as usize] = Some(u);
                    let mut hops = Vec::from([v]);
                    let mut curr = v;
                    while let Some(parent) = parents[curr as usize] {
                        hops.push(parent);
                        curr = parent;
                    }
                    return Some(hops.into_iter().rev().collect());
                } else if !visited[v as usize] && matches!(self.types[v as usize], NodeType::Drone)
                {
                    visited[v as usize] = true;
                    parents[v as usize] = Some(u);
                    let _ = queue.push_back(v);
                }
            }
        }

        None
    }

    fn bfs_iter(&self, src: NodeId) -> TopologyBfs {
        TopologyBfs::new(&self, src)
    }

    pub fn get_node_type(&self, id: NodeId) -> &str {
        match self.types[id as usize] {
            NodeType::Client => "(Client)",
            NodeType::Server => "(Server)",
            NodeType::Drone => "(Drone)",
        }
    }

    pub fn increase_dropcount(&mut self, hop: NodeId) {
        let index = hop as usize;
        if matches!(self.types[index], NodeType::Drone) {
            match self.dropcount.get_mut(index) {
                Some(count) => {
                    *count += 1;
                    self.poisoned[index] = *count > DROP_THRESHOLD;
                }
                None => panic!("The node id is outside of the u8 bounds"),
            }
        }
    }

    pub fn increase_dropcounts(&mut self, hops: Vec<NodeId>) {
        hops.into_iter()
            .for_each(|hop| self.increase_dropcount(hop));
    }

    pub fn decrease_dropcounts(&mut self, hops: Vec<NodeId>) {
        hops.into_iter()
            .filter(|&id| matches!(self.types[id as usize], NodeType::Drone))
            .for_each(|hop| {
                let index = hop as usize;
                match self.dropcount.get_mut(index) {
                    Some(count) => {
                        if *count > 0 {
                            *count -= 1;
                            self.poisoned[index] = *count > DROP_THRESHOLD;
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
        self.bfs_iter(src)
            .filter(|&node| matches!(self.types[node as usize], NodeType::Server))
            .collect()
    }
}

struct TopologyBfs<'a> {
    topology: &'a Topology,
    visited: [bool; NETWORK_SIZE],
    queue: VecDeque<NodeId>,
}

impl<'a> TopologyBfs<'a> {
    fn new(topology: &'a Topology, src: NodeId) -> Self {
        Self {
            topology,
            visited: [false; NETWORK_SIZE],
            queue: VecDeque::from([src]),
        }
    }
}

impl<'a> Iterator for TopologyBfs<'a> {
    type Item = NodeId;
    fn next(&mut self) -> Option<NodeId> {
        while let Some(u) = self.queue.pop_front() {
            if !self.visited[u as usize] {
                self.visited[u as usize] = true;
                for &v in self.topology.graph[u as usize].iter() {
                    self.queue.push_back(v);
                }
                return Some(u);
            }
        }

        None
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
                result.push_str(" ");
                result.push_str(self.get_node_type(u_id as NodeId));
                result.push_str(":\t");
                let adj = u_adj
                    .iter()
                    .map(|id| {
                        let mut v_str = format!("{}", id);
                        if self.poisoned[*id as usize] {
                            v_str.push_str("*");
                        }
                        v_str.push_str(" ");
                        v_str.push_str(self.get_node_type(*id));
                        v_str
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                result.push_str(&adj);
                result.push('\n');
            }
        }
        write!(fmt, "{}", result)
    }
}

#[cfg(test)]
mod tests {
    use crate::topology::Topology;
    use queues::CircularBuffer;
    use queues::IsQueue;
    use std::collections::BTreeSet;
    use std::collections::VecDeque;
    use wg_2024::network::NodeId;
    use wg_2024::packet::NodeType;

    #[test]
    fn test_bfs_default() {
        // Topology:
        //
        //   d3
        //  /  \
        // c    d2 --- d4 --- s
        //  \  /
        //   d1

        const CLIENT_ID: NodeId = 1;
        const DRONE_1_ID: NodeId = 2;
        const DRONE_2_ID: NodeId = 3;
        const DRONE_3_ID: NodeId = 4;
        const DRONE_4_ID: NodeId = 5;
        const SERVER_ID: NodeId = 6;

        const CLIENT: (NodeId, NodeType) = (CLIENT_ID, NodeType::Client);
        const DRONE_1: (NodeId, NodeType) = (DRONE_1_ID, NodeType::Drone);
        const DRONE_2: (NodeId, NodeType) = (DRONE_2_ID, NodeType::Drone);
        const DRONE_3: (NodeId, NodeType) = (DRONE_3_ID, NodeType::Drone);
        const DRONE_4: (NodeId, NodeType) = (DRONE_4_ID, NodeType::Drone);
        const SERVER: (NodeId, NodeType) = (SERVER_ID, NodeType::Server);

        let mut topology = Topology::new();
        topology.insert_edge(CLIENT, DRONE_1);
        topology.insert_edge(DRONE_1, DRONE_2);
        topology.insert_edge(DRONE_2, DRONE_3);
        topology.insert_edge(DRONE_3, CLIENT);
        topology.insert_edge(DRONE_2, DRONE_4);
        topology.insert_edge(DRONE_4, SERVER);

        let route = topology.bfs_poisoned(CLIENT_ID, SERVER_ID);
        assert_eq!(
            route,
            Some(vec![
                CLIENT_ID, DRONE_1_ID, DRONE_2_ID, DRONE_4_ID, SERVER_ID
            ])
        );
    }

    #[test]
    fn test_bfs_server_avoidance() {
        // Topology:
        //   --- s2 (4)
        //  /
        // d (3) ---
        //          \
        //           s1 (2) [This link should block our packet]
        //          /
        // c (1) ---

        const CLIENT_ID: NodeId = 1;
        const SERVER_1_ID: NodeId = 2;
        const DRONE_ID: NodeId = 3;
        const SERVER_2_ID: NodeId = 4;

        const CLIENT: (NodeId, NodeType) = (CLIENT_ID, NodeType::Client);
        const SERVER_1: (NodeId, NodeType) = (SERVER_1_ID, NodeType::Server);
        const DRONE: (NodeId, NodeType) = (DRONE_ID, NodeType::Drone);
        const SERVER_2: (NodeId, NodeType) = (SERVER_2_ID, NodeType::Server);

        let mut topology = Topology::new();
        topology.insert_edge(CLIENT, SERVER_1);
        topology.insert_edge(SERVER_1, DRONE);
        topology.insert_edge(DRONE, SERVER_2);

        assert_eq!(topology.bfs_poisoned(CLIENT_ID, DRONE_ID), None);
    }

    #[test]
    fn test_bfs_iter() {
        // Topology:
        //
        //   d3
        //  /  \
        // c    d2 --- d4 --- s
        //  \  /
        //   d

        const CLIENT_ID: NodeId = 1;
        const DRONE_1_ID: NodeId = 2;
        const DRONE_2_ID: NodeId = 3;
        const DRONE_3_ID: NodeId = 4;
        const DRONE_4_ID: NodeId = 5;
        const SERVER_ID: NodeId = 6;

        const CLIENT: (NodeId, NodeType) = (CLIENT_ID, NodeType::Client);
        const DRONE_1: (NodeId, NodeType) = (DRONE_1_ID, NodeType::Drone);
        const DRONE_2: (NodeId, NodeType) = (DRONE_2_ID, NodeType::Drone);
        const DRONE_3: (NodeId, NodeType) = (DRONE_3_ID, NodeType::Drone);
        const DRONE_4: (NodeId, NodeType) = (DRONE_4_ID, NodeType::Drone);
        const SERVER: (NodeId, NodeType) = (SERVER_ID, NodeType::Server);

        let mut topology = Topology::new();
        topology.insert_edge(CLIENT, DRONE_1);
        topology.insert_edge(DRONE_1, DRONE_2);
        topology.insert_edge(DRONE_2, DRONE_3);
        topology.insert_edge(DRONE_3, CLIENT);
        topology.insert_edge(DRONE_2, DRONE_4);
        topology.insert_edge(DRONE_4, SERVER);

        let tree: Vec<NodeId> = topology.bfs_iter(CLIENT_ID).collect();
        assert_eq!(
            tree,
            vec![CLIENT_ID, DRONE_1_ID, DRONE_3_ID, DRONE_2_ID, DRONE_4_ID, SERVER_ID]
        );
    }
}
