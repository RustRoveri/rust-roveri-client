use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::collections::BinaryHeap;
use std::collections::VecDeque;
use wg_2024::network::NodeId;
use wg_2024::packet::NodeType;

const NETWORK_SIZE: usize = NodeId::MAX as usize;

type DropCount = u64;

pub struct Topology {
    id: NodeId,
    graph: [BTreeSet<NodeId>; NETWORK_SIZE],
    types: [NodeType; NETWORK_SIZE],
    dropcount: [DropCount; NETWORK_SIZE],
}

#[derive(Eq, PartialEq, Copy, Clone)]
struct Node {
    id: NodeId,
    dropcount: DropCount,
}

impl Node {
    fn new(id: NodeId, dropcount: DropCount) -> Node {
        Node { id, dropcount }
    }
}

impl Ord for Node {
    fn cmp(&self, other: &Self) -> Ordering {
        other.dropcount.cmp(&self.dropcount)
    }
}

impl PartialOrd for Node {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Topology {
    /// Creates a new `Topology` instance.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the client.
    ///
    /// # Returns
    ///
    /// A new `Topology` instance.
    pub fn new(id: NodeId) -> Self {
        Self {
            id,
            graph: [const { BTreeSet::new() }; NETWORK_SIZE],
            types: {
                let mut types = [NodeType::Drone; NETWORK_SIZE];
                types[id as usize] = NodeType::Client;
                types
            },
            dropcount: [0; NETWORK_SIZE],
        }
    }

    /// Inserts an edge between two nodes in the topology.
    ///
    /// # Arguments
    ///
    /// * `u` - A tuple containing the `NodeId` and `NodeType` of the first node.
    /// * `v` - A tuple containing the `NodeId` and `NodeType` of the second node.
    ///
    /// # Complexity
    ///
    /// - `O(1)`
    pub fn insert_edge(&mut self, u: (NodeId, NodeType), v: (NodeId, NodeType)) {
        let (u_id, u_type) = u;
        let (v_id, v_type) = v;
        let u_index = u_id as usize;
        let v_index = v_id as usize;

        // Set node types
        if u_id != self.id {
            self.types[u_index] = u_type;
        }
        if v_id != self.id {
            self.types[v_index] = v_type;
        }

        // Set edge
        self.graph[u_index].insert(v_id);
        self.graph[v_index].insert(u_id);
    }

    /// Removes an edge between two nodes in the topology.
    ///
    /// # Arguments
    ///
    /// * `u_id` - The `NodeId` of the first node.
    /// * `v_id` - The `NodeId` of the second node.
    ///
    /// # Complexity
    ///
    /// - `O(logn)`
    pub fn remove_edge(&mut self, u_id: NodeId, v_id: NodeId) {
        self.graph[u_id as usize].remove(&v_id);
        self.graph[v_id as usize].remove(&u_id);
    }

    /// Clears the topology, removing all edges and resetting drop counts.
    ///
    /// # Complexity
    ///
    /// - `O(n)`
    pub fn clear(&mut self) {
        self.graph.fill(const { BTreeSet::new() });
        // Types don't need to be cleared
        self.dropcount.fill(0);
    }

    /// Increases the drop count for a specified node.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the node.
    ///
    /// # Complexity
    ///
    /// - `O(1)`
    pub fn increase_dropcount(&mut self, id: NodeId) {
        let index = id as usize;
        if matches!(self.types[index], NodeType::Drone) {
            match self.dropcount.get_mut(index) {
                Some(count) if *count < DropCount::MAX => {
                    *count += 1;
                }
                Some(_) => {}
                None => panic!("Unexpected: the index is outside of the NodeId bounds"),
            }
        }
    }

    /// Decreases the drop counts for a list of nodes.
    ///
    /// # Arguments
    ///
    /// * `hops` - A `Vec` of `NodeId`s representing the nodes.
    ///
    /// # Complexity
    ///
    /// - `O(n)`
    pub fn decrease_dropcounts(&mut self, hops: Vec<NodeId>) {
        hops.into_iter()
            .filter(|id| matches!(self.types[*id as usize], NodeType::Drone))
            .for_each(|id| match self.dropcount.get_mut(id as usize) {
                Some(count) if *count > DropCount::MIN => {
                    *count -= 1;
                }
                Some(_) => {}
                None => panic!("Unexpected: the index is outside of the NodeId bounds"),
            });
    }

    /// Finds a route using the Dijkstra algorithm.
    ///
    /// # Arguments
    ///
    /// * `src` - The `NodeId` of the source node (must be a Client).
    /// * `dst` - The `NodeId` of the destination node (must be a Server).
    ///
    /// # Returns
    ///
    /// * `Some(Vec<NodeId>)` - If a route from the Client `src` to the Server `dst` exists.
    /// * `None` - If `src` is not a Client, `dst` is not a Server, or if a route does not exist.
    ///
    /// # Complexity
    ///
    /// - `O(nlogn)`
    pub fn dijkstra(&self, src: NodeId, dst: NodeId) -> Option<Vec<NodeId>> {
        if !matches!(self.types[dst as usize], NodeType::Server) {
            return None;
        }

        if !matches!(self.types[src as usize], NodeType::Client) {
            return None;
        }

        let mut heap = BinaryHeap::new();
        let mut dist = [DropCount::MAX; NETWORK_SIZE];
        let mut parents = [None; NETWORK_SIZE];
        heap.push(Node::new(dst, 0));
        dist[dst as usize] = 0;

        while let Some(Node { id: u_id, .. }) = heap.pop() {
            for &v_id in self.graph[u_id as usize].iter() {
                if v_id == src {
                    parents[v_id as usize] = Some(u_id);
                    let mut hops = Vec::from([v_id]);
                    let mut curr = v_id;
                    while let Some(parent) = parents[curr as usize] {
                        hops.push(parent);
                        curr = parent;
                    }
                    return Some(hops);
                }

                let v_dist = dist[u_id as usize] + self.dropcount[v_id as usize];
                if v_dist < dist[v_id as usize]
                    && matches!(self.types[v_id as usize], NodeType::Drone)
                {
                    dist[v_id as usize] = v_dist;
                    parents[v_id as usize] = Some(u_id);
                    heap.push(Node::new(v_id, v_dist));
                }
            }
        }

        None
    }

    /// Returns an iterator for breadth-first search (BFS) traversal of the topology.
    ///
    /// # Arguments
    ///
    /// * `src` - The `NodeId` of the source node.
    ///
    /// # Returns
    ///
    /// A `TopologyBfs` iterator for BFS traversal.
    #[allow(dead_code)]
    pub fn bfs_iter(&self, src: NodeId) -> TopologyBfs {
        TopologyBfs::new(self, src)
    }

    /// Gets the type of a node as a string.
    ///
    /// # Arguments
    ///
    /// * `id` - The `NodeId` of the node.
    ///
    /// # Returns
    ///
    /// A string representing the type of the node ("Client", "Server", or "Drone").
    pub fn get_node_type(&self, id: NodeId) -> &str {
        match self.types[id as usize] {
            NodeType::Client => "Client",
            NodeType::Server => "Server",
            NodeType::Drone => "Drone",
        }
    }
}

pub struct TopologyBfs<'a> {
    topology: &'a Topology,
    visited: [bool; NETWORK_SIZE],
    queue: VecDeque<NodeId>,
}

#[allow(dead_code)]
impl<'a> TopologyBfs<'a> {
    /// Creates a new `TopologyBfs` instance for BFS traversal.
    ///
    /// # Arguments
    ///
    /// * `topology` - A reference to the `Topology` instance.
    /// * `src` - The `NodeId` of the source node.
    ///
    /// # Returns
    ///
    /// A new `TopologyBfs` instance.
    fn new(topology: &'a Topology, src: NodeId) -> Self {
        Self {
            topology,
            visited: [false; NETWORK_SIZE],
            queue: VecDeque::from([src]),
        }
    }
}

#[allow(dead_code)]
impl Iterator for TopologyBfs<'_> {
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
    /// Formats the topology as a string for display.
    ///
    /// # Arguments
    ///
    /// * `fmt` - The `Formatter` to write the formatted string to.
    ///
    /// # Returns
    ///
    /// A `Result` indicating success or an error.
    fn fmt(&self, fmt: &mut Formatter) -> Result<(), Error> {
        let mut result = String::new();
        for (u_id, u_adj) in self.graph.iter().enumerate() {
            if !u_adj.is_empty() {
                result.push_str(&format!(
                    "{} ({}) ({}):\t",
                    u_id,
                    self.dropcount[u_id],
                    self.get_node_type(u_id as NodeId)
                ));
                let adj = u_adj
                    .iter()
                    .map(|id| format!("{} ({})", id, self.get_node_type(*id)))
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

    use wg_2024::network::NodeId;
    use wg_2024::packet::NodeType;

    #[test]
    fn test_topology_dijskstra() {
        // Topology:
        //          -- d2 --
        //         /        \
        // c --- d1          d5 --- s
        //         \        /
        //          d3 -- d4

        const CLIENT_ID: NodeId = 70;
        const DRONE_1_ID: NodeId = 71;
        const DRONE_2_ID: NodeId = 72;
        const DRONE_3_ID: NodeId = 73;
        const DRONE_4_ID: NodeId = 74;
        const DRONE_5_ID: NodeId = 75;
        const SERVER_ID: NodeId = 76;

        const CLIENT: (NodeId, NodeType) = (CLIENT_ID, NodeType::Client);
        const DRONE_1: (NodeId, NodeType) = (DRONE_1_ID, NodeType::Drone);
        const DRONE_2: (NodeId, NodeType) = (DRONE_2_ID, NodeType::Drone);
        const DRONE_3: (NodeId, NodeType) = (DRONE_3_ID, NodeType::Drone);
        const DRONE_4: (NodeId, NodeType) = (DRONE_4_ID, NodeType::Drone);
        const DRONE_5: (NodeId, NodeType) = (DRONE_5_ID, NodeType::Drone);
        const SERVER: (NodeId, NodeType) = (SERVER_ID, NodeType::Server);

        // Add edges
        let mut topology = Topology::new(CLIENT_ID);
        topology.insert_edge(CLIENT, DRONE_1);
        topology.insert_edge(DRONE_1, DRONE_2);
        topology.insert_edge(DRONE_1, DRONE_3);
        topology.insert_edge(DRONE_2, DRONE_5);
        topology.insert_edge(DRONE_3, DRONE_4);
        topology.insert_edge(DRONE_4, DRONE_5);
        topology.insert_edge(DRONE_5, SERVER);

        // Increase dropcounts
        topology.increase_dropcount(DRONE_2_ID);

        // Apply routing algorithm
        let route = topology.dijkstra(CLIENT_ID, SERVER_ID);
        assert_eq!(
            route,
            Some(vec![
                CLIENT_ID, DRONE_1_ID, DRONE_3_ID, DRONE_4_ID, DRONE_5_ID, SERVER_ID
            ])
        );
    }

    #[test]
    fn test_topology_server_avoidance() {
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

        let mut topology = Topology::new(CLIENT_ID);
        topology.insert_edge(CLIENT, SERVER_1);
        topology.insert_edge(SERVER_1, DRONE);
        topology.insert_edge(DRONE, SERVER_2);

        assert_eq!(topology.dijkstra(CLIENT_ID, SERVER_2_ID), None);
    }

    #[test]
    fn test_topology_bfs_iter() {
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

        let mut topology = Topology::new(CLIENT_ID);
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
