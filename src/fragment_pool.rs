use wg_2024::packet::{Fragment, FRAGMENT_DSIZE};
use std::str;

pub struct FragmentPool {
    fragments: Vec<[u8; FRAGMENT_DSIZE]>,
    count: usize,
    capacity: usize,
}

impl FragmentPool {
    pub fn new(fragment: Fragment) -> Option<Self> {
        let capacity = fragment.total_n_fragments as usize;
        let index = fragment.fragment_index as usize;
        if index < capacity {
            Some(Self {
                fragments: {
                    let mut vec = Vec::with_capacity(capacity as usize);
                    vec[index] = fragment.data;
                    vec
                },
                capacity,
                count: 1,
            })
        } else {
            None
        }
    }

    pub fn insert_fragment(&mut self, fragment: Fragment) -> Result<(), &str> {
        let capacity = fragment.total_n_fragments as usize;
        let index = fragment.fragment_index as usize;
        if capacity == self.capacity {
            if index < capacity {
                self.fragments[index] = fragment.data;
                self.count += 1;
                Ok(())
            } else {
                Err("Fragment index is outside of bounds")
            }
        } else {
            Err("Fragment capacity is not the same as the message")
        }
    }

    pub fn is_complete(&self) -> bool {
        self.count == self.capacity
    }

    pub fn into_string(self) -> Option<String> {
        if self.count == self.capacity {
            let mut result = String::with_capacity(self.count * FRAGMENT_DSIZE);
            for fragment in self.fragments {
                match str::from_utf8(&fragment) {
                    Ok(fragment) => result.push_str(fragment),
                    Err(_) => panic!("Unexpected: cannot convert to char"),
                }
            }
            Some(result)
        } else {
            None
        }
    }
}
