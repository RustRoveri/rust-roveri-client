use std::str;
use wg_2024::packet::{Fragment, FRAGMENT_DSIZE};

pub struct Assembler {
    fragments: Vec<[u8; FRAGMENT_DSIZE]>,
    count: usize,
    capacity: usize,
}

impl Assembler {
    pub fn new(fragment: Fragment) -> Option<Self> {
        let capacity = fragment.total_n_fragments as usize;
        let index = fragment.fragment_index as usize;
        if index < capacity {
            Some(Self {
                fragments: {
                    let mut vec = vec![[0; FRAGMENT_DSIZE]; capacity];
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

    pub fn insert_fragment(&mut self, fragment: Fragment) -> Result<(), String> {
        let capacity = fragment.total_n_fragments as usize;
        let index = fragment.fragment_index as usize;
        if capacity == self.capacity {
            if index < capacity {
                self.fragments[index] = fragment.data;
                self.count += 1;
                Ok(())
            } else {
                Err(format!("Fragment index {} is outside of bounds", index))
            }
        } else {
            Err(format!(
                "Fragment capacity ({}) is not the same as the message ({})",
                capacity, self.capacity,
            ))
        }
    }

    pub fn is_complete(&self) -> bool {
        self.count == self.capacity
    }
}

impl From<Assembler> for String {
    fn from(assembler: Assembler) -> Self {
        if assembler.is_complete() {
            let mut result = String::with_capacity(assembler.count * FRAGMENT_DSIZE);
            for fragment in assembler.fragments {
                match str::from_utf8(&fragment) {
                    Ok(fragment) => result.push_str(fragment),
                    Err(_) => panic!("Unexpected: cannot convert fragment to string"),
                }
            }
            result
        } else {
            panic!("Could not create string from incomplete assembler");
        }
    }
}

impl From<Assembler> for Vec<u8> {
    fn from(assembler: Assembler) -> Self {
        if assembler.is_complete() {
            assembler.fragments.into_iter().flatten().collect()
        } else {
            panic!("Could not create string from incomplete assembler");
        }
    }
}
