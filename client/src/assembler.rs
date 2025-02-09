use wg_2024::packet::{Fragment, FRAGMENT_DSIZE};

pub struct Assembler {
    fragments: Vec<[u8; FRAGMENT_DSIZE]>,
    count: usize,
    capacity: usize,
}

impl Assembler {
    /// Creates a new `Assembler` instance with the given initial fragment.
    ///
    /// # Arguments
    ///
    /// * `fragment` - The initial `Fragment` to start the assembly process.
    ///
    /// # Returns
    ///
    /// An `Option` containing the new `Assembler` instance if the fragment index is within bounds, otherwise `None`.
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

    /// Inserts a fragment into the assembler.
    ///
    /// # Arguments
    ///
    /// * `fragment` - The `Fragment` to be inserted.
    ///
    /// # Returns
    ///
    /// A `Result` indicating success or an error message if the fragment index is out of bounds or the capacity does not match.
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
                "Fragment capacity ({}) does not match the message ({}) capacity",
                capacity, self.capacity,
            ))
        }
    }

    /// Checks if the assembler has received all fragments.
    ///
    /// # Returns
    ///
    /// `true` if all fragments have been received, otherwise `false`.
    pub fn is_complete(&self) -> bool {
        self.count == self.capacity
    }
}

impl From<Assembler> for Vec<u8> {
    /// Converts the `Assembler` into a `Vec<u8>` if all fragments have been received.
    ///
    /// # Panics
    ///
    /// Panics if the assembler is not complete.
    fn from(assembler: Assembler) -> Self {
        if assembler.is_complete() {
            assembler.fragments.into_iter().flatten().collect()
        } else {
            panic!("Could not create string from incomplete assembler");
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::assembler::Assembler;
    use wg_2024::packet::{Fragment, FRAGMENT_DSIZE};

    #[test]
    fn test_assembler_new() {
        let fragment = Fragment::new(5, 10, [0; FRAGMENT_DSIZE]);
        let assembler = Assembler::new(fragment);
        assert!(assembler.is_some());
    }

    #[test]
    fn test_assembler_malformed_new() {
        const FRAGMENT_INDEX: u64 = 10;
        const MESSAGE_SIZE: u64 = 5;
        let fragment = Fragment::new(FRAGMENT_INDEX, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
        let assembler = Assembler::new(fragment);
        assert!(assembler.is_none());
    }

    #[test]
    fn test_assembler_malformed_index() {
        const FRAGMENT_1_INDEX: u64 = 0;
        const FRAGMENT_2_INDEX: u64 = 11;
        const MESSAGE_SIZE: u64 = 10;

        let fragment = Fragment::new(FRAGMENT_1_INDEX, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
        let mut assembler = Assembler::new(fragment).expect("Could not create assembler");

        let fragment = Fragment::new(FRAGMENT_2_INDEX, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
        let result = assembler.insert_fragment(fragment);

        assert!(result.is_err());
    }

    #[test]
    fn test_assembler_malformed_capacity() {
        const FRAGMENT_1_INDEX: u64 = 0;
        const MESSAGE_SIZE_1: u64 = 10;
        const FRAGMENT_2_INDEX: u64 = 1;
        const MESSAGE_SIZE_2: u64 = 11;

        let fragment = Fragment::new(FRAGMENT_1_INDEX, MESSAGE_SIZE_1, [0; FRAGMENT_DSIZE]);
        let mut assembler = Assembler::new(fragment).expect("Could not create assembler");

        let fragment = Fragment::new(FRAGMENT_2_INDEX, MESSAGE_SIZE_2, [0; FRAGMENT_DSIZE]);
        let result = assembler.insert_fragment(fragment);

        assert!(result.is_err());
    }

    #[test]
    fn test_assembler_is_complete_1() {
        const MESSAGE_SIZE: u64 = 200;

        let fragment = Fragment::new(0, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
        let mut assembler = Assembler::new(fragment).expect("Could not create assembler");

        for index in 1..MESSAGE_SIZE {
            let fragment = Fragment::new(index, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
            let result = assembler.insert_fragment(fragment);
            assert!(result.is_ok());
        }

        assert!(assembler.is_complete());

        let data: Vec<u8> = assembler.into();
        assert_eq!(data, vec![0; MESSAGE_SIZE as usize * FRAGMENT_DSIZE]);
    }

    #[test]
    fn test_assembler_is_complete_2() {
        const MESSAGE_SIZE: u64 = 200;
        const START_INDEX: u64 = 30;

        let fragment = Fragment::new(START_INDEX, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
        let mut assembler = Assembler::new(fragment).expect("Could not create assembler");

        for index in (0..MESSAGE_SIZE).filter(|index| *index != START_INDEX) {
            let fragment = Fragment::new(index, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
            let result = assembler.insert_fragment(fragment);
            assert!(result.is_ok());
        }

        assert!(assembler.is_complete());

        let data: Vec<u8> = assembler.into();
        assert_eq!(data, vec![0; MESSAGE_SIZE as usize * FRAGMENT_DSIZE]);
    }

    #[test]
    fn test_assembler_is_complete_3() {
        const MESSAGE_SIZE: u64 = 200;
        const START_INDEX: u64 = 30;
        const MISSING_INDEX: u64 = 40;

        let fragment = Fragment::new(START_INDEX, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
        let mut assembler = Assembler::new(fragment).expect("Could not create assembler");

        for index in
            (0..MESSAGE_SIZE).filter(|index| *index != START_INDEX && *index != MISSING_INDEX)
        {
            let fragment = Fragment::new(index, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
            let result = assembler.insert_fragment(fragment);
            assert!(result.is_ok());
        }

        assert!(!assembler.is_complete());
    }

    #[test]
    #[should_panic]
    fn test_assembler_is_complete_4() {
        const MESSAGE_SIZE: u64 = 200;
        const START_INDEX: u64 = 30;
        const MISSING_INDEX: u64 = 40;

        let fragment = Fragment::new(START_INDEX, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
        let mut assembler = Assembler::new(fragment).expect("Could not create assembler");

        for index in
            (0..MESSAGE_SIZE).filter(|index| *index != START_INDEX && *index != MISSING_INDEX)
        {
            let fragment = Fragment::new(index, MESSAGE_SIZE, [0; FRAGMENT_DSIZE]);
            let result = assembler.insert_fragment(fragment);
            assert!(result.is_ok());
        }

        let _: Vec<u8> = assembler.into();
    }
}
