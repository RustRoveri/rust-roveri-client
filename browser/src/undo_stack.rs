type Query = String;

#[derive(Debug)]
pub struct UndoStack {
    stack: Vec<Query>,
    index: usize,
}

impl UndoStack {
    /// Creates a new `UndoStack` instance.
    ///
    /// # Returns
    ///
    /// A new `UndoStack` instance with an initial empty query.
    pub fn new() -> Self {
        Self {
            stack: vec![String::new()],
            index: 0,
        }
    }

    /// Moves to the previous query in the stack.
    ///
    /// # Returns
    ///
    /// An `Option` containing the previous query if it exists, otherwise `None`.
    pub fn prev(&mut self) -> Option<Query> {
        if self.index > 0 {
            self.index -= 1;
            self.stack.get(self.index).cloned()
        } else {
            None
        }
    }

    /// Moves to the next query in the stack.
    ///
    /// # Returns
    ///
    /// An `Option` containing the next query if it exists, otherwise `None`.
    pub fn next(&mut self) -> Option<Query> {
        if self.index < self.stack.len() - 1 {
            self.index += 1;
            self.stack.get(self.index).cloned()
        } else {
            None
        }
    }

    /// Pushes a new query onto the stack.
    ///
    /// # Arguments
    ///
    /// * `query` - The query to be pushed onto the stack.
    pub fn push(&mut self, query: Query) {
        self.stack.truncate(self.index + 1);
        if self.stack[self.index] != query {
            self.stack.push(query);
            self.index += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::undo_stack::UndoStack;

    #[test]
    fn test_push() {
        let string_1 = String::from("These");
        let string_2 = String::from("are");
        let string_3 = String::from("some");
        let string_4 = String::from("strings");

        let mut stack = UndoStack::new();
        stack.push(string_1.clone());
        stack.push(string_2.clone());
        stack.push(string_3.clone());
        stack.push(string_4.clone());

        assert_eq!(
            stack.stack,
            vec![
                String::new(),
                string_1.clone(),
                string_2.clone(),
                string_3.clone(),
                string_4.clone(),
            ]
        );
        assert_eq!(stack.index, 4);
    }

    #[test]
    fn test_prev_next() {
        let string_1 = String::from("These");
        let string_2 = String::from("are");
        let string_3 = String::from("some");
        let string_4 = String::from("strings");

        let mut stack = UndoStack::new();
        stack.push(string_1.clone());
        stack.push(string_2.clone());
        stack.push(string_3.clone());
        stack.push(string_4.clone());

        assert_eq!(stack.prev(), Some(string_3.clone()));
        assert_eq!(stack.prev(), Some(string_2.clone()));
        assert_eq!(stack.prev(), Some(string_1.clone()));
        assert_eq!(stack.prev(), Some(String::new()));

        assert_eq!(stack.next(), Some(string_1));
        assert_eq!(stack.next(), Some(string_2));
        assert_eq!(stack.next(), Some(string_3));
    }

    #[test]
    fn test_truncate() {
        let string_1 = String::from("These");
        let string_2 = String::from("are");
        let string_3 = String::from("some");
        let string_4 = String::from("strings");

        let mut stack = UndoStack::new();
        stack.push(string_1.clone());
        stack.push(string_2.clone());
        stack.push(string_3.clone());
        stack.push(string_4.clone());

        assert_eq!(stack.prev(), Some(string_3.clone()));
        assert_eq!(stack.prev(), Some(string_2.clone()));
        assert_eq!(stack.index, 2);

        let string_5 = String::from("Test");
        let string_6 = String::from("truncate");
        stack.push(string_5.clone());
        stack.push(string_6.clone());
        assert_eq!(
            stack.stack,
            vec![String::new(), string_1, string_2, string_5, string_6,]
        );
        assert_eq!(stack.index, 4);
    }
}
