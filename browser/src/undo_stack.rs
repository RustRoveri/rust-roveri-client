type Query = String;

#[derive(Clone)]
pub struct UndoStack {
    stack: Vec<Query>,
    index: usize,
}

impl UndoStack {
    pub fn new() -> Self {
        Self {
            stack: vec![String::new()],
            index: 0,
        }
    }

    pub fn prev(&mut self) -> Option<Query> {
        if self.index > 0 {
            self.index -= 1;
            self.stack.get(self.index).cloned()
        } else {
            None
        }
    }

    pub fn next(&mut self) -> Option<Query> {
        if self.index < self.stack.len() - 1 {
            self.index += 1;
            self.stack.get(self.index).cloned()
        } else {
            None
        }
    }

    pub fn push(&mut self, query: Query) {
        self.stack.truncate(self.index + 1);
        if self.stack[self.index] != query {
            self.stack.push(query);
            self.index += 1;
        }
    }
}

