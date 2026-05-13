#![forbid(unsafe_code)]

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Clerk {
    client_id: u64,
    next_sequence: u64,
    last_known_leader: Option<u64>,
}

impl Clerk {
    pub fn new(client_id: u64) -> Self {
        Self {
            client_id,
            next_sequence: 1,
            last_known_leader: None,
        }
    }

    pub fn client_id(&self) -> u64 {
        self.client_id
    }

    pub fn next_request(&mut self) -> ClientRequestId {
        let id = ClientRequestId {
            client_id: self.client_id,
            sequence: self.next_sequence,
        };
        self.next_sequence += 1;
        id
    }

    pub fn last_known_leader(&self) -> Option<u64> {
        self.last_known_leader
    }

    pub fn observe_leader(&mut self, node_id: u64) {
        self.last_known_leader = Some(node_id);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClientRequestId {
    pub client_id: u64,
    pub sequence: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clerk_allocates_monotonic_sequence_numbers() {
        let mut clerk = Clerk::new(42);

        assert_eq!(
            clerk.next_request(),
            ClientRequestId {
                client_id: 42,
                sequence: 1
            }
        );
        assert_eq!(
            clerk.next_request(),
            ClientRequestId {
                client_id: 42,
                sequence: 2
            }
        );
    }
}

