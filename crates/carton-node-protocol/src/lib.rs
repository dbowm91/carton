mod messages;

pub use messages::{
    encode_message, parse_message, CommandAck, InstanceStatusReport, NodeHeartbeat, NodeMessage,
    RegisterNode, StartInstanceCommand,
};

use serde::{Deserialize, Serialize};

use carton_wire::Endpoint;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartInstanceResult {
    pub endpoints: Vec<Endpoint>,
}
