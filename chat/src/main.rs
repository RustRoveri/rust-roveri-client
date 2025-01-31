use chat::chat::Chat;
use client::client::Client;
use crossbeam_channel::unbounded;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use log::info;
use postcard::from_bytes;
use postcard::to_allocvec;
use rust_roveri::RustRoveri;
use rust_roveri_api::ChatRequest;
use rust_roveri_api::ChatResponse;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ClientEvent;
use rust_roveri_api::ClientGui;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::ServerCommand;
use rust_roveri_api::ServerEvent;
use rust_roveri_api::ServerType;
use rust_roveri_api::{ContentId, FloodId, FragmentId, GuiMessage, SessionId};
use server::Server;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;
use wg_2024::controller::{DroneCommand, DroneEvent};
use wg_2024::drone::Drone;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

pub struct MyApp {
    windows: Vec<Box<dyn ClientGui>>,
}

impl MyApp {
    pub fn new() -> Self {
        Self {
            windows: Vec::new(),
        }
    }

    pub fn add_client(
        &mut self,
        message_sender: Sender<GuiMessage>,
        message_receiver: Receiver<GuiMessage>,
    ) {
        let window = Box::new(Chat::new(message_sender, message_receiver));
        self.windows.push(window);
    }
}

impl eframe::App for MyApp {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        for (id, window) in self.windows.iter_mut().enumerate() {
            egui::Window::new(format!("Chat {}", id))
                .resizable(true)
                .collapsible(true)
                .show(ctx, |ui| {
                    window.ui(ctx, ui);
                });
        }
    }
}

fn main() {
    // Create chat channels 1
    let (message_sender_tx_1, message_sender_rx_1) = unbounded();
    let (message_receiver_tx_1, message_receiver_rx_1) = unbounded();

    // Create chat channels 2
    let (message_sender_tx_2, message_sender_rx_2) = unbounded();
    let (message_receiver_tx_2, message_receiver_rx_2) = unbounded();

    // Create client 1 channels
    const CLIENT_1_ID: NodeId = 71;
    let (packet_recv_tx_client_1, packet_recv_rx_client_1) = unbounded::<Packet>();
    let (command_recv_tx_client_1, command_recv_rx_client_1) = unbounded::<ClientCommand>();
    let (event_recv_tx_client_1, event_recv_rx_client_1) = unbounded::<ClientEvent>();

    // Create client 2 channels
    const CLIENT_2_ID: NodeId = 72;
    let (packet_recv_tx_client_2, packet_recv_rx_client_2) = unbounded::<Packet>();
    let (command_recv_tx_client_2, command_recv_rx_client_2) = unbounded::<ClientCommand>();
    let (event_recv_tx_client_2, event_recv_rx_client_2) = unbounded::<ClientEvent>();

    // Create drone 1 channels
    const DRONE_1_ID: NodeId = 73;
    let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
    let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
    let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

    // Create server channels
    const SERVER_ID: NodeId = 74;
    let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
    let (s00, r01) = unbounded::<ServerCommand>();
    let (s10, r11) = unbounded::<ServerEvent>();

    // Create client 1
    let mut client_1 = Client::new(
        CLIENT_1_ID,
        packet_recv_rx_client_1,
        command_recv_rx_client_1,
        event_recv_tx_client_1,
        message_sender_rx_1,
        message_receiver_tx_1,
    );
    let client_1_handle = thread::spawn(move || {
        client_1.run();
    });
    command_recv_tx_client_1
        .send(ClientCommand::AddDrone(
            DRONE_1_ID,
            packet_recv_tx_1.clone(),
        ))
        .expect("Cannot add drone 1 to client neighbors");

    // Create client 2
    let mut client_2 = Client::new(
        CLIENT_2_ID,
        packet_recv_rx_client_2,
        command_recv_rx_client_2,
        event_recv_tx_client_2,
        message_sender_rx_2,
        message_receiver_tx_2,
    );
    let client_2_handle = thread::spawn(move || {
        client_2.run();
    });
    command_recv_tx_client_2
        .send(ClientCommand::AddDrone(
            DRONE_1_ID,
            packet_recv_tx_1.clone(),
        ))
        .expect("Cannot add drone 1 to client neighbors");

    // Create drone 1
    let packet_send_1 = HashMap::new();
    let mut drone_1 = RustRoveri::new(
        DRONE_1_ID,
        controller_send_tx_1,
        controller_recv_rx_1,
        packet_recv_rx_1.clone(),
        packet_send_1,
        0.9,
    );
    let handle_1 = thread::spawn(move || drone_1.run());
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
            CLIENT_1_ID,
            packet_recv_tx_client_1.clone(),
        ))
        .expect("Cant add client 1 to drone 1 neighbors");
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
            CLIENT_2_ID,
            packet_recv_tx_client_2.clone(),
        ))
        .expect("Cant add client 2 to drone 1 neighbors");
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
            SERVER_ID,
            packet_recv_tx_server.clone(),
        ))
        .expect("Cant add client to drone 1 neighbors");

    // Create server
    let mut server = Server::new(
        SERVER_ID,
        r01,
        packet_recv_rx_server,
        s10,
        ServerType::Chat,
        //ServerType::ContentText,
        //ServerType::ContentMedia,
    );
    let server_handle = thread::spawn(move || {
        server.run();
    });
    s00.send(ServerCommand::AddDrone(
        DRONE_1_ID,
        packet_recv_tx_1.clone(),
    ));
    s00.send(ServerCommand::SetMediaPath(PathBuf::from("/tmp/")));

    let mut my_app = MyApp::new();
    my_app.add_client(message_sender_tx_1, message_receiver_rx_1);
    my_app.add_client(message_sender_tx_2, message_receiver_rx_2);
    let options = eframe::NativeOptions::default();
    eframe::run_native("Chat", options, Box::new(|cc| Ok(Box::new(my_app))));
}
