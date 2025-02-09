use browser::browser::Browser;
use client::client::Client;
use crossbeam_channel::unbounded;
use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use rust_roveri::RustRoveri;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ClientEvent;
use rust_roveri_api::ClientGui;
use rust_roveri_api::ClientGuiMessage;
use rust_roveri_api::GuiClientMessage;
use rust_roveri_api::ServerCommand;
use rust_roveri_api::ServerEvent;
use rust_roveri_api::ServerType;
use server::Server;
use std::collections::HashMap;
use std::thread;
use wg_2024::controller::{DroneCommand, DroneEvent};
use wg_2024::drone::Drone;
use wg_2024::network::NodeId;
use wg_2024::packet::Packet;
use std::path::PathBuf;

pub struct MyApp {
    windows: Vec<Box<dyn ClientGui>>,
}

impl Default for MyApp {
    fn default() -> Self {
        Self::new()
    }
}

impl MyApp {
    pub fn new() -> Self {
        Self {
            windows: Vec::new(),
        }
    }

    pub fn add_client(
        &mut self,
        message_sender: Sender<GuiClientMessage>,
        message_receiver: Receiver<ClientGuiMessage>,
    ) {
        let window = Box::new(Browser::new(message_sender, message_receiver));
        self.windows.push(window);
    }
}

impl eframe::App for MyApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        for (id, window) in self.windows.iter_mut().enumerate() {
            egui::Window::new(format!("Browser {}", id))
                .resizable(true)
                .collapsible(true)
                .show(ctx, |ui| {
                    window.ui(ctx, ui);
                });
        }
    }
}

fn main() {
    // Topology:
    //
    // c1    s1
    //   \  /
    //    d1
    //   /  \
    // c2    s2

    // Create browser channels 1
    let (message_sender_tx_1, message_sender_rx_1) = unbounded();
    let (message_receiver_tx_1, message_receiver_rx_1) = unbounded();

    // Create browser channels 2
    let (message_sender_tx_2, message_sender_rx_2) = unbounded();
    let (message_receiver_tx_2, message_receiver_rx_2) = unbounded();

    // Create client 1 channels
    const CLIENT_1_ID: NodeId = 71;
    let (packet_recv_tx_client_1, packet_recv_rx_client_1) = unbounded::<Packet>();
    let (command_recv_tx_client_1, command_recv_rx_client_1) = unbounded::<ClientCommand>();
    let (event_recv_tx_client_1, _event_recv_rx_client_1) = unbounded::<ClientEvent>();

    // Create client 2 channels
    const CLIENT_2_ID: NodeId = 72;
    let (packet_recv_tx_client_2, packet_recv_rx_client_2) = unbounded::<Packet>();
    let (command_recv_tx_client_2, command_recv_rx_client_2) = unbounded::<ClientCommand>();
    let (event_recv_tx_client_2, _event_recv_rx_client_2) = unbounded::<ClientEvent>();

    // Create drone 1 channels
    const DRONE_1_ID: NodeId = 73;
    let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
    let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
    let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

    // Create server 1 channels
    const SERVER_1_ID: NodeId = 74;
    let (packet_recv_tx_server_1, packet_recv_rx_server_1) = unbounded::<Packet>();
    let (command_recv_tx_server_1, command_recv_rx_server_1) = unbounded::<ServerCommand>();
    let (event_send_tx_server_1, _event_send_rx_server_1) = unbounded::<ServerEvent>();

    // Create server 2 channels
    const SERVER_2_ID: NodeId = 75;
    let (packet_recv_tx_server_2, packet_recv_rx_server_2) = unbounded::<Packet>();
    let (command_recv_tx_server_2, command_recv_rx_server_2) = unbounded::<ServerCommand>();
    let (event_send_tx_server_2, _event_send_rx_server_2) = unbounded::<ServerEvent>();

    // Create client 1
    let mut client_1 = Client::new(
        CLIENT_1_ID,
        packet_recv_rx_client_1,
        command_recv_rx_client_1,
        event_recv_tx_client_1,
        message_sender_rx_1,
        message_receiver_tx_1,
    );
    let _client_1_handle = thread::spawn(move || {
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
    let _client_2_handle = thread::spawn(move || {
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
        0.5,
    );
    let _handle_1 = thread::spawn(move || drone_1.run());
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
            SERVER_1_ID,
            packet_recv_tx_server_1.clone(),
        ))
        .expect("Cant add server 1 to drone 1 neighbors");
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
            SERVER_2_ID,
            packet_recv_tx_server_2.clone(),
        ))
        .expect("Cant add server 2 to drone 1 neighbors");

    // Create server 1
    let mut server_1 = Server::new(
        SERVER_1_ID,
        command_recv_rx_server_1,
        packet_recv_rx_server_1,
        event_send_tx_server_1,
        ServerType::ContentText,
    );
    let _server_handle_1 = thread::spawn(move || {
        server_1.run();
    });
    command_recv_tx_server_1
        .send(ServerCommand::AddDrone(
            DRONE_1_ID,
            packet_recv_tx_1.clone(),
        ))
        .expect("Cannot add drone 1 to server 1 neighbors");
    command_recv_tx_server_1
        .send(ServerCommand::SetMediaPath(PathBuf::from(
            "../content/text_build",
        )))
        .expect("Cannot send SetMediaPath to server 1");

    // Create server 2
    let mut server_2 = Server::new(
        SERVER_2_ID,
        command_recv_rx_server_2,
        packet_recv_rx_server_2,
        event_send_tx_server_2,
        ServerType::ContentMedia,
    );
    let _server_handle_2 = thread::spawn(move || {
        server_2.run();
    });
    command_recv_tx_server_2
        .send(ServerCommand::AddDrone(
            DRONE_1_ID,
            packet_recv_tx_1.clone(),
        ))
        .expect("Cannot add drone 1 to server 2 neighbors");
    command_recv_tx_server_2
        .send(ServerCommand::SetMediaPath(PathBuf::from(
            "../content/media",
        )))
        .expect("Cannot send SetMediaPath to server 2");

    let mut my_app = MyApp::default();
    my_app.add_client(message_sender_tx_1, message_receiver_rx_1);
    my_app.add_client(message_sender_tx_2, message_receiver_rx_2);
    let options = eframe::NativeOptions::default();
    let _ = eframe::run_native("Browser", options, Box::new(|_cc| Ok(Box::new(my_app))));
}
