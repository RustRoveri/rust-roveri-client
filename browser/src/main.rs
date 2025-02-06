use browser::browser::Browser;
use client::client::Client;
use crossbeam_channel::unbounded;
use eframe::egui;
use rust_roveri::RustRoveri;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ClientEvent;
use rust_roveri_api::ClientGui;
use rust_roveri_api::ServerCommand;
use rust_roveri_api::ServerEvent;
use rust_roveri_api::ServerType;
use server::Server;
use std::collections::HashMap;
use std::path::PathBuf;
use std::thread;
use wg_2024::controller::DroneCommand;
use wg_2024::controller::DroneEvent;
use wg_2024::drone::Drone;
use wg_2024::network::NodeId;
use wg_2024::packet::Packet;

struct MyApp {
    browser: Box<dyn ClientGui>,
}

impl MyApp {
    fn new(browser: Browser) -> Self {
        Self {
            browser: Box::new(browser),
        }
    }
}

impl eframe::App for MyApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        egui::Window::new("Browser")
            .resizable(true)
            .collapsible(true)
            .show(ctx, |ui| {
                self.browser.ui(ctx, ui);
            });
    }
}

fn main() {
    // Create browser
    let (message_sender_tx, message_sender_rx) = unbounded();
    let (message_receiver_tx, message_receiver_rx) = unbounded();
    let browser = Browser::new(message_sender_tx.clone(), message_receiver_rx);
    let my_app = MyApp::new(browser);

    // Create client channels
    const CLIENT_ID: NodeId = 70;
    let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
    let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
    let (event_send_tx_client, _event_send_rx_client) = unbounded::<ClientEvent>();

    // Create drone 1 channels
    const DRONE_1_ID: NodeId = 71;
    let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
    let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
    let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

    // Create server 1 channels
    const SERVER_1_ID: NodeId = 72;
    let (packet_recv_tx_server_1, packet_recv_rx_server_1) = unbounded::<Packet>();
    let (command_recv_tx_server_1, command_recv_rx_server_1) = unbounded::<ServerCommand>();
    let (event_send_tx_server_1, _event_send_rx_server_1) = unbounded::<ServerEvent>();

    // Create server 2 channels
    const SERVER_2_ID: NodeId = 73;
    let (packet_recv_tx_server_2, packet_recv_rx_server_2) = unbounded::<Packet>();
    let (command_recv_tx_server_2, command_recv_rx_server_2) = unbounded::<ServerCommand>();
    let (event_send_tx_server_2, _event_send_rx_server_2) = unbounded::<ServerEvent>();

    // Create client
    let mut client = Client::new(
        CLIENT_ID,
        packet_recv_rx_client,
        command_recv_rx_client,
        event_send_tx_client,
        message_sender_rx,
        message_receiver_tx,
    );
    let _client_handle = thread::spawn(move || {
        client.run();
    });
    command_recv_tx_client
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
            CLIENT_ID,
            packet_recv_tx_client.clone(),
        ))
        .expect("Cant add client to drone 1 neighbors");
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
    let _server_1_handle = thread::spawn(move || {
        server_1.run();
    });
    command_recv_tx_server_1
        .send(ServerCommand::AddDrone(
            DRONE_1_ID,
            packet_recv_tx_1.clone(),
        ))
        .expect("Cannot add drone 1 to server 1 neighbors");
    let _ = command_recv_tx_server_1.send(ServerCommand::SetMediaPath(PathBuf::from(
        "../content/2001_a_space_odissey_text_build",
    )));

    // Create server 2
    let mut server_2 = Server::new(
        SERVER_2_ID,
        command_recv_rx_server_2,
        packet_recv_rx_server_2,
        event_send_tx_server_2,
        ServerType::ContentMedia,
    );
    let _server_2_handle = thread::spawn(move || {
        server_2.run();
    });
    command_recv_tx_server_2
        .send(ServerCommand::AddDrone(
            DRONE_1_ID,
            packet_recv_tx_1.clone(),
        ))
        .expect("Cannot add drone 1 to server 2 neighbors");
    let _ = command_recv_tx_server_2.send(ServerCommand::SetMediaPath(PathBuf::from(
        "../content/2001_a_space_odissey_media",
    )));

    let options = eframe::NativeOptions::default();
    let _ = eframe::run_native("Browser", options, Box::new(|_cc| Ok(Box::new(my_app))));
}
